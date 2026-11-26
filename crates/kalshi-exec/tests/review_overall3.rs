mod common;

use common::*;
use kalshi_collector::fake::OrderScript;
use kalshi_exec::{
    exchange_cash_flow, settle_checks, settle_conflicts, settle_unverified, void_refunds, Action,
    Executor, ManualSettle, OperatorDesk, SettleCheck, Side, META_FILL_MISMATCH,
};
use kalshi_journal::{OrderStatus, PyNum};

const MK: &str = "KXBTC15M-26NOV250100-00";

fn desk(h: &H) -> OperatorDesk {
    let mut l = h.ledger();
    let c = h.clock.clone();
    l.set_clock(move || kalshi_exec::Clock::wall(&*c));
    OperatorDesk::new(l)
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

fn market_gets(h: &H) -> usize {
    h.ex.state()
        .requests
        .iter()
        .filter(|(m, p)| m == "GET" && p == &format!("/markets/{MK}"))
        .count()
}

#[tokio::test]
async fn r3_b1_operator_settles_first_exchange_differs_later() {
    let h = H::new(1000.0, "ov3-b1").await;
    let mut e = bought_and_closed(&h, "b1", 0.85, "yes", 3).await;
    e.ledger()
        .set_halt("kplive_balance_unchecked:1900")
        .unwrap();
    let d = desk(&h);
    d.settle_manual(MK, ManualSettle::Void, "t", "以为作废")
        .unwrap();
    assert_eq!(
        settle_unverified(e.ledger())
            .unwrap()
            .get(MK)
            .map(String::as_str),
        Some("void"),
        "人工结算后待核"
    );
    let fee: f64 = row(&e, "b1").fee.unwrap().parse().unwrap();
    let gap = 5.0 - (5.0 * 0.85 + fee);
    assert!(gap > 0.0 && gap < 1.0, "{gap}");
    polls(&mut e, &h, 30).await;
    let c = events_of(&e, "settle_conflict");
    assert_eq!(c.len(), 1, "交易所结果出来后登记一次冲突");
    let cd: serde_json::Value = serde_json::from_str(&c[0].data).unwrap();
    assert_eq!(
        (
            cd["ledger_result"].as_str(),
            cd["exchange_result"].as_str(),
            cd["found_by"].as_str()
        ),
        (Some("void"), Some("yes"), Some("verify"))
    );
    assert_eq!(
        e.ledger().halt().unwrap().as_deref(),
        Some("settle_conflict")
    );
    let s = e.ledger().settlement(MK).unwrap().unwrap();
    assert_eq!(
        (s.result.as_deref(), s.source.as_deref()),
        (Some("void"), Some("operator")),
        "不覆盖人工结算"
    );
    assert_eq!(
        settle_conflicts(e.ledger()).unwrap().get(MK).cloned(),
        Some(("void".to_string(), "yes".to_string()))
    );
    let g = market_gets(&h);
    polls(&mut e, &h, 10).await;
    assert_eq!(market_gets(&h), g);
    assert_eq!(events_of(&e, "settle_conflict").len(), 1);
}

#[tokio::test]
async fn r3_b1_operator_settle_verified_then_stops_polling() {
    let h = H::new(1000.0, "ov3-b1-same").await;
    let mut e = bought_and_closed(&h, "v1", 0.5, "yes", 2).await;
    e.ledger().set_halt("test").unwrap();
    desk(&h)
        .settle_manual(MK, ManualSettle::Yes, "op", "交易所迟迟不结")
        .unwrap();
    polls(&mut e, &h, 20).await;
    let v = events_of(&e, "settle_verified");
    assert_eq!(v.len(), 1);
    let vd: serde_json::Value = serde_json::from_str(&v[0].data).unwrap();
    assert_eq!(
        (
            vd["result"].as_str(),
            vd["ledger_source"].as_str(),
            vd["via"].as_str()
        ),
        (Some("yes"), Some("operator"), Some("exchange"))
    );
    assert!(settle_checks(e.ledger()).unwrap().is_empty());
    assert!(events_of(&e, "settle_conflict").is_empty());
    assert_eq!(
        e.ledger().halt().unwrap().as_deref(),
        Some("test"),
        "不动闩锁"
    );
    let g = market_gets(&h);
    polls(&mut e, &h, 10).await;
    assert_eq!(market_gets(&h), g, "核过就不再查");
    drop(e);
    let mut b = h.ready().await;
    polls(&mut b, &h, 10).await;
    assert_eq!(market_gets(&h), g);
}

#[tokio::test]
async fn r3_b1_unverified_survives_restart() {
    let h = H::new(1000.0, "ov3-b1-restart").await;
    let e = bought_and_closed(&h, "u1", 0.5, "no", 50).await;
    e.ledger().set_halt("test").unwrap();
    desk(&h)
        .settle_manual(MK, ManualSettle::Yes, "op", "以为涨了")
        .unwrap();
    drop(e);
    h.ex.add_market(MK, "no", 2);
    let mut b = h.ready().await;
    polls(&mut b, &h, 30).await;
    assert_eq!(
        settle_conflicts(b.ledger()).unwrap().get(MK).cloned(),
        Some(("yes".to_string(), "no".to_string()))
    );
    assert_eq!(
        b.ledger().halt().unwrap().as_deref(),
        Some("settle_conflict")
    );
}

#[tokio::test]
async fn r3_s2_conflict_registry_survives_restart_and_resettle_closes_it() {
    let h = H::new(1000.0, "ov3-s2").await;
    let mut e = bought_and_closed(&h, "s1", 0.5, "yes", 2).await;
    e.ledger().set_halt("test").unwrap();
    let d = desk(&h);
    d.settle_manual(MK, ManualSettle::No, "op", "录反了")
        .unwrap();
    polls(&mut e, &h, 20).await;
    assert_eq!(settle_conflicts(e.ledger()).unwrap().len(), 1);
    drop(e);
    let mut b = h.ready().await;
    assert_eq!(settle_conflicts(b.ledger()).unwrap().len(), 1);
    b.ledger().clear_halt().unwrap();
    h.clock.advance(1.0);
    b.tick().await.unwrap();
    assert_eq!(
        b.ledger().halt().unwrap().as_deref(),
        Some("settle_conflict")
    );
    let hd: serde_json::Value =
        serde_json::from_str(&events_of(&b, "halt").last().unwrap().data).unwrap();
    assert_eq!(hd["markets"][0], MK);
    let mut r2 = req(
        "s2",
        "KXBTC15M-26NOV250115-15",
        Side::Up,
        Action::Buy,
        PyNum::Int(5),
        0.5,
    );
    r2.close_ts = T0 + 2000.0;
    assert!(b.submit(r2).await.is_err(), "冲突未了结拒新单");
    let err = d
        .resettle(MK, ManualSettle::Void, "op", "x")
        .unwrap_err()
        .to_string();
    assert!(
        err.contains("confirm-settle") && err.contains("yes"),
        "{err}"
    );
    let r = d.resettle(MK, ManualSettle::Yes, "op", "照交易所").unwrap();
    assert!(r.changed);
    assert!(settle_checks(b.ledger()).unwrap().is_empty());
    let v = events_of(&b, "settle_verified");
    let vd: serde_json::Value = serde_json::from_str(&v.last().unwrap().data).unwrap();
    assert_eq!(vd["via"], "resettle");
    b.ledger().clear_halt().unwrap();
    polls(&mut b, &h, 10).await;
    assert!(b.ledger().halt().unwrap().is_none());
}

#[tokio::test]
async fn r3_s2_confirm_settle_closes_conflict_with_audit() {
    let h = H::new(1000.0, "ov3-s2-confirm").await;
    let mut e = bought_and_closed(&h, "c1", 0.5, "yes", 1).await;
    e.ledger().set_halt("test").unwrap();
    let d = desk(&h);
    d.settle_manual(MK, ManualSettle::No, "op", "交易所之后会更正")
        .unwrap();
    polls(&mut e, &h, 20).await;
    assert_eq!(settle_conflicts(e.ledger()).unwrap().len(), 1);
    assert!(d.confirm_settle(MK, "no", "", "x").is_err());
    assert!(d.confirm_settle("KX-NONE", "no", "op", "x").is_err());
    let err = d
        .confirm_settle(MK, "yes", "op", "交易所客服说会更正为 no")
        .unwrap_err()
        .to_string();
    assert!(err.contains("resettle") && err.contains("不同"), "{err}");
    assert!(
        d.confirm_settle(MK, "", "op", "x").is_err(),
        "不填交易所结果拒"
    );
    let st = d
        .confirm_settle(MK, " NO ", "op", "交易所已更正为 no")
        .unwrap();
    assert!(matches!(st, SettleCheck::Conflict { .. }));
    assert!(settle_checks(e.ledger()).unwrap().is_empty());
    let ev = events_of(&e, "operator_confirm_settle");
    let cd: serde_json::Value = serde_json::from_str(&ev[0].data).unwrap();
    assert_eq!(
        (
            cd["state"].as_str(),
            cd["ledger_result"].as_str(),
            cd["exchange_result"].as_str(),
            cd["halt"].as_str()
        ),
        (
            Some("conflict"),
            Some("no"),
            Some("yes"),
            Some("settle_conflict")
        )
    );
    assert_eq!(cd["exchange_result_seen"], "no");
    assert_eq!(cd["skipped_kplive_verify"], false);
    assert!(d.confirm_settle(MK, "no", "op", "again").is_err(), "已了结");
    e.ledger().clear_halt().unwrap();
    d.settle_manual(MK, ManualSettle::No, "op", "x")
        .unwrap_err();
    assert!(d.confirm_settle(MK, "no", "op", "x").is_err());
    polls(&mut e, &h, 10).await;
    assert!(e.ledger().halt().unwrap().is_none());
}

#[tokio::test]
async fn r3_correct_fill_and_resettle_one_transaction() {
    let h = H::new(1000.0, "ov3-cf").await;
    h.ex.push_script(OrderScript::AckMismatch { ack_fill: 3.0 });
    let mut e = h.ready().await;
    e.submit(req("f1", MK, Side::Up, Action::Buy, PyNum::Int(5), 0.5))
        .await
        .unwrap();
    ticks(&mut e, &h, 3).await;
    assert_eq!(
        e.ledger().halt().unwrap().as_deref(),
        Some("reconcile_fill_above_ledger")
    );
    h.clock.set_wall(T0 + 610.0);
    let d = desk(&h);
    d.settle_manual(MK, ManualSettle::Yes, "op", "x").unwrap();
    let l = e.ledger();
    let mut r = req("f2", MK, Side::Down, Action::Buy, PyNum::Int(5), 0.4);
    r.close_ts = T0 + 600.0;
    l.insert_order(&r.intent_json(), "live").unwrap();
    l.update_order("f2", OrderStatus::Unknown, &[]).unwrap();
    let before = (
        row(&e, "f1").matched,
        e.ledger().meta(META_FILL_MISMATCH).unwrap(),
        e.ledger().settlement(MK).unwrap().unwrap().pnl,
    );
    let err = d
        .correct_fill("f1", 5.0, Some(0.5), 0.05, "op", "交易所 5 张")
        .unwrap_err()
        .to_string();
    assert!(err.contains("没有写入"), "{err}");
    let after = (
        row(&e, "f1").matched,
        e.ledger().meta(META_FILL_MISMATCH).unwrap(),
        e.ledger().settlement(MK).unwrap().unwrap().pnl,
    );
    assert_eq!(before, after, "整笔回滚");
    assert!(events_of(&e, "operator_correct_fill").is_empty());
    d.resolve(
        "f2",
        kalshi_exec::ManualResolution::NotPlaced,
        "op",
        "交易所没有这张",
    )
    .unwrap();
    let c = d
        .correct_fill("f1", 5.0, Some(0.5), 0.05, "op", "交易所 5 张")
        .unwrap();
    assert!(c.resettled.unwrap().changed);
    assert!(e.ledger().meta(META_FILL_MISMATCH).unwrap().is_none());
}

#[tokio::test]
async fn r3_rebuild_unreadable_fill_mismatch_registry() {
    let h = H::new(1000.0, "ov3-rebuild").await;
    h.ex.push_script(OrderScript::AckMismatch { ack_fill: 3.0 });
    let mut e = h.ready().await;
    e.submit(req("m1", MK, Side::Up, Action::Buy, PyNum::Int(5), 0.5))
        .await
        .unwrap();
    ticks(&mut e, &h, 3).await;
    let d = desk(&h);
    assert!(
        d.rebuild_fill_mismatch("op", "x").is_err(),
        "登记读得懂时不许重建"
    );
    e.ledger()
        .set_meta(META_FILL_MISMATCH, "{坏了", false)
        .unwrap();
    assert!(
        d.confirm_fill("m1", "op", "x").is_err(),
        "读不懂时逐单命令找不到"
    );
    assert!(d.rebuild_fill_mismatch("", "x").is_err());
    let m = d.rebuild_fill_mismatch("op", "meta 被写坏").unwrap();
    assert_eq!(m.keys().collect::<Vec<_>>(), ["m1"]);
    assert_eq!(m["m1"]["rebuilt"], true);
    assert_eq!(m["m1"]["exchange_fill"], 5.0);
    let ev = events_of(&e, "operator_rebuild_fill_mismatch");
    let rd: serde_json::Value = serde_json::from_str(&ev[0].data).unwrap();
    assert_eq!(rd["raw"], "{坏了");
    d.confirm_fill("m1", "op", "核过账本对").unwrap();
    assert!(e.ledger().meta(META_FILL_MISMATCH).unwrap().is_none());
    e.ledger()
        .set_meta(META_FILL_MISMATCH, "[]", false)
        .unwrap();
    assert!(d.rebuild_fill_mismatch("op", "again").unwrap().is_empty());
    assert!(e.ledger().meta(META_FILL_MISMATCH).unwrap().is_none());
}

#[tokio::test]
async fn r3_restart_skips_zero_fill_markets_and_checks_newest_first() {
    let h = H::new(1000.0, "ov3-zero").await;
    let mut e = h.ready().await;
    let zero: Vec<String> = (0..8)
        .map(|i| format!("KXBTC15M-26NOV24{i:02}00-00"))
        .collect();
    for (i, m) in zero.iter().enumerate() {
        h.ex.push_script(OrderScript::NoFill);
        let mut r = req(
            &format!("z{i}"),
            m,
            Side::Up,
            Action::Buy,
            PyNum::Int(5),
            0.5,
        );
        r.close_ts = T0 + 10.0 + i as f64;
        e.submit(r).await.unwrap();
    }
    let (old_m, new_m) = ("KXBTC15M-26NOV250030-30", "KXBTC15M-26NOV250045-45");
    for (k, (m, c)) in [(old_m, T0 + 20.0), (new_m, T0 + 30.0)].iter().enumerate() {
        let mut r = req(
            &format!("f{k}"),
            m,
            Side::Up,
            Action::Buy,
            PyNum::Int(5),
            0.5,
        );
        r.close_ts = *c;
        e.submit(r).await.unwrap();
        h.ex.add_market(m, "yes", 0);
    }
    for m in &zero {
        h.ex.add_market(m, "no", 0);
    }
    ticks(&mut e, &h, 3).await;
    drop(e);
    h.clock.set_wall(T0 + 100.0);
    let n0 = h.ex.state().requests.len();
    let mut c = cfg();
    c.settle_max_per_poll = 1;
    let mut b = h.ready_with(c).await;
    b.poll_settlements().await.unwrap();
    let reqs: Vec<String> = h.ex.state().requests[n0..]
        .iter()
        .filter(|(m, p)| m == "GET" && p.starts_with("/markets/"))
        .map(|(_, p)| p.clone())
        .collect();
    assert_eq!(reqs, [format!("/markets/{new_m}")], "当天最新的先查");
    for _ in 0..20 {
        h.clock.advance(1.0);
        b.tick().await.unwrap();
        b.poll_settlements().await.unwrap();
    }
    let gets: Vec<String> = h.ex.state().requests[n0..]
        .iter()
        .filter(|(m, p)| m == "GET" && p.starts_with("/markets/"))
        .map(|(_, p)| p.clone())
        .collect();
    for m in &zero {
        assert!(
            !gets.contains(&format!("/markets/{m}")),
            "零成交市场 {m} 不查"
        );
    }
    assert!(b.ledger().settlement(old_m).unwrap().is_some());
    assert!(b.ledger().settlement(new_m).unwrap().is_some());
    let cf = exchange_cash_flow(b.ledger()).unwrap();
    assert!(((1000.0 + cf.total + void_refunds(b.ledger()).unwrap()) - h.ex.cash()).abs() < 0.005);
}

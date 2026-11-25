mod common;

use common::*;
use kalshi_collector::fake::OrderScript;
use kalshi_exec::{
    exchange_cash_flow, Action, Clock, ManualResolution, ManualSettle, OperatorDesk, Side,
};
use kalshi_journal::{Ledger, OrderSet, OrderStatus, PyNum};
use std::time::Duration;

const MK: &str = "KXBTC15M-26NOV250100-00";

fn desk(h: &H) -> OperatorDesk {
    let mut l = h.ledger();
    let c = h.clock.clone();
    l.set_clock(move || c.wall());
    OperatorDesk::new(l)
}

#[tokio::test]
async fn unknown_halt_timer_survives_restart() {
    let h = H::new(1000.0, "ov1-timer").await;
    h.ex.push_script(OrderScript::Timeout {
        executed: false,
        hold: Duration::from_secs(3),
    });
    {
        let mut a = h.ready().await;
        a.submit(req("t1", MK, Side::Up, Action::Buy, PyNum::Int(3), 0.5))
            .await
            .unwrap();
        assert_eq!(row(&a, "t1").status, "UNKNOWN");
        for _ in 0..25 {
            h.clock.advance(2.0);
            a.tick().await.unwrap();
        }
        assert!(a.ledger().halt().unwrap().is_none(), "约 50 s,还没到时限");
    }
    let mut b = h.exec();
    b.recover().await.unwrap();
    let mut halted_after = None;
    for k in 1..=10 {
        h.clock.advance(2.0);
        b.tick().await.unwrap();
        if b.ledger().halt().unwrap().is_some() {
            halted_after = Some(k);
            break;
        }
    }
    assert_eq!(b.ledger().halt().unwrap().as_deref(), Some("unknown_order"));
    assert!(halted_after.unwrap() <= 6, "{halted_after:?}");
}

#[tokio::test]
async fn recovered_unknown_with_clock_back_halts_at_once() {
    let h = H::new(1000.0, "ov1-clockback").await;
    h.ex.push_script(OrderScript::Timeout {
        executed: false,
        hold: Duration::from_secs(3),
    });
    {
        let mut a = h.ready().await;
        a.submit(req("t2", MK, Side::Up, Action::Buy, PyNum::Int(3), 0.5))
            .await
            .unwrap();
    }
    h.clock.set_wall(T0 - 120.0);
    let mut b = h.exec();
    b.recover().await.unwrap();
    h.clock.advance(1.0);
    b.tick().await.unwrap();
    assert_eq!(b.ledger().halt().unwrap().as_deref(), Some("unknown_order"));
}

#[tokio::test]
async fn fill_above_ledger_halts_and_operator_corrects() {
    let h = H::new(1000.0, "ov1-above").await;
    h.ex.push_script(OrderScript::AckMismatch { ack_fill: 3.0 });
    let mut e = h.ready().await;
    e.submit(req("a1", MK, Side::Up, Action::Buy, PyNum::Int(5), 0.5))
        .await
        .unwrap();
    assert_eq!(row(&e, "a1").matched.as_deref(), Some("3.0"));
    h.clock.advance(1.0);
    e.tick().await.unwrap();
    assert_eq!(
        row(&e, "a1").matched.as_deref(),
        Some("3.0"),
        "账本数不自动改"
    );
    assert_eq!(
        e.ledger().halt().unwrap().as_deref(),
        Some("reconcile_fill_above_ledger")
    );
    let halt = events_of(&e, "halt");
    let d: serde_json::Value = serde_json::from_str(&halt[0].data).unwrap();
    assert_eq!(d["exchange_fill"], 5.0);
    assert_eq!(d["ledger_fill"], 3.0);
    let r = e
        .submit(req("a2", MK, Side::Down, Action::Buy, PyNum::Int(5), 0.5))
        .await;
    assert!(r.is_err());
    let rec = events_of(&e, "reconcile");
    let rd: serde_json::Value = serde_json::from_str(&rec[0].data).unwrap();
    let fees: f64 = rd["fees"].as_str().unwrap().parse().unwrap();
    let d = desk(&h);
    assert!(d
        .correct_fill("a1", 6.0, Some(0.5), fees, "op", "x")
        .is_err());
    assert!(d
        .correct_fill("a1", 3.0, Some(0.5), fees, "op", "x")
        .is_err());
    assert!(d.correct_fill("a1", 5.0, None, fees, "op", "x").is_err());
    assert!(d.correct_fill("a1", 5.0, Some(0.5), fees, "", "x").is_err());
    let c = d
        .correct_fill("a1", 5.0, Some(0.5), fees, "op", "交易所查单 5 张")
        .unwrap();
    assert_eq!(c.status, OrderStatus::Filled);
    assert!(c.resettled.is_none());
    let r = row(&e, "a1");
    assert_eq!(
        (r.status.as_str(), r.matched.as_deref()),
        ("FILLED", Some("5.0"))
    );
    let audit = events_of(&e, "operator_correct_fill");
    assert_eq!(audit.len(), 1);
    assert!(audit[0].data.contains("\"old\"") && audit[0].data.contains("\"new\""));
    let cf = exchange_cash_flow(e.ledger()).unwrap();
    assert_eq!(cf.operator, vec!["a1".to_string()]);
    assert!(
        ((1000.0 + cf.total) - h.ex.cash()).abs() < 0.005,
        "{} vs {}",
        1000.0 + cf.total,
        h.ex.cash()
    );
    assert_eq!(
        e.ledger().halt().unwrap().as_deref(),
        Some("reconcile_fill_above_ledger")
    );
}

#[tokio::test]
async fn fill_below_ledger_halts() {
    let h = H::new(1000.0, "ov1-below").await;
    h.ex.push_script(OrderScript::Partial { filled: 3.0 });
    let mut e = h.ready().await;
    e.submit(req("b1", MK, Side::Up, Action::Buy, PyNum::Int(5), 0.5))
        .await
        .unwrap();
    assert_eq!(row(&e, "b1").matched.as_deref(), Some("3.0"));
    {
        let l = h.ledger();
        l.update_order(
            "b1",
            OrderStatus::Filled,
            &[OrderSet::Matched(PyNum::Float(5.0))],
        )
        .unwrap();
    }
    h.clock.advance(1.0);
    e.tick().await.unwrap();
    assert_eq!(row(&e, "b1").matched.as_deref(), Some("5.0"));
    assert_eq!(
        e.ledger().halt().unwrap().as_deref(),
        Some("reconcile_fill_below_ledger")
    );
}

#[tokio::test]
async fn operator_resolve_beats_older_reconcile() {
    let p = tmp_ledger("ov1-f5");
    let l = Ledger::open(&p, "kplive:t", "live").unwrap();
    let it = req("f1", MK, Side::Up, Action::Buy, PyNum::Int(5), 0.6).intent_json();
    l.insert_order(&it, "live").unwrap();
    l.update_order(
        "f1",
        OrderStatus::Open,
        &[
            OrderSet::OrderId(Some("ox-1".into())),
            OrderSet::Matched(PyNum::Float(0.0)),
        ],
    )
    .unwrap();
    l.event(
        Some("f1"),
        "reconcile",
        &serde_json::json!({"status": "resting", "fill": "0.00", "fees": "0.000000", "cost": "0.000000"}),
        None,
    )
    .unwrap();
    assert_eq!(exchange_cash_flow(&l).unwrap().total, 0.0);
    l.set_halt("open_order_unresolved").unwrap();
    let d = OperatorDesk::new(l);
    d.resolve(
        "f1",
        ManualResolution::Executed {
            matched: 5.0,
            avg_price: 0.6,
            fee: 0.09,
            order_id: None,
        },
        "op",
        "交易所核到 5 张",
    )
    .unwrap();
    let cf = exchange_cash_flow(d.ledger()).unwrap();
    assert!((cf.total + 3.09).abs() < 1e-9, "{}", cf.total);
    assert_eq!(cf.operator, vec!["f1".to_string()]);
    assert!(cf.estimated.is_empty());
    d.ledger()
        .event(
            Some("f1"),
            "reconcile",
            &serde_json::json!({"status": "executed", "fill": "5.00", "fees": "0.090000", "cost": "3.000000"}),
            None,
        )
        .unwrap();
    let cf = exchange_cash_flow(d.ledger()).unwrap();
    assert!(cf.operator.is_empty());
    assert!((cf.total + 3.09).abs() < 1e-9);
}

async fn filled_and_closed(h: &H, intent: &str) -> kalshi_exec::Executor {
    let mut e = h.ready().await;
    e.submit(req(intent, MK, Side::Up, Action::Buy, PyNum::Int(5), 0.5))
        .await
        .unwrap();
    assert_eq!(row(&e, intent).status, "FILLED");
    ticks(&mut e, h, 3).await;
    h.ex.add_market(MK, "yes", 0);
    h.clock.set_wall(T0 + 610.0);
    e
}

#[tokio::test]
async fn operator_settle_refuses_open_market() {
    let h = H::new(1000.0, "ov1-open").await;
    let e = h.ready().await;
    let mut e = e;
    e.submit(req("o1", MK, Side::Up, Action::Buy, PyNum::Int(5), 0.5))
        .await
        .unwrap();
    e.ledger().set_halt("test").unwrap();
    let d = desk(&h);
    let err = d
        .settle_manual(MK, ManualSettle::Yes, "op", "x")
        .unwrap_err();
    assert!(err.to_string().contains("还没收盘"), "{err}");
    h.clock.set_wall(T0 + 601.0);
    d.settle_manual(MK, ManualSettle::Yes, "op", "x").unwrap();
}

#[tokio::test]
async fn settle_race_conflict_not_overwritten_and_resettle() {
    let h = H::new(1000.0, "ov1-race").await;
    let mut e = filled_and_closed(&h, "r1").await;
    e.ledger()
        .set_halt("kplive_balance_unchecked:1900")
        .unwrap();
    h.ex.with(|s| s.market_get_delay = Duration::from_millis(600));
    let d = desk(&h);
    let (out, _) = tokio::join!(e.poll_settlements(), async {
        tokio::time::sleep(Duration::from_millis(150)).await;
        d.settle_manual(MK, ManualSettle::Void, "op", "以为作废")
            .unwrap();
    });
    assert!(out.unwrap().is_empty(), "执行器没有写结算");
    let s = e.ledger().settlement(MK).unwrap().unwrap();
    assert_eq!(
        (s.result.as_deref(), s.source.as_deref()),
        (Some("void"), Some("operator"))
    );
    assert_eq!(
        e.ledger().halt().unwrap().as_deref(),
        Some("settle_conflict")
    );
    let c = events_of(&e, "settle_conflict");
    assert_eq!(c.len(), 1);
    let cd: serde_json::Value = serde_json::from_str(&c[0].data).unwrap();
    assert_eq!(
        (cd["ledger_result"].as_str(), cd["exchange_result"].as_str()),
        (Some("void"), Some("yes"))
    );
    let hd: serde_json::Value =
        serde_json::from_str(&events_of(&e, "halt").last().unwrap().data).unwrap();
    assert_eq!(hd["previous_halt"], "kplive_balance_unchecked:1900");
    assert_eq!(
        events_of(&e, "settled").len(),
        1,
        "只有人工结算那一条 settled"
    );
    let r = d
        .resettle(MK, ManualSettle::Yes, "op", "交易所结果是 yes")
        .unwrap();
    assert!(r.changed);
    assert_eq!(r.old_result, "void");
    let fee: f64 = row(&e, "r1").fee.unwrap().parse().unwrap();
    assert!((r.new_pnl - (2.5 - fee)).abs() < 1e-9, "{r:?}");
    let s = e.ledger().settlement(MK).unwrap().unwrap();
    assert_eq!(s.result.as_deref(), Some("yes"));
    assert_eq!(events_of(&e, "operator_resettle").len(), 1);
    let r2 = d.resettle(MK, ManualSettle::Yes, "op", "again").unwrap();
    assert!(!r2.changed);
    assert_eq!(events_of(&e, "operator_resettle").len(), 1);
    d.ledger().clear_halt().unwrap();
    assert!(d.resettle(MK, ManualSettle::No, "op", "x").is_err());
}

#[tokio::test]
async fn settle_race_same_result_is_noop() {
    let h = H::new(1000.0, "ov1-race-same").await;
    let mut e = filled_and_closed(&h, "r2").await;
    e.ledger().set_halt("test").unwrap();
    h.ex.with(|s| s.market_get_delay = Duration::from_millis(600));
    let d = desk(&h);
    let (out, _) = tokio::join!(e.poll_settlements(), async {
        tokio::time::sleep(Duration::from_millis(150)).await;
        d.settle_manual(MK, ManualSettle::Yes, "op", "x").unwrap();
    });
    assert!(out.unwrap().is_empty());
    assert_eq!(e.ledger().halt().unwrap().as_deref(), Some("test"));
    assert!(events_of(&e, "settle_conflict").is_empty());
    assert_eq!(events_of(&e, "settled").len(), 1);
    let s = e.ledger().settlement(MK).unwrap().unwrap();
    assert_eq!(s.source.as_deref(), Some("operator"));
    let _ = h.clock.wall();
}

#[tokio::test]
async fn correct_fill_on_settled_market_recomputes_pnl() {
    let h = H::new(1000.0, "ov1-cf-settled").await;
    h.ex.push_script(OrderScript::AckMismatch { ack_fill: 3.0 });
    let mut e = h.ready().await;
    e.submit(req("c1", MK, Side::Up, Action::Buy, PyNum::Int(5), 0.5))
        .await
        .unwrap();
    ticks(&mut e, &h, 3).await;
    assert_eq!(
        e.ledger().halt().unwrap().as_deref(),
        Some("reconcile_fill_above_ledger")
    );
    h.ex.add_market(MK, "yes", 0);
    h.clock.set_wall(T0 + 610.0);
    let s = e.poll_settlements().await.unwrap();
    assert_eq!(s.len(), 1);
    let fee3: f64 = row(&e, "c1").fee.unwrap().parse().unwrap();
    let d = desk(&h);
    let c = d
        .correct_fill("c1", 5.0, Some(0.5), fee3, "op", "交易所 5 张")
        .unwrap();
    let rs = c.resettled.unwrap();
    assert!(rs.changed);
    assert!((rs.new_pnl - (5.0 - 2.5 - fee3)).abs() < 1e-9, "{rs:?}");
    let pnl: f64 = e
        .ledger()
        .settlement(MK)
        .unwrap()
        .unwrap()
        .pnl
        .unwrap()
        .parse()
        .unwrap();
    assert!((pnl - rs.new_pnl).abs() < 1e-9);
}

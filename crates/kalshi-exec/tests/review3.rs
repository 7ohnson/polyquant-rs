mod common;

use common::*;
use kalshi_collector::fake::OrderScript;
use kalshi_exec::{
    Action, ExecError, Executor, ManualResolution, OperatorDesk, Side, SubmitOutcome,
};
use kalshi_journal::{OrderSet, OrderStatus, PyNum};
use serde_json::json;
use std::time::Duration;

const MK: &str = "KXBTC15M-26NOV240145-45";

fn timeout_filled(h: &H) {
    h.ex.push_script(OrderScript::Timeout {
        executed: true,
        hold: Duration::from_secs(3),
    });
}

// ------------------------------------------------------------------ R1

#[tokio::test]
async fn r1_tracking_not_starved_by_settlement_polling() {
    for poll_first in [true, false] {
        let h = H::new(1000.0, &format!("r1-{poll_first}")).await;
        let mut e = h.ready().await;
        for i in 0..3 {
            let m = format!("KXETH15M-26NOV240100-0{i}");
            h.ex.add_market(&m, "yes", 1_000_000);
            e.track_market(&m, T0 - 100.0);
        }
        timeout_filled(&h);
        let o = e
            .submit(req("u1", MK, Side::Up, Action::Buy, PyNum::Int(3), 0.5))
            .await
            .unwrap();
        assert_eq!(o, SubmitOutcome::Unknown);
        let mut filled_at = None;
        for s in 1..=70 {
            h.clock.advance(1.0);
            let rep = if poll_first {
                assert!(e.poll_settlements().await.unwrap().is_empty());
                let _ = e.balance().await;
                e.tick().await.unwrap()
            } else {
                let rep = e.tick().await.unwrap();
                assert!(e.poll_settlements().await.unwrap().is_empty());
                let _ = e.balance().await;
                rep
            };
            assert!(!rep.unknown_halt && !rep.open_halt);
            if filled_at.is_none() && row(&e, "u1").status == "FILLED" {
                filled_at = Some(s);
            }
        }
        let at = filled_at.unwrap_or_else(|| panic!("先轮询 = {poll_first}:70 秒内没查到"));
        assert!(at <= 5, "先轮询 = {poll_first}:第 {at} 秒才查到");
        assert_eq!(row(&e, "u1").matched.as_deref(), Some("3.0"));
        assert_eq!(e.ledger().halt().unwrap(), None);
        assert!(h.ex.state().markets.values().all(|m| m.polls > 0));
    }
}

// ------------------------------------------------------------------ R2

#[tokio::test]
async fn r2_operator_resolves_stuck_open_after_open_halt() {
    let h = H::new(1000.0, "r2").await;
    let mut e = h.ready().await;
    h.ex.add_market(MK, "yes", 0);
    h.ex.push_script(OrderScript::Resting);
    h.ex.with(|s| s.delete_5xx = 1000);
    let oid = match e
        .submit(req("w1", MK, Side::Up, Action::Buy, PyNum::Int(2), 0.5))
        .await
        .unwrap()
    {
        SubmitOutcome::Acked {
            status: OrderStatus::Open,
            order_id,
            ..
        } => order_id.unwrap(),
        o => panic!("{o:?}"),
    };
    h.ex.with(|s| s.raw_order_get.insert(oid.clone(), "{}".into()));
    let desk = OperatorDesk::new(h.ledger());
    let r = desk.resolve("w1", ManualResolution::NotPlaced, "ops", "页面上已撤");
    assert!(
        matches!(r, Err(ExecError::Operator(_))),
        "停机前不收 OPEN:{r:?}"
    );
    assert!(desk.resolvable_rows().unwrap().is_empty());
    let mut halted = false;
    for _ in 0..40 {
        h.clock.advance(2.0);
        halted |= e.tick().await.unwrap().open_halt;
    }
    assert!(halted);
    assert_eq!(row(&e, "w1").status, "OPEN");
    let rows = desk.resolvable_rows().unwrap();
    assert_eq!(rows.len(), 1);
    let bad = ManualResolution::Executed {
        matched: 3.0,
        avg_price: 0.5,
        fee: 0.05,
        order_id: None,
    };
    assert!(desk.resolve("w1", bad, "ops", "x").is_err());
    let st = desk
        .resolve(
            "w1",
            ManualResolution::NotPlaced,
            "ops",
            "页面上已撤、没成交",
        )
        .unwrap();
    assert_eq!(st, OrderStatus::Cancelled);
    let ev = events_of(&e, "operator_resolve");
    assert_eq!(ev.len(), 1);
    assert!(
        ev[0].data.contains("\"from_status\": \"OPEN\""),
        "{}",
        ev[0].data
    );
    h.clock.advance(1.0);
    assert_eq!(e.tick().await.unwrap().dropped, 1);
    assert_eq!(e.unresolved_open(), 0);
    e.ledger().clear_halt().unwrap();
    h.clock.set_wall(T0 + 700.0);
    let s = e.poll_settlements().await.unwrap();
    assert_eq!(s.len(), 1);
}

#[tokio::test]
async fn guarded_update_refuses_concurrent_change() {
    let h = H::new(1000.0, "guard").await;
    let led = h.ledger();
    led.insert_order(
        &req("g1", MK, Side::Up, Action::Buy, PyNum::Int(5), 0.5).intent_json(),
        "live",
    )
    .unwrap();
    led.update_order(
        "g1",
        OrderStatus::Unknown,
        &[OrderSet::Matched(PyNum::Float(3.0))],
    )
    .unwrap();
    let n0 = led.events().unwrap().len();
    let audit = json!({"x": 1});
    let ok = led
        .update_order_guarded(
            "g1",
            &[OrderStatus::Unknown],
            Some(2.0),
            OrderStatus::Cancelled,
            &[OrderSet::Matched(PyNum::Float(2.0))],
            Some(("operator_resolve", &audit)),
        )
        .unwrap();
    assert!(!ok);
    let ok = led
        .update_order_guarded(
            "g1",
            &[OrderStatus::Open],
            Some(5.0),
            OrderStatus::Filled,
            &[],
            Some(("operator_resolve", &audit)),
        )
        .unwrap();
    assert!(!ok);
    assert_eq!(led.events().unwrap().len(), n0, "没写任何事件");
    let r = led.rows().unwrap().remove(0);
    assert_eq!(
        (r.status.as_str(), r.matched.as_deref()),
        ("UNKNOWN", Some("3.0"))
    );
    let ok = led
        .update_order_guarded(
            "g1",
            &[OrderStatus::Unknown],
            Some(5.0),
            OrderStatus::Filled,
            &[OrderSet::Matched(PyNum::Float(5.0))],
            Some(("operator_resolve", &audit)),
        )
        .unwrap();
    assert!(ok);
    let kinds: Vec<String> = led
        .events()
        .unwrap()
        .into_iter()
        .skip(n0)
        .map(|x| x.kind)
        .collect();
    assert_eq!(kinds, ["operator_resolve", "FILLED"]);
}

#[tokio::test]
async fn operator_qty_within_tolerance_is_clamped() {
    let h = H::new(1000.0, "clamp").await;
    let mut e = h.ready().await;
    for i in ["c1", "c2"] {
        h.ex.push_script(OrderScript::Timeout {
            executed: false,
            hold: Duration::from_secs(3),
        });
        e.submit(req(i, MK, Side::Up, Action::Buy, PyNum::Int(4), 0.5))
            .await
            .unwrap();
    }
    let ex = |m: f64| ManualResolution::Executed {
        matched: m,
        avg_price: 0.5,
        fee: 0.07,
        order_id: None,
    };
    assert!(e.operator_resolve("c1", ex(4.00001), "ops", "x").is_err());
    let st = e
        .operator_resolve("c2", ex(4.0000005), "ops", "核过")
        .unwrap();
    assert_eq!(st, OrderStatus::Filled);
    assert_eq!(row(&e, "c2").matched.as_deref(), Some("4.0"));
}

#[tokio::test]
async fn reconcile_429_not_counted() {
    let h = H::new(1000.0, "rec429").await;
    let mut e = h.ready().await;
    e.submit(req("a1", MK, Side::Up, Action::Buy, PyNum::Int(2), 0.5))
        .await
        .unwrap();
    h.ex.with(|s| {
        for _ in 0..6 {
            s.get_429.push_back(Some("1".into()));
        }
    });
    for _ in 0..90 {
        h.clock.advance(1.0);
        e.tick().await.unwrap();
    }
    assert!(events_of(&e, "reconcile_failed").is_empty());
    assert!(events_of(&e, "reconcile_gave_up").is_empty());
    assert_eq!(events_of(&e, "reconcile").len(), 1);
    assert_eq!(e.pending_reconciles(), 0);
}

#[tokio::test]
async fn cash_flow_takes_max_fill_reconcile() {
    let h = H::new(1000.0, "cf-max").await;
    let mut e: Executor = h.ready().await;
    e.submit(req("m1", MK, Side::Up, Action::Buy, PyNum::Int(5), 0.5))
        .await
        .unwrap();
    for (fill, cost, fees) in [
        ("5.00", "2.500000", "0.087500"),
        ("2.00", "1.000000", "0.035000"),
    ] {
        e.ledger()
            .event(
                Some("m1"),
                "reconcile",
                &json!({"status": "executed", "fill": fill, "fees": fees, "cost": cost}),
                None,
            )
            .unwrap();
    }
    let cf = kalshi_exec::exchange_cash_flow(e.ledger()).unwrap();
    assert!(cf.estimated.is_empty());
    assert!((cf.trades + 2.5875).abs() < 1e-9, "{}", cf.trades);
}

#[tokio::test]
async fn multi_page_list_finds_order() {
    let h = H::new(1000.0, "pages").await;
    let mut e = h.ready().await;
    for i in ["p1", "p2"] {
        e.submit(req(i, MK, Side::Up, Action::Buy, PyNum::Int(1), 0.5))
            .await
            .unwrap();
    }
    timeout_filled(&h);
    e.submit(req("p3", MK, Side::Up, Action::Buy, PyNum::Int(2), 0.5))
        .await
        .unwrap();
    h.ex.with(|s| s.orders_page_size = 1);
    for _ in 0..10 {
        h.clock.advance(1.0);
        e.tick().await.unwrap();
    }
    assert_eq!(row(&e, "p3").status, "FILLED");
    let st = h.ex.state();
    let lists: Vec<&(String, String)> = st
        .requests
        .iter()
        .filter(|(m, p)| m == "GET" && p == "/portfolio/orders")
        .collect();
    assert!(lists.len() >= 3, "{}", lists.len());
}

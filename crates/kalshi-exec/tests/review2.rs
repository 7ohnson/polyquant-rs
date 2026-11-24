mod common;

use common::*;
use kalshi_collector::fake::{FakeOrder, OrderScript};
use kalshi_exec::{
    client_order_id, Action, ExecConfig, ExecError, ManualResolution, OperatorDesk, Side,
    SubmitOutcome,
};
use kalshi_journal::{py_json_loads, OrderSet, OrderStatus, PyNum};
use serde_json::json;
use std::time::Duration;

const MK: &str = "KXBTC15M-26NOV240145-45";

fn timeout_filled(h: &H) {
    h.ex.push_script(OrderScript::Timeout {
        executed: true,
        hold: Duration::from_secs(3),
    });
}

async fn ticks2(h: &H, e: &mut kalshi_exec::Executor, n: usize) -> bool {
    let mut halted = false;
    for _ in 0..n {
        h.clock.advance(2.0);
        let r = e.tick().await.unwrap();
        halted |= r.unknown_halt || r.open_halt;
    }
    halted
}

fn seed_open5(h: &H, intent: &str, oid: &str, on_exchange: bool) {
    let led = h.ledger();
    led.insert_order(
        &req(intent, MK, Side::Up, Action::Buy, PyNum::Int(5), 0.5).intent_json(),
        "live",
    )
    .unwrap();
    led.update_order(
        intent,
        OrderStatus::Open,
        &[
            OrderSet::OrderId(Some(oid.into())),
            OrderSet::Matched(PyNum::Float(0.0)),
        ],
    )
    .unwrap();
    led.close().unwrap();
    if on_exchange {
        h.ex.with(|s| {
            s.orders.push(FakeOrder {
                order_id: oid.into(),
                client_order_id: client_order_id(intent),
                ticker: MK.into(),
                book_side: "bid".into(),
                reduce_only: false,
                yes_bp: 5000,
                initial_c: 500,
                fill_c: 500,
                remaining_c: 0,
                status: "executed".into(),
                fee_u: 87_500,
                cost_u: 2_500_000,
                hidden_reads: 0,
            })
        });
    }
}

// ------------------------------------------------------------------ N1

#[tokio::test]
async fn n1_list_item_missing_fields_stays_unknown() {
    let cid = client_order_id("m1");
    let bodies = [
        json!({"orders": [{"client_order_id": cid}], "cursor": ""}),
        json!({"orders": [{"client_order_id": cid, "order_id": "x-1", "status": "executed"}], "cursor": ""}),
        json!({"orders": [{"client_order_id": cid, "order_id": "x-1", "status": "executed", "fill_count_fp": null,
                           "taker_fill_cost_dollars": "2.500000", "taker_fees_dollars": "0.087500"}], "cursor": ""}),
        json!({"orders": [{"client_order_id": cid, "order_id": "x-1", "status": "pending", "fill_count_fp": "5.00",
                           "taker_fill_cost_dollars": "2.500000", "taker_fees_dollars": "0.087500"}], "cursor": ""}),
        json!({"orders": [{"client_order_id": cid, "order_id": "x-1", "status": "canceled", "remaining_count_fp": "0.00"}], "cursor": ""}),
        json!({"orders": [{"client_order_id": cid, "order_id": "x-1", "status": "executed", "fill_count_fp": "0.00"}], "cursor": ""}),
        json!({"orders": [{"client_order_id": cid, "order_id": "x-1", "status": "canceled", "fill_count_fp": "9.00",
                           "taker_fill_cost_dollars": "4.500000", "taker_fees_dollars": "0.100000"}], "cursor": ""}),
    ];
    for (i, b) in bodies.iter().enumerate() {
        let h = H::new(1000.0, &format!("n1-list-{i}")).await;
        let mut e = h.ready().await;
        timeout_filled(&h);
        h.ex.with(|s| s.raw_list_orders.insert(MK.into(), b.to_string()));
        e.submit(req("m1", MK, Side::Up, Action::Buy, PyNum::Int(5), 0.5))
            .await
            .unwrap();
        ticks2(&h, &mut e, 5).await;
        let r = row(&e, "m1");
        assert_eq!(r.status, "UNKNOWN", "第 {i} 种响应: {b}");
        assert_eq!(r.matched.as_deref(), Some("0.0"));
        assert!(
            kinds(&e, "m1").contains(&"unknown_lookup_failed".to_string()),
            "第 {i} 种"
        );
        assert!(!kinds(&e, "m1").contains(&"unknown_resolved".to_string()));
        h.ex.with(|s| s.raw_list_orders.clear());
        ticks2(&h, &mut e, 2).await;
        let r = row(&e, "m1");
        assert_eq!(
            (r.status.as_str(), r.matched.as_deref()),
            ("FILLED", Some("5.0")),
            "第 {i} 种"
        );
    }
}

#[tokio::test]
async fn n1_by_id_bad_200_bodies_never_close() {
    for (i, body) in [
        "",
        "{}",
        r#"{"order":{}}"#,
        r#"{"order":null}"#,
        r#"{"order":[]}"#,
        r#"{"order":{"order_id":"open-p1","status":"canceled"}}"#,
    ]
    .iter()
    .enumerate()
    {
        let h = H::new(1000.0, &format!("n1-id-{i}")).await;
        seed_open5(&h, "p1", "open-p1", true);
        h.ex.with(|s| {
            s.raw_order_get.insert("open-p1".into(), body.to_string());
        });
        let mut e = h.exec();
        e.recover().await.unwrap();
        ticks2(&h, &mut e, 4).await;
        let r = row(&e, "p1");
        assert_eq!(
            (r.status.as_str(), r.matched.as_deref()),
            ("OPEN", Some("0.0")),
            "第 {i} 种体 {body:?}"
        );
        assert!(kinds(&e, "p1").contains(&"unknown_lookup_failed".to_string()));
        assert_eq!(e.unresolved_open(), 1);
        h.ex.with(|s| s.raw_order_get.clear());
        ticks2(&h, &mut e, 2).await;
        let r = row(&e, "p1");
        assert_eq!(
            (r.status.as_str(), r.matched.as_deref()),
            ("FILLED", Some("5.0")),
            "第 {i} 种体"
        );
    }
}

#[tokio::test]
async fn n1_ack_missing_fields_goes_unknown() {
    let bodies = [
        json!({"order_id": "a-1", "fill_count": "5.00"}),
        json!({"order_id": "a-1", "fill_count": "5.00", "remaining_count": "0.00", "average_fee_paid": "0.0175"}),
        json!({"order_id": "a-1", "fill_count": "5.00", "remaining_count": "0.00", "average_fill_price": "0.5000"}),
        json!({"order_id": "a-1", "fill_count": true, "remaining_count": "0.00"}),
    ];
    for (i, b) in bodies.iter().enumerate() {
        let h = H::new(1000.0, &format!("n1-ack-{i}")).await;
        let mut e = h.ready().await;
        h.ex.push_script(OrderScript::Raw {
            code: 201,
            body: b.to_string(),
        });
        let o = e
            .submit(req("k1", MK, Side::Up, Action::Buy, PyNum::Int(5), 0.5))
            .await
            .unwrap();
        assert_eq!(o, SubmitOutcome::Unknown, "第 {i} 种回执 {b}");
        assert_eq!(row(&e, "k1").status, "UNKNOWN");
    }
}

#[test]
fn n1_balance_missing_is_error() {
    use kalshi_exec::parse::parse_balance;
    let bd = json!({"balance": 100, "balance_breakdown": [{"exchange_index": 2}]});
    assert!(parse_balance(&bd, Some(2)).is_err());
    let bd = json!({"balance": 100, "balance_breakdown": [{"exchange_index": 2, "balance": null}]});
    assert!(parse_balance(&bd, Some(2)).is_err());
    assert!(parse_balance(&json!({"balance_dollars": ""}), None).is_err());
    assert!(parse_balance(&json!({"balance_dollars": true}), None).is_err());
    assert!(parse_balance(&json!({"balance": null}), None).is_err());
}

#[tokio::test]
async fn n1_cash_flow_missing_cost_is_estimated() {
    let h = H::new(1000.0, "n1-cf").await;
    let mut e = h.ready().await;
    e.submit(req("c1", MK, Side::Up, Action::Buy, PyNum::Int(5), 0.5))
        .await
        .unwrap();
    e.ledger()
        .event(
            Some("c1"),
            "reconcile",
            &json!({"status": "executed", "fill": "5.00", "fees": "0.087500", "cost": null}),
            None,
        )
        .unwrap();
    let cf = kalshi_exec::exchange_cash_flow(e.ledger()).unwrap();
    assert_eq!(cf.estimated, ["c1"]);
    assert!(cf.trades < -2.5, "{}", cf.trades);
}

// ------------------------------------------------------------------ N3

#[tokio::test]
async fn n3_future_decision_and_clock_rollback_refused() {
    let h = H::new(1000.0, "n3").await;
    let mut e = h.ready_with(ExecConfig::default()).await;
    let mut r = req("f1", MK, Side::Up, Action::Buy, PyNum::Int(1), 0.5);
    r.ts = T0 + 3600.0;
    r.close_ts = T0 + 7200.0;
    let x = e.submit(r).await;
    assert!(
        matches!(x, Err(ExecError::Stale(ref m)) if m.contains("decision_in_future")),
        "{x:?}"
    );
    h.clock.set_wall(T0 - 100.0);
    let x = e
        .submit(req("f2", MK, Side::Up, Action::Buy, PyNum::Int(1), 0.5))
        .await;
    assert!(
        matches!(x, Err(ExecError::Stale(ref m)) if m.contains("decision_in_future")),
        "{x:?}"
    );
    assert_eq!(h.ex.creates(), 0);
    assert!(e.ledger().rows().unwrap().is_empty());
    let ev = events_of(&e, "submit_refused");
    assert_eq!(ev.len(), 2);
    assert!(ev.iter().all(|x| x.data.contains("decision_in_future")));
    h.clock.set_wall(T0);
    let mut r = req("f3", MK, Side::Up, Action::Buy, PyNum::Int(1), 0.5);
    r.ts = T0 + 0.5;
    e.submit(r).await.unwrap();
    assert_eq!(h.ex.creates(), 1);
}

// ------------------------------------------------------------------ N4

#[tokio::test]
async fn n4_ledger_error_mid_tick_requeues() {
    let h = H::new(1000.0, "n4a").await;
    let mut e = h.ready().await;
    for i in ["r1", "r2"] {
        e.submit(req(i, MK, Side::Up, Action::Buy, PyNum::Int(1), 0.5))
            .await
            .unwrap();
    }
    assert_eq!(e.pending_reconciles(), 2);
    e.ledger()
        .conn()
        .execute_batch(
            "CREATE TRIGGER boom BEFORE INSERT ON events WHEN NEW.kind='reconcile' \
             BEGIN SELECT RAISE(ABORT, 'boom'); END;",
        )
        .unwrap();
    h.clock.advance(1.0);
    assert!(e.tick().await.is_err());
    assert_eq!(e.pending_reconciles(), 2, "两笔都放回去了");
    e.ledger()
        .conn()
        .execute_batch("DROP TRIGGER boom;")
        .unwrap();
    h.clock.advance(1.0);
    let rep = e.tick().await.unwrap();
    assert_eq!(rep.reconciled, 2);
    assert_eq!(e.pending_reconciles(), 0);
}

#[tokio::test]
async fn n4_bad_fee_is_local_failure() {
    let h = H::new(1000.0, "n4b").await;
    let mut e = h.ready().await;
    let mut oids = Vec::new();
    for i in ["b1", "b2"] {
        match e
            .submit(req(i, MK, Side::Up, Action::Buy, PyNum::Int(2), 0.5))
            .await
            .unwrap()
        {
            SubmitOutcome::Acked { order_id, .. } => oids.push(order_id.unwrap()),
            o => panic!("{o:?}"),
        }
    }
    let body = json!({"order": {"status": "executed", "fill_count_fp": "2.00", "remaining_count_fp": "0.00",
                                 "taker_fill_cost_dollars": "1.000000", "taker_fees_dollars": true}});
    h.ex.with(|s| s.raw_order_get.insert(oids[0].clone(), body.to_string()));
    let fee_before = row(&e, "b1").fee;
    h.clock.advance(1.0);
    let rep = e.tick().await.unwrap();
    assert_eq!((rep.reconciled, rep.reconcile_failed), (1, 1));
    assert!(kinds(&e, "b1").contains(&"reconcile_failed".to_string()));
    assert_eq!(row(&e, "b1").fee, fee_before, "b1 的费没动");
    assert!(kinds(&e, "b2").contains(&"reconcile".to_string()));
}

// ------------------------------------------------------------------ N5

#[tokio::test]
async fn n5_operator_input_bounds() {
    let h = H::new(1000.0, "n5").await;
    let mut e = h.ready().await;
    h.ex.push_script(OrderScript::Timeout {
        executed: false,
        hold: Duration::from_secs(3),
    });
    e.submit(req("o1", MK, Side::Up, Action::Buy, PyNum::Int(4), 0.5))
        .await
        .unwrap();
    let ex = |m: f64, p: f64, f: f64, id: Option<&str>| ManualResolution::Executed {
        matched: m,
        avg_price: p,
        fee: f,
        order_id: id.map(str::to_string),
    };
    let bad = [
        ex(4.0, 0.5, 0.0175 * 4.0 + 0.02, None),
        ex(4.0, 0.5, -0.01, None),
        ex(5.0, 0.5, 0.05, None),
        ex(4.0, 0.005, 0.01, None),
        ex(4.0, 0.995, 0.01, None),
        ex(4.0, 0.12345, 0.01, None),
        ex(4.0, 0.5, 0.05, Some("a/b")),
        ex(4.0, 0.5, 0.05, Some("")),
    ];
    for b in bad {
        let r = e.operator_resolve("o1", b.clone(), "ops", "核过");
        assert!(matches!(r, Err(ExecError::Operator(_))), "{b:?} → {r:?}");
    }
    assert_eq!(row(&e, "o1").status, "UNKNOWN");
    assert!(events_of(&e, "operator_resolve").is_empty());
    let st = e
        .operator_resolve("o1", ex(4.0, 0.4321, 0.08, Some("ord-9")), "ops", "核过")
        .unwrap();
    assert_eq!(st, OrderStatus::Filled);
    let r = row(&e, "o1");
    assert_eq!(
        (
            r.matched.as_deref(),
            r.avg_price.as_deref(),
            r.order_id.as_deref()
        ),
        (Some("4.0"), Some("0.4321"), Some("ord-9"))
    );
}

// ------------------------------------------------------------------ N6

#[tokio::test]
async fn n6_resolved_elsewhere_stops_tracking() {
    let h = H::new(1000.0, "n6").await;
    let mut e = h.ready().await;
    h.ex.with(|s| s.read_delay = 10_000);
    timeout_filled(&h);
    e.submit(req("u1", MK, Side::Up, Action::Buy, PyNum::Int(3), 0.5))
        .await
        .unwrap();
    assert_eq!(e.unresolved_unknown(), 1);
    {
        let desk = OperatorDesk::new(h.ledger());
        let rows = desk.unknown_rows().unwrap();
        assert_eq!(rows.len(), 1);
        desk.resolve(
            "u1",
            ManualResolution::Executed {
                matched: 3.0,
                avg_price: 0.5,
                fee: 0.06,
                order_id: None,
            },
            "ops",
            "网页上核过全成",
        )
        .unwrap();
    }
    h.clock.advance(1.0);
    let rep = e.tick().await.unwrap();
    assert_eq!(rep.dropped, 1);
    assert_eq!(e.unresolved_unknown(), 0);
    assert!(kinds(&e, "u1").contains(&"tracking_dropped".to_string()));
    assert!(!ticks2(&h, &mut e, 40).await, "不再因它停机");
    assert_eq!(e.ledger().halt().unwrap(), None);
    assert_eq!(row(&e, "u1").status, "FILLED");
}

#[tokio::test]
async fn fill_below_ledger_keeps_fee() {
    let h = H::new(1000.0, "below").await;
    let mut e = h.ready().await;
    let oid = match e
        .submit(req("d1", MK, Side::Up, Action::Buy, PyNum::Int(4), 0.5))
        .await
        .unwrap()
    {
        SubmitOutcome::Acked { order_id, .. } => order_id.unwrap(),
        o => panic!("{o:?}"),
    };
    let fee0 = row(&e, "d1").fee;
    let body = json!({"order": {"status": "canceled", "fill_count_fp": "1.00", "remaining_count_fp": "0.00",
                                 "taker_fill_cost_dollars": "0.500000", "taker_fees_dollars": "0.020000"}});
    h.ex.with(|s| s.raw_order_get.insert(oid, body.to_string()));
    h.clock.advance(1.0);
    assert_eq!(e.tick().await.unwrap().reconciled, 1);
    assert_eq!(e.counters().reconcile_mismatch, 1);
    let r = row(&e, "d1");
    assert_eq!((r.fee, r.matched.as_deref()), (fee0, Some("4.0")));
}

#[tokio::test]
async fn open_unresolved_has_own_halt_reason() {
    let h = H::new(1000.0, "open-halt").await;
    let mut e = h.ready().await;
    h.ex.push_script(OrderScript::Resting);
    h.ex.with(|s| s.delete_5xx = 1000);
    e.submit(req("w1", MK, Side::Up, Action::Buy, PyNum::Int(2), 0.5))
        .await
        .unwrap();
    assert_eq!((e.unresolved_unknown(), e.unresolved_open()), (0, 1));
    let mut open_halt = false;
    for _ in 0..40 {
        h.clock.advance(2.0);
        let r = e.tick().await.unwrap();
        assert!(!r.unknown_halt);
        open_halt |= r.open_halt;
    }
    assert!(open_halt);
    assert_eq!(
        e.ledger().halt().unwrap().as_deref(),
        Some("open_order_unresolved")
    );
}

#[tokio::test]
async fn post_resolve_reconcile_scheduled() {
    let h = H::new(1000.0, "post-rec").await;
    let mut e = h.ready().await;
    timeout_filled(&h);
    e.submit(req("v1", MK, Side::Up, Action::Buy, PyNum::Int(3), 0.5))
        .await
        .unwrap();
    h.clock.advance(1.0);
    e.tick().await.unwrap();
    assert_eq!(row(&e, "v1").status, "FILLED");
    let n = |e: &kalshi_exec::Executor| {
        kinds(e, "v1")
            .iter()
            .filter(|k| k.as_str() == "reconcile")
            .count()
    };
    assert_eq!(n(&e), 1);
    assert_eq!(e.pending_reconciles(), 1);
    ticks(&mut e, &h, 6).await;
    assert_eq!(n(&e), 2);
    assert_eq!(e.pending_reconciles(), 0);
    let ev = events_of(&e, "reconcile");
    let d = py_json_loads(&ev.last().unwrap().data).unwrap();
    assert_eq!(d["fill"], "3.00");
}

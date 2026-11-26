mod common;

use common::*;
use kalshi_collector::fake::{FakeOrder, OrderScript};
use kalshi_exec::{
    client_order_id, Action, ExecConfig, ExecError, ManualResolution, Side, SubmitOutcome,
};
use kalshi_journal::{py_json_loads, OrderSet, OrderStatus, PyNum};
use serde_json::json;
use std::time::Duration;

const MK: &str = "KXBTC15M-26NOV240145-45";

fn data(e: &kalshi_exec::Executor, intent: &str, kind: &str) -> serde_json::Value {
    let ev = e
        .ledger()
        .events()
        .unwrap()
        .into_iter()
        .rev()
        .find(|x| x.intent.as_deref() == Some(intent) && x.kind == kind)
        .unwrap_or_else(|| panic!("没有 {kind} 事件"));
    py_json_loads(&ev.data).unwrap()
}

fn err_body(code: &str) -> String {
    json!({"code": code, "message": "x", "details": ""}).to_string()
}

async fn tick_until_halt(h: &H, e: &mut kalshi_exec::Executor, max_s: f64) -> bool {
    let m0 = h.mono();
    while h.mono() - m0 < max_s {
        h.clock.advance(2.0);
        if e.tick().await.unwrap().unknown_halt {
            return true;
        }
    }
    false
}

#[tokio::test]
async fn b1_server_error_or_408_on_create_is_tracked() {
    let h = H::new(1000.0, "b1").await;
    let mut e = h.ready().await;
    for (i, code) in [500u16, 502, 503, 504, 408].into_iter().enumerate() {
        h.ex.push_script(OrderScript::FillThen {
            code,
            body: err_body("internal_server_error"),
        });
        let intent = format!("b1-{code}");
        let o = e
            .submit(req(&intent, MK, Side::Up, Action::Buy, PyNum::Int(4), 0.43))
            .await
            .unwrap();
        assert_eq!(o, SubmitOutcome::Unknown, "{code}");
        assert_eq!(row(&e, &intent).status, "UNKNOWN");
        let u = data(&e, &intent, "unknown");
        assert!(
            u["error"]
                .as_str()
                .unwrap()
                .starts_with(&format!("HTTP {code}: ")),
            "{u}"
        );
        h.clock.advance(2.0);
        e.tick().await.unwrap();
        let r = row(&e, &intent);
        assert_eq!(
            (
                r.status.as_str(),
                r.matched.as_deref(),
                r.avg_price.as_deref()
            ),
            ("FILLED", Some("4.0"), Some("0.43")),
            "{code}"
        );
        assert!(r.order_id.is_some());
        assert!(events_of(&e, "rejected").is_empty());
        assert_eq!(h.ex.creates(), i as u64 + 1);
    }
}

#[tokio::test]
async fn b2_empty_or_incomplete_2xx_ack_is_tracked() {
    let h = H::new(1000.0, "b2").await;
    let mut e = h.ready().await;
    let bodies = [
        String::new(),
        "{}".to_string(),
        r#"{"client_order_id": "x", "order_id": "zz-1", "remaining_count": "0.00", "ts_ms": 1}"#
            .to_string(),
        r#"{"client_order_id": "x", "fill_count": "4.00", "remaining_count": "0.00", "ts_ms": 1}"#
            .to_string(),
    ];
    for (i, body) in bodies.into_iter().enumerate() {
        h.ex.push_script(OrderScript::FillThen { code: 201, body });
        let intent = format!("b2-{i}");
        let o = e
            .submit(req(
                &intent,
                MK,
                Side::Down,
                Action::Buy,
                PyNum::Int(4),
                0.6,
            ))
            .await
            .unwrap();
        assert_eq!(o, SubmitOutcome::Unknown, "第 {i} 种");
        h.clock.advance(2.0);
        e.tick().await.unwrap();
        let r = row(&e, &intent);
        assert_eq!(
            (
                r.status.as_str(),
                r.matched.as_deref(),
                r.avg_price.as_deref()
            ),
            ("FILLED", Some("4.0"), Some("0.6")),
            "第 {i} 种"
        );
    }
}

#[tokio::test]
async fn b3_bad_list_bodies_never_mark_absent() {
    for (i, body) in ["{}", "", r#"{"orders": null}"#, r#"{"error": "x"}"#, "[]"]
        .into_iter()
        .enumerate()
    {
        let h = H::new(1000.0, &format!("b3a-{i}")).await;
        let mut e = h.ready().await;
        h.ex.push_script(OrderScript::Timeout {
            executed: true,
            hold: Duration::from_secs(3),
        });
        h.ex.with(|s| s.raw_list_orders.insert(MK.into(), body.into()));
        e.submit(req("q1", MK, Side::Up, Action::Buy, PyNum::Int(3), 0.5))
            .await
            .unwrap();
        assert!(tick_until_halt(&h, &mut e, 90.0).await, "第 {i} 种没停机");
        assert_eq!(row(&e, "q1").status, "UNKNOWN", "第 {i} 种");
        assert_eq!(e.ledger().halt().unwrap().as_deref(), Some("unknown_order"));
        assert!(!events_of(&e, "unknown_lookup_failed").is_empty());
        assert!(events_of(&e, "unknown_not_found").is_empty());
        let x = e
            .submit(req("q2", MK, Side::Up, Action::Buy, PyNum::Int(3), 0.5))
            .await;
        assert!(matches!(x, Err(ExecError::Halted(_))), "{x:?}");
        assert_eq!(h.ex.creates(), 1);
    }
}

#[tokio::test]
async fn b3_unfinished_pagination_is_error() {
    let h = H::new(1000.0, "b3b").await;
    let mut e = h.ready().await;
    h.ex.push_script(OrderScript::Timeout {
        executed: true,
        hold: Duration::from_secs(3),
    });
    h.ex.with(|s| {
        s.raw_list_orders
            .insert(MK.into(), r#"{"orders": [], "cursor": "more"}"#.into())
    });
    e.submit(req("q1", MK, Side::Up, Action::Buy, PyNum::Int(3), 0.5))
        .await
        .unwrap();
    assert!(tick_until_halt(&h, &mut e, 90.0).await);
    assert_eq!(row(&e, "q1").status, "UNKNOWN");
    let d = data(&e, "q1", "unknown_lookup_failed");
    assert!(d["error"].as_str().unwrap().contains("页"), "{d}");
    let lists =
        h.ex.state()
            .requests
            .iter()
            .filter(|(m, p)| m == "GET" && p == "/portfolio/orders")
            .count();
    assert!(lists >= 5, "{lists}");
}

#[tokio::test]
async fn b3_read_delay_forever_halts_unknown() {
    let h = H::new(1000.0, "b3c").await;
    let mut e = h.ready().await;
    h.ex.with(|s| s.read_delay = 10_000);
    h.ex.push_script(OrderScript::Timeout {
        executed: true,
        hold: Duration::from_secs(3),
    });
    e.submit(req("q1", MK, Side::Up, Action::Buy, PyNum::Int(3), 0.5))
        .await
        .unwrap();
    assert!(tick_until_halt(&h, &mut e, 90.0).await);
    let r = row(&e, "q1");
    assert_eq!(
        (r.status.as_str(), r.matched.as_deref()),
        ("UNKNOWN", Some("0.0"))
    );
    assert!(events_of(&e, "unknown_not_found").is_empty());
    let x = e
        .submit(req("q2", MK, Side::Down, Action::Buy, PyNum::Int(1), 0.5))
        .await;
    assert!(matches!(x, Err(ExecError::Halted(_))));
}

#[tokio::test]
async fn b3_auto_absent_requires_fills_cross_check() {
    let auto = || ExecConfig {
        unknown_auto_absent: true,
        ..cfg()
    };
    let h = H::new(1000.0, "b3-auto-1").await;
    let mut e = h.ready_with(auto()).await;
    h.ex.push_script(OrderScript::Timeout {
        executed: false,
        hold: Duration::from_secs(3),
    });
    h.ex.with(|s| {
        s.extra_fills.push(
            json!({"fill_id": "f9", "order_id": "someone-else", "ticker": MK,
                                  "count_fp": "3.00", "yes_price_dollars": "0.5000"}),
        )
    });
    e.submit(req("a1", MK, Side::Up, Action::Buy, PyNum::Int(3), 0.5))
        .await
        .unwrap();
    assert!(tick_until_halt(&h, &mut e, 90.0).await);
    assert_eq!(row(&e, "a1").status, "UNKNOWN");
    assert_eq!(
        data(&e, "a1", "unknown_absent_unconfirmed")["foreign_fill_order_id"],
        "someone-else"
    );
    let h = H::new(1000.0, "b3-auto-2").await;
    let mut e = h.ready_with(auto()).await;
    h.ex.push_script(OrderScript::Timeout {
        executed: false,
        hold: Duration::from_secs(3),
    });
    e.submit(req("a2", MK, Side::Up, Action::Buy, PyNum::Int(3), 0.5))
        .await
        .unwrap();
    for _ in 0..16 {
        h.clock.advance(2.0);
        e.tick().await.unwrap();
    }
    assert_eq!(row(&e, "a2").status, "CANCELLED");
    assert_eq!(data(&e, "a2", "unknown_not_found")["fills_checked"], true);
    assert!(h
        .ex
        .state()
        .requests
        .iter()
        .any(|(m, p)| m == "GET" && p == "/portfolio/fills"));
    assert!(e.ledger().halt().unwrap().is_none());
}

#[tokio::test]
async fn b3_operator_resolve_entry() {
    let h = H::new(1000.0, "b3d").await;
    let mut e = h.ready().await;
    h.ex.with(|s| s.read_delay = 10_000);
    for _ in 0..2 {
        h.ex.push_script(OrderScript::Timeout {
            executed: true,
            hold: Duration::from_secs(3),
        });
    }
    e.submit(req("k1", MK, Side::Down, Action::Buy, PyNum::Int(3), 0.6))
        .await
        .unwrap();
    e.submit(req("k2", MK, Side::Up, Action::Buy, PyNum::Int(3), 0.6))
        .await
        .unwrap();
    assert!(tick_until_halt(&h, &mut e, 90.0).await);
    let ok = ManualResolution::Executed {
        matched: 3.0,
        avg_price: 0.6,
        fee: 0.0504,
        order_id: Some("op-1".into()),
    };
    for (intent, res, op, note) in [
        ("k1", ok.clone(), "ops", ""),
        ("k1", ok.clone(), "", "x"),
        ("nope", ok.clone(), "ops", "x"),
        (
            "k2",
            ManualResolution::Executed {
                matched: 4.0,
                avg_price: 0.6,
                fee: 0.0,
                order_id: None,
            },
            "ops",
            "x",
        ),
        (
            "k2",
            ManualResolution::Executed {
                matched: 3.0,
                avg_price: 1.2,
                fee: 0.0,
                order_id: None,
            },
            "ops",
            "x",
        ),
        (
            "k2",
            ManualResolution::Executed {
                matched: 3.0,
                avg_price: 0.6,
                fee: f64::NAN,
                order_id: None,
            },
            "ops",
            "x",
        ),
    ] {
        assert!(
            matches!(
                e.operator_resolve(intent, res, op, note),
                Err(ExecError::Operator(_))
            ),
            "{intent} {op} {note}"
        );
    }
    let st = e
        .operator_resolve("k1", ok, "ops", "交易所页面核过:3 张 @0.60")
        .unwrap();
    assert_eq!(st, OrderStatus::Filled);
    let r = row(&e, "k1");
    assert_eq!(
        (
            r.status.as_str(),
            r.matched.as_deref(),
            r.avg_price.as_deref(),
            r.order_id.as_deref()
        ),
        ("FILLED", Some("3.0"), Some("0.6"), Some("op-1"))
    );
    let d = data(&e, "k1", "operator_resolve");
    assert_eq!(d["note"], "交易所页面核过:3 张 @0.60");
    assert_eq!(d["client_id"], client_order_id("k1"));
    assert_eq!(d["resolution"]["matched"], 3.0);
    assert!(matches!(
        e.operator_resolve("k1", ManualResolution::NotPlaced, "ops", "x"),
        Err(ExecError::Operator(_))
    ));
    assert_eq!(e.ledger().halt().unwrap().as_deref(), Some("unknown_order"));
    assert_eq!(e.unresolved_unknown(), 1, "k2 还在追");
}

fn seed_open_gone(h: &H, intent: &str, oid: &str) {
    let led = h.ledger();
    led.insert_order(
        &req(intent, MK, Side::Up, Action::Buy, PyNum::Int(5), 0.43).intent_json(),
        "live",
    )
    .unwrap();
    led.update_order(
        intent,
        OrderStatus::Open,
        &[
            OrderSet::OrderId(Some(oid.into())),
            OrderSet::Matched(PyNum::Float(2.0)),
            OrderSet::AvgPrice(Some(PyNum::Float(0.43))),
            OrderSet::Fee(Some(PyNum::Float(0.0172))),
            OrderSet::Charge(PyNum::Float(0.8772)),
        ],
    )
    .unwrap();
    led.close().unwrap();
}

#[tokio::test]
async fn s1_recover_open_not_found_keeps_partial_fill() {
    let h = H::new(1000.0, "s1").await;
    seed_open_gone(&h, "o1", "gone-1");
    let mut e = h.exec();
    assert_eq!(e.recover().await.unwrap().open, 1);
    assert!(kinds(&e, "o1").contains(&"cancel_on_recover_failed".to_string()));
    assert!(tick_until_halt(&h, &mut e, 90.0).await);
    let r = row(&e, "o1");
    assert_eq!(
        (
            r.status.as_str(),
            r.matched.as_deref(),
            r.avg_price.as_deref(),
            r.fee.as_deref(),
            r.order_id.as_deref()
        ),
        (
            "UNKNOWN",
            Some("2.0"),
            Some("0.43"),
            Some("0.0172"),
            Some("gone-1")
        )
    );
    assert!(events_of(&e, "unknown_not_found").is_empty());
    assert_eq!(e.ledger().halt().unwrap().as_deref(), Some("unknown_order"));
    assert!(matches!(
        e.operator_resolve("o1", ManualResolution::NotPlaced, "ops", "x"),
        Err(ExecError::Operator(_))
    ));
    assert!(matches!(
        e.operator_resolve(
            "o1",
            ManualResolution::Executed {
                matched: 1.0,
                avg_price: 0.43,
                fee: 0.0,
                order_id: None
            },
            "ops",
            "x"
        ),
        Err(ExecError::Operator(_))
    ));
}

#[tokio::test]
async fn s2_journal_error_after_send_tracks_and_halts() {
    let h = H::new(1000.0, "s2").await;
    let mut e = h.ready().await;
    let ack = r#"{"average_fee_paid": "0.0175", "average_fill_price": "0.5000", "client_order_id": "x", "fill_count": "1.00", "order_id": "same-1", "remaining_count": "0.00", "ts_ms": 1}"#;
    for _ in 0..2 {
        h.ex.push_script(OrderScript::Raw {
            code: 201,
            body: ack.into(),
        });
    }
    e.submit(req("j1", MK, Side::Up, Action::Buy, PyNum::Int(1), 0.5))
        .await
        .unwrap();
    let r = e
        .submit(req("j2", MK, Side::Up, Action::Buy, PyNum::Int(1), 0.5))
        .await;
    assert!(matches!(r, Err(ExecError::Journal(_))), "{r:?}");
    assert_eq!(e.ledger().halt().unwrap().as_deref(), Some("journal_error"));
    assert_eq!(row(&e, "j2").status, "UNKNOWN");
    assert_eq!(e.unresolved_unknown(), 1);
    assert_eq!(
        data(&e, "j2", "journal_error_after_send")["client_id"],
        client_order_id("j2")
    );
    let x = e
        .submit(req("j3", MK, Side::Up, Action::Buy, PyNum::Int(1), 0.5))
        .await;
    assert!(matches!(x, Err(ExecError::Halted(_))));
    assert_eq!(h.ex.creates(), 2);
}

#[tokio::test]
async fn s3_stale_requests_refused() {
    let h = H::new(1000.0, "s3b").await;
    let mut e = h
        .ready_with(ExecConfig {
            decision_max_age_s: 5.0,
            ..cfg()
        })
        .await;
    h.clock.advance(5.5);
    let r = e
        .submit(req("st1", MK, Side::Up, Action::Buy, PyNum::Int(1), 0.5))
        .await;
    assert!(matches!(r, Err(ExecError::Stale(_))), "{r:?}");
    assert_eq!(
        data(&e, "st1", "submit_refused")["reason"],
        "decision_stale"
    );
    let mut q = req("st2", MK, Side::Up, Action::Buy, PyNum::Int(1), 0.5);
    q.ts = T0 + 5.5;
    q.close_ts = T0 + 5.0;
    let r = e.submit(q).await;
    assert!(matches!(r, Err(ExecError::Stale(_))), "{r:?}");
    assert_eq!(data(&e, "st2", "submit_refused")["reason"], "market_closed");
    assert!(e.ledger().rows().unwrap().is_empty());
    assert_eq!(h.ex.creates(), 0);
    let mut q = req("st3", MK, Side::Up, Action::Buy, PyNum::Int(1), 0.5);
    q.ts = T0 + 5.0;
    assert!(e.submit(q).await.is_ok());
    assert_eq!(h.ex.creates(), 1);
}

#[tokio::test]
async fn s4_reconcile_retries() {
    let h = H::new(1000.0, "s4").await;
    let mut e = h.ready().await;
    h.ex.with(|s| s.read_delay = 2);
    e.submit(req("r1", MK, Side::Down, Action::Buy, PyNum::Int(50), 0.76))
        .await
        .unwrap();
    h.ex.with(|s| s.read_delay = 0);
    h.ex.push_script(OrderScript::Raw {
        code: 201,
        body: r#"{"client_order_id": "x", "fill_count": "0.00", "order_id": "ghost-1", "remaining_count": "0.00", "ts_ms": 1}"#.into(),
    });
    e.submit(req("r2", MK, Side::Up, Action::Buy, PyNum::Int(1), 0.5))
        .await
        .unwrap();
    for _ in 0..30 {
        h.clock.advance(1.0);
        e.tick().await.unwrap();
    }
    let k = kinds(&e, "r1");
    assert_eq!(
        k.iter().filter(|x| *x == "reconcile_failed").count(),
        2,
        "{k:?}"
    );
    assert!(k.ends_with(&["reconcile".to_string()]), "{k:?}");
    assert_eq!(row(&e, "r1").fee.as_deref(), Some("0.638400"));
    let k = kinds(&e, "r2");
    assert_eq!(
        k.iter().filter(|x| *x == "reconcile_failed").count(),
        4,
        "{k:?}"
    );
    assert_eq!(k.last().map(String::as_str), Some("reconcile_gave_up"));
    assert_eq!(data(&e, "r2", "reconcile_gave_up")["attempts"], 4);
    assert_eq!(e.pending_reconciles(), 0);
}

#[tokio::test]
async fn submit_requires_recover() {
    let h = H::new(1000.0, "norecover").await;
    let mut e = h.exec();
    let r = e
        .submit(req("n1", MK, Side::Up, Action::Buy, PyNum::Int(1), 0.5))
        .await;
    assert!(matches!(r, Err(ExecError::NotRecovered)), "{r:?}");
    assert_eq!(h.ex.creates(), 0);
    assert!(e.ledger().rows().unwrap().is_empty());
}

#[tokio::test]
async fn ack_with_remaining_is_cancelled_and_followed() {
    let h = H::new(1000.0, "rest-ack").await;
    let mut e = h.ready().await;
    h.ex.push_script(OrderScript::Resting);
    let o = e
        .submit(req("w1", MK, Side::Up, Action::Buy, PyNum::Int(2), 0.5))
        .await
        .unwrap();
    assert!(matches!(
        o,
        SubmitOutcome::Acked {
            status: OrderStatus::Open,
            ..
        }
    ));
    assert_eq!(h.ex.state().orders[0].status, "canceled", "立即撤了");
    assert_eq!((e.unresolved_unknown(), e.unresolved_open()), (0, 1));
    assert_eq!(e.unknown_streak(), 0, "挂单不算状态不明");
    e.tick().await.unwrap();
    assert_eq!(row(&e, "w1").status, "CANCELLED");
    let k = kinds(&e, "w1");
    assert_eq!(
        k,
        [
            "SUBMITTING",
            "ack",
            "OPEN",
            "cancel_open",
            "open_resolved",
            "CANCELLED",
            "reconcile"
        ]
    );
    assert_eq!((e.unresolved_unknown(), e.unresolved_open()), (0, 0));
}

#[tokio::test]
async fn resting_found_on_resolve_is_followed_to_terminal() {
    let h = H::new(1000.0, "rest-follow").await;
    let cid = client_order_id("f1");
    {
        let led = h.ledger();
        led.insert_order(
            &req("f1", MK, Side::Up, Action::Buy, PyNum::Int(3), 0.5).intent_json(),
            "live",
        )
        .unwrap();
        led.update_order("f1", OrderStatus::Unknown, &[]).unwrap();
        led.close().unwrap();
    }
    h.ex.with(|s| {
        s.orders.push(FakeOrder {
            order_id: "rest-1".into(),
            client_order_id: cid.clone(),
            ticker: MK.into(),
            book_side: "bid".into(),
            reduce_only: false,
            yes_bp: 5000,
            initial_c: 300,
            fill_c: 100,
            remaining_c: 200,
            status: "resting".into(),
            fee_u: 17_500,
            cost_u: 50_0000,
            hidden_reads: 0,
        });
        s.delete_5xx = 1;
    });
    let mut e = h.exec();
    e.recover().await.unwrap();
    e.tick().await.unwrap();
    let r = row(&e, "f1");
    assert_eq!(
        (r.status.as_str(), r.matched.as_deref()),
        ("OPEN", Some("1.0"))
    );
    assert_eq!(e.unresolved_open(), 1, "落 OPEN 后仍在跟踪");
    assert_eq!(h.ex.state().orders[0].status, "resting", "第一次撤单失败");
    h.clock.advance(2.0);
    e.tick().await.unwrap();
    assert_eq!(h.ex.state().orders[0].status, "canceled");
    h.clock.advance(2.0);
    e.tick().await.unwrap();
    let r = row(&e, "f1");
    assert_eq!(
        (
            r.status.as_str(),
            r.matched.as_deref(),
            r.avg_price.as_deref()
        ),
        ("CANCELLED", Some("1.0"), Some("0.5"))
    );
    assert_eq!((e.unresolved_unknown(), e.unresolved_open()), (0, 0));
}

#[tokio::test]
async fn duplicate_protection_relies_on_ledger_when_exchange_accepts() {
    let h = H::new(1000.0, "dup-open").await;
    h.ex.with(|s| s.dup_reject_only_open = true);
    {
        let mut e = h.ready().await;
        e.submit(req("d1", MK, Side::Up, Action::Buy, PyNum::Int(1), 0.5))
            .await
            .unwrap();
        let again = e
            .submit(req("d1", MK, Side::Up, Action::Buy, PyNum::Int(1), 0.5))
            .await;
        assert!(matches!(again, Err(ExecError::AlreadySent(_))));
    }
    let mut e = h.ready().await;
    let again = e
        .submit(req("d1", MK, Side::Up, Action::Buy, PyNum::Int(1), 0.5))
        .await;
    assert!(matches!(again, Err(ExecError::AlreadySent(_))));
    assert_eq!(h.ex.creates(), 1);
    assert!(e
        .ledger()
        .insert_order(
            &req("d1", MK, Side::Up, Action::Buy, PyNum::Int(1), 0.5).intent_json(),
            "live"
        )
        .is_err());
    let led2 = kalshi_journal::Ledger::open(tmp_ledger("dup-open-2"), "fp-test", "live").unwrap();
    let mut e2 = kalshi_exec::Executor::new(led2, h.rest(), h.clock.clone(), cfg()).unwrap();
    e2.recover().await.unwrap();
    let o = e2
        .submit(req("d1", MK, Side::Up, Action::Buy, PyNum::Int(1), 0.5))
        .await
        .unwrap();
    assert!(matches!(o, SubmitOutcome::Acked { .. }), "{o:?}");
    assert_eq!(h.ex.state().orders.len(), 2, "交易所收了第二张");
}

#[tokio::test]
async fn fee_from_fills_when_reconcile_gives_up() {
    let h = H::new(1000.0, "feefills").await;
    let mut e = h.ready().await;
    h.ex.with(|s| s.read_delay = 100);
    e.submit(req("f1", MK, Side::Down, Action::Buy, PyNum::Int(50), 0.76))
        .await
        .unwrap();
    let ack_fee: f64 = row(&e, "f1").fee.as_deref().unwrap().parse().unwrap();
    assert!((ack_fee - 0.635).abs() < 1e-9, "回执平均费 × 张数 = {ack_fee}");
    for _ in 0..30 {
        h.clock.advance(1.0);
        e.tick().await.unwrap();
    }
    let k = kinds(&e, "f1");
    assert!(k.contains(&"reconcile_gave_up".to_string()), "{k:?}");
    assert!(k.contains(&"fee_from_fills".to_string()), "{k:?}");
    assert_eq!(row(&e, "f1").fee.as_deref(), Some("0.638400"), "逐笔实收,不是平均费");
    assert_eq!(data(&e, "f1", "fee_from_fills")["fills"], 1);
}

mod common;

use common::*;
use kalshi_collector::fake::OrderScript;
use kalshi_exec::{
    exchange_cash_flow, fill_mismatches, Action, Clock, ManualResolution, OperatorDesk, Side,
    SubmitOutcome, FILL_PENDING_HALT,
};
use kalshi_journal::{OrderStatus, PyNum};

const MK: &str = "KXBTC15M-26NOV250100-00";

fn desk(h: &H) -> OperatorDesk {
    let mut l = h.ledger();
    let c = h.clock.clone();
    l.set_clock(move || c.wall());
    OperatorDesk::new(l)
}

fn pending(e: &kalshi_exec::Executor) -> Vec<String> {
    fill_mismatches(e.ledger()).unwrap().into_keys().collect()
}

#[tokio::test]
async fn two_mismatches_same_batch_both_pending_until_each_resolved() {
    let h = H::new(1000.0, "ov2-two").await;
    h.ex.push_script(OrderScript::AckMismatch { ack_fill: 3.0 });
    h.ex.push_script(OrderScript::AckMismatch { ack_fill: 2.0 });
    {
        let mut e = h.ready().await;
        let outs = e
            .submit_many(vec![
                req("a1", MK, Side::Up, Action::Buy, PyNum::Int(5), 0.5),
                req("a2", MK, Side::Down, Action::Buy, PyNum::Int(5), 0.5),
            ])
            .await;
        assert!(outs.iter().all(|o| o.is_ok()));
        h.clock.advance(1.0);
        e.tick().await.unwrap();
        h.clock.advance(1.0);
        e.tick().await.unwrap();
        assert_eq!(events_of(&e, "reconcile_mismatch").len(), 2);
        assert_eq!(events_of(&e, "halt").len(), 1, "闩锁只拉一次");
        assert_eq!(
            events_of(&e, "fill_mismatch_pending").len(),
            1,
            "第二张记了'已停机、另登记'"
        );
        assert_eq!(pending(&e), ["a1", "a2"]);
    }
    let l = h.ledger();
    l.clear_halt().unwrap();
    drop(l);
    let mut e = h.ready().await;
    assert_eq!(pending(&e), ["a1", "a2"]);
    e.tick().await.unwrap();
    assert_eq!(
        e.ledger().halt().unwrap().as_deref(),
        Some(FILL_PENDING_HALT)
    );
    let refused = e
        .submit(req("a3", MK, Side::Up, Action::Buy, PyNum::Int(1), 0.5))
        .await;
    assert!(refused.is_err(), "待了结时不下新单");
    let d = desk(&h);
    d.correct_fill("a1", 5.0, Some(0.5), 0.0875, "ops", "交易所核到 5 张")
        .unwrap();
    assert_eq!(pending(&e), ["a2"]);
    assert!(d.confirm_fill("a1", "ops", "再确认").is_err(), "a1 已了结");
    assert!(d.confirm_fill("a2", "", "x").is_err(), "要操作者");
    let entry = d
        .confirm_fill("a2", "ops", "交易所那次读数是旧的,账本 2 张对")
        .unwrap();
    assert_eq!(entry["ledger_fill"], 2.0);
    assert!(pending(&e).is_empty());
    let ev = events_of(&e, "operator_confirm_fill");
    assert_eq!(ev.len(), 1);
    let cf = exchange_cash_flow(e.ledger()).unwrap();
    assert!(cf.operator.contains(&"a2".to_string()), "{cf:?}");
    let r2 = row(&e, "a2");
    assert_eq!(r2.matched.as_deref(), Some("2.0"), "确认不改账本的数");
    let a2_cost = 2.0 * 0.5 + r2.fee.as_deref().unwrap().parse::<f64>().unwrap();
    let r1 = row(&e, "a1");
    let a1_cost = 5.0 * 0.5 + r1.fee.as_deref().unwrap().parse::<f64>().unwrap();
    assert!(
        (cf.trades + a1_cost + a2_cost).abs() < 1e-6,
        "{} vs {}",
        cf.trades,
        -(a1_cost + a2_cost)
    );
    assert!(e.ledger().is_halted().unwrap());
}

#[tokio::test]
async fn confirm_fill_guards() {
    let h = H::new(1000.0, "ov2-guard").await;
    let mut e = h.ready().await;
    e.submit(req("g1", MK, Side::Up, Action::Buy, PyNum::Int(2), 0.5))
        .await
        .unwrap();
    let d = desk(&h);
    assert!(d.confirm_fill("g1", "ops", "x").is_err(), "没停机");
    e.ledger().set_halt("other").unwrap();
    assert!(d.confirm_fill("g1", "ops", "x").is_err(), "没有登记");
    assert!(d.confirm_fill("nope", "ops", "x").is_err());
}

#[tokio::test]
async fn open_row_resolvable_under_any_halt() {
    let h = H::new(1000.0, "ov2-open").await;
    h.ex.push_script(OrderScript::Resting);
    let mut e = h.ready().await;
    e.submit(req("o1", MK, Side::Up, Action::Buy, PyNum::Int(2), 0.4))
        .await
        .unwrap();
    assert_eq!(row(&e, "o1").status, "OPEN");
    let d = desk(&h);
    assert!(
        d.resolve("o1", ManualResolution::NotPlaced, "ops", "x")
            .is_err(),
        "没停机不收 OPEN"
    );
    e.ledger().set_halt("kplive_balance_diff").unwrap();
    let st = d
        .resolve(
            "o1",
            ManualResolution::NotPlaced,
            "ops",
            "交易所那边已撤、无成交",
        )
        .unwrap();
    assert_eq!(st, OrderStatus::Cancelled);
}

#[tokio::test]
async fn corrected_zero_fill_leg_settles() {
    let h = H::new(1000.0, "ov2-s3").await;
    h.ex.add_market(MK, "yes", 0);
    h.ex.push_script(OrderScript::AckMismatch { ack_fill: 0.0 });
    let mut e = h.ready().await;
    e.submit(req("z1", MK, Side::Up, Action::Buy, PyNum::Int(5), 0.5))
        .await
        .unwrap();
    assert_eq!(row(&e, "z1").matched.as_deref(), Some("0.0"));
    h.clock.advance(1.0);
    e.tick().await.unwrap();
    assert_eq!(pending(&e), ["z1"]);
    h.clock.set_wall(T0 + 700.0);
    let s0 = e.poll_settlements().await.unwrap();
    assert_eq!((s0.len(), s0[0].pnl), (1, None));
    assert!(e.ledger().settlement(MK).unwrap().is_none());
    h.clock.advance(10.0);
    assert!(
        e.poll_settlements().await.unwrap().is_empty(),
        "没改数之前不再查"
    );
    desk(&h)
        .correct_fill("z1", 5.0, Some(0.5), 0.0875, "ops", "交易所核到 5 张")
        .unwrap();
    h.clock.advance(5.0);
    let mut s = e.poll_settlements().await.unwrap();
    if s.is_empty() {
        h.clock.advance(1.0);
        s = e.poll_settlements().await.unwrap();
    }
    assert_eq!(s.len(), 1, "改数后这一腿进结算");
    assert_eq!(events_of(&e, "settle_recheck").len(), 1);
    let st = e.ledger().settlement(MK).unwrap().unwrap();
    let pnl: f64 = st.pnl.as_deref().unwrap().parse().unwrap();
    assert!((pnl - (5.0 - 2.5 - 0.0875)).abs() < 1e-6, "{pnl}");
}

#[tokio::test]
async fn crash_before_reconcile_is_reconciled_on_restart() {
    let h = H::new(1000.0, "ov2-s4").await;
    h.ex.push_script(OrderScript::AckMismatch { ack_fill: 3.0 });
    {
        let mut a = h.ready().await;
        a.submit(req("c1", MK, Side::Up, Action::Buy, PyNum::Int(5), 0.5))
            .await
            .unwrap();
    }
    let mut b = h.ready().await;
    assert_eq!(events_of(&b, "recover_reconcile").len(), 1);
    for _ in 0..3 {
        h.clock.advance(1.0);
        b.tick().await.unwrap();
    }
    assert_eq!(events_of(&b, "reconcile_mismatch").len(), 1);
    assert_eq!(pending(&b), ["c1"]);
    assert!(b.ledger().is_halted().unwrap());
    drop(b);
    let c = h.ready().await;
    assert_eq!(events_of(&c, "recover_reconcile").len(), 1);
}

#[tokio::test]
async fn uncertain_rejects_go_unknown() {
    let h = H::new(1000.0, "ov2-s5").await;
    let mut e = h.ready().await;
    let cases = [
        (
            409u16,
            r#"{"code": "market_inactive", "message": "market is not active"}"#,
        ),
        (400, "<html>bad gateway</html>"),
        (409, ""),
    ];
    for (i, (code, body)) in cases.iter().enumerate() {
        h.ex.push_script(OrderScript::Raw {
            code: *code,
            body: body.to_string(),
        });
        let o = e
            .submit(req(
                &format!("u{i}"),
                MK,
                Side::Up,
                Action::Buy,
                PyNum::Int(1),
                0.5,
            ))
            .await
            .unwrap();
        assert_eq!(o, SubmitOutcome::Uncertain { code: *code }, "{body}");
        assert_eq!(row(&e, &format!("u{i}")).status, "UNKNOWN");
    }
    assert_eq!(events_of(&e, "reject_uncertain").len(), 3);
    h.ex.push_script(OrderScript::Raw {
        code: 400,
        body: r#"{"error": {"code": "invalid_order", "message": "x"}}"#.into(),
    });
    let o = e
        .submit(req("r1", MK, Side::Up, Action::Buy, PyNum::Int(1), 0.5))
        .await;
    assert!(
        matches!(o, Ok(SubmitOutcome::Rejected { code: 400, .. })),
        "{o:?}"
    );
    for _ in 0..70 {
        h.clock.advance(1.0);
        e.tick().await.unwrap();
    }
    assert_eq!(e.ledger().halt().unwrap().as_deref(), Some("unknown_order"));
}

#[tokio::test]
async fn err_streak_survives_restart() {
    let h = H::new(1000.0, "ov2-streak").await;
    for _ in 0..2 {
        h.ex.push_script(OrderScript::Raw {
            code: 400,
            body: r#"{"code": "invalid_order"}"#.into(),
        });
    }
    {
        let mut a = h.ready().await;
        for i in 0..2 {
            let _ = a
                .submit(req(
                    &format!("e{i}"),
                    MK,
                    Side::Up,
                    Action::Buy,
                    PyNum::Int(1),
                    0.5,
                ))
                .await;
        }
        assert_eq!(a.counters().err_streak, 2);
    }
    let b = h.ready().await;
    assert_eq!(b.counters().err_streak, 2, "重启接着数");
    assert_eq!(
        b.ledger()
            .meta(kalshi_exec::META_ERR_STREAK)
            .unwrap()
            .as_deref(),
        Some("2")
    );
}

#[tokio::test]
async fn fake_fills_by_direction_and_limit() {
    let h = H::new(1000.0, "ov2-book").await;
    h.ex.with(|s| {
        s.books.insert(MK.into(), (6000, 6200));
    });
    let mut e = h.ready().await;
    e.submit(req("d1", MK, Side::Up, Action::Buy, PyNum::Int(5), 0.67))
        .await
        .unwrap();
    let r = row(&e, "d1");
    assert_eq!(
        (
            r.status.as_str(),
            r.matched.as_deref(),
            r.avg_price.as_deref()
        ),
        ("FILLED", Some("5.0"), Some("0.62"))
    );
    e.submit(req("d2", MK, Side::Down, Action::Buy, PyNum::Int(5), 0.45))
        .await
        .unwrap();
    let r = row(&e, "d2");
    assert_eq!(
        (
            r.status.as_str(),
            r.matched.as_deref(),
            r.avg_price.as_deref()
        ),
        ("FILLED", Some("5.0"), Some("0.4"))
    );
    for (i, side, lim) in [("d3", Side::Up, 0.61), ("d4", Side::Down, 0.39)] {
        e.submit(req(i, MK, side, Action::Buy, PyNum::Int(5), lim))
            .await
            .unwrap();
        let r = row(&e, i);
        assert_eq!(
            (r.status.as_str(), r.matched.as_deref()),
            ("CANCELLED", Some("0.0")),
            "{i}"
        );
    }
}

#[tokio::test]
async fn fake_checks_balance_before_fill() {
    let h = H::new(2.0, "ov2-bal").await;
    let mut e = h.ready().await;
    let o = e
        .submit(req("b1", MK, Side::Up, Action::Buy, PyNum::Int(5), 0.5))
        .await
        .unwrap();
    assert!(
        matches!(o, SubmitOutcome::Rejected { code: 400, .. }),
        "{o:?}"
    );
    assert!(h.ex.state().orders.is_empty());
    assert!((h.ex.cash() - 2.0).abs() < 1e-9);
}

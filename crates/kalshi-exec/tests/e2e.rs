mod common;

use common::*;
use kalshi_collector::fake::OrderScript;
use kalshi_exec::{Action, Side, SubmitOutcome};
use kalshi_journal::{OrderStatus, PyNum};

#[tokio::test]
async fn ledger_cash_matches_exchange_balance_to_the_cent() {
    let h = H::new(1000.0, "e2e").await;
    let mut e = h.ready().await;
    let (m1, m2, m3, m4) = (
        "KXBTC15M-E2E-1",
        "KXETH15M-E2E-2",
        "KXSOL15M-E2E-3",
        "KXBTC15M-E2E-4",
    );
    h.ex.add_market(m1, "yes", 0);
    h.ex.add_market(m2, "no", 1);
    h.ex.add_market(m3, "yes", 2);
    h.ex.add_market(m4, "no", 0);
    let cash0 = e.balance().await.unwrap().cash;
    assert!((cash0 - 1000.0).abs() < 1e-9);
    let plan: Vec<(&str, &str, Side, Action, PyNum, f64, OrderScript)> = vec![
        (
            "e1",
            m1,
            Side::Up,
            Action::Buy,
            PyNum::Int(50),
            0.81,
            OrderScript::FillAt { yes_price: 0.8098 },
        ),
        (
            "e2",
            m1,
            Side::Down,
            Action::Buy,
            PyNum::Int(5),
            0.2,
            OrderScript::Fill,
        ),
        (
            "e3",
            m2,
            Side::Down,
            Action::Buy,
            PyNum::Float(2.37),
            0.29,
            OrderScript::Fill,
        ),
        (
            "e4",
            m2,
            Side::Up,
            Action::Buy,
            PyNum::Int(40),
            0.57,
            OrderScript::Partial { filled: 17.0 },
        ),
        (
            "e5",
            m3,
            Side::Up,
            Action::Buy,
            PyNum::Int(30),
            0.43,
            OrderScript::Fill,
        ),
        (
            "e6",
            m3,
            Side::Up,
            Action::Sell,
            PyNum::Int(12),
            0.61,
            OrderScript::Fill,
        ),
        (
            "e7",
            m3,
            Side::Down,
            Action::Buy,
            PyNum::Int(7),
            0.33,
            OrderScript::NoFill,
        ),
        (
            "e8",
            m4,
            Side::Down,
            Action::Buy,
            PyNum::Int(25),
            0.77,
            OrderScript::Fill,
        ),
        (
            "e9",
            m4,
            Side::Down,
            Action::Sell,
            PyNum::Int(10),
            0.71,
            OrderScript::Fill,
        ),
        (
            "e10",
            m4,
            Side::Up,
            Action::Buy,
            PyNum::Int(3),
            0.07,
            OrderScript::RejectFunds,
        ),
    ];
    let mut reqs = Vec::new();
    for (i, (intent, mk, side, action, n, lim, script)) in plan.into_iter().enumerate() {
        h.ex.push_script(script);
        let mut r = req(intent, mk, side, action, n, lim);
        r.close_ts = T0 + 600.0 + i as f64;
        reqs.push(r);
    }
    let rest: Vec<_> = reqs.split_off(2);
    for o in e.submit_many(reqs).await {
        assert!(matches!(o, Ok(SubmitOutcome::Acked { .. })));
    }
    for r in rest {
        e.submit(r).await.unwrap();
    }
    let ack_fees: Vec<Option<String>> = e
        .ledger()
        .rows()
        .unwrap()
        .into_iter()
        .map(|r| r.fee)
        .collect();
    ticks(&mut e, &h, 8).await;
    assert_eq!(e.pending_reconciles(), 0);
    let rows = e.ledger().rows().unwrap();
    let fees: Vec<Option<String>> = rows.iter().map(|r| r.fee.clone()).collect();
    assert_ne!(ack_fees, fees, "查单后以交易所的费为准改了账本");
    assert_eq!(
        rows.iter()
            .filter(|r| r.status == OrderStatus::Filled.as_str())
            .count(),
        7
    );
    h.clock.set_wall(T0 + 700.0);
    let mut settled = Vec::new();
    for _ in 0..12 {
        settled.extend(e.poll_settlements().await.unwrap());
        h.clock.advance(1.0);
    }
    assert_eq!(settled.len(), 4);
    let ledger_pnl: f64 = e
        .ledger()
        .settled()
        .unwrap()
        .iter()
        .map(|s| s.pnl.as_deref().unwrap().parse::<f64>().unwrap())
        .sum();
    let cash1 = balance_now(&mut e, &h).await.cash;
    let ex_delta = cash1 - cash0;
    assert_eq!(
        (ledger_pnl * 100.0).round() as i64,
        (ex_delta * 100.0).round() as i64,
        "账本 {ledger_pnl} / 交易所 {ex_delta}"
    );
    assert!(
        (ledger_pnl - ex_delta).abs() < 1e-6,
        "账本 {ledger_pnl} / 交易所 {ex_delta}"
    );
    let cf = kalshi_exec::exchange_cash_flow(e.ledger()).unwrap();
    assert!(cf.estimated.is_empty(), "{:?}", cf.estimated);
    assert!(
        (cf.total - ex_delta).abs() < 1e-6,
        "交易所口径 {} / 交易所 {ex_delta}",
        cf.total
    );
    assert!(h.ex.state().positions.values().all(|v| *v == 0));
    assert_eq!(h.ex.creates(), 10);
    assert_eq!((e.err_streak(), e.unknown_streak()), (0, 0));
    assert_no_secrets(&h.path, &h.ex);
}

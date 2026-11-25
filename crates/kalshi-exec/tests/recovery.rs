mod common;

use common::*;
use kalshi_collector::fake::{FakeOrder, OrderScript};
use kalshi_exec::{client_order_id, Action, ExecError, ManualResolution, RecoverReport, Side};
use kalshi_journal::{Ledger, OrderSet, OrderStatus, PyNum};
use std::time::Duration;

const MK: &str = "KXETH15M-26NOV240130-30";

fn assert_once(h: &H, intent: &str) {
    let st = h.ex.state();
    assert!(
        st.cid_arrivals
            .get(&client_order_id(intent))
            .copied()
            .unwrap_or(0)
            <= 1,
        "同一下单号到了交易所不止一次"
    );
    assert_eq!(st.duplicate_arrivals, 0);
}

async fn resubmit_refused(e: &mut kalshi_exec::Executor, h: &H, intent: &str) {
    let before = h.ex.creates();
    let r = e
        .submit(req(intent, MK, Side::Up, Action::Buy, PyNum::Int(3), 0.5))
        .await;
    assert!(
        matches!(
            r,
            Err(ExecError::AlreadySent(_)) | Err(ExecError::Halted(_))
        ),
        "{r:?}"
    );
    assert_eq!(h.ex.creates(), before);
}

async fn crash_at_preparing_in(only_open: bool) {
    let h = H::new(
        1000.0,
        &format!("{}{}", "rec-prep", if only_open { "-oo" } else { "" }),
    )
    .await;
    h.ex.with(|s| s.dup_reject_only_open = only_open);
    {
        let led = h.ledger();
        led.insert_order(
            &req("p1", MK, Side::Up, Action::Buy, PyNum::Int(3), 0.5).intent_json(),
            "live",
        )
        .unwrap();
        led.close().unwrap();
    }
    let mut e = h.exec();
    let rep = e.recover().await.unwrap();
    assert_eq!(
        rep,
        RecoverReport {
            unsent_cancelled: 1,
            unknown: 0,
            open: 0
        }
    );
    let r = row(&e, "p1");
    assert_eq!(
        (r.status.as_str(), r.matched.as_deref()),
        ("CANCELLED", Some("0.0"))
    );
    assert_eq!(kinds(&e, "p1"), ["recover_unsent", "CANCELLED"]);
    assert_eq!(h.ex.creates(), 0);
    resubmit_refused(&mut e, &h, "p1").await;
}

async fn crash_at_submitting_request_reached_exchange_in(only_open: bool) {
    let h = H::new(
        1000.0,
        &format!("{}{}", "rec-sub-yes", if only_open { "-oo" } else { "" }),
    )
    .await;
    h.ex.with(|s| s.dup_reject_only_open = only_open);
    h.ex.push_script(OrderScript::Timeout {
        executed: true,
        hold: Duration::from_secs(10),
    });
    {
        let mut a = h.exec_with(kalshi_exec::ExecConfig {
            post_timeout: Duration::from_secs(5),
            ..cfg()
        });
        a.recover().await.unwrap();
        let r = tokio::time::timeout(
            Duration::from_millis(400),
            a.submit(req("s1", MK, Side::Up, Action::Buy, PyNum::Int(3), 0.45)),
        )
        .await;
        assert!(r.is_err(), "下单在等网络时被打断(进程死掉)");
        assert_eq!(row(&a, "s1").status, "SUBMITTING");
    }
    assert_eq!(h.ex.creates(), 1, "请求已到交易所");
    let mut b = h.exec();
    let rep = b.recover().await.unwrap();
    assert_eq!(rep.unknown, 1);
    assert_eq!(row(&b, "s1").status, "UNKNOWN");
    b.tick().await.unwrap();
    let r = row(&b, "s1");
    assert_eq!(
        (
            r.status.as_str(),
            r.matched.as_deref(),
            r.avg_price.as_deref()
        ),
        ("FILLED", Some("3.0"), Some("0.45"))
    );
    assert_eq!(
        kinds(&b, "s1"),
        [
            "SUBMITTING",
            "recover_unknown",
            "UNKNOWN",
            "unknown_resolved",
            "FILLED",
            "reconcile"
        ]
    );
    assert_eq!(h.ex.creates(), 1);
    assert_once(&h, "s1");
    resubmit_refused(&mut b, &h, "s1").await;
}

async fn crash_at_submitting_request_never_sent_in(only_open: bool) {
    let h = H::new(
        1000.0,
        &format!("{}{}", "rec-sub-no", if only_open { "-oo" } else { "" }),
    )
    .await;
    h.ex.with(|s| s.dup_reject_only_open = only_open);
    {
        let led = h.ledger();
        led.insert_order(
            &req("s2", MK, Side::Up, Action::Buy, PyNum::Int(3), 0.5).intent_json(),
            "live",
        )
        .unwrap();
        led.update_order("s2", OrderStatus::Submitting, &[])
            .unwrap();
        led.close().unwrap();
    }
    let mut b = h.exec();
    assert_eq!(b.recover().await.unwrap().unknown, 1);
    for _ in 0..35 {
        b.tick().await.unwrap();
        h.clock.advance(2.0);
    }
    b.tick().await.unwrap();
    assert_eq!(row(&b, "s2").status, "UNKNOWN");
    assert_eq!(b.ledger().halt().unwrap().as_deref(), Some("unknown_order"));
    assert_eq!(h.ex.creates(), 0, "恢复从不重发");
    b.operator_resolve("s2", ManualResolution::NotPlaced, "ops", "核过没有")
        .unwrap();
    let r = row(&b, "s2");
    assert_eq!(
        (r.status.as_str(), r.matched.as_deref()),
        ("CANCELLED", Some("0.0"))
    );
    assert_eq!(
        kinds(&b, "s2"),
        [
            "SUBMITTING",
            "recover_unknown",
            "UNKNOWN",
            "operator_resolve",
            "CANCELLED"
        ]
    );
    resubmit_refused(&mut b, &h, "s2").await;
}

async fn crash_at_unknown_in(only_open: bool) {
    let h = H::new(
        1000.0,
        &format!("{}{}", "rec-unk", if only_open { "-oo" } else { "" }),
    )
    .await;
    h.ex.with(|s| s.dup_reject_only_open = only_open);
    h.ex.push_script(OrderScript::Timeout {
        executed: true,
        hold: Duration::from_secs(3),
    });
    {
        let mut a = h.ready().await;
        a.submit(req(
            "u1",
            MK,
            Side::Down,
            Action::Buy,
            PyNum::Float(2.5),
            0.3,
        ))
        .await
        .unwrap();
        assert_eq!(row(&a, "u1").status, "UNKNOWN");
    }
    let mut b = h.exec();
    assert_eq!(b.recover().await.unwrap().unknown, 1);
    b.tick().await.unwrap();
    let r = row(&b, "u1");
    assert_eq!(
        (
            r.status.as_str(),
            r.matched.as_deref(),
            r.avg_price.as_deref()
        ),
        ("FILLED", Some("2.5"), Some("0.3"))
    );
    assert_eq!(h.ex.creates(), 1);
    assert_once(&h, "u1");
    resubmit_refused(&mut b, &h, "u1").await;
}

pub fn seed_open(h: &H, intent: &str, oid: &str, matched_c: i64, on_exchange: bool) {
    let led = h.ledger();
    led.insert_order(
        &req(intent, MK, Side::Up, Action::Buy, PyNum::Int(3), 0.5).intent_json(),
        "live",
    )
    .unwrap();
    let m = matched_c as f64 / 100.0;
    led.update_order(
        intent,
        OrderStatus::Open,
        &[
            OrderSet::OrderId(Some(oid.into())),
            OrderSet::Matched(PyNum::Float(m)),
            OrderSet::AvgPrice(if m > 0.0 {
                Some(PyNum::Float(0.5))
            } else {
                None
            }),
            OrderSet::Fee(Some(PyNum::Float(0.0175))),
            OrderSet::Charge(PyNum::Float(m * 0.5 + 0.0175)),
        ],
    )
    .unwrap();
    led.close().unwrap();
    if on_exchange {
        h.ex.with(|s| {
            s.cid_arrivals.insert(client_order_id(intent), 1);
            s.orders.push(FakeOrder {
                order_id: oid.into(),
                client_order_id: client_order_id(intent),
                ticker: MK.into(),
                book_side: "bid".into(),
                reduce_only: false,
                yes_bp: 5000,
                initial_c: 300,
                fill_c: matched_c,
                remaining_c: 300 - matched_c,
                status: "resting".into(),
                fee_u: 17_500,
                cost_u: matched_c * 5000,
                hidden_reads: 0,
            })
        });
    }
}

async fn crash_with_open_order_in(only_open: bool) {
    let h = H::new(
        1000.0,
        &format!("{}{}", "rec-open", if only_open { "-oo" } else { "" }),
    )
    .await;
    h.ex.with(|s| s.dup_reject_only_open = only_open);
    seed_open(&h, "o1", "open-1", 0, true);
    let mut b = h.exec();
    assert_eq!(b.recover().await.unwrap().open, 1);
    b.tick().await.unwrap();
    let r = row(&b, "o1");
    assert_eq!(
        (r.status.as_str(), r.matched.as_deref()),
        ("CANCELLED", Some("0.0"))
    );
    let k = kinds(&b, "o1");
    assert!(
        k.contains(&"cancel_on_recover".to_string())
            && k.ends_with(&["CANCELLED".to_string(), "reconcile".to_string()]),
        "{k:?}"
    );
    assert_eq!(h.ex.state().orders[0].status, "canceled");
    assert_eq!(h.ex.creates(), 0);
}

async fn recover_on_python_style_ledger_rows_in(only_open: bool) {
    let h = H::new(
        1000.0,
        &format!("{}{}", "rec-py", if only_open { "-oo" } else { "" }),
    )
    .await;
    h.ex.with(|s| s.dup_reject_only_open = only_open);
    {
        let led = Ledger::open(&h.path, "fp-test", "live").unwrap();
        let mut it = serde_json::Map::new();
        for (k, v) in [
            ("intent", "abc123"),
            ("ticker", MK),
            ("side", "Up"),
            ("tier", "c1"),
            ("action", "buy"),
        ] {
            it.insert(k.into(), v.into());
        }
        it.insert("ts".into(), T0.into());
        it.insert("shares".into(), 5.into());
        it.insert("limit".into(), 0.5.into());
        led.insert_order(&it, "live").unwrap();
        led.update_order("abc123", OrderStatus::Unknown, &[])
            .unwrap();
        led.close().unwrap();
    }
    let mut b = h.exec();
    assert_eq!(b.recover().await.unwrap().unknown, 1);
    for _ in 0..35 {
        b.tick().await.unwrap();
        h.clock.advance(2.0);
    }
    b.tick().await.unwrap();
    assert_eq!(row(&b, "abc123").status, "UNKNOWN");
    assert_eq!(b.ledger().halt().unwrap().as_deref(), Some("unknown_order"));
    assert_eq!(h.ex.creates(), 0);
}

#[tokio::test]
async fn crash_at_preparing() {
    crash_at_preparing_in(false).await
}
#[tokio::test]
async fn crash_at_preparing_dup_only_open() {
    crash_at_preparing_in(true).await
}
#[tokio::test]
async fn crash_at_submitting_request_reached_exchange() {
    crash_at_submitting_request_reached_exchange_in(false).await
}
#[tokio::test]
async fn crash_at_submitting_request_reached_exchange_dup_only_open() {
    crash_at_submitting_request_reached_exchange_in(true).await
}
#[tokio::test]
async fn crash_at_submitting_request_never_sent() {
    crash_at_submitting_request_never_sent_in(false).await
}
#[tokio::test]
async fn crash_at_submitting_request_never_sent_dup_only_open() {
    crash_at_submitting_request_never_sent_in(true).await
}
#[tokio::test]
async fn crash_at_unknown() {
    crash_at_unknown_in(false).await
}
#[tokio::test]
async fn crash_at_unknown_dup_only_open() {
    crash_at_unknown_in(true).await
}
#[tokio::test]
async fn crash_with_open_order() {
    crash_with_open_order_in(false).await
}
#[tokio::test]
async fn crash_with_open_order_dup_only_open() {
    crash_with_open_order_in(true).await
}
#[tokio::test]
async fn recover_on_python_style_ledger_rows() {
    recover_on_python_style_ledger_rows_in(false).await
}
#[tokio::test]
async fn recover_on_python_style_ledger_rows_dup_only_open() {
    recover_on_python_style_ledger_rows_in(true).await
}

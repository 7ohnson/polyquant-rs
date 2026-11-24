mod common;

use common::*;
use kalshi_collector::fake::OrderScript;
use kalshi_exec::{client_order_id, Action, ExecError, RecoverReport, Side};
use kalshi_journal::{Ledger, OrderStatus, PyNum};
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
    assert!(matches!(r, Err(ExecError::AlreadySent(_))), "{r:?}");
    assert_eq!(h.ex.creates(), before);
}

#[tokio::test]
async fn crash_at_preparing() {
    let h = H::new(1000.0, "rec-prep").await;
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

#[tokio::test]
async fn crash_at_submitting_request_reached_exchange() {
    let h = H::new(1000.0, "rec-sub-yes").await;
    h.ex.push_script(OrderScript::Timeout {
        executed: true,
        hold: Duration::from_secs(10),
    });
    {
        let mut a = h.exec_with(kalshi_exec::ExecConfig {
            post_timeout: Duration::from_secs(5),
            ..cfg()
        });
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

#[tokio::test]
async fn crash_at_submitting_request_never_sent() {
    let h = H::new(1000.0, "rec-sub-no").await;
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
    for _ in 0..16 {
        b.tick().await.unwrap();
        h.clock.advance(2.0);
    }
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
            "unknown_not_found",
            "CANCELLED"
        ]
    );
    assert_eq!(h.ex.creates(), 0, "恢复从不重发");
    assert!(b.ledger().halt().unwrap().is_none());
    resubmit_refused(&mut b, &h, "s2").await;
}

#[tokio::test]
async fn crash_at_unknown() {
    let h = H::new(1000.0, "rec-unk").await;
    h.ex.push_script(OrderScript::Timeout {
        executed: true,
        hold: Duration::from_secs(3),
    });
    {
        let mut a = h.exec();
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

#[tokio::test]
async fn crash_with_open_order() {
    let h = H::new(1000.0, "rec-open").await;
    h.ex.push_script(OrderScript::Resting);
    {
        let mut a = h.exec();
        a.submit(req("o1", MK, Side::Up, Action::Buy, PyNum::Int(3), 0.5))
            .await
            .unwrap();
        assert_eq!(row(&a, "o1").status, "OPEN");
    }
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
    assert_eq!(h.ex.creates(), 1);
}

#[tokio::test]
async fn recover_on_python_style_ledger_rows() {
    let h = H::new(1000.0, "rec-py").await;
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
    for _ in 0..16 {
        b.tick().await.unwrap();
        h.clock.advance(2.0);
    }
    assert_eq!(row(&b, "abc123").status, "CANCELLED");
    assert_eq!(h.ex.creates(), 0);
}

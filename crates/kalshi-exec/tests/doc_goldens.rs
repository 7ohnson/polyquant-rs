mod common;

use common::*;
use kalshi_collector::fake::OrderScript;
use kalshi_exec::parse::parse_balance;
use kalshi_exec::{Action, RejectClass, Side, SubmitOutcome};
use kalshi_journal::{py_json_loads, PyNum};
use std::time::Duration;

macro_rules! g {
    ($f:literal) => {
        include_str!(concat!("golden/doc_handwritten_pending_D/", $f))
    };
}

const MK: &str = "KXBTC15M-26NOV240115-15";
const INTENT: &str = "kp|KXETH15M-26NOV240130-30|1795155300|up";

#[tokio::test]
async fn reject_bodies_classified() {
    let h = H::new(100.0, "doc-rej").await;
    let mut e = h.ready().await;
    let cases = [
        (
            400,
            g!("reject_insufficient_balance_400.json"),
            SubmitOutcome::Rejected {
                class: RejectClass::Funds,
                code: 400,
            },
        ),
        (
            404,
            g!("reject_insufficient_shard_balance_404.json"),
            SubmitOutcome::Rejected {
                class: RejectClass::ShardFunds,
                code: 404,
            },
        ),
        (
            409,
            g!("reject_order_already_exists_409.json"),
            SubmitOutcome::Duplicate,
        ),
        (
            409,
            g!("reject_market_inactive_409.json"),
            SubmitOutcome::Rejected {
                class: RejectClass::Other,
                code: 409,
            },
        ),
    ];
    for (i, (code, body, want)) in cases.into_iter().enumerate() {
        h.ex.push_script(OrderScript::Raw {
            code,
            body: body.trim().to_string(),
        });
        let o = e
            .submit(req(
                &format!("rj{i}"),
                MK,
                Side::Up,
                Action::Buy,
                PyNum::Int(1),
                0.5,
            ))
            .await
            .unwrap();
        assert_eq!(o, want, "{body}");
    }
}

#[tokio::test]
async fn get_order_and_list_orders_bodies() {
    let h = H::new(100.0, "doc-get").await;
    let mut e = h.ready().await;
    let ack = r#"{"average_fee_paid": "0.0128", "average_fill_price": "0.2400", "client_order_id": "x", "fill_count": "50.00", "order_id": "ord-doc-1", "remaining_count": "0.00", "ts_ms": 1}"#;
    h.ex.push_script(OrderScript::Raw {
        code: 201,
        body: ack.into(),
    });
    h.ex.with(|s| {
        s.raw_order_get
            .insert("ord-doc-1".into(), g!("get_order.json").trim().into())
    });
    e.submit(req("g1", MK, Side::Down, Action::Buy, PyNum::Int(50), 0.76))
        .await
        .unwrap();
    h.clock.advance(1.0);
    e.tick().await.unwrap();
    let r = row(&e, "g1");
    assert_eq!(
        (r.fee.as_deref(), r.charge.as_deref()),
        (Some("0.638400"), Some("38.6384"))
    );
    let h = H::new(100.0, "doc-list").await;
    let mut e = h.ready().await;
    h.ex.push_script(OrderScript::Timeout {
        executed: false,
        hold: Duration::from_secs(3),
    });
    h.ex.with(|s| {
        s.raw_list_orders
            .insert(MK.into(), g!("list_orders.json").trim().into())
    });
    e.submit(req(
        INTENT,
        MK,
        Side::Down,
        Action::Buy,
        PyNum::Int(50),
        0.76,
    ))
    .await
    .unwrap();
    e.tick().await.unwrap();
    let r = row(&e, INTENT);
    assert_eq!(
        (
            r.status.as_str(),
            r.matched.as_deref(),
            r.avg_price.as_deref(),
            r.order_id.as_deref(),
            r.fee.as_deref()
        ),
        (
            "FILLED",
            Some("50.0"),
            Some("0.76"),
            Some("ord-doc-1"),
            Some("0.638400")
        )
    );
}

#[tokio::test]
async fn market_and_balance_bodies() {
    let h = H::new(100.0, "doc-mkt").await;
    let mut e = h.ready().await;
    e.submit(req("m1", MK, Side::Down, Action::Buy, PyNum::Int(2), 0.5))
        .await
        .unwrap();
    h.ex.with(|s| {
        s.raw_market.insert(
            MK.into(),
            [g!("market_pending.json"), g!("market_settled.json")]
                .iter()
                .map(|x| x.trim().to_string())
                .collect(),
        )
    });
    h.clock.set_wall(T0 + 700.0);
    assert!(
        e.poll_settlements().await.unwrap().is_empty(),
        "result 为空串不结"
    );
    let s = e.poll_settlements().await.unwrap();
    assert_eq!(s.len(), 1);
    let st = e.ledger().settlement(MK).unwrap().unwrap();
    assert_eq!(
        (st.result.as_deref(), st.expiration_value.as_deref()),
        (Some("no"), Some("97123.45"))
    );
    let b = py_json_loads(g!("balance.json")).unwrap();
    assert_eq!(parse_balance(&b, Some(2)).unwrap().cash, 23.45);
    assert_eq!(parse_balance(&b, None).unwrap().cash, 123.45);
    let c = py_json_loads(g!("cancel.json")).unwrap();
    assert_eq!(c["reduced_by"], "3.00");
}

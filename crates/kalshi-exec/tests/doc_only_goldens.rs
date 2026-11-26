mod common;

use common::*;
use kalshi_collector::fake::OrderScript;
use kalshi_exec::{reject_error_code, Action, RejectClass, Side, SubmitOutcome};
use kalshi_journal::PyNum;
use serde_json::{json, Value};

macro_rules! doc {
    ($f:literal) => {
        include_str!(concat!("golden/doc_only_no_recording/", $f))
    };
}

const MK: &str = "KXBTC15M-26NOV240115-15";

fn recorded_shape(doc_body: &str) -> String {
    let v: Value = serde_json::from_str(doc_body).unwrap();
    json!({"error": v}).to_string()
}

#[tokio::test]
async fn doc_only_reject_bodies_both_shapes() {
    let h = H::new(100.0, "doc-only-rej").await;
    let mut e = h.ready().await;
    let cases = [
        (
            400,
            doc!("reject_insufficient_balance_400.json"),
            "insufficient_balance",
            SubmitOutcome::Rejected {
                class: RejectClass::Funds,
                code: 400,
            },
        ),
        (
            409,
            doc!("reject_market_inactive_409.json"),
            "market_inactive",
            SubmitOutcome::Uncertain { code: 409 },
        ),
    ];
    let mut i = 0;
    for (code, body, err_code, want) in cases {
        for b in [body.trim().to_string(), recorded_shape(body.trim())] {
            assert_eq!(reject_error_code(&b).as_deref(), Some(err_code), "{b}");
            h.ex.push_script(OrderScript::Raw {
                code,
                body: b.clone(),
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
            i += 1;
            assert_eq!(o, want, "{b}");
        }
    }
}

mod common;

use common::*;
use kalshi_collector::fake::OrderScript;
use kalshi_exec::{Action, Side};
use kalshi_journal::{py_json_dumps, py_json_loads, PyNum};
use serde_json::{json, Value};
use std::collections::BTreeMap;

const FIXTURE: &str =
    include_str!("../../../../tests/fixtures/kalshi_order_resp_real_20261124.jsonl");

#[tokio::test]
async fn real_acks_replay_to_same_ledger_rows() {
    let h = H::new(0.0, "real-acks").await;
    let mut e = h.ready().await;
    let lines: Vec<Value> = FIXTURE
        .lines()
        .filter(|l| !l.is_empty())
        .map(|l| py_json_loads(l).unwrap())
        .collect();
    let acks: Vec<&Value> = lines.iter().filter(|d| d["kind"] == "ack").collect();
    let recs: BTreeMap<String, &Value> = lines
        .iter()
        .filter(|d| d["kind"] == "reconcile")
        .map(|d| (d["intent"].as_str().unwrap().to_string(), d))
        .collect();
    assert_eq!(acks.len(), 122);
    assert_eq!(recs.len(), 99);
    for (i, d) in acks.iter().enumerate() {
        let o = &d["order"];
        let resp = &d["data"]["resp"];
        h.ex.push_script(OrderScript::Raw {
            code: 201,
            body: py_json_dumps(resp),
        });
        let intent = d["intent"].as_str().unwrap();
        if let (Some(r), Some(oid)) = (recs.get(intent), resp["order_id"].as_str()) {
            let rd = &r["data"];
            let body = json!({"order": {"status": rd["status"], "fill_count_fp": rd["fill"],
                                        "taker_fees_dollars": rd["fees"], "taker_fill_cost_dollars": rd["cost"]}});
            h.ex.with(|s| s.raw_order_get.insert(oid.to_string(), body.to_string()));
        }
        let q = o["quantity"].as_str().unwrap();
        let shares = match q.parse::<i64>() {
            Ok(n) => PyNum::Int(n),
            Err(_) => PyNum::Float(q.parse().unwrap()),
        };
        let side = if o["outcome"] == "Up" {
            Side::Up
        } else {
            Side::Down
        };
        let action = if o["action"] == "buy" {
            Action::Buy
        } else {
            Action::Sell
        };
        let mut r = req(
            intent,
            o["market"].as_str().unwrap(),
            side,
            action,
            shares,
            o["price"].as_str().unwrap().parse().unwrap(),
        );
        r.tier = o["tier"].as_str().unwrap().to_string();
        r.ts = T0 - 200.0 + i as f64;
        e.submit(r).await.unwrap();
    }
    let mut done = 0;
    for _ in 0..200 {
        h.clock.advance(1.0);
        let rep = e.tick().await.unwrap();
        done += rep.reconciled;
        if e.pending_reconciles() == 0 {
            break;
        }
    }
    assert_eq!(done, 99);
    for ev in events_of(&e, "reconcile_failed") {
        assert!(ev.data.contains("HTTP 404"), "{}", ev.data);
    }
    assert_eq!(events_of(&e, "reconcile_gave_up").len(), 23);
    let mut mismatches = Vec::new();
    for d in &acks {
        let intent = d["intent"].as_str().unwrap();
        let o = &d["order"];
        let r = row(&e, intent);
        let got = json!({"market": r.market, "token": r.token, "status": r.status, "quantity": r.quantity,
                         "price": r.price, "cap": r.cap, "matched": r.matched, "charge": r.charge, "tier": r.tier,
                         "outcome": r.outcome, "action": r.action, "avg_price": r.avg_price, "fee": r.fee, "mode": r.mode});
        for (k, v) in o.as_object().unwrap() {
            if &got[k] != v {
                mismatches.push(format!("{intent} {k}: 账本 {} / Python {}", got[k], v));
            }
        }
    }
    assert!(
        mismatches.is_empty(),
        "{} 处不一致:\n{}",
        mismatches.len(),
        mismatches.join("\n")
    );
    let ev = e.ledger().events().unwrap();
    for d in &acks {
        let intent = d["intent"].as_str().unwrap();
        let a = ev
            .iter()
            .find(|x| x.kind == "ack" && x.intent.as_deref() == Some(intent))
            .unwrap();
        let data = py_json_loads(&a.data).unwrap();
        assert_eq!(data["resp"], d["data"]["resp"]);
        if let Some(rc) = recs.get(intent) {
            let x = ev
                .iter()
                .find(|x| x.kind == "reconcile" && x.intent.as_deref() == Some(intent))
                .unwrap();
            assert_eq!(py_json_loads(&x.data).unwrap(), rc["data"]);
        } else {
            assert!(ev
                .iter()
                .any(|x| x.kind == "reconcile_failed" && x.intent.as_deref() == Some(intent)));
        }
    }
    assert_eq!(e.counters().reconcile_mismatch, 0);
    assert_eq!(h.ex.creates(), 122);
}

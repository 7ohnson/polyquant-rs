use kalshi_exec::req::{client_order_id, order_body, Action, Side};
use kalshi_journal::py_json_loads;
use serde_json::Value;

const GOLDEN: &str = include_str!("golden/order_bodies.jsonl");

#[test]
fn order_bodies_and_uuid5_match_python_bytes() {
    let mut n = 0;
    let mut kinds = std::collections::BTreeSet::new();
    for line in GOLDEN.lines().filter(|l| !l.is_empty()) {
        let g = py_json_loads(line).expect("金样行是 JSON");
        let intent = g["intent"].as_str().unwrap();
        let it = &g["it"];
        let side = match it["side"].as_str().unwrap() {
            "Up" => Side::Up,
            _ => Side::Down,
        };
        let action = match it["action"].as_str().unwrap() {
            "buy" => Action::Buy,
            _ => Action::Sell,
        };
        let cid = client_order_id(intent);
        assert_eq!(
            cid,
            g["client_order_id"].as_str().unwrap(),
            "uuid5 不一致: {intent}"
        );
        let shares = it["shares"].as_f64().unwrap();
        let body = order_body(
            it["ticker"].as_str().unwrap(),
            side,
            action,
            shares,
            it["limit"].as_f64().unwrap(),
            &cid,
        );
        assert_eq!(
            String::from_utf8(body).unwrap(),
            g["body"].as_str().unwrap(),
            "请求体不一致: {intent}"
        );
        kinds.insert((
            side.as_str(),
            action.as_str(),
            matches!(it["shares"], Value::Number(ref x) if x.is_i64()),
        ));
        n += 1;
    }
    assert!(n >= 40, "金样只有 {n} 个意图");
    assert!(kinds.len() >= 6, "{kinds:?}");
}

#[test]
fn order_req_body_uses_same_path() {
    use kalshi_exec::OrderReq;
    use kalshi_journal::PyNum;
    let r = OrderReq {
        intent: "kp|KXBTC15M-26NOV240115-15|1795155240|up".into(),
        ticker: "KXBTC15M-26NOV240115-15".into(),
        side: Side::Up,
        action: Action::Buy,
        shares: PyNum::Int(5),
        limit: 0.01,
        tier: "t".into(),
        coin: "BTC".into(),
        close_ts: 1.0,
        ts: 0.0,
        decision: Default::default(),
    };
    let first = GOLDEN.lines().next().unwrap();
    let g = py_json_loads(first).unwrap();
    assert_eq!(
        String::from_utf8(r.body()).unwrap(),
        g["body"].as_str().unwrap()
    );
}

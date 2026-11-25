use kalshi_exec::{exchange_cash_flow, void_refunds, ManualSettle, OperatorDesk};
use kalshi_journal::{Ledger, OrderSet, OrderStatus, PyNum};
use serde_json::{json, Map, Value};
use std::path::PathBuf;

fn tmp(tag: &str) -> PathBuf {
    let d = std::env::temp_dir().join(format!("kx-msettle-{tag}-{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&d);
    std::fs::create_dir_all(&d).unwrap();
    d.join("l.sqlite3")
}

fn intent(id: &str, market: &str, side: &str, close_ts: f64) -> Map<String, Value> {
    match json!({"intent": id, "ticker": market, "side": side, "ts": close_ts - 300.0, "shares": 5, "limit": 0.6,
                 "tier": "kplive", "action": "buy", "coin": "BTC", "close_ts": close_ts})
    {
        Value::Object(m) => m,
        _ => unreachable!(),
    }
}

fn leg(l: &Ledger, id: &str, market: &str, side: &str, m: f64, p: f64, fee: f64) {
    l.insert_order(&intent(id, market, side, 1_800_000_000.0), "live")
        .unwrap();
    let st = if m >= 5.0 {
        OrderStatus::Filled
    } else {
        OrderStatus::Cancelled
    };
    l.update_order(
        id,
        st,
        &[
            OrderSet::Matched(PyNum::Float(m)),
            OrderSet::AvgPrice(Some(PyNum::Float(p))),
            OrderSet::Fee(Some(PyNum::Float(fee))),
            OrderSet::Charge(PyNum::Float(m * p + fee)),
        ],
    )
    .unwrap();
}

const AFTER_CLOSE: f64 = 1_800_000_100.0;

fn desk(tag: &str) -> (OperatorDesk, PathBuf) {
    let p = tmp(tag);
    let mut l = Ledger::open(&p, "kplive:t", "live").unwrap();
    l.set_clock(|| AFTER_CLOSE);
    (OperatorDesk::new(l), p)
}

#[test]
fn settle_manual_rules_and_pnl() {
    let (d, _) = desk("rules");
    let l = d.ledger();
    leg(l, "a", "M1", "Up", 5.0, 0.6, 0.09);
    leg(l, "b", "M1", "Down", 2.0, 0.3, 0.02);
    let e = d
        .settle_manual("M1", ManualSettle::Yes, "op", "交易所迟迟不结算")
        .unwrap_err();
    assert!(e.to_string().contains("停机"), "{e}");
    l.set_halt("kplive_balance_unchecked:1900").unwrap();
    assert!(d.settle_manual("M1", ManualSettle::Yes, "op", " ").is_err());
    assert!(d.settle_manual("M1", ManualSettle::Yes, "", "x").is_err());
    assert!(d.settle_manual("M9", ManualSettle::Yes, "op", "x").is_err());
    // yes:−(5×.6+.09) −(2×.3+.02) + 5 = 1.29
    let pnl = d
        .settle_manual("M1", ManualSettle::Yes, "op", "交易所迟迟不结算")
        .unwrap();
    assert!((pnl - 1.29).abs() < 1e-9, "{pnl}");
    let s = l.settlement("M1").unwrap().unwrap();
    assert_eq!(s.result.as_deref(), Some("yes"));
    assert_eq!(s.source.as_deref(), Some("operator"));
    assert_eq!(s.close_ts, Some(1_800_000_000.0));
    let ev = l.events().unwrap();
    let op: Vec<_> = ev.iter().filter(|e| e.kind == "operator_settle").collect();
    assert_eq!(op.len(), 1);
    let dj: Value = serde_json::from_str(&op[0].data).unwrap();
    assert_eq!(dj["operator"], "op");
    assert_eq!(dj["result"], "yes");
    assert_eq!(dj["halt"], "kplive_balance_unchecked:1900");
    assert!(ev
        .iter()
        .any(|e| e.kind == "settled" && e.data.contains("\"operator\"")));
    assert!(d.settle_manual("M1", ManualSettle::No, "op", "x").is_err());
    assert_eq!(
        l.halt().unwrap().as_deref(),
        Some("kplive_balance_unchecked:1900")
    );
    leg(l, "c", "M2", "Up", 5.0, 0.6, 0.09);
    leg(l, "d", "M2", "Down", 2.0, 0.3, 0.02);
    let pnl = d.settle_manual("M2", ManualSettle::No, "op", "x").unwrap();
    assert!((pnl + 1.71).abs() < 1e-9, "{pnl}");
    l.insert_order(&intent("e", "M3", "Up", 1_800_000_000.0), "live")
        .unwrap();
    let e = d
        .settle_manual("M3", ManualSettle::Void, "op", "x")
        .unwrap_err();
    assert!(e.to_string().contains("未了结"), "{e}");
    assert!(
        ManualSettle::parse("void") == Some(ManualSettle::Void)
            && ManualSettle::parse("YES").is_none()
    );
}

#[test]
fn void_settles_at_zero_and_refunds_cost() {
    let (d, _) = desk("void");
    let l = d.ledger();
    leg(l, "a", "MV", "Up", 5.0, 0.6, 0.09);
    leg(l, "b", "MV", "Down", 2.0, 0.3, 0.02);
    leg(l, "c", "MK", "Up", 5.0, 0.5, 0.09);
    l.event(
        Some("a"),
        "reconcile",
        &json!({"fill": 5.0, "cost": 3.01, "fees": 0.1}),
        None,
    )
    .unwrap();
    l.set_halt("kplive_balance_unchecked:1900").unwrap();
    assert_eq!(void_refunds(l).unwrap(), 0.0);
    let before = exchange_cash_flow(l).unwrap().total;
    let pnl = d
        .settle_manual("MV", ManualSettle::Void, "op", "市场作废")
        .unwrap();
    assert_eq!(pnl, 0.0);
    assert_eq!(
        l.settlement("MV").unwrap().unwrap().result.as_deref(),
        Some("void")
    );
    let r = void_refunds(l).unwrap();
    assert!((r - 3.73).abs() < 1e-9, "{r}");
    let after = exchange_cash_flow(l).unwrap().total;
    assert!((after - before).abs() < 1e-12);
    assert!(
        (after + r - (-(5.0 * 0.5 + 0.09))).abs() < 1e-9,
        "{}",
        after + r
    );
}

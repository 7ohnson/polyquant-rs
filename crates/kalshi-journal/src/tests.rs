use super::*;
use serde_json::json;
use std::sync::atomic::{AtomicUsize, Ordering};

static SEQ: AtomicUsize = AtomicUsize::new(0);

fn tmp_db() -> PathBuf {
    let d = std::env::temp_dir().join(format!(
        "kalshi-journal-ut-{}-{}",
        std::process::id(),
        SEQ.fetch_add(1, Ordering::SeqCst)
    ));
    let _ = std::fs::remove_dir_all(&d);
    d.join("sub").join("l.sqlite")
}

fn obj(v: Value) -> Map<String, Value> {
    match v {
        Value::Object(m) => m,
        _ => panic!("not an object"),
    }
}

fn intent(id: &str, side: &str, shares: Value, limit: f64) -> Map<String, Value> {
    obj(
        json!({"intent": id, "ticker": "KXBTC15M-26NOV241515-15", "side": side, "ts": 1800000000.25,
               "shares": shares, "limit": limit, "tier": "c1", "action": "buy", "coin": "BTC", "note": "é"}),
    )
}

#[test]
fn schema_tables_and_wal() {
    let p = tmp_db();
    let l = Ledger::open(&p, "fp1", "live").unwrap();
    let names: Vec<String> = l
        .conn()
        .prepare("SELECT name FROM sqlite_master WHERE type='table' ORDER BY name")
        .unwrap()
        .query_map([], |r| r.get(0))
        .unwrap()
        .collect::<rusqlite::Result<_>>()
        .unwrap();
    assert_eq!(
        names,
        [
            "events",
            "fills",
            "meta",
            "orders",
            "settlements",
            "shadow_legs"
        ]
    );
    let jm: String = l
        .conn()
        .query_row("PRAGMA journal_mode", [], |r| r.get(0))
        .unwrap();
    assert_eq!(jm, "wal");
    let sync: i64 = l
        .conn()
        .query_row("PRAGMA synchronous", [], |r| r.get(0))
        .unwrap();
    assert_eq!(sync, 2);
    let cols: Vec<String> = l
        .conn()
        .prepare("SELECT name FROM pragma_table_info('orders')")
        .unwrap()
        .query_map([], |r| r.get(0))
        .unwrap()
        .collect::<rusqlite::Result<_>>()
        .unwrap();
    assert_eq!(
        cols.join(","),
        "intent,market,token,created,day,status,order_id,quantity,price,cap,matched,charge,decision,tier,outcome,action,avg_price,fee,mode"
    );
}

#[test]
fn fingerprint_mismatch_refuses_and_mode_only_new() {
    let p = tmp_db();
    Ledger::open(&p, "fp1", "shadow").unwrap().close().unwrap();
    match Ledger::open(&p, "fp2", "live") {
        Err(JournalError::FingerprintMismatch {
            stored, current, ..
        }) => {
            assert_eq!((stored.as_str(), current.as_str()), ("fp1", "fp2"));
        }
        Err(e) => panic!("wrong error {e}"),
        Ok(_) => panic!("must refuse"),
    }
    let l = Ledger::open(&p, "fp1", "live").unwrap();
    assert_eq!(l.mode().unwrap().as_deref(), Some("shadow"));
    assert_eq!(l.fingerprint().unwrap().as_deref(), Some("fp1"));
    let msg = JournalError::FingerprintMismatch {
        path: "x.sqlite".into(),
        stored: "a".into(),
        current: "b".into(),
    }
    .to_string();
    assert_eq!(msg, "[拒跑] 账本 x.sqlite 的配置指纹 a != 当前 b,换新账本");
}

#[test]
fn empty_stored_fingerprint_is_treated_as_absent() {
    let p = tmp_db();
    let l = Ledger::open(&p, "fp1", "live").unwrap();
    l.set_meta("fingerprint", "", false).unwrap();
    l.close().unwrap();
    let l = Ledger::open(&p, "other", "live").unwrap();
    assert_eq!(l.fingerprint().unwrap().as_deref(), Some(""));
}

#[test]
fn order_text_formats_match_python() {
    let p = tmp_db();
    let mut l = Ledger::open(&p, "fp1", "live").unwrap();
    l.set_clock(|| 1800000123.5);
    l.insert_order(&intent("i1", "Down", json!(5), 0.55), "live")
        .unwrap();
    let r = &l.rows().unwrap()[0];
    assert_eq!(r.token, "KXBTC15M-26NOV241515-15:no");
    assert_eq!(r.day, "2027-01-15");
    assert_eq!(
        (r.quantity.as_str(), r.price.as_str(), r.cap.as_str()),
        ("5", "0.55", "2.8366")
    );
    assert_eq!(r.charge.as_deref(), Some("2.8366"));
    assert_eq!(r.matched.as_deref(), Some("0"));
    assert_eq!(r.fee.as_deref(), Some("0"));
    assert_eq!(r.status, "PREPARING");
    assert_eq!(
        r.decision,
        r#"{"intent": "i1", "ticker": "KXBTC15M-26NOV241515-15", "side": "Down", "ts": 1800000000.25, "shares": 5, "limit": 0.55, "tier": "c1", "action": "buy", "coin": "BTC", "note": "\u00e9"}"#
    );
    l.update_order(
        "i1",
        OrderStatus::Filled,
        &[
            OrderSet::OrderId(None),
            OrderSet::Matched(PyNum::Float(3.0)),
            OrderSet::AvgPrice(Some(PyNum::Float(0.54))),
            OrderSet::Fee(Some(PyNum::Float(0.08))),
            OrderSet::Charge(PyNum::Float(py_round_n(3.0 * 0.54 + 0.08, 6))),
        ],
    )
    .unwrap();
    let r = &l.rows().unwrap()[0];
    assert_eq!(r.status, "FILLED");
    assert_eq!(r.order_id, None);
    assert_eq!(r.matched.as_deref(), Some("3.0"));
    assert_eq!(r.charge.as_deref(), Some("1.7"));
    let ev = l.events().unwrap();
    assert_eq!(ev.len(), 1);
    assert_eq!(ev[0].at, 1800000123.5);
    assert_eq!(ev[0].kind, "FILLED");
    assert_eq!(
        ev[0].data,
        r#"{"order_id": "None", "matched": "3.0", "avg_price": "0.54", "fee": "0.08", "charge": "1.7"}"#
    );
    l.settle(
        "KXBTC15M-26NOV241515-15",
        1800000900.0,
        "no",
        &Value::Null,
        1.3799999999,
        "rest",
    )
    .unwrap();
    let s = &l.settled().unwrap()[0];
    assert_eq!(s.pnl.as_deref(), Some("1.38"));
    assert_eq!(s.expiration_value, None);
    assert_eq!(s.day.as_deref(), Some("2027-01-15"));
    assert_eq!(s.at, Some(1800000123.5));
}

#[test]
fn update_order_untouched_columns_and_duplicates() {
    let p = tmp_db();
    let l = Ledger::open(&p, "fp1", "live").unwrap();
    l.insert_order(&intent("i1", "Up", json!(2.5), 0.3), "live")
        .unwrap();
    l.update_order("i1", OrderStatus::Submitting, &[]).unwrap();
    l.update_order(
        "i1",
        OrderStatus::Open,
        &[OrderSet::OrderId(Some("ord-1".into()))],
    )
    .unwrap();
    l.update_order(
        "i1",
        OrderStatus::Cancelled,
        &[OrderSet::Matched(PyNum::Int(0))],
    )
    .unwrap();
    let r = &l.rows().unwrap()[0];
    assert_eq!(r.order_id.as_deref(), Some("ord-1"));
    assert_eq!(r.matched.as_deref(), Some("0"));
    assert_eq!(r.quantity, "2.5");
    assert_eq!(r.token, "KXBTC15M-26NOV241515-15:yes");
    let kinds: Vec<String> = l.events().unwrap().into_iter().map(|e| e.data).collect();
    assert_eq!(
        kinds,
        ["{}", r#"{"order_id": "ord-1"}"#, r#"{"matched": "0"}"#]
    );
    assert!(matches!(
        l.update_order(
            "i1",
            OrderStatus::Rejected,
            &[
                OrderSet::Fee(Some(PyNum::Int(1))),
                OrderSet::Fee(Some(PyNum::Int(2)))
            ]
        ),
        Err(JournalError::BadInput(_))
    ));
    assert!(matches!(
        l.insert_order(&obj(json!({"intent": "x"})), "live"),
        Err(JournalError::BadInput(_))
    ));
    assert!(matches!(
        l.insert_order(&intent("i1", "Up", json!(1), 0.3), "live"),
        Err(JournalError::Sqlite(_))
    ));
}

#[test]
fn halt_latch_set_clear() {
    let p = tmp_db();
    let l = Ledger::open(&p, "fp1", "live").unwrap();
    assert!(!l.is_halted().unwrap());
    assert!(l.latch_halt("order_errors:3").unwrap());
    assert!(!l.latch_halt("unknown_order").unwrap());
    assert_eq!(l.halt().unwrap().as_deref(), Some("order_errors:3"));
    l.set_halt("unknown_order").unwrap();
    assert_eq!(l.halt().unwrap().as_deref(), Some("unknown_order"));
    l.clear_halt().unwrap();
    assert_eq!(l.halt().unwrap(), None);
    l.set_meta("halt", "", false).unwrap();
    assert!(!l.is_halted().unwrap());
    l.del_meta("halt").unwrap();
    l.set_meta("k", "v1", false).unwrap();
    l.set_meta("k", "v2", true).unwrap();
    assert_eq!(l.meta("k").unwrap().as_deref(), Some("v1"));
}

#[test]
fn restore_view_skips_settled_and_counts_partials() {
    let p = tmp_db();
    let l = Ledger::open(&p, "fp1", "live").unwrap();
    let mut a = intent("a", "Up", json!(5), 0.5);
    a.insert("ticker".into(), json!("M1"));
    let mut b = intent("b", "Down", json!(5), 0.5);
    b.insert("ticker".into(), json!("M2"));
    let mut c = intent("c", "Up", json!(5), 0.5);
    c.insert("ticker".into(), json!("M2"));
    c.insert("ts".into(), json!(1800000001.0));
    for it in [&a, &b, &c] {
        l.insert_order(it, "live").unwrap();
    }
    l.update_order(
        "a",
        OrderStatus::Filled,
        &[OrderSet::Matched(PyNum::Int(5))],
    )
    .unwrap();
    l.update_order(
        "b",
        OrderStatus::Cancelled,
        &[OrderSet::Matched(PyNum::Float(2.0))],
    )
    .unwrap();
    l.update_order("c", OrderStatus::Unknown, &[]).unwrap();
    l.settle("M1", 1800000900.0, "yes", &json!(97000.5), 2.5, "rest")
        .unwrap();
    let v = l.restore_view().unwrap();
    let ids = |rs: &[OrderRow]| rs.iter().map(|r| r.intent.clone()).collect::<Vec<_>>();
    assert_eq!(ids(&v.unsettled), ["b", "c"]);
    assert_eq!(ids(&v.active), ["c"]);
    assert_eq!(ids(&v.filled), ["b"]);
    assert_eq!(ids(&l.active_rows().unwrap()), ["c"]);
    assert_eq!(
        ids(&l.rows_with_status(&["FILLED", "CANCELLED"]).unwrap()),
        ["a", "b"]
    );
    assert_eq!(
        l.settlement("M1")
            .unwrap()
            .unwrap()
            .expiration_value
            .as_deref(),
        Some("97000.5")
    );
}

#[test]
fn fills_and_shadow_legs() {
    let p = tmp_db();
    let l = Ledger::open(&p, "fp1", "live").unwrap();
    l.add_fill("t1", Some("o1"), &json!({"trade_id": "t1", "count": 2}))
        .unwrap();
    l.add_fill("t1", Some("o1"), &json!({"trade_id": "t1", "count": 9}))
        .unwrap();
    let payload: String = l
        .conn()
        .query_row("SELECT payload FROM fills", [], |r| r.get(0))
        .unwrap();
    assert_eq!(payload, r#"{"trade_id": "t1", "count": 2}"#);
    let leg = ShadowLeg {
        side: Some("Up".into()),
        at: Some(1800000000.0),
        shares: PyNum::Int(1),
        matched: PyNum::Float(1.0),
        price: None,
        fee: PyNum::Float(0.0),
        extra: obj(json!({"q": 0.71})),
    };
    l.add_shadow_leg("M1", "midband_early", &leg).unwrap();
    l.settle_shadow_leg("M1", "midband_early", "yes", 0.98)
        .unwrap();
    let row: (Option<String>, Option<String>, String, String) = l
        .conn()
        .query_row(
            "SELECT price, pnl, shares, facts FROM shadow_legs",
            [],
            |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?, r.get(3)?)),
        )
        .unwrap();
    assert_eq!(row.0, None);
    assert_eq!(row.1.as_deref(), Some("0.98"));
    assert_eq!(row.2, "1");
    assert_eq!(
        row.3,
        r#"{"side": "Up", "at": 1800000000.0, "shares": 1, "matched": 1.0, "price": null, "fee": 0.0, "q": 0.71}"#
    );
}

#[test]
fn shadow_leg_rejects_non_finite_and_key_clash() {
    let p = tmp_db();
    let l = Ledger::open(&p, "fp1", "live").unwrap();
    let base = ShadowLeg {
        side: Some("Down".into()),
        at: Some(1800000000.5),
        shares: PyNum::Int(1),
        matched: PyNum::Float(1.0),
        price: Some(PyNum::Float(0.52)),
        fee: PyNum::Float(0.02),
        extra: Map::new(),
    };
    let bad = |leg: ShadowLeg| {
        let r = l.add_shadow_leg("M", "t", &leg);
        assert!(matches!(r, Err(JournalError::BadInput(_))), "{leg:?}");
    };
    bad(ShadowLeg {
        at: Some(f64::NAN),
        ..base.clone()
    });
    bad(ShadowLeg {
        shares: PyNum::Float(f64::INFINITY),
        ..base.clone()
    });
    bad(ShadowLeg {
        matched: PyNum::Float(f64::NAN),
        ..base.clone()
    });
    bad(ShadowLeg {
        price: Some(PyNum::Float(f64::NAN)),
        ..base.clone()
    });
    bad(ShadowLeg {
        fee: PyNum::Float(f64::NAN),
        ..base.clone()
    });
    bad(ShadowLeg {
        extra: obj(json!({"price": 1})),
        ..base.clone()
    });
    let n: i64 = l
        .conn()
        .query_row("SELECT COUNT(*) FROM shadow_legs", [], |r| r.get(0))
        .unwrap();
    assert_eq!(n, 0);
    l.add_shadow_leg("M", "t", &base).unwrap();
}

#[test]
fn correct_fee_matches_python_sql_and_validates() {
    let p = tmp_db();
    let mut l = Ledger::open(&p, "fp1", "live").unwrap();
    l.set_clock(|| 1800000123.5);
    l.insert_order(&intent("a", "Up", json!(5), 0.55), "live")
        .unwrap();
    l.update_order(
        "a",
        OrderStatus::Filled,
        &[
            OrderSet::Matched(PyNum::Float(5.0)),
            OrderSet::AvgPrice(Some(PyNum::Float(0.55))),
            OrderSet::Fee(Some(PyNum::Float(0.09))),
            OrderSet::Charge(PyNum::Float(2.84)),
        ],
    )
    .unwrap();
    let ev = l.events().unwrap().len();
    assert_eq!(l.correct_fee("a", "0.0800", 0.08).unwrap(), 1);
    let r = &l.rows().unwrap()[0];
    assert_eq!(r.fee.as_deref(), Some("0.0800"));
    assert_eq!(r.charge.as_deref(), Some("2.83"));
    assert_eq!(r.status, "FILLED");
    assert_eq!(l.events().unwrap().len(), ev, "不写事件");
    assert_eq!(l.correct_fee("nope", "0.01", 0.01).unwrap(), 0);
    for (txt, fee) in [
        ("nan", f64::NAN),
        ("inf", f64::INFINITY),
        ("0.02", 0.03),
        ("abc", 0.02),
        ("", 0.0),
    ] {
        assert!(
            matches!(l.correct_fee("a", txt, fee), Err(JournalError::BadInput(_))),
            "{txt} {fee}"
        );
    }
    assert_eq!(l.rows().unwrap()[0].fee.as_deref(), Some("0.0800"));
    assert!(CORRECT_FEE_SQL.contains("COALESCE(avg_price, '0')"));
}

#[test]
fn column_check_is_case_insensitive() {
    let p = tmp_db();
    std::fs::create_dir_all(p.parent().unwrap()).unwrap();
    {
        let c = Connection::open(&p).unwrap();
        c.execute_batch("CREATE TABLE META(K TEXT PRIMARY KEY, V TEXT NOT NULL);")
            .unwrap();
    }
    let l = Ledger::open(&p, "fp1", "live").unwrap();
    assert_eq!(l.fingerprint().unwrap().as_deref(), Some("fp1"));
}

#[test]
fn helpers() {
    assert_eq!(beijing_day(1800000000.25), "2027-01-15");
    assert_eq!(beijing_day(1763913599.9), "2025-11-23");
    assert_eq!(beijing_day(1763913600.0), "2025-11-24");
    assert_eq!(py_str(&json!(null)), "None");
    assert_eq!(py_str(&json!(true)), "True");
    assert_eq!(py_str(&json!(5)), "5");
    assert_eq!(py_str(&json!(5.0)), "5.0");
    assert_eq!(py_str(&json!("x")), "x");
}

#[test]
fn non_finite_inputs_rejected() {
    let p = tmp_db();
    let l = Ledger::open(&p, "fp1", "live").unwrap();
    let bad = |r: Result<()>| assert!(matches!(r, Err(JournalError::BadInput(_))), "{r:?}");
    bad(l.settle("M", f64::NAN, "yes", &Value::Null, 1.0, "rest"));
    bad(l.settle("M", 1.0, "yes", &Value::Null, f64::NAN, "rest"));
    bad(l.settle("M", 1.0, "yes", &Value::Null, f64::INFINITY, "rest"));
    bad(l.settle_shadow_leg("M", "t", "yes", f64::NEG_INFINITY));
    bad(l.event(None, "k", &json!({}), Some(f64::NAN)));
    bad(l.insert_order(&intent("big", "Up", json!(1e308), 2.0), "live"));
    assert!(l.settled().unwrap().is_empty());
    assert!(l.rows().unwrap().is_empty());
    assert!(l.events().unwrap().is_empty());
}

#[test]
fn update_order_value_validation() {
    let p = tmp_db();
    let l = Ledger::open(&p, "fp1", "live").unwrap();
    l.insert_order(&intent("i1", "Up", json!(5), 0.5), "live")
        .unwrap();
    let bad = |f: OrderSet| {
        let r = l.update_order("i1", OrderStatus::Filled, std::slice::from_ref(&f));
        assert!(matches!(r, Err(JournalError::BadInput(_))), "{f:?}");
    };
    bad(OrderSet::Matched(PyNum::Float(f64::NAN)));
    bad(OrderSet::Charge(PyNum::Float(f64::INFINITY)));
    bad(OrderSet::AvgPrice(Some(PyNum::Float(f64::NAN))));
    bad(OrderSet::Fee(Some(PyNum::Float(f64::NEG_INFINITY))));
    assert_eq!(l.rows().unwrap()[0].status, "PREPARING");
    assert!(l.events().unwrap().is_empty());
    l.update_order(
        "i1",
        OrderStatus::Cancelled,
        &[
            OrderSet::Matched(PyNum::Float(0.0)),
            OrderSet::AvgPrice(None),
            OrderSet::Fee(None),
            OrderSet::Charge(PyNum::Int(0)),
        ],
    )
    .unwrap();
    let r = &l.rows().unwrap()[0];
    assert_eq!((r.avg_price.as_deref(), r.fee.as_deref()), (None, None));
    assert_eq!(
        (r.matched.as_deref(), r.charge.as_deref()),
        (Some("0.0"), Some("0"))
    );
    assert_eq!(
        l.events().unwrap()[0].data,
        r#"{"matched": "0.0", "avg_price": "None", "fee": "None", "charge": "0"}"#
    );
}

#[test]
fn status_enum_round_trip() {
    for s in OrderStatus::ALL {
        assert_eq!(OrderStatus::parse(s.as_str()), Some(s));
    }
    assert_eq!(OrderStatus::parse("filled"), None);
    assert_eq!(OrderStatus::parse("EXPIRED"), None);
    let act: Vec<&str> = OrderStatus::ALL
        .into_iter()
        .filter(|s| s.is_active())
        .map(|s| s.as_str())
        .collect();
    assert_eq!(act, ["PREPARING", "SUBMITTING", "OPEN", "UNKNOWN"]);
}

#[test]
fn duplicate_intent_and_order_id_collision() {
    let p = tmp_db();
    let l = Ledger::open(&p, "fp1", "live").unwrap();
    l.insert_order(&intent("a", "Up", json!(5), 0.5), "live")
        .unwrap();
    l.insert_order(&intent("b", "Down", json!(3), 0.4), "live")
        .unwrap();
    l.update_order(
        "a",
        OrderStatus::Open,
        &[OrderSet::OrderId(Some("o-1".into()))],
    )
    .unwrap();
    let before = l.rows().unwrap();
    let ev_before = l.events().unwrap().len();
    assert!(matches!(
        l.insert_order(&intent("a", "Down", json!(1), 0.9), "live"),
        Err(JournalError::Sqlite(_))
    ));
    assert!(matches!(
        l.update_order(
            "b",
            OrderStatus::Filled,
            &[
                OrderSet::OrderId(Some("o-1".into())),
                OrderSet::Matched(PyNum::Int(3))
            ]
        ),
        Err(JournalError::Sqlite(_))
    ));
    assert_eq!(l.rows().unwrap(), before);
    assert_eq!(l.events().unwrap().len(), ev_before);
    l.update_order("b", OrderStatus::Submitting, &[]).unwrap();
}

#[test]
fn matched_parse_failure_is_an_error_not_zero() {
    let p = tmp_db();
    let l = Ledger::open(&p, "fp1", "live").unwrap();
    l.insert_order(&intent("bad|1", "Up", json!(5), 0.5), "live")
        .unwrap();
    l.conn()
        .execute("UPDATE orders SET matched='abc' WHERE intent='bad|1'", [])
        .unwrap();
    let r = &l.rows().unwrap()[0];
    assert!(r.matched_f64().is_err());
    match l.restore_view() {
        Err(JournalError::BadInput(m)) => assert!(m.contains("bad|1"), "{m}"),
        other => panic!("{other:?}"),
    }
    l.conn()
        .execute("UPDATE orders SET matched=' 2.5 ' WHERE intent='bad|1'", [])
        .unwrap();
    assert_eq!(l.rows().unwrap()[0].matched_f64().unwrap(), 2.5);
    l.conn()
        .execute("UPDATE orders SET matched='' WHERE intent='bad|1'", [])
        .unwrap();
    assert_eq!(l.rows().unwrap()[0].matched_f64().unwrap(), 0.0);
}

#[test]
fn decision_round_trip_keeps_17_digit_floats() {
    let p = tmp_db();
    let l = Ledger::open(&p, "fp1", "live").unwrap();
    let mut it = intent("d", "Up", json!(5), 0.5);
    it.insert("ts".into(), json!(1702101230.3037345));
    it.insert("q".into(), json!(0.9862504999999999));
    l.insert_order(&it, "live").unwrap();
    let r = &l.rows().unwrap()[0];
    let back = r.decision_json().unwrap();
    assert_eq!(back["ts"].as_f64(), Some(1702101230.3037345));
    assert_eq!(back["q"].as_f64(), Some(0.9862504999999999));
    assert_eq!(py_json_dumps(&back), r.decision);
    assert!(r.decision.contains("\"ts\": 1702101230.3037345, "));
    assert_eq!(r.created, 1702101230.3037345);
}

#[test]
fn old_ledger_missing_columns_refused() {
    let p = tmp_db();
    std::fs::create_dir_all(p.parent().unwrap()).unwrap();
    {
        let c = Connection::open(&p).unwrap();
        c.execute_batch(
            "CREATE TABLE orders(intent TEXT PRIMARY KEY, market TEXT NOT NULL, token TEXT NOT NULL,
               created REAL NOT NULL, day TEXT NOT NULL, status TEXT NOT NULL, order_id TEXT UNIQUE,
               quantity TEXT NOT NULL, price TEXT NOT NULL, cap TEXT NOT NULL, matched TEXT NOT NULL DEFAULT '0',
               charge TEXT NOT NULL, decision TEXT NOT NULL);",
        )
        .unwrap();
    }
    match Ledger::open(&p, "fp1", "live") {
        Err(JournalError::SchemaMismatch(m)) => {
            assert_eq!(m, "orders 缺列 tier,outcome,action,avg_price,fee,mode");
        }
        Err(e) => panic!("wrong error {e}"),
        Ok(_) => panic!("must refuse"),
    }
}

#[test]
fn open_read_only_writes_nothing() {
    let p = tmp_db();
    assert!(Ledger::open_read_only(&p).is_err(), "不存在的账本不建");
    assert!(!p.exists());
    {
        let l = Ledger::open(&p, "fp-1", "live").unwrap();
        l.insert_order(&intent("i1", "Up", json!(5), 0.5), "live")
            .unwrap();
        l.set_halt("x").unwrap();
    }
    let snap = |p: &Path| {
        let c = Connection::open(p).unwrap();
        let meta: Vec<(String, String)> = c
            .prepare("SELECT k, v FROM meta ORDER BY k")
            .unwrap()
            .query_map([], |r| Ok((r.get(0)?, r.get(1)?)))
            .unwrap()
            .collect::<rusqlite::Result<_>>()
            .unwrap();
        let n: i64 = c
            .query_row("SELECT count(*) FROM events", [], |r| r.get(0))
            .unwrap();
        (meta, n)
    };
    let before = snap(&p);
    let r = Ledger::open_read_only(&p).unwrap();
    assert_eq!(r.halt().unwrap().as_deref(), Some("x"));
    assert_eq!(r.fingerprint().unwrap().as_deref(), Some("fp-1"));
    assert_eq!(r.rows().unwrap().len(), 1);
    assert!(r.set_meta("k", "v", false).is_err());
    assert!(r.clear_halt().is_err());
    assert!(r.event(None, "x", &json!({}), None).is_err());
    drop(r);
    assert_eq!(snap(&p), before);
    let side = |suf: &str| {
        let mut q = p.as_os_str().to_owned();
        q.push(suf);
        std::path::PathBuf::from(q)
    };
    assert!(
        !side("-wal").exists() && !side("-shm").exists(),
        "前提:没人开着"
    );
    let bytes = std::fs::read(&p).unwrap();
    let r = Ledger::open_read_only(&p).unwrap();
    assert_eq!(r.rows().unwrap().len(), 1);
    drop(r);
    assert!(
        !side("-wal").exists() && !side("-shm").exists(),
        "只读打开建了旁路文件"
    );
    assert_eq!(std::fs::read(&p).unwrap(), bytes);
    let w = Ledger::open(&p, "fp-1", "live").unwrap();
    w.set_meta("k2", "v2", false).unwrap();
    assert!(side("-wal").exists());
    let r = Ledger::open_read_only(&p).unwrap();
    assert_eq!(r.meta("k2").unwrap().as_deref(), Some("v2"));
    drop(r);
    drop(w);
    let q = p.with_file_name("empty.sqlite");
    Connection::open(&q)
        .unwrap()
        .execute_batch("CREATE TABLE t(x)")
        .unwrap();
    assert!(matches!(
        Ledger::open_read_only(&q),
        Err(JournalError::SchemaMismatch(_))
    ));
    let c = Connection::open(&q).unwrap();
    let n: i64 = c
        .query_row(
            "SELECT count(*) FROM sqlite_master WHERE type='table'",
            [],
            |r| r.get(0),
        )
        .unwrap();
    assert_eq!(n, 1);
}

#[test]
fn update_order_joins_callers_transaction() {
    let p = tmp_db();
    let l = Ledger::open(&p, "fp1", "live").unwrap();
    l.insert_order(&intent("n1", "Up", json!(5), 0.5), "live")
        .unwrap();
    {
        let tx = l.begin_immediate().unwrap();
        assert!(l.in_transaction());
        assert!(l.begin_immediate_nested().unwrap().is_none());
        l.update_order("n1", OrderStatus::Cancelled, &[]).unwrap();
        let ok = l
            .update_order_guarded_meta(
                "n1",
                &[OrderStatus::Cancelled],
                None,
                OrderStatus::Filled,
                &[],
                None,
                Some(("k", &|_old: Option<String>| Some("v".to_string()))),
            )
            .unwrap();
        assert!(ok);
        drop(tx);
    }
    assert!(!l.in_transaction());
    assert_eq!(l.rows().unwrap()[0].status, "PREPARING", "一起回滚");
    assert!(l.meta("k").unwrap().is_none());
    l.update_order("n1", OrderStatus::Cancelled, &[]).unwrap();
    assert_eq!(l.rows().unwrap()[0].status, "CANCELLED");
    let tx = l
        .begin_immediate_nested()
        .unwrap()
        .expect("没有外层事务时开新的");
    l.update_order("n1", OrderStatus::Filled, &[]).unwrap();
    tx.commit().unwrap();
    assert_eq!(l.rows().unwrap()[0].status, "FILLED");
}

#[test]
fn with_nosync_restores_full_even_on_error() {
    let l = Ledger::open(tmp_db(), "fp", "live").unwrap();
    let sync = |l: &Ledger| -> i64 { l.conn().query_row("PRAGMA synchronous", [], |r| r.get(0)).unwrap() };
    l.with_nosync(|| {
        assert_eq!(sync(&l), 1);
        l.set_meta("k", "v", false)
    })
    .unwrap();
    assert_eq!(sync(&l), 2);
    assert_eq!(l.meta("k").unwrap().as_deref(), Some("v"));
    let r: Result<()> = l.with_nosync(|| Err(JournalError::BadInput("注入".into())));
    assert!(r.is_err());
    assert_eq!(sync(&l), 2);
    assert!(l.wal_path().to_string_lossy().ends_with("-wal") && l.wal_path().is_file(), "{:?}", l.wal_path());
    crate::sync_wal(&l.wal_path()).unwrap();
}

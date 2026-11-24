use std::io::Write;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::Arc;

use kalshi_journal::{JournalError, Ledger, OrderField, OrderRow};
use serde_json::{json, Map, Value};

fn s<'a>(op: &'a Value, k: &str) -> &'a str {
    op[k]
        .as_str()
        .unwrap_or_else(|| panic!("op 缺字符串 {k}: {op}"))
}

fn opt_s<'a>(op: &'a Value, k: &str) -> Option<&'a str> {
    op.get(k).and_then(Value::as_str)
}

fn f(op: &Value, k: &str) -> f64 {
    op[k]
        .as_f64()
        .unwrap_or_else(|| panic!("op 缺数值 {k}: {op}"))
}

fn obj(op: &Value, k: &str) -> Map<String, Value> {
    op[k]
        .as_object()
        .cloned()
        .unwrap_or_else(|| panic!("op 缺对象 {k}: {op}"))
}

fn unwrap_floats(v: Value) -> Value {
    match v {
        Value::Object(m) => {
            if m.len() == 1 {
                if let Some(Value::String(s)) = m.get("$f") {
                    let x: f64 = s.parse().unwrap_or_else(|_| panic!("坏浮点 {s}"));
                    return serde_json::Number::from_f64(x)
                        .map(Value::Number)
                        .unwrap_or_else(|| panic!("非有限浮点 {s}"));
                }
            }
            Value::Object(m.into_iter().map(|(k, x)| (k, unwrap_floats(x))).collect())
        }
        Value::Array(a) => Value::Array(a.into_iter().map(unwrap_floats).collect()),
        other => other,
    }
}

fn run_ops(db: &str, ops_path: &str) -> i32 {
    let ops: Value = serde_json::from_str(&std::fs::read_to_string(ops_path).expect("读 ops"))
        .expect("ops JSON");
    let ops: Vec<Value> = match unwrap_floats(ops) {
        Value::Array(a) => a,
        _ => panic!("ops 不是数组"),
    };
    let clock = Arc::new(AtomicU64::new(0f64.to_bits()));
    let mut led: Option<Ledger> = None;
    for op in &ops {
        let name = s(op, "op");
        if name == "clock" {
            clock.store(f(op, "t").to_bits(), Ordering::SeqCst);
            continue;
        }
        if name == "open" {
            match Ledger::open(db, s(op, "fingerprint"), s(op, "mode")) {
                Ok(mut l) => {
                    let c = clock.clone();
                    l.set_clock(move || f64::from_bits(c.load(Ordering::SeqCst)));
                    led = Some(l);
                }
                Err(e @ JournalError::FingerprintMismatch { .. }) => {
                    println!(
                        "{}",
                        json!({"error": "fingerprint_mismatch", "message": e.to_string()})
                    );
                    return 3;
                }
                Err(e) => panic!("open: {e}"),
            }
            continue;
        }
        let l = led.as_ref().expect("先 open");
        let r = match name {
            "set_meta" => l.set_meta(
                s(op, "k"),
                s(op, "v"),
                op["only_new"].as_bool().unwrap_or(false),
            ),
            "del_meta" => l.del_meta(s(op, "k")),
            "set_halt" => l.set_halt(s(op, "reason")),
            "clear_halt" => l.clear_halt(),
            "event" => l.event(
                opt_s(op, "intent"),
                s(op, "kind"),
                &op["data"],
                op.get("at").and_then(Value::as_f64),
            ),
            "insert_order" => l.insert_order(&obj(op, "it"), s(op, "mode")),
            "update_order" => {
                let kw: Vec<(OrderField, Value)> = op["kw"]
                    .as_array()
                    .map(|a| a.as_slice())
                    .unwrap_or(&[])
                    .iter()
                    .map(|p| {
                        let k = p[0].as_str().expect("kw 键");
                        (
                            OrderField::from_column(k).unwrap_or_else(|| panic!("未知列 {k}")),
                            p[1].clone(),
                        )
                    })
                    .collect();
                l.update_order(s(op, "intent"), s(op, "status"), &kw)
            }
            "add_fill" => l.add_fill(s(op, "trade_id"), opt_s(op, "order_id"), &op["payload"]),
            "settle" => l.settle(
                s(op, "market"),
                f(op, "close_ts"),
                s(op, "result"),
                &op["ev"],
                f(op, "pnl"),
                s(op, "source"),
            ),
            "add_shadow_leg" => l.add_shadow_leg(s(op, "market"), s(op, "tier"), &obj(op, "leg")),
            "settle_shadow_leg" => l.settle_shadow_leg(
                s(op, "market"),
                s(op, "tier"),
                s(op, "result"),
                f(op, "pnl"),
            ),
            other => panic!("未知 op {other}"),
        };
        r.unwrap_or_else(|e| panic!("{name}: {e}"));
    }
    0
}

fn row_json(r: &OrderRow) -> Value {
    json!({
        "intent": r.intent, "market": r.market, "token": r.token, "created": r.created, "day": r.day,
        "status": r.status, "order_id": r.order_id, "quantity": r.quantity, "price": r.price, "cap": r.cap,
        "matched": r.matched, "charge": r.charge, "decision": r.decision, "tier": r.tier, "outcome": r.outcome,
        "action": r.action, "avg_price": r.avg_price, "fee": r.fee, "mode": r.mode,
    })
}

fn dump(db: &str, fp: &str, mode: &str) -> i32 {
    let l = match Ledger::open(db, fp, mode) {
        Ok(l) => l,
        Err(e) => {
            println!("{}", json!({"error": "open", "message": e.to_string()}));
            return 3;
        }
    };
    let ids = |rs: &[OrderRow]| rs.iter().map(|r| r.intent.clone()).collect::<Vec<_>>();
    let rv = l.restore_view().expect("restore_view");
    let out = json!({
        "meta": {"halt": l.halt().unwrap(), "mode": l.mode().unwrap(), "fingerprint": l.fingerprint().unwrap(),
                 "is_halted": l.is_halted().unwrap()},
        "rows": l.rows().unwrap().iter().map(row_json).collect::<Vec<_>>(),
        "settled": l.settled().unwrap().iter().map(|s| json!({
            "market": s.market, "close_ts": s.close_ts, "day": s.day, "result": s.result,
            "expiration_value": s.expiration_value, "pnl": s.pnl, "source": s.source, "at": s.at,
        })).collect::<Vec<_>>(),
        "active": ids(&l.active_rows().unwrap()),
        "restore": {"unsettled": ids(&rv.unsettled), "active": ids(&rv.active), "filled": ids(&rv.filled)},
        "events": l.events().unwrap().iter().map(|e| json!({
            "seq": e.seq, "at": e.at, "intent": e.intent, "kind": e.kind, "data": e.data,
        })).collect::<Vec<_>>(),
    });
    println!("{out}");
    0
}

fn crash(db: &str) -> i32 {
    let l = Ledger::open(db, "crash-fp", "live").expect("open");
    let mut out = std::io::stdout().lock();
    for i in 0u64.. {
        let id = format!("kp|KXBTC15M-CRASH{}|{}|up", i / 4, 1_800_000_000 + i);
        let it = json!({"intent": id, "ticker": format!("KXBTC15M-CRASH{}", i / 4), "side": "Up",
                        "ts": 1_800_000_000.0 + i as f64, "shares": 5, "limit": 0.5, "tier": "kplive",
                        "action": "buy", "pad": "x".repeat(2000)});
        l.insert_order(it.as_object().unwrap(), "live")
            .expect("insert");
        writeln!(out, "committed {id} PREPARING").unwrap();
        l.update_order(&id, "SUBMITTING", &[]).expect("submitting");
        writeln!(out, "committed {id} SUBMITTING").unwrap();
        out.flush().unwrap();
    }
    0
}

fn main() {
    let a: Vec<String> = std::env::args().collect();
    let code = match a.get(1).map(String::as_str) {
        Some("ops") if a.len() == 4 => run_ops(&a[2], &a[3]),
        Some("dump") if a.len() == 5 => dump(&a[2], &a[3], &a[4]),
        Some("crash") if a.len() == 3 => crash(&a[2]),
        _ => {
            eprintln!(
                "用法: journal-parity ops <db> <ops.json> | dump <db> <fingerprint> <mode> | crash <db>"
            );
            2
        }
    };
    std::process::exit(code);
}

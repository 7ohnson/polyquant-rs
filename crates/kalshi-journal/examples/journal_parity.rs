use std::io::Write;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::Arc;

use kalshi_core::pyfmt::{py_float_repr, py_round_n};
use kalshi_journal::{
    py_json_dumps, py_json_loads, JournalError, Ledger, OrderField, OrderRow, OrderStatus,
};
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

fn run_ops(db: &str, ops_path: &str) -> i32 {
    let ops = py_json_loads(&std::fs::read_to_string(ops_path).expect("读 ops")).expect("ops JSON");
    let ops: Vec<Value> = match ops {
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
                let st = s(op, "status");
                match OrderStatus::parse(st) {
                    Some(st) => l.update_order(s(op, "intent"), st, &kw),
                    None => Err(JournalError::BadInput(format!("状态 {st} 不在集合里"))),
                }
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
        if op.get("expect_error").and_then(Value::as_bool) == Some(true) {
            assert!(r.is_err(), "{name} 应当报错: {op}");
        } else {
            r.unwrap_or_else(|e| panic!("{name}: {e}"));
        }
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
    println!("{}", py_json_dumps(&out));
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
        l.update_order(&id, OrderStatus::Submitting, &[])
            .expect("submitting");
        writeln!(out, "committed {id} SUBMITTING").unwrap();
        out.flush().unwrap();
    }
    0
}

fn writer(db: &str, n: u64) -> i32 {
    let l = Ledger::open(db, "conc-fp", "live").expect("open");
    for i in 0..n {
        let id = format!("w{i:06}");
        let it = json!({"intent": id, "ticker": format!("KXBTC15M-W{}", i / 8), "side": "Down",
                        "ts": 1_800_000_000.0 + i as f64 * 0.1, "shares": 5, "limit": 0.42, "tier": "kplive",
                        "action": "buy"});
        l.insert_order(it.as_object().unwrap(), "live")
            .expect("insert");
        l.update_order(
            &id,
            OrderStatus::Filled,
            &[
                (OrderField::OrderId, json!(format!("o-{i}"))),
                (OrderField::Matched, json!(5)),
                (OrderField::AvgPrice, json!(0.41)),
                (OrderField::Fee, json!(0.09)),
                (OrderField::Charge, json!(py_round_n(5.0 * 0.41 + 0.09, 6))),
            ],
        )
        .expect("fill");
    }
    println!("done");
    0
}

fn repr_batch(inp: &str, out: &str) -> i32 {
    let mut o = String::new();
    for line in std::fs::read_to_string(inp).expect("读输入").lines() {
        let x = f64::from_bits(u64::from_str_radix(line.trim(), 16).expect("十六进制"));
        o.push_str(&format!(
            "{}\t{}\t{}\n",
            py_float_repr(x),
            py_float_repr(py_round_n(x, 4)),
            py_float_repr(py_round_n(x, 6))
        ));
    }
    std::fs::write(out, o).expect("写输出");
    0
}

fn json_batch(inp: &str, out: &str) -> i32 {
    let mut o = String::new();
    for line in std::fs::read_to_string(inp).expect("读输入").lines() {
        match py_json_loads(line) {
            Ok(v) => o.push_str(&py_json_dumps(&v)),
            Err(_) => o.push_str("ERR"),
        }
        o.push('\n');
    }
    std::fs::write(out, o).expect("写输出");
    0
}

fn main() {
    let a: Vec<String> = std::env::args().collect();
    let code = match a.get(1).map(String::as_str) {
        Some("ops") if a.len() == 4 => run_ops(&a[2], &a[3]),
        Some("dump") if a.len() == 5 => dump(&a[2], &a[3], &a[4]),
        Some("crash") if a.len() == 3 => crash(&a[2]),
        Some("writer") if a.len() == 4 => writer(&a[2], a[3].parse().expect("n")),
        Some("repr") if a.len() == 4 => repr_batch(&a[2], &a[3]),
        Some("jsonrt") if a.len() == 4 => json_batch(&a[2], &a[3]),
        _ => {
            eprintln!(
                "用法: journal-parity ops <db> <ops.json> | dump <db> <fp> <mode> | crash <db> | writer <db> <n> \
                 | repr <in> <out> | jsonrt <in> <out>"
            );
            2
        }
    };
    std::process::exit(code);
}

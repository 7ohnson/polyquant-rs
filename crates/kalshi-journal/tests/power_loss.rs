use std::collections::HashMap;
use std::io::{BufRead, BufReader, Write};
use std::process::{Command, Stdio};

use kalshi_journal::{Ledger, OrderStatus};
use serde_json::json;

const CHILD_ENV: &str = "KJ_CRASH_CHILD";

#[test]
fn crash_child() {
    let Ok(db) = std::env::var(CHILD_ENV) else {
        return;
    };
    let l = Ledger::open(&db, "crash-fp", "live").expect("open");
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
}

#[test]
fn sigkill_mid_write_keeps_committed_orders() {
    if std::env::var(CHILD_ENV).is_ok() {
        return;
    }
    let dir = std::env::temp_dir().join(format!("kalshi-journal-kill-{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&dir);
    std::fs::create_dir_all(&dir).unwrap();
    for round in 0..3 {
        let db = dir.join(format!("crash{round}.sqlite"));
        let mut child = Command::new(std::env::current_exe().unwrap())
            .args(["crash_child", "--exact", "--nocapture", "--test-threads=1"])
            .env(CHILD_ENV, &db)
            .stdout(Stdio::piped())
            .spawn()
            .unwrap();
        let mut seen: HashMap<String, String> = HashMap::new();
        let mut lines = BufReader::new(child.stdout.take().unwrap()).lines();
        let want = 150 + 37 * round;
        while seen.len() < want {
            let line = lines.next().expect("子进程提前退出").unwrap();
            let Some(rest) = line.strip_prefix("committed ") else {
                continue;
            };
            let mut it = rest.split(' ');
            let id = it.next().unwrap().to_string();
            let st = it.next().unwrap().to_string();
            seen.insert(id, st);
        }
        child.kill().unwrap();
        let status = child.wait().unwrap();
        assert!(!status.success());

        let l = Ledger::open(&db, "crash-fp", "live").unwrap();
        let ok: String = l
            .conn()
            .query_row("PRAGMA integrity_check", [], |r| r.get(0))
            .unwrap();
        assert_eq!(ok, "ok");
        let rows: HashMap<String, String> = l
            .rows()
            .unwrap()
            .into_iter()
            .map(|r| (r.intent, r.status))
            .collect();
        for (id, st) in &seen {
            let got = rows
                .get(id)
                .unwrap_or_else(|| panic!("已提交的单 {id} 丢了"));
            if st == "SUBMITTING" {
                assert_eq!(got, "SUBMITTING", "{id}");
            } else {
                assert!(got == "PREPARING" || got == "SUBMITTING", "{id} {got}");
            }
        }
        let active = l.active_rows().unwrap();
        assert_eq!(active.len(), rows.len(), "crash 子进程写的单全是在途单");
        assert_eq!(l.restore_view().unwrap().active.len(), rows.len());
        l.close().unwrap();
    }
    let _ = std::fs::remove_dir_all(&dir);
}

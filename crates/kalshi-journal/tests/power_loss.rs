use std::collections::HashMap;
use std::io::{BufRead, BufReader};
use std::process::{Command, Stdio};

use kalshi_journal::Ledger;

#[test]
fn sigkill_mid_write_keeps_committed_orders() {
    let dir = std::env::temp_dir().join(format!("kalshi-journal-kill-{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&dir);
    std::fs::create_dir_all(&dir).unwrap();
    let db = dir.join("crash.sqlite");
    for round in 0..3 {
        let mut child = Command::new(env!("CARGO_BIN_EXE_journal-parity"))
            .arg("crash")
            .arg(&db)
            .stdout(Stdio::piped())
            .spawn()
            .unwrap();
        let mut seen: HashMap<String, String> = HashMap::new();
        let mut lines = BufReader::new(child.stdout.take().unwrap()).lines();
        let want = 150 + 37 * round;
        while seen.len() < want {
            let line = lines.next().expect("子进程提前退出").unwrap();
            let mut it = line.split(' ');
            assert_eq!(it.next(), Some("committed"));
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
        assert_eq!(active.len(), rows.len(), "crash 工具写的单全是在途单");
        l.close().unwrap();
        let _ = std::fs::remove_file(&db);
        let _ = std::fs::remove_file(dir.join("crash.sqlite-wal"));
        let _ = std::fs::remove_file(dir.join("crash.sqlite-shm"));
    }
}

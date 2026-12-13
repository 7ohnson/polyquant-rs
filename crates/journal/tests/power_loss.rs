//! Kill a process that is writing orders and check that everything it reported as committed is still there.
//! The child is this same test binary, started again with an environment variable naming the ledger.

use journal::{JournalError, Ledger, OrderStatus};
use market::{Action, OrderIntent, Side};
use std::collections::HashMap;
use std::io::{BufRead, BufReader, Write};
use std::process::{Command, Stdio};

const CHILD_ENV: &str = "JOURNAL_CRASH_CHILD";

#[test]
fn crash_child() {
    let Ok(db) = std::env::var(CHILD_ENV) else {
        return;
    };
    let l = Ledger::open(&db, "crash").unwrap();
    let mut out = std::io::stdout().lock();
    for i in 0..=u64::MAX {
        let id = format!("order-{i}");
        let it = OrderIntent {
            id: id.clone(),
            market: format!("M{}", i / 4),
            asset: "BTC".into(),
            close_ts: 1_800_000_900,
            side: Side::Up,
            action: Action::Buy,
            shares: 5,
            limit: 0.5,
            ts: 1_800_000_000.0 + i as f64,
            rule: "x".repeat(2000),
            fair: 0.6,
        };
        l.insert_order(&it, 2.6).unwrap();
        writeln!(out, "committed {id} SUBMITTING").unwrap();
        l.update_order(
            &id,
            OrderStatus::Unknown,
            None,
            None,
            "unknown",
            &serde_json::Value::Null,
        )
        .unwrap();
        writeln!(out, "committed {id} UNKNOWN").unwrap();
        out.flush().unwrap();
    }
}

#[test]
fn killed_mid_write_keeps_every_committed_order() {
    if std::env::var(CHILD_ENV).is_ok() {
        return;
    }
    let dir = std::env::temp_dir().join(format!("journal-kill-{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&dir);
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
        while seen.len() < 100 + 37 * round {
            let line = lines.next().expect("child ended early").unwrap();
            // The test harness prints lines of its own, possibly in front of ours.
            if let Some((_, rest)) = line.split_once("committed ") {
                let (id, status) = rest.split_once(' ').unwrap();
                seen.insert(id.into(), status.into());
            }
        }
        #[cfg(unix)]
        assert!(matches!(
            Ledger::open(&db, "crash"),
            Err(JournalError::Locked(_))
        ));
        child.kill().unwrap();
        child.wait().unwrap();

        let l = Ledger::open(&db, "crash").expect("the lock dies with the process");
        let rows: HashMap<String, &str> = l
            .orders()
            .unwrap()
            .into_iter()
            .map(|r| (r.intent, r.status.as_str()))
            .collect();
        for (id, status) in &seen {
            let got = rows.get(id).unwrap_or_else(|| panic!("{id} is lost"));
            assert!(got == status || *got == "UNKNOWN", "{id}: {got}");
        }
        assert_eq!(l.active_orders().unwrap().len(), rows.len());
    }
    let _ = std::fs::remove_dir_all(&dir);
}

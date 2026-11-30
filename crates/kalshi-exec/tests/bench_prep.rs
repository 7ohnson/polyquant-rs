mod common;

use common::*;
use kalshi_exec::{Action, Side};
use kalshi_journal::PyNum;

fn pct(v: &mut [f64], q: f64) -> f64 {
    v.sort_by(|a, b| a.partial_cmp(b).unwrap());
    let i = ((v.len() as f64 - 1.0) * q).round() as usize;
    v[i]
}

#[tokio::test]
#[ignore]
async fn bench_prepare_fsync() {
    let n: usize = std::env::var("BENCH_N")
        .ok()
        .and_then(|s| s.parse().ok())
        .unwrap_or(200);
    let h = H::new(1.0e6, "bench-prep").await;
    let mut e = h.ready().await;
    let (mut prep, mut fin, mut ws) = (vec![], vec![], vec![]);
    for i in 0..n {
        let intent = format!("b{i}");
        let mk = format!("KXBTC15M-26NOV27{:04}-{}", i / 10, i % 10);
        let _ = e
            .submit(req(&intent, &mk, Side::Up, Action::Buy, PyNum::Int(1), 0.5))
            .await;
        let t = e.submit_timing(&intent).expect("过了 prepare");
        prep.push(t.prep_ms);
        fin.push(t.finish_ms);
        ws.push(t.wal_sync_ms);
    }
    let fmt = |v: &mut Vec<f64>| {
        format!(
            "中位 {:.2} ms / 90 分位 {:.2} ms / 最大 {:.2} ms",
            pct(v, 0.5),
            pct(v, 0.9),
            pct(v, 1.0)
        )
    };
    println!("BENCH n={n} dir={}", h.path.parent().unwrap().display());
    println!("BENCH prep_ms   {}", fmt(&mut prep));
    println!("BENCH finish_ms {}", fmt(&mut fin));
    println!("BENCH wal_sync_ms {}", fmt(&mut ws));
}

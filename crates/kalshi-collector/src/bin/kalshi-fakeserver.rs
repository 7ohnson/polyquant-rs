use clap::Parser;
use kalshi_collector::fake::{start, FakeCfg};
use std::sync::atomic::Ordering;
use std::sync::Arc;

#[derive(Parser)]
struct A {
    #[arg(long, default_value_t = 1500.0)]
    rate: f64,
    #[arg(long, default_value_t = 50.0)]
    trade_rate: f64,
    #[arg(long, default_value_t = 18080)]
    ws_port: u16,
    #[arg(long, default_value_t = 18081)]
    rest_port: u16,
    #[arg(long, default_value_t = 280.0)]
    close_in: f64,
    #[arg(long)]
    verify_key: Option<std::path::PathBuf>,
}

fn main() -> anyhow::Result<()> {
    let a = A::parse();
    let verify = match &a.verify_key {
        Some(p) => Some(Arc::new(kalshi_core::creds::load_signer(p)?)),
        None => None,
    };
    let cfg = FakeCfg {
        delta_rate: a.rate,
        trade_rate: a.trade_rate,
        close_ts: kalshi_collector::clock::wall_s() + a.close_in,
        verify,
        ..FakeCfg::default()
    };
    let rt = tokio::runtime::Builder::new_multi_thread()
        .worker_threads(2)
        .enable_all()
        .build()?;
    rt.block_on(async move {
        let s = start(cfg, a.ws_port, a.rest_port).await?;
        eprintln!("fake ws={} rest={}", s.ws_url(), s.rest_base());
        let mut last = 0;
        loop {
            tokio::time::sleep(std::time::Duration::from_secs(10)).await;
            let d = s.stats.deltas.load(Ordering::Relaxed);
            eprintln!(
                "deltas={d} (+{}/10s) frames={} conns={} auth_fail={}",
                d - last,
                s.stats.frames.load(Ordering::Relaxed),
                s.stats.ws_conns.load(Ordering::Relaxed),
                s.stats.auth_fail.load(Ordering::Relaxed)
            );
            last = d;
        }
    })
}

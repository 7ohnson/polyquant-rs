//! Local fake exchange for trying the recorder without an account:
//!
//! ```text
//! kalshi-fakeserver
//! kalshi-collector --env-file <any key> --rest-base http://127.0.0.1:18081 \
//!     --ws-url ws://127.0.0.1:18080/trade-api/ws/v2
//! ```

use clap::Parser;
use kalshi_core::fake::{start, FakeCfg};
use std::sync::atomic::Ordering;

#[derive(Parser)]
#[command(version, about = "Local fake Kalshi WebSocket and REST server")]
struct Args {
    /// Order book deltas per second over all markets.
    #[arg(long, default_value_t = 1500.0)]
    rate: f64,
    #[arg(long, default_value_t = 50.0)]
    trade_rate: f64,
    #[arg(long, default_value_t = 18080)]
    ws_port: u16,
    #[arg(long, default_value_t = 18081)]
    rest_port: u16,
    /// Seconds until the fake markets close.
    #[arg(long, default_value_t = 280.0)]
    close_in: f64,
}

#[tokio::main]
async fn main() -> anyhow::Result<()> {
    let a = Args::parse();
    let cfg = FakeCfg {
        delta_rate: a.rate,
        trade_rate: a.trade_rate,
        close_ts: kalshi_core::wall_s() + a.close_in,
        ..FakeCfg::default()
    };
    let s = start(cfg, a.ws_port, a.rest_port).await?;
    println!("ws   {}\nrest {}", s.ws_url(), s.rest_base());
    loop {
        tokio::time::sleep(std::time::Duration::from_secs(10)).await;
        println!(
            "deltas {} frames {} connections {}",
            s.stats.deltas.load(Ordering::Relaxed),
            s.stats.frames.load(Ordering::Relaxed),
            s.stats.ws_conns.load(Ordering::Relaxed)
        );
    }
}

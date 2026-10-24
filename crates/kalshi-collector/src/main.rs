use anyhow::{bail, Result};
use clap::Parser;
use kalshi_collector::collector::{Collector, Opts};
use kalshi_collector::run::{run, RunCfg};
use kalshi_core::backoff::Backoff;
use kalshi_core::creds::load_credentials;
use kalshi_core::rest::Rest;
use std::path::PathBuf;
use std::sync::Arc;
use std::time::Duration;

#[derive(Parser, Debug)]
#[command(version, about = "Kalshi KXBTC15M / KXETH15M 只读采集器(不下单)")]
struct Args {
    #[arg(long, default_value = "data/kalshi")]
    data_dir: PathBuf,
    #[arg(long)]
    env_file: Option<PathBuf>,
    #[arg(long)]
    key_file: Option<PathBuf>,
    #[arg(long, value_parser = ["demo", "prod"])]
    env: Option<String>,
    #[arg(long, default_value = "BTC,ETH")]
    coins: String,
    #[arg(long, default_value_t = 300.0)]
    raw_trem_max: f64,
    #[arg(long)]
    orderbook_trem_max: Option<f64>,
    #[arg(long, default_value = "none", value_parser = ["none", "deflate"])]
    ws_compression: String,
    #[arg(long, default_value_t = 280.0)]
    raw_day_budget_mb: f64,
    #[arg(long)]
    raw_budget_major_mb: Option<f64>,
    #[arg(long)]
    raw_budget_alt_mb: Option<f64>,
    #[arg(long, default_value = "cfbenchmarks_value_5hz,cfbenchmarks_value")]
    index_channels: String,
    #[arg(long, default_value = "INFO")]
    log_level: String,
    #[arg(long, default_value_t = 6)]
    gzip_level: u32,
    #[arg(long, hide = true)]
    rest_base: Option<String>,
    #[arg(long, hide = true)]
    ws_url: Option<String>,
    #[arg(long, hide = true, default_value_t = 60.0)]
    health_interval: f64,
}

fn main() {
    if let Err(e) = real_main() {
        eprintln!("{e:#}");
        std::process::exit(1);
    }
}

fn real_main() -> Result<()> {
    let a = Args::parse();
    let filter = tracing_subscriber::EnvFilter::try_new(a.log_level.to_lowercase())
        .unwrap_or_else(|_| tracing_subscriber::EnvFilter::new("info"));
    tracing_subscriber::fmt()
        .with_env_filter(filter)
        .with_target(false)
        .with_ansi(std::io::IsTerminal::is_terminal(&std::io::stderr()))
        .with_writer(std::io::stderr)
        .init();
    let creds = load_credentials(
        a.env_file.as_deref(),
        a.env.as_deref(),
        a.key_file.as_deref(),
    )?;
    let (rest_base, ws_url) = kalshi_core::hosts(&creds.env).expect("env 已校验");
    let rest_base = a.rest_base.clone().unwrap_or_else(|| rest_base.to_string());
    let ws_url = a.ws_url.clone().unwrap_or_else(|| ws_url.to_string());
    tracing::info!(
        "env={} key_id=...{} key_type={} data={} json={}",
        creds.env,
        creds.key_id_tail(),
        creds.signer.kind(),
        a.data_dir.display(),
        kalshi_collector::collector::JSON_LIB
    );
    if a.ws_compression == "deflate" {
        tracing::warn!("--ws-compression deflate 未实现,按 none 运行");
    }
    let coins: Vec<String> = a
        .coins
        .split(',')
        .map(|c| c.trim().to_uppercase())
        .filter(|c| !c.is_empty())
        .collect();
    if coins.is_empty()
        || coins
            .iter()
            .any(|c| kalshi_core::index_of_coin(c).is_none())
    {
        bail!("[配置错] --coins 只支持 [\"BTC\", \"ETH\", \"SOL\", \"XRP\", \"DOGE\"]");
    }
    let series: Vec<String> = kalshi_core::SERIES
        .iter()
        .filter(|(_, c)| coins.iter().any(|x| x == c))
        .map(|(s, _)| s.to_string())
        .collect();
    let opts = Opts {
        data_dir: a.data_dir.clone(),
        raw_trem_max_s: a.raw_trem_max,
        raw_day_budget_mb: a.raw_day_budget_mb,
        raw_budget_major_mb: a.raw_budget_major_mb,
        raw_budget_alt_mb: a.raw_budget_alt_mb,
        orderbook_trem_max_s: a.orderbook_trem_max,
        series: series.clone(),
        max_markets: 4 * series.len(),
        index_ids: coins
            .iter()
            .filter_map(|c| kalshi_core::index_of_coin(c))
            .map(str::to_string)
            .collect(),
        index_channels: a
            .index_channels
            .split(',')
            .filter(|c| !c.is_empty())
            .map(str::to_string)
            .collect(),
        health_interval_s: a.health_interval,
        gzip_level: a.gzip_level.min(9),
        ..Opts::default()
    };
    let signer = Arc::new(creds.signer);
    let rest = Rest::new(&rest_base, Some((creds.key_id.clone(), signer.clone())))?;
    let cfg = RunCfg {
        ws_url,
        key_id: creds.key_id.clone(),
        signer,
        rest: Some(rest),
        connect_timeout: Duration::from_secs(10),
        backoff: Backoff::default(),
        ping_every: Duration::from_secs(20),
    };
    let env = creds.env.clone();
    let rt = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()?;
    rt.block_on(async move {
        let c = Collector::new(opts, &env);
        let stop = async {
            use tokio::signal::unix::{signal, SignalKind};
            let mut term = signal(SignalKind::terminate()).expect("SIGTERM handler");
            tokio::select! {
                _ = term.recv() => {}
                _ = tokio::signal::ctrl_c() => {}
            }
        };
        run(c, cfg, stop).await
    })
}

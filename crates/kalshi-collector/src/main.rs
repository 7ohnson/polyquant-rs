//! Records Kalshi 15-minute crypto markets. Needs an API key for the WebSocket and never places an order.

use anyhow::{bail, Result};
use clap::Parser;
use kalshi_collector::collector::{Collector, Opts};
use kalshi_collector::run::{run, RunCfg};
use kalshi_core::backoff::Backoff;
use kalshi_core::creds::load_credentials;
use kalshi_core::rest::Rest;
use std::path::PathBuf;
use std::time::Duration;

#[derive(Parser, Debug)]
#[command(version, about)]
struct Args {
    #[arg(long, default_value = "data/kalshi")]
    data_dir: PathBuf,
    /// File with KALSHI_API_KEY_ID and KALSHI_PRIVATE_KEY_PATH, mode 0600. Default:
    /// $CREDENTIALS_DIRECTORY/kalshi.env, as set up by systemd LoadCredential.
    #[arg(long)]
    env_file: Option<PathBuf>,
    #[arg(long, value_parser = ["demo", "prod"], default_value = "prod")]
    env: String,
    /// BTC, ETH, SOL, XRP, DOGE
    #[arg(long, value_delimiter = ',', default_value = "BTC,ETH")]
    assets: Vec<String>,
    /// Record books and trades only in the last N seconds before each close. 0 records everything.
    #[arg(long, default_value_t = 0.0)]
    last_seconds: f64,
    /// Drop market frames once the files of a UTC day exceed this. Index and snapshots continue.
    #[arg(long, default_value_t = 2048.0)]
    day_budget_mb: f64,
    /// 0 to 9
    #[arg(long, default_value_t = 6, value_parser = clap::value_parser!(u32).range(0..=9))]
    gzip_level: u32,
    /// Override the REST base URL, for the fake server.
    #[arg(long, hide = true)]
    rest_base: Option<String>,
    /// Override the WebSocket URL, for the fake server.
    #[arg(long, hide = true)]
    ws_url: Option<String>,
}

#[tokio::main(flavor = "current_thread")]
async fn main() -> Result<()> {
    let a = Args::parse();
    tracing_subscriber::fmt()
        .with_env_filter(
            tracing_subscriber::EnvFilter::try_from_default_env()
                .unwrap_or_else(|_| "info".into())
                // These log whole frames and headers, the signed login included.
                .add_directive("tungstenite=warn".parse()?)
                .add_directive("tokio_tungstenite=warn".parse()?)
                .add_directive("hyper=warn".parse()?),
        )
        .with_target(false)
        .with_writer(std::io::stderr)
        .init();
    let mut series = Vec::new();
    for asset in &a.assets {
        match kalshi_core::series_of_coin(&asset.trim().to_uppercase()) {
            Some(s) if !series.iter().any(|x| x == s) => series.push(s.to_string()),
            Some(_) => {}
            None => bail!("unknown asset '{asset}', supported: BTC, ETH, SOL, XRP, DOGE"),
        }
    }
    let creds = load_credentials(a.env_file.as_deref())?;
    creds.check_env(&a.env)?;
    let (rest_base, ws_url) = kalshi_core::hosts(&a.env).expect("checked by clap");
    tracing::info!(
        "environment {}, key ...{} ({}), writing to {}",
        a.env,
        creds.key_id_tail(),
        creds.signer.kind(),
        a.data_dir.display()
    );
    let cfg = RunCfg {
        rest: Some(Rest::new(
            a.rest_base.as_deref().unwrap_or(rest_base),
            None,
        )?),
        ws_url: a.ws_url.unwrap_or_else(|| ws_url.to_string()),
        creds,
        connect_timeout: Duration::from_secs(10),
        backoff: Backoff::default(),
        ping_every: Duration::from_secs(20),
    };
    let opts = Opts {
        data_dir: a.data_dir,
        series,
        last_seconds: a.last_seconds,
        day_budget_mb: a.day_budget_mb,
        gzip_level: a.gzip_level,
        ..Opts::default()
    };
    let stop = async {
        use tokio::signal::unix::{signal, SignalKind};
        let mut term = signal(SignalKind::terminate()).expect("SIGTERM handler");
        tokio::select! {
            _ = term.recv() => {}
            _ = tokio::signal::ctrl_c() => {}
        }
    };
    run(Collector::new(opts, &a.env), cfg, stop).await
}

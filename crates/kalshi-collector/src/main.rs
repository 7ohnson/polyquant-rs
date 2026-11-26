use anyhow::{bail, Result};
use clap::parser::ValueSource;
use clap::{CommandFactory, FromArgMatches, Parser};
use kalshi_collector::collector::{Collector, Opts};
use kalshi_collector::ladder::{check_cli, prepare_dir, CliIn, LadderCfg};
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
    #[arg(long)]
    ladder_series: Option<String>,
    #[arg(long)]
    max_markets: Option<usize>,
    #[arg(long, default_value_t = 30.0)]
    ladder_poll_secs: f64,
    #[arg(long, default_value_t = 0.02)]
    ladder_lo: f64,
    #[arg(long, default_value_t = 0.98)]
    ladder_hi: f64,
    #[arg(long, default_value_t = 3)]
    ladder_pad: usize,
    #[arg(long, default_value_t = 40)]
    ladder_max_per_event: usize,
    #[arg(long)]
    self_prune_days: Option<u32>,
    #[arg(long)]
    alarm_notify_env: Option<PathBuf>,
    #[arg(long, default_value = "采集程序")]
    alarm_name: String,
    #[arg(long)]
    alarm_off: bool,
    #[arg(long, default_value_t = 60.0)]
    alarm_window_mins: f64,
    #[arg(long, default_value_t = 10.0)]
    alarm_loss_pct: f64,
    #[arg(long, default_value_t = 180.0)]
    alarm_silence_secs: f64,
    #[arg(long, default_value_t = 120.0)]
    alarm_remind_mins: f64,
    #[arg(long, default_value_t = 10.0)]
    alarm_recover_mins: f64,
    #[arg(long)]
    alarm_test_send: bool,
}

fn main() {
    if let Err(e) = real_main() {
        eprintln!("{e:#}");
        std::process::exit(1);
    }
}

fn real_main() -> Result<()> {
    let m = Args::command().get_matches();
    let a = Args::from_arg_matches(&m).unwrap_or_else(|e| e.exit());
    let coins_explicit = m.value_source("coins") == Some(ValueSource::CommandLine);
    let data_dir_explicit = m.value_source("data_dir") == Some(ValueSource::CommandLine);
    let ladder = check_cli(&CliIn {
        ladder_series: a.ladder_series.as_deref(),
        coins_explicit,
        data_dir: data_dir_explicit.then_some(a.data_dir.as_path()),
        self_prune_days: a.self_prune_days,
        max_markets: a.max_markets,
        poll_s: a.ladder_poll_secs,
        lo: a.ladder_lo,
        hi: a.ladder_hi,
        pad: a.ladder_pad,
        max_per_event: a.ladder_max_per_event,
    })?;
    let filter = tracing_subscriber::EnvFilter::try_new(a.log_level.to_lowercase())
        .unwrap_or_else(|_| tracing_subscriber::EnvFilter::new("info"));
    tracing_subscriber::fmt()
        .with_env_filter(filter)
        .with_target(false)
        .with_ansi(std::io::IsTerminal::is_terminal(&std::io::stderr()))
        .with_writer(std::io::stderr)
        .init();
    if a.alarm_test_send {
        let Some(p) = a.alarm_notify_env.clone() else {
            bail!("--alarm-test-send 需要 --alarm-notify-env");
        };
        let text = kalshi_collector::alarm::Alarm::test_text(
            &a.alarm_name,
            kalshi_collector::clock::wall_s(),
        );
        let rt = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()?;
        rt.block_on(kalshi_collector::alarm::send_feishu(&p, &text))?;
        println!("测试提醒已发出");
        return Ok(());
    }
    let alarm_cfg = (!a.alarm_off).then(|| kalshi_collector::alarm::AlarmCfg {
        name: a.alarm_name.clone(),
        window_s: a.alarm_window_mins * 60.0,
        loss_ratio: a.alarm_loss_pct / 100.0,
        silence_s: a.alarm_silence_secs,
        remind_s: a.alarm_remind_mins * 60.0,
        recover_s: a.alarm_recover_mins * 60.0,
        min_samples: kalshi_collector::alarm::min_samples_for(
            a.alarm_window_mins * 60.0,
            a.health_interval,
        ),
        ..Default::default()
    });
    let alarm_env = a.alarm_notify_env.clone();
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
    let opts = match ladder {
        None => opts,
        Some(ls) => {
            let mut index_ids: Vec<String> = Vec::new();
            for (_, c) in &ls {
                let i = kalshi_core::index_of_coin(c)
                    .expect("check_cli 已校验")
                    .to_string();
                if !index_ids.contains(&i) {
                    index_ids.push(i);
                }
            }
            prepare_dir(&a.data_dir, &ls, kalshi_collector::clock::wall_s())?;
            let max_total = a.max_markets.unwrap_or(96);
            let lc = LadderCfg {
                series: ls.clone(),
                poll_s: a.ladder_poll_secs,
                lo: a.ladder_lo,
                hi: a.ladder_hi,
                pad: a.ladder_pad,
                max_per_event: a.ladder_max_per_event,
                max_total,
                linger_s: opts.linger_s,
                self_prune_days: a.self_prune_days.unwrap_or(0),
            };
            tracing::info!("阶梯模式:{lc:?}");
            Opts {
                series: ls.iter().map(|(s, _)| s.clone()).collect(),
                max_markets: max_total.saturating_mul(2),
                index_ids,
                ladder: Some(lc),
                ..opts
            }
        }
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
        let mut c = Collector::new(opts, &env);
        if let Some(ac) = alarm_cfg {
            let n: Box<dyn kalshi_collector::alarm::Notify> = match alarm_env {
                Some(p) => {
                    match kalshi_collector::alarm::load_feishu(&p) {
                        Ok(_) => tracing::info!("采集报警:飞书配置可读"),
                        Err(e) => tracing::error!(
                            "采集报警:飞书配置不可用,报警只会记日志直到修好(录制不受影响):{e}"
                        ),
                    }
                    Box::new(kalshi_collector::alarm::FeishuNotifier::spawn(p))
                }
                None => Box::new(kalshi_collector::alarm::LogOnly),
            };
            tracing::info!("采集报警:{ac:?}");
            c.alarm = Some(kalshi_collector::alarm::Alarm::new(
                ac,
                n,
                kalshi_collector::clock::wall_s(),
            ));
        }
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

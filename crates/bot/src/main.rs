use anyhow::{bail, ensure, Context, Result};
use bot::config::Config;
use bot::driver::{wall_now, Clock, Driver, Gw};
use bot::paper::PaperGateway;
use bot::{synth, tape};
use clap::{Args, Parser, Subcommand, ValueEnum};
use journal::{Fill, Ledger, Manual};
use market::{Event, Gateway};
use poly_core::rest::{Account, Clob, Gamma, CLOB_URL, GAMMA_URL};
use poly_core::{feed as poly_feed, Interval};
use std::future::Future;
use std::io::Write;
use std::path::{Path, PathBuf};
use std::pin::Pin;
use std::time::Duration;
use strategy::Engine;
use tokio::sync::mpsc;

#[derive(Parser)]
#[command(
    version,
    about = "Automated trading of short-dated crypto contracts on Kalshi and Polymarket"
)]
struct Cli {
    #[command(subcommand)]
    cmd: Cmd,
}

#[derive(Subcommand)]
enum Cmd {
    /// Write a synthetic tape, so that everything can be tried offline.
    Synth {
        #[arg(long)]
        out: PathBuf,
        #[arg(long, default_value_t = 96)]
        markets: u32,
        #[arg(long, default_value_t = 1)]
        seed: u64,
    },
    /// Run the strategy over a recorded tape with simulated fills.
    Replay {
        #[arg(long)]
        tape: PathBuf,
        #[arg(long)]
        config: PathBuf,
        /// Keep the resulting ledger here. Without it a temporary one is used.
        #[arg(long)]
        ledger: Option<PathBuf>,
        /// Append one JSON line per decision.
        #[arg(long)]
        log: Option<PathBuf>,
    },
    /// Trade live market data with simulated money. Needs no account.
    Paper(Run),
    /// Trade with real money (or on the Kalshi demo exchange).
    Live {
        #[command(flatten)]
        run: Run,
        /// Kalshi only: the demo exchange or the real one. Polymarket has no demo.
        #[arg(long, value_enum, default_value = "demo")]
        env: Env,
        /// Required whenever real money is at stake.
        #[arg(long)]
        real_money: bool,
    },
    /// Validate config and credentials and read the balance. Sends no order.
    Check {
        #[arg(long, value_enum)]
        venue: VenueArg,
        #[arg(long)]
        config: PathBuf,
        #[arg(long)]
        env_file: Option<PathBuf>,
        #[arg(long, value_enum, default_value = "demo")]
        env: Env,
    },
    /// Show positions, unfinished orders, halt state and recent events of a ledger.
    Status {
        #[arg(long)]
        ledger: PathBuf,
    },
    /// Stop a running bot from opening new orders. Takes effect on its next decision.
    Halt {
        #[arg(long)]
        ledger: PathBuf,
        #[arg(long)]
        reason: String,
    },
    /// Let trading resume after a halt. Refused while any order is unresolved.
    ClearHalt {
        #[arg(long)]
        ledger: PathBuf,
        #[arg(long)]
        reason: String,
    },
    /// Record what the exchange's own order page says about an order the bot could not settle.
    Resolve {
        #[arg(long)]
        ledger: PathBuf,
        #[arg(long)]
        intent: String,
        /// Contracts matched, 0 if none.
        #[arg(long)]
        shares: f64,
        #[arg(long, default_value_t = 0.0)]
        price: f64,
        #[arg(long, default_value_t = 0.0)]
        fee: f64,
        #[arg(long)]
        order_id: Option<String>,
        #[arg(long)]
        reason: String,
    },
}

#[derive(Args)]
struct Run {
    #[arg(long, value_enum)]
    venue: VenueArg,
    #[arg(long)]
    config: PathBuf,
    /// Credentials, see deploy/*.env.example. Optional for paper trading.
    #[arg(long)]
    env_file: Option<PathBuf>,
    /// Default: data/<mode>-<venue>.sqlite
    #[arg(long)]
    ledger: Option<PathBuf>,
    /// Record everything the strategy sees into this directory, for replay.
    #[arg(long)]
    record: Option<PathBuf>,
    /// Append one JSON line per decision.
    #[arg(long)]
    log: Option<PathBuf>,
    /// Stop after this many seconds.
    #[arg(long)]
    seconds: Option<u64>,
}

#[derive(Clone, Copy, PartialEq, ValueEnum)]
enum VenueArg {
    Kalshi,
    Polymarket,
}

impl VenueArg {
    fn name(self) -> &'static str {
        match self {
            VenueArg::Kalshi => "kalshi",
            VenueArg::Polymarket => "polymarket",
        }
    }
}

#[derive(Clone, Copy, PartialEq, ValueEnum)]
enum Env {
    Demo,
    Prod,
}

impl Env {
    fn name(self) -> &'static str {
        match self {
            Env::Demo => "demo",
            Env::Prod => "prod",
        }
    }
}

type Feed = Pin<Box<dyn Future<Output = Result<()>>>>;

#[tokio::main(flavor = "current_thread")]
async fn main() -> Result<()> {
    let filter =
        tracing_subscriber::EnvFilter::try_from_default_env().unwrap_or_else(|_| "info".into());
    tracing_subscriber::fmt()
        .with_env_filter(bot::quiet_wire(filter))
        .with_writer(std::io::stderr)
        .with_ansi(std::io::IsTerminal::is_terminal(&std::io::stderr()))
        .init();
    match Cli::parse().cmd {
        Cmd::Synth { out, markets, seed } => {
            let mut w = tape::TapeWriter::create(&out)?;
            for ev in synth::tape(markets, seed) {
                w.write(&ev)?;
            }
            w.finish()?;
            println!("{markets} synthetic markets written to {}", out.display());
            Ok(())
        }
        Cmd::Replay {
            tape,
            config,
            ledger,
            log,
        } => replay(&tape, &config, ledger, log).await,
        Cmd::Paper(run) => paper(run).await,
        Cmd::Live {
            run,
            env,
            real_money,
        } => live(run, env, real_money).await,
        Cmd::Check {
            venue,
            config,
            env_file,
            env,
        } => check(venue, &config, env_file.as_deref(), env).await,
        Cmd::Status { ledger } => status(&Ledger::attach(ledger)?),
        Cmd::Halt { ledger, reason } => {
            ensure!(!reason.trim().is_empty(), "give a reason");
            let l = Ledger::attach(ledger)?;
            l.latch_halt(&format!("operator: {reason}"), serde_json::Value::Null)?;
            println!("halted: {}", l.halt()?.unwrap_or_default());
            Ok(())
        }
        Cmd::ClearHalt { ledger, reason } => {
            match Ledger::attach(ledger)?.clear_halt(&reason)? {
                Some(was) => println!("cleared: {was}"),
                None => println!("there was no halt"),
            }
            Ok(())
        }
        Cmd::Resolve {
            ledger,
            intent,
            shares,
            price,
            fee,
            order_id,
            reason,
        } => {
            let found = if shares == 0.0 {
                Manual::NotFilled
            } else {
                Manual::Filled {
                    fill: Fill {
                        shares,
                        avg_px: price,
                        fee,
                    },
                    order_id,
                }
            };
            let s = Ledger::attach(ledger)?.resolve_order(&intent, &found, &reason)?;
            println!("{intent} is now {}", s.as_str());
            Ok(())
        }
    }
}

fn log_file(path: Option<PathBuf>) -> Result<Option<Box<dyn Write>>> {
    let Some(p) = path else { return Ok(None) };
    let f = std::fs::File::options()
        .create(true)
        .append(true)
        .open(&p)
        .with_context(|| p.display().to_string())?;
    Ok(Some(Box::new(f)))
}

async fn replay(
    tape: &Path,
    config: &Path,
    ledger: Option<PathBuf>,
    log: Option<PathBuf>,
) -> Result<()> {
    let cfg = Config::load(config)?;
    let mut events = tape::read(tape)?.peekable();
    let start = match events.peek() {
        Some(Ok(e)) => e.recv_ns().div_euclid(1_000_000_000),
        Some(Err(_)) => return Err(events.next().unwrap().unwrap_err()),
        None => bail!("{} is empty", tape.display()),
    };
    let temp = ledger.is_none();
    let db = ledger.unwrap_or_else(|| {
        std::env::temp_dir().join(format!("polyquant-replay-{}.sqlite", std::process::id()))
    });
    ensure!(
        !db.exists(),
        "{} exists; a replay needs a fresh ledger",
        db.display()
    );
    let gw = PaperGateway::open(&db, "replay", cfg.paper.latency_ms, cfg.paper.balance_usd)?;
    let engine = Engine::new(cfg.strategy, start)?;
    let mut d = Driver::new(engine, cfg.risk, Gw::Paper(gw), Clock::Tape).with_log(log_file(log)?);
    d.gw.recover().await?;
    let mut last = start;
    for ev in events {
        let ev = ev?;
        last = last.max(ev.recv_ns().div_euclid(1_000_000_000));
        d.on_event(ev).await?;
    }
    // Let orders and results still in the pipe land.
    d.advance(last + 2).await?;
    d.stats.print(&d.gw.account(last as f64)?);
    drop(d);
    if temp {
        for ext in ["", "-wal", "-shm", ".lock"] {
            let _ = std::fs::remove_file(format!("{}{ext}", db.display()));
        }
    }
    Ok(())
}

fn poly_interval(cfg: &Config) -> Result<Interval> {
    Interval::parse(&format!("{}m", cfg.interval_min)).with_context(|| {
        format!(
            "Polymarket has no {}-minute contracts here",
            cfg.interval_min
        )
    })
}

fn kalshi_feed(cfg: &Config, env: Env) -> Result<kalshi_core::feed::FeedCfg> {
    ensure!(
        cfg.interval_min == 15,
        "Kalshi lists 15-minute contracts, the config asks for {}",
        cfg.interval_min
    );
    kalshi_core::feed::FeedCfg::new(&cfg.assets, env.name())
}

fn settlement_index(account: &Account) -> Result<poly_feed::IndexSource> {
    Ok(poly_feed::IndexSource::Settlement {
        url: poly_core::index::INDEX_WS.into(),
        api: account.api().clone(),
        chainlink_key: account.creds().chainlink_key.clone().context(
            "CHAINLINK_API_KEY is missing. The markets settle on that index, and trading money on \
             another one is not supported",
        )?,
    })
}

async fn poly_account(env_file: Option<&Path>) -> Result<Account> {
    let file = env_file.context("--env-file is required")?;
    let creds = poly_core::creds::Creds::load(file).map_err(anyhow::Error::msg)?;
    Ok(Account::connect(Clob::new(CLOB_URL), creds).await?)
}

fn poly_run(cfg: &Config, index: poly_feed::IndexSource, tx: mpsc::Sender<Event>) -> Result<Feed> {
    let (assets, interval) = (cfg.assets.clone(), poly_interval(cfg)?);
    Ok(Box::pin(async move {
        poly_feed::run(poly_feed::Config::new(index), assets, interval, tx)
            .await
            .map_err(anyhow::Error::msg)
    }))
}

fn ledger_path(run: &Run, mode: &str) -> Result<PathBuf> {
    let p = run
        .ledger
        .clone()
        .unwrap_or_else(|| format!("data/{mode}-{}.sqlite", run.venue.name()).into());
    if let Some(d) = p.parent().filter(|d| !d.as_os_str().is_empty()) {
        std::fs::create_dir_all(d).with_context(|| d.display().to_string())?;
    }
    Ok(p)
}

/// Bounded, so a stuck bot cannot eat the memory. Busy books reach a few hundred events a second.
const QUEUE: usize = 65_536;

async fn paper(run: Run) -> Result<()> {
    let cfg = Config::load(&run.config)?;
    let (tx, rx) = mpsc::channel(QUEUE);
    let mut keyless = false;
    let feed: Feed = match (run.venue, &run.env_file) {
        (VenueArg::Kalshi, Some(f)) => {
            let creds = kalshi_core::creds::load_credentials(Some(f))?;
            let fc = kalshi_feed(&cfg, Env::Prod)?;
            Box::pin(kalshi_core::feed::run(fc, creds, tx))
        }
        (VenueArg::Kalshi, None) => {
            keyless = true;
            let fc = kalshi_feed(&cfg, Env::Prod)?;
            let assets = cfg.assets.clone();
            Box::pin(async move {
                tokio::try_join!(
                    kalshi_core::feed::run_keyless(fc, tx.clone()),
                    kalshi_core::spot::run(&assets, kalshi_core::spot::COINBASE_WS, tx),
                )?;
                Ok(())
            })
        }
        (VenueArg::Polymarket, Some(f)) => {
            let account = poly_account(Some(f)).await?;
            poly_run(&cfg, settlement_index(&account)?, tx)?
        }
        (VenueArg::Polymarket, None) => poly_run(&cfg, poly_feed::Config::public().index, tx)?,
    };
    if run.env_file.is_none() {
        tracing::warn!(
            "no --env-file: using a public spot price instead of the settlement index, fine for a trial only"
        );
    }
    let gw = PaperGateway::open(
        &ledger_path(&run, "paper")?,
        &format!("paper/{}", run.venue.name()),
        cfg.paper.latency_ms,
        cfg.paper.balance_usd,
    )?;
    let gw = settle_missed(run.venue, gw).await?;
    session(run, cfg, Gw::Paper(gw), feed, rx, keyless).await
}

/// Markets that closed while the process was down never show up in the feed again. The live gateways ask for
/// their results themselves.
async fn settle_missed(venue: VenueArg, mut gw: PaperGateway) -> Result<PaperGateway> {
    gw.recover().await?;
    let kalshi = kalshi_core::hosts("prod").context("no such environment")?.0;
    let kalshi = kalshi_core::rest::Rest::new(kalshi, None)?;
    let gamma = Gamma::new(GAMMA_URL);
    for m in gw.ledger().open_markets()? {
        if m.close_ts as f64 > wall_now() {
            continue;
        }
        let result = match venue {
            VenueArg::Kalshi => kalshi_core::feed::settlement(&kalshi, &m.market).await?,
            VenueArg::Polymarket => gamma.market(&m.market).await?.and_then(|g| g.result()),
        };
        match result {
            Some(result) => gw.observe(&Event::Settled {
                recv_ns: (wall_now() * 1e9) as i64,
                market: m.market,
                result,
            })?,
            None => tracing::warn!(market = m.market, "no result yet, restart later to book it"),
        }
    }
    Ok(gw)
}

async fn live(run: Run, env: Env, real_money: bool) -> Result<()> {
    let cfg = Config::load(&run.config)?;
    let real = run.venue == VenueArg::Polymarket || env == Env::Prod;
    ensure!(
        real_money == real,
        if real {
            "this trades real money: repeat the command with --real-money"
        } else {
            "--real-money was given, but the demo exchange is selected (--env prod)"
        }
    );
    let (tx, rx) = mpsc::channel(QUEUE);
    let (gw, feed) = match run.venue {
        VenueArg::Kalshi => {
            let creds = kalshi_core::creds::load_credentials(run.env_file.as_deref())?;
            creds.check_env(env.name())?;
            let (base, _) = kalshi_core::hosts(env.name()).context("no such environment")?;
            let db = ledger_path(&run, &format!("live-{}", env.name()))?;
            let ledger = Ledger::open(db, &format!("live/kalshi/{}", env.name()))?;
            let auth = (creds.key_id.clone(), creds.signer.clone());
            let rest = kalshi_core::rest::Rest::new(base, Some(auth))?;
            let gw = kalshi_exec::KalshiGateway::new(rest, ledger, Default::default())?;
            let feed: Feed = Box::pin(kalshi_core::feed::run(kalshi_feed(&cfg, env)?, creds, tx));
            (Gw::Kalshi(gw), feed)
        }
        VenueArg::Polymarket => {
            let account = poly_account(run.env_file.as_deref()).await?;
            let funder = poly_core::sign::checksum(&account.creds().funder);
            let ledger = Ledger::open(
                ledger_path(&run, "live")?,
                &format!("live/polymarket/{funder}"),
            )?;
            let feed = poly_run(&cfg, settlement_index(&account)?, tx)?;
            let gamma = Gamma::new(GAMMA_URL);
            let gw = poly_exec::PolyGateway::new(account, gamma, ledger, Default::default());
            (Gw::Polymarket(gw), feed)
        }
    };
    tracing::warn!(
        venue = run.venue.name(),
        real_money,
        max_order_usd = cfg.risk.max_order_usd,
        max_exposure_usd = cfg.risk.max_exposure_usd,
        "live trading"
    );
    session(run, cfg, gw, feed, rx, false).await
}

/// The live loop, the same for paper and real money.
async fn session(
    run: Run,
    cfg: Config,
    gw: Gw,
    mut feed: Feed,
    mut rx: mpsc::Receiver<Event>,
    keyless: bool,
) -> Result<()> {
    let start = wall_now().ceil() as i64;
    let tape = match &run.record {
        Some(dir) => Some(tape::TapeWriter::create(
            &dir.join(format!("{}-{start}.jsonl.gz", run.venue.name())),
        )?),
        None => None,
    };
    let mut d = Driver::new(Engine::new(cfg.strategy, start)?, cfg.risk, gw, Clock::Wall)
        .with_tape(tape)
        .with_log(log_file(run.log)?);
    d.gw.recover().await?;
    if let Some(h) = d.gw.account(wall_now())?.halted {
        tracing::error!(
            "trading is halted: {h}. See `polyquant status` and `polyquant clear-halt`"
        );
    }
    let mut stop = std::pin::pin!(stop_signal(run.seconds));
    let ended = loop {
        // Just after the second, so that what arrived during it is in the queue.
        let now = wall_now();
        let wait = (now + 1.0).floor() + 0.02 - now;
        tokio::select! {
            biased;
            _ = &mut stop => break Ok(()),
            r = &mut feed => break Err(match r {
                Ok(()) => anyhow::anyhow!("the feed stopped"),
                Err(e) => e.context("feed"),
            }),
            Some(ev) = rx.recv() => handle(&mut d, ev, keyless).await?,
            _ = tokio::time::sleep(Duration::from_secs_f64(wait)) => {}
        }
        // The feed runs on this thread and only fills the queue while this loop waits.
        while let Ok(ev) = rx.try_recv() {
            handle(&mut d, ev, keyless).await?;
        }
        let now = wall_now();
        if now.fract() >= 0.02 {
            d.advance(now.floor() as i64).await?;
        }
    };
    d.gw.shutdown().await?;
    d.finish_tape()?;
    d.stats.print(&d.gw.account(wall_now())?);
    ended
}

async fn handle(d: &mut Driver, mut ev: Event, keyless: bool) -> Result<()> {
    if let (true, Event::Market { meta, .. }) = (keyless, &mut ev) {
        // The published strike is an average of the settlement index. Against another price source the
        // constant difference would look like an edge, so the engine derives the strike from that source.
        meta.strike = None;
    }
    d.on_event(ev).await
}

async fn stop_signal(seconds: Option<u64>) {
    let limit = async {
        match seconds {
            Some(s) => tokio::time::sleep(Duration::from_secs(s)).await,
            None => std::future::pending().await,
        }
    };
    #[cfg(unix)]
    let term = async {
        use tokio::signal::unix::{signal, SignalKind};
        match signal(SignalKind::terminate()) {
            Ok(mut s) => {
                s.recv().await;
            }
            Err(_) => std::future::pending().await,
        }
    };
    #[cfg(not(unix))]
    let term = std::future::pending::<()>();
    tokio::select! {
        _ = limit => {}
        _ = term => {}
        _ = tokio::signal::ctrl_c() => {}
    }
}

async fn check(venue: VenueArg, config: &Path, env_file: Option<&Path>, env: Env) -> Result<()> {
    let cfg = Config::load(config)?;
    println!("config            ok");
    match venue {
        VenueArg::Kalshi => {
            kalshi_feed(&cfg, env)?;
            let creds = kalshi_core::creds::load_credentials(env_file)?;
            creds.check_env(env.name())?;
            println!(
                "credentials       ok, key ending in {}",
                creds.key_id_tail()
            );
            let (base, _) = kalshi_core::hosts(env.name()).context("no such environment")?;
            let rest = kalshi_core::rest::Rest::new(base, Some((creds.key_id, creds.signer)))?;
            // The gateway is the one place that knows how to read a balance, and it needs a ledger.
            let db = std::env::temp_dir().join(format!("polyquant-check-{}", std::process::id()));
            let ledger = Ledger::open(&db, "check")?;
            let mut gw = kalshi_exec::KalshiGateway::new(rest, ledger, Default::default())?;
            let balance = gw.balance().await;
            drop(gw);
            for ext in ["", "-wal", "-shm", ".lock"] {
                let _ = std::fs::remove_file(format!("{}{ext}", db.display()));
            }
            println!("balance           {:.2} USD on {}", balance?, env.name());
        }
        VenueArg::Polymarket => {
            poly_interval(&cfg)?;
            let account = poly_account(env_file).await?;
            println!("credentials       ok");
            let c = account.collateral().await?;
            println!("balance           {:.2} pUSD", c.amount);
            if c.allowances.values().all(|a| *a < cfg.risk.max_order_usd) {
                println!("allowance         MISSING: approve the exchange contracts by trading once on the website");
            }
            if account.closed_only().await? {
                println!("account           CLOSED-ONLY: this account may not open positions");
            }
            match settlement_index(&account) {
                Ok(_) => println!("settlement index  key present"),
                Err(e) => println!("settlement index  {e}"),
            }
        }
    }
    println!("no order was sent");
    Ok(())
}

fn status(l: &Ledger) -> Result<()> {
    let a = l.account(wall_now())?;
    println!("halted            {}", a.halted.as_deref().unwrap_or("no"));
    println!("open exposure     {:.2} USD", a.exposure_usd);
    println!(
        "P&L               {:+.2} today, {:+.2} total",
        a.day_pnl, a.total_pnl
    );
    for o in l.active_orders()? {
        println!(
            "active order      {} {} {} {} @ {}",
            o.intent,
            o.status.as_str(),
            o.shares,
            o.side.as_str(),
            o.limit
        );
    }
    for u in l.unresolved()? {
        println!("needs you         {u}");
    }
    println!("\nlast events");
    for e in l.recent_events(15)? {
        println!(
            "  {:.0} {:<20} {} {}",
            e.at,
            e.kind,
            e.intent.as_deref().unwrap_or("-"),
            e.data
        );
    }
    Ok(())
}

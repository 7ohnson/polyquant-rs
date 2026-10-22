use clap::Parser;
use std::path::PathBuf;

#[derive(Parser)]
#[command(about = "Kalshi midband + C1 交易进程(第二阶段,尚未实现)")]
struct A {
    #[arg(long, default_value = "shadow", value_parser = ["shadow", "live"])]
    mode: String,
    #[arg(long, default_value = "config/runner.example.json")]
    config: PathBuf,
    #[arg(long)]
    profile: Option<String>,
}

fn main() -> anyhow::Result<()> {
    let a = A::parse();
    let c = kalshi_strategy::config::Config::load(&a.config)?;
    let p = c.profile(a.profile.as_deref())?;
    eprintln!(
        "config={} profile={} {:?}",
        c.version,
        a.profile.as_deref().unwrap_or(&c.default_profile),
        p
    );
    eprintln!(
        "kalshi-runner --mode {} 尚未实现(第二阶段);未连网、未下单",
        a.mode
    );
    std::process::exit(2);
}

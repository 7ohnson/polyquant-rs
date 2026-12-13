//! Print the live public feed. No key needed.
//!
//! `cargo run -p poly-core --example watch -- BTC,ETH 15m 60`   (assets, 5m or 15m, seconds)

use market::{Event, Side};
use poly_core::{feed, Interval};
use std::time::Duration;

#[tokio::main]
async fn main() -> Result<(), String> {
    tracing_subscriber::fmt()
        .with_writer(std::io::stderr)
        .init();
    let arg = |n, default: &str| std::env::args().nth(n).unwrap_or(default.into());
    let assets = arg(1, "BTC").split(',').map(str::to_string).collect();
    let interval = Interval::parse(&arg(2, "15m")).ok_or("interval must be 5m or 15m")?;
    let secs = arg(3, "60").parse().map_err(|_| "bad number of seconds")?;
    let (tx, mut rx) = tokio::sync::mpsc::channel(1024);
    let print = async {
        while let Some(e) = rx.recv().await {
            match e {
                Event::Book {
                    market,
                    book,
                    exch_ms,
                    recv_ns,
                } => println!(
                    "book   {market} bid {:?} ask {:?} levels {}/{} lag {} ms",
                    book.best_bid(Side::Up).map(|l| l.px),
                    book.best_ask(Side::Up).map(|l| l.px),
                    book.up_bids.len(),
                    book.down_bids.len(),
                    recv_ns / 1_000_000 - exch_ms.unwrap_or(0),
                ),
                other => println!("{other:?}"),
            }
        }
    };
    tokio::select! {
        r = feed::run(feed::Config::public(), assets, interval, tx) => r,
        _ = print => Ok(()),
        _ = tokio::time::sleep(Duration::from_secs(secs)) => Ok(()),
    }
}

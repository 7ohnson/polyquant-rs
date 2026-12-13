//! Kalshi protocol layer: signing, credentials, REST, WebSocket, order book, settlement index, live feed.
//!
//! [`feed::run`] (API key) and [`feed::run_keyless`] (paper trading) turn all of it into a stream of
//! `market::Event`. [`spot`] supplies a public index substitute for the keyless case.

pub mod backoff;
pub mod book;
pub mod creds;
pub mod discover;
pub mod fake;
pub mod feed;
pub mod fixed;
pub mod index;
pub mod market;
pub mod parse;
pub mod rest;
pub mod sign;
pub mod spot;
pub mod ws;

/// REST path prefix. The signed message contains it, without the query string.
pub const API: &str = "/trade-api/v2";
/// WebSocket path, signed as `timestamp + "GET" + WS_PATH`.
pub const WS_PATH: &str = "/trade-api/ws/v2";

/// Environment name to (REST base, WebSocket URL).
pub fn hosts(env: &str) -> Option<(&'static str, &'static str)> {
    match env {
        "prod" => Some((
            "https://external-api.kalshi.com",
            "wss://external-api-ws.kalshi.com/trade-api/ws/v2",
        )),
        "demo" => Some((
            "https://external-api.demo.kalshi.co",
            "wss://external-api-ws.demo.kalshi.co/trade-api/ws/v2",
        )),
        _ => None,
    }
}

/// (series, asset, CF Benchmarks index id) of every supported 15-minute market.
pub const SERIES: [(&str, &str, &str); 5] = [
    ("KXBTC15M", "BTC", "BRTI"),
    ("KXETH15M", "ETH", "ETHUSD_RTI"),
    ("KXSOL15M", "SOL", "SOLUSD_RTI"),
    ("KXXRP15M", "XRP", "XRPUSD_RTI"),
    ("KXDOGE15M", "DOGE", "DOGEUSD_RTI"),
];

pub fn index_of_coin(coin: &str) -> Option<&'static str> {
    SERIES.iter().find(|s| s.1 == coin).map(|s| s.2)
}

pub fn series_of_coin(coin: &str) -> Option<&'static str> {
    SERIES.iter().find(|s| s.1 == coin).map(|s| s.0)
}

/// Falls back to the series name itself for a series that is not in [`SERIES`].
pub fn coin_of_series(series: &str) -> &str {
    SERIES
        .iter()
        .find(|s| s.0 == series)
        .map(|s| s.1)
        .unwrap_or(series)
}

pub const MARKET_CHANNELS: [&str; 3] = ["orderbook_delta", "trade", "ticker"];
pub const INDEX_CHANNELS: [&str; 2] = ["cfbenchmarks_value_5hz", "cfbenchmarks_value"];

/// Wall clock in nanoseconds since the Unix epoch.
pub fn wall_ns() -> i64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map(|d| d.as_nanos() as i64)
        .unwrap_or(0)
}

/// Wall clock in Unix seconds.
pub fn wall_s() -> f64 {
    wall_ns() as f64 / 1e9
}

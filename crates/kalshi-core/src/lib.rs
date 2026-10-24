pub mod backoff;
pub mod book;
pub mod creds;
pub mod fixed;
pub mod index;
pub mod market;
pub mod parse;
pub mod pyfmt;
pub mod rest;
pub mod sign;
pub mod snapshot;
pub mod ws;

pub const API: &str = "/trade-api/v2";
pub const WS_PATH: &str = "/trade-api/ws/v2";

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

pub const SERIES: [(&str, &str); 5] = [
    ("KXBTC15M", "BTC"),
    ("KXETH15M", "ETH"),
    ("KXSOL15M", "SOL"),
    ("KXXRP15M", "XRP"),
    ("KXDOGE15M", "DOGE"),
];

pub const DEFAULT_SERIES: [&str; 2] = ["KXBTC15M", "KXETH15M"];

pub fn index_of_coin(coin: &str) -> Option<&'static str> {
    match coin {
        "BTC" => Some("BRTI"),
        "ETH" => Some("ETHUSD_RTI"),
        "SOL" => Some("SOLUSD_RTI"),
        "XRP" => Some("XRPUSD_RTI"),
        "DOGE" => Some("DOGEUSD_RTI"),
        _ => None,
    }
}

pub fn coin_of_series(series: &str) -> &str {
    SERIES
        .iter()
        .find(|(s, _)| *s == series)
        .map(|(_, c)| *c)
        .unwrap_or(series)
}

pub const MARKET_CHANNELS: [&str; 3] = ["orderbook_delta", "trade", "ticker"];
pub const INDEX_CHANNELS: [&str; 2] = ["cfbenchmarks_value_5hz", "cfbenchmarks_value"];

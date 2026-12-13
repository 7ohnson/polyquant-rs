//! Polymarket protocol layer: EIP-712 order signing, API auth, CLOB and Gamma REST, WebSockets, live feed.
//!
//! [`feed::run`] turns the public endpoints into a stream of `market::Event`. Orders are built with
//! [`amounts`] and [`sign`] and sent with [`rest::Account`]; the order state machine lives in `poly-exec`.

pub mod amounts;
pub mod book;
pub mod creds;
#[doc(hidden)]
pub mod fake;
pub mod feed;
pub mod index;
pub mod rest;
pub mod sign;

/// Length of an up/down market.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Interval {
    M5,
    M15,
}

impl Interval {
    pub fn parse(s: &str) -> Option<Self> {
        match s {
            "5m" => Some(Self::M5),
            "15m" => Some(Self::M15),
            _ => None,
        }
    }
    pub fn as_str(self) -> &'static str {
        match self {
            Self::M5 => "5m",
            Self::M15 => "15m",
        }
    }
    pub fn secs(self) -> i64 {
        match self {
            Self::M5 => 300,
            Self::M15 => 900,
        }
    }
}

/// Wall clock in nanoseconds since the Unix epoch.
pub fn now_ns() -> i64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map_or(0, |d| d.as_nanos() as i64)
}

/// Polymarket sends numbers as JSON numbers in some places and as strings in others.
pub fn num(v: &serde_json::Value) -> Option<f64> {
    let n = match v {
        serde_json::Value::String(s) => s.parse().ok()?,
        v => v.as_f64()?,
    };
    n.is_finite().then_some(n)
}

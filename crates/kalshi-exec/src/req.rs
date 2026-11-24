use kalshi_core::pyfmt::py_round_n;
use kalshi_journal::{py_json_dumps, PyNum};
use serde_json::{Map, Value};
use sha1::{Digest, Sha1};

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Side {
    Up,
    Down,
}

impl Side {
    pub fn as_str(self) -> &'static str {
        match self {
            Side::Up => "Up",
            Side::Down => "Down",
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Action {
    Buy,
    Sell,
}

impl Action {
    pub fn as_str(self) -> &'static str {
        match self {
            Action::Buy => "buy",
            Action::Sell => "sell",
        }
    }
}

#[derive(Debug, Clone, PartialEq)]
pub struct OrderReq {
    pub intent: String,
    pub ticker: String,
    pub side: Side,
    pub action: Action,
    pub shares: PyNum,
    pub limit: f64,
    pub tier: String,
    pub coin: String,
    pub close_ts: f64,
    pub ts: f64,
    pub decision: Map<String, Value>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct InvalidReq(pub String);

impl std::fmt::Display for InvalidReq {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "下单请求不合格: {}", self.0)
    }
}

impl std::error::Error for InvalidReq {}

pub const CORE_KEYS: [&str; 10] = [
    "intent", "ticker", "coin", "side", "action", "tier", "shares", "limit", "ts", "close_ts",
];

pub const MAX_SHARES: f64 = 1_000_000.0;

fn ticker_ok(t: &str) -> bool {
    !t.is_empty()
        && t.len() <= 128
        && t.bytes()
            .all(|b| b.is_ascii_alphanumeric() || b == b'-' || b == b'_' || b == b'.')
}

impl OrderReq {
    pub fn validate(&self) -> Result<(), InvalidReq> {
        let bad = |m: String| Err(InvalidReq(m));
        if self.intent.is_empty() {
            return bad("意图号为空".into());
        }
        if !ticker_ok(&self.ticker) {
            return bad(format!("ticker 不合格: {:?}", self.ticker));
        }
        if self.tier.is_empty() {
            return bad("档名为空".into());
        }
        let n = self.shares.as_f64();
        if !n.is_finite() || n <= 0.0 || n > MAX_SHARES {
            return bad(format!("张数 {n} 不在 (0, {MAX_SHARES}]"));
        }
        if ((n * 100.0).round() - n * 100.0).abs() > 1e-6 {
            return bad(format!("张数 {n} 不是 0.01 的整数倍"));
        }
        let p = self.limit;
        if !p.is_finite() || !(0.01..=0.99).contains(&p) {
            return bad(format!("限价 {p} 不在 [0.01, 0.99]"));
        }
        if ((p * 1e4).round() - p * 1e4).abs() > 1e-6 {
            return bad(format!("限价 {p} 超过四位小数"));
        }
        if !self.ts.is_finite() || !self.close_ts.is_finite() {
            return bad("决策时刻或收盘时刻非有限".into());
        }
        if let Some(k) = self
            .decision
            .keys()
            .find(|k| CORE_KEYS.contains(&k.as_str()))
        {
            return bad(format!("决策 JSON 的键 {k} 与固定键重名"));
        }
        Ok(())
    }

    pub fn intent_json(&self) -> Map<String, Value> {
        let mut m = Map::new();
        m.insert("intent".into(), Value::String(self.intent.clone()));
        m.insert("ticker".into(), Value::String(self.ticker.clone()));
        m.insert("coin".into(), Value::String(self.coin.clone()));
        m.insert("side".into(), Value::String(self.side.as_str().into()));
        m.insert("action".into(), Value::String(self.action.as_str().into()));
        m.insert("tier".into(), Value::String(self.tier.clone()));
        m.insert(
            "shares".into(),
            match self.shares {
                PyNum::Int(i) => Value::from(i),
                PyNum::Float(x) => Value::from(x),
            },
        );
        m.insert("limit".into(), Value::from(self.limit));
        m.insert("ts".into(), Value::from(self.ts));
        m.insert("close_ts".into(), Value::from(self.close_ts));
        for (k, v) in &self.decision {
            m.insert(k.clone(), v.clone());
        }
        m
    }

    pub fn client_order_id(&self) -> String {
        client_order_id(&self.intent)
    }

    pub fn body(&self) -> Vec<u8> {
        order_body(
            &self.ticker,
            self.side,
            self.action,
            self.shares.as_f64(),
            self.limit,
            &self.client_order_id(),
        )
    }
}

const NAMESPACE_URL: [u8; 16] = [
    0x6b, 0xa7, 0xb8, 0x11, 0x9d, 0xad, 0x11, 0xd1, 0x80, 0xb4, 0x00, 0xc0, 0x4f, 0xd4, 0x30, 0xc8,
];

pub fn client_order_id(intent: &str) -> String {
    let mut h = Sha1::new();
    h.update(NAMESPACE_URL);
    h.update(intent.as_bytes());
    let d = h.finalize();
    let mut b = [0u8; 16];
    b.copy_from_slice(&d[..16]);
    b[6] = (b[6] & 0x0f) | 0x50;
    b[8] = (b[8] & 0x3f) | 0x80;
    let hex: String = b.iter().map(|x| format!("{x:02x}")).collect();
    format!(
        "{}-{}-{}-{}-{}",
        &hex[0..8],
        &hex[8..12],
        &hex[12..16],
        &hex[16..20],
        &hex[20..32]
    )
}

pub fn yes_price(side: Side, limit: f64) -> f64 {
    match side {
        Side::Up => limit,
        Side::Down => py_round_n(1.0 - limit, 4),
    }
}

pub fn book_side(side: Side, action: Action) -> &'static str {
    match (action, side) {
        (Action::Buy, Side::Up) | (Action::Sell, Side::Down) => "bid",
        (Action::Buy, Side::Down) | (Action::Sell, Side::Up) => "ask",
    }
}

pub fn order_body(
    ticker: &str,
    side: Side,
    action: Action,
    shares: f64,
    limit: f64,
    client_id: &str,
) -> Vec<u8> {
    let mut m = Map::new();
    m.insert("ticker".into(), Value::String(ticker.into()));
    m.insert("client_order_id".into(), Value::String(client_id.into()));
    m.insert("side".into(), Value::String(book_side(side, action).into()));
    m.insert("count".into(), Value::String(format!("{shares:.2}")));
    m.insert(
        "price".into(),
        Value::String(format!("{:.4}", yes_price(side, limit))),
    );
    m.insert(
        "time_in_force".into(),
        Value::String("immediate_or_cancel".into()),
    );
    m.insert(
        "self_trade_prevention_type".into(),
        Value::String("taker_at_cross".into()),
    );
    m.insert("cancel_order_on_pause".into(), Value::Bool(true));
    if action == Action::Sell {
        m.insert("reduce_only".into(), Value::Bool(true));
    }
    py_json_dumps(&Value::Object(m)).into_bytes()
}

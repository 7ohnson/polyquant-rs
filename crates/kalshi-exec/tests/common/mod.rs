//! A fake exchange on loopback, a clock moved by hand, and helpers. Keys are generated per test.

use journal::{Ledger, OrderRow, OrderStatus};
use kalshi_core::rest::Rest;
use kalshi_core::sign::{Signer, H_KEY, H_SIG, H_TS};
use kalshi_exec::{Clock, ExecConfig, KalshiGateway};
use market::{Action, Gateway, OrderIntent, Outcome, Side};
use serde_json::{json, Value};
use std::collections::{HashMap, VecDeque};
use std::path::PathBuf;
use std::sync::atomic::{AtomicU32, Ordering};
use std::sync::{Arc, Mutex, MutexGuard};
use std::time::Duration;
use tokio::io::{AsyncBufReadExt, AsyncReadExt, AsyncWriteExt, BufReader};
use tokio::net::{TcpListener, TcpStream};

pub const T0: f64 = 1_800_000_000.0;
pub const CLOSE: f64 = T0 + 600.0;
pub const MK: &str = "KXBTC15M-TEST-15";
const KEY_ID: &str = "fake-key-id";

pub struct ManualClock(Mutex<(f64, f64)>);

impl ManualClock {
    pub fn advance(&self, s: f64) {
        let mut t = self.0.lock().unwrap();
        t.0 += s;
        t.1 += s;
    }
    pub fn set_wall_back(&self, s: f64) {
        self.0.lock().unwrap().0 -= s;
    }
}

impl Clock for ManualClock {
    fn wall(&self) -> f64 {
        self.0.lock().unwrap().0
    }
    fn mono(&self) -> f64 {
        self.0.lock().unwrap().1
    }
}

/// What the exchange does with the next create request. The default is a full fill at the limit.
pub enum Script {
    Partial(f64),
    /// Fill at this YES price instead of the limit.
    FillAt(f64),
    /// Match this much and leave the rest working.
    Rest(f64),
    /// Process the order (or not) and never answer.
    Silent {
        accepted: bool,
    },
    /// Process the order, then answer this instead.
    Answer(u16, String),
    /// Refuse with this answer; no order is created.
    Refuse(u16, String),
}

#[derive(Clone)]
pub struct ExOrder {
    pub id: String,
    pub cid: String,
    pub ticker: String,
    pub bid: bool,
    pub yes: f64,
    pub count: f64,
    pub filled: f64,
    pub resting: bool,
}

impl ExOrder {
    fn fee(&self) -> f64 {
        0.07 * self.yes * (1.0 - self.yes) * self.filled
    }
    fn json(&self) -> Value {
        let per = if self.bid { self.yes } else { 1.0 - self.yes };
        let status = match (self.resting, self.filled > 0.0) {
            (true, _) => "resting",
            (false, true) => "executed",
            (false, false) => "canceled",
        };
        let left = if self.resting {
            self.count - self.filled
        } else {
            0.0
        };
        json!({"order_id": self.id, "client_order_id": self.cid, "ticker": self.ticker, "status": status,
               "fill_count_fp": format!("{:.2}", self.filled), "remaining_count_fp": format!("{left:.2}"),
               "taker_fill_cost_dollars": format!("{:.6}", per * self.filled),
               "taker_fees_dollars": format!("{:.6}", self.fee())})
    }
}

#[derive(Default)]
pub struct State {
    pub scripts: VecDeque<Script>,
    /// (method and path prefix, status, body): answers that replace the real one, each used once.
    pub overrides: Vec<(String, u16, String)>,
    pub orders: Vec<ExOrder>,
    pub results: HashMap<String, Value>,
    /// "METHOD /path?query" of every request.
    pub log: Vec<String>,
    pub bodies: Vec<Value>,
    /// Status of each order's ledger row at the moment its request arrived.
    pub ledger_at_send: Vec<Option<OrderStatus>>,
    pub ledger: PathBuf,
    /// Lists leave orders out.
    pub list_lags: bool,
    /// Cancels are accepted but do nothing.
    pub cancel_stuck: bool,
    pub page_size: usize,
    pub fixed_order_id: Option<String>,
}

impl State {
    pub fn count(&self, prefix: &str) -> usize {
        self.log.iter().filter(|l| l.starts_with(prefix)).count()
    }
    pub fn creates(&self) -> usize {
        self.count("POST")
    }
    pub fn override_next(&mut self, what: &str, status: u16, body: &str) {
        self.overrides.push((what.into(), status, body.into()));
    }

    /// `None` means: keep the client waiting.
    fn answer(&mut self, method: &str, target: &str, body: &str) -> Option<(u16, String)> {
        let full = format!("{method} {}", target.trim_start_matches(kalshi_core::API));
        self.log.push(full.clone());
        if let Some(i) = self.overrides.iter().position(|o| full.starts_with(&o.0)) {
            let (_, status, body) = self.overrides.remove(i);
            return Some((status, body));
        }
        let (path, query) = full.split_once('?').unwrap_or((&full, ""));
        let q = |k: &str| {
            query
                .split('&')
                .find_map(|p| p.strip_prefix(&format!("{k}=")))
                .unwrap_or("")
                .to_string()
        };
        let ok = |v: Value| Some((200, v.to_string()));
        if method == "POST" {
            return self.create(&serde_json::from_str(body).unwrap());
        }
        if let Some(id) = path.strip_prefix("DELETE /portfolio/events/orders/") {
            assert!(!q("market_ticker").is_empty());
            let stuck = self.cancel_stuck;
            return match self.orders.iter_mut().find(|o| o.id == id) {
                Some(o) => {
                    o.resting &= stuck;
                    ok(json!({"order_id": id}))
                }
                None => Some((404, r#"{"code":"not_found"}"#.into())),
            };
        }
        if let Some(id) = path.strip_prefix("GET /portfolio/orders/") {
            return match self.orders.iter().find(|o| o.id == id) {
                Some(o) => ok(json!({"order": o.json()})),
                None => Some((404, r#"{"code":"not_found"}"#.into())),
            };
        }
        if let Some(t) = path.strip_prefix("GET /markets/") {
            let m = self.results.get(t).cloned();
            return ok(json!({"market": m.unwrap_or(json!({"ticker": t, "result": ""}))}));
        }
        let mine = self.orders.iter().filter(|o| o.ticker == q("ticker"));
        match path {
            "GET /portfolio/orders" => {
                let all: Vec<Value> = mine.map(ExOrder::json).collect();
                let from: usize = q("cursor").parse().unwrap_or(0);
                let to = (from + self.page_size).min(all.len());
                let next = if to < all.len() {
                    to.to_string()
                } else {
                    String::new()
                };
                let items = if self.list_lags { &[] } else { &all[from..to] };
                ok(json!({"orders": items, "cursor": next}))
            }
            "GET /portfolio/fills" => {
                // Two trades per order, so that adding them up matters.
                let half = |o: &ExOrder| {
                    json!({"order_id": o.id, "count_fp": format!("{:.2}", o.filled / 2.0),
                           "fee_cost": format!("{:.6}", o.fee() / 2.0)})
                };
                let items: Vec<Value> = mine.flat_map(|o| [half(o), half(o)]).collect();
                ok(json!({"fills": items, "cursor": ""}))
            }
            "GET /portfolio/balance" => ok(json!({"balance": 12345, "balance_dollars": "123.45"})),
            _ => Some((404, r#"{"code":"no_route"}"#.into())),
        }
    }

    fn create(&mut self, b: &Value) -> Option<(u16, String)> {
        let cid = b["client_order_id"].as_str().unwrap().to_string();
        let row = Ledger::attach(&self.ledger)
            .unwrap()
            .active_orders()
            .unwrap()
            .into_iter()
            .find(|r| kalshi_exec::client_order_id(&r.intent) == cid);
        self.ledger_at_send.push(row.map(|r| r.status));
        self.bodies.push(b.clone());
        let script = self.scripts.pop_front();
        match &script {
            Some(Script::Refuse(s, body)) => return Some((*s, body.clone())),
            Some(Script::Silent { accepted: false }) => return None,
            _ => {}
        }
        if self.orders.iter().any(|o| o.cid == cid) {
            return Some((409, r#"{"error":{"code":"order_already_exists"}}"#.into()));
        }
        let f = |k: &str| b[k].as_str().unwrap().parse::<f64>().unwrap();
        let mut o = ExOrder {
            id: format!("x{}", self.orders.len() + 1),
            cid,
            ticker: b["ticker"].as_str().unwrap().into(),
            bid: b["side"] == "bid",
            yes: f("price"),
            count: f("count"),
            filled: f("count"),
            resting: false,
        };
        match script {
            Some(Script::Partial(n)) => o.filled = n,
            Some(Script::FillAt(p)) => o.yes = p,
            Some(Script::Rest(n)) => (o.filled, o.resting) = (n, true),
            _ => {}
        }
        self.orders.push(o.clone());
        let trunc4 = |x: f64| format!("{:.4}", (x * 1e4 + 1e-6).floor() / 1e4);
        let mut a = json!({"order_id": self.fixed_order_id.clone().unwrap_or(o.id.clone()),
                           "client_order_id": o.cid, "fill_count": format!("{:.2}", o.filled),
                           "remaining_count": if o.resting { format!("{:.2}", o.count - o.filled) } else { "0.00".into() }});
        if o.filled > 0.0 {
            a["average_fill_price"] = json!(trunc4(o.yes));
            a["average_fee_paid"] = json!(trunc4(o.fee() / o.filled));
        }
        match script {
            Some(Script::Silent { .. }) => None,
            Some(Script::Answer(s, body)) => Some((s, body)),
            _ => Some((201, a.to_string())),
        }
    }
}

async fn serve(mut c: TcpStream, st: Arc<Mutex<State>>, key: Arc<Signer>) -> std::io::Result<()> {
    let (r, mut w) = c.split();
    let mut r = BufReader::new(r);
    loop {
        let mut line = String::new();
        if r.read_line(&mut line).await? == 0 {
            return Ok(());
        }
        let mut it = line.split(' ');
        let (method, target) = (
            it.next().unwrap().to_string(),
            it.next().unwrap().to_string(),
        );
        let mut h: HashMap<String, String> = HashMap::new();
        loop {
            let mut l = String::new();
            r.read_line(&mut l).await?;
            let Some((k, v)) = l.trim_end().split_once(": ") else {
                break;
            };
            h.insert(k.to_uppercase(), v.into());
        }
        let n = h.get("CONTENT-LENGTH").map_or(0, |v| v.parse().unwrap());
        let mut body = vec![0; n];
        r.read_exact(&mut body).await?;
        let signed = h.get(H_KEY).is_some_and(|k| k == KEY_ID)
            && key.verify(&h[H_TS], &method, &target, &h[H_SIG]);
        let a = if signed {
            let body = String::from_utf8(body).unwrap();
            st.lock().unwrap().answer(&method, &target, &body)
        } else {
            Some((401, "{}".into()))
        };
        let Some((status, text)) = a else {
            return std::future::pending().await;
        };
        let extra = if status == 429 {
            "Retry-After: 3\r\n"
        } else {
            ""
        };
        let head = format!(
            "HTTP/1.1 {status} X\r\nContent-Length: {}\r\n{extra}\r\n",
            text.len()
        );
        w.write_all((head + &text).as_bytes()).await?;
    }
}

pub struct H {
    pub clock: Arc<ManualClock>,
    pub dir: PathBuf,
    st: Arc<Mutex<State>>,
    base: String,
    key: Arc<Signer>,
}

impl Drop for H {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.dir);
    }
}

impl H {
    pub async fn new() -> H {
        static N: AtomicU32 = AtomicU32::new(0);
        let n = N.fetch_add(1, Ordering::Relaxed);
        let dir = std::env::temp_dir().join(format!("kalshi-exec-{}-{n}", std::process::id()));
        let _ = std::fs::remove_dir_all(&dir);
        let key = ed25519_dalek::SigningKey::generate(&mut rand::rngs::OsRng);
        let key = Arc::new(Signer::Ed25519(Box::new(key)));
        let st = Arc::new(Mutex::new(State {
            page_size: 1000,
            ledger: dir.join("ledger.sqlite"),
            ..State::default()
        }));
        let lis = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let base = format!("http://{}", lis.local_addr().unwrap());
        let (s, k) = (st.clone(), key.clone());
        tokio::spawn(async move {
            while let Ok((c, _)) = lis.accept().await {
                tokio::spawn(serve(c, s.clone(), k.clone()));
            }
        });
        H {
            clock: Arc::new(ManualClock(Mutex::new((T0, 1000.0)))),
            dir,
            st,
            base,
            key,
        }
    }

    pub fn ex(&self) -> MutexGuard<'_, State> {
        self.st.lock().unwrap()
    }

    pub fn script(&self, s: Script) {
        self.ex().scripts.push_back(s);
    }

    pub fn ledger(&self) -> Ledger {
        Ledger::open(self.dir.join("ledger.sqlite"), "test").unwrap()
    }

    /// The operator's view, beside a running gateway.
    pub fn operator(&self) -> Ledger {
        Ledger::attach(self.dir.join("ledger.sqlite")).unwrap()
    }

    /// A gateway that has not recovered yet.
    pub fn start(&self) -> KalshiGateway {
        let rest = Rest::new(&self.base, Some((KEY_ID.into(), self.key.clone()))).unwrap();
        let cfg = ExecConfig {
            timeout: Duration::from_millis(250),
            ..ExecConfig::default()
        };
        KalshiGateway::with_clock(rest, self.ledger(), cfg, self.clock.clone()).unwrap()
    }

    pub async fn ready(&self) -> KalshiGateway {
        let mut g = self.start();
        g.recover().await.unwrap();
        g
    }

    /// Ticks once a second for `s` seconds.
    pub async fn run(&self, g: &mut KalshiGateway, s: u32) -> Vec<market::Settlement> {
        let mut out = Vec::new();
        for _ in 0..s {
            self.clock.advance(1.0);
            out.extend(g.tick(self.clock.wall()).await.unwrap());
        }
        out
    }

    pub fn buy(&self, id: &str, side: Side, shares: u32, limit: f64) -> OrderIntent {
        OrderIntent {
            id: id.into(),
            market: MK.into(),
            asset: "BTC".into(),
            close_ts: CLOSE as i64,
            side,
            action: Action::Buy,
            shares,
            limit,
            ts: self.clock.wall(),
            rule: "test".into(),
            fair: 0.5,
        }
    }

    pub fn sell(&self, id: &str, side: Side, shares: u32, limit: f64) -> OrderIntent {
        OrderIntent {
            action: Action::Sell,
            ..self.buy(id, side, shares, limit)
        }
    }

    /// What the files on disk contain, to search for secrets.
    pub fn disk(&self) -> String {
        let mut out = String::new();
        for f in std::fs::read_dir(&self.dir).unwrap() {
            let bytes = std::fs::read(f.unwrap().path()).unwrap();
            out.push_str(&String::from_utf8_lossy(&bytes));
        }
        out
    }

    pub fn key_id(&self) -> &'static str {
        KEY_ID
    }
}

pub fn row(g: &KalshiGateway, id: &str) -> OrderRow {
    g.ledger().order(id).unwrap().expect("row exists")
}

pub fn halt(g: &KalshiGateway) -> Option<String> {
    g.ledger().halt().unwrap()
}

pub fn near(a: f64, b: f64) {
    assert!((a - b).abs() < 1e-6, "{a} != {b}");
}

/// The order is over and matched this much.
pub fn assert_done(o: &Outcome, want: f64) {
    match o {
        Outcome::Done { shares, .. } if *shares == want => {}
        _ => panic!("{o:?}, wanted {want} filled"),
    }
}

pub fn assert_rejected(o: &Outcome, part: &str) {
    match o {
        Outcome::Rejected { reason } if reason.contains(part) => {}
        _ => panic!("{o:?}, wanted a rejection with {part:?}"),
    }
}

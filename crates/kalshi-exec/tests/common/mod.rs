#![allow(dead_code)]

use kalshi_collector::fake::{start, FakeCfg, FakeExchange, FakeServer};
use kalshi_core::rest::Rest;
use kalshi_core::sign::Signer;
use kalshi_exec::{Action, ExecConfig, Executor, ManualClock, OrderReq, Side};
use kalshi_journal::{EventRow, Ledger, OrderRow, PyNum};
use std::path::PathBuf;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::Arc;
use std::time::Duration;

pub const KEY_ID: &str = "test-key-id-0001";
pub const T0: f64 = 1_795_155_000.0;

pub fn signer() -> Arc<Signer> {
    Arc::new(Signer::Ed25519(Box::new(
        ed25519_dalek::SigningKey::from_bytes(&[42u8; 32]),
    )))
}

static N: AtomicU64 = AtomicU64::new(0);

pub fn tmp_ledger(name: &str) -> PathBuf {
    let d = std::env::temp_dir().join(format!(
        "kexec-{}-{}-{name}",
        std::process::id(),
        N.fetch_add(1, Ordering::Relaxed)
    ));
    let _ = std::fs::remove_dir_all(&d);
    std::fs::create_dir_all(&d).unwrap();
    d.join("ledger.sqlite")
}

pub struct H {
    pub ex: Arc<FakeExchange>,
    pub srv: FakeServer,
    pub clock: Arc<ManualClock>,
    pub path: PathBuf,
    pub signer: Arc<Signer>,
}

pub fn cfg() -> ExecConfig {
    ExecConfig {
        post_timeout: Duration::from_millis(300),
        get_timeout: Duration::from_secs(3),
        decision_max_age_s: 1e9,
        ..ExecConfig::default()
    }
}

impl H {
    pub async fn new(cash: f64, name: &str) -> H {
        let ex = FakeExchange::new(cash);
        let sg = signer();
        let srv = start(
            FakeCfg {
                exchange: Some(ex.clone()),
                verify: Some(sg.clone()),
                index: false,
                delta_rate: 0.0,
                trade_rate: 0.0,
                ..FakeCfg::default()
            },
            0,
            0,
        )
        .await
        .unwrap();
        H {
            ex,
            srv,
            clock: Arc::new(ManualClock::new(T0)),
            path: tmp_ledger(name),
            signer: sg,
        }
    }

    pub fn rest(&self) -> Rest {
        Rest::new(
            &self.srv.rest_base(),
            Some((KEY_ID.into(), self.signer.clone())),
        )
        .unwrap()
    }

    pub fn ledger(&self) -> Ledger {
        Ledger::open(&self.path, "fp-test", "live").unwrap()
    }

    pub fn exec_with(&self, c: ExecConfig) -> Executor {
        Executor::new(self.ledger(), self.rest(), self.clock.clone(), c).unwrap()
    }

    pub fn exec(&self) -> Executor {
        self.exec_with(cfg())
    }

    pub async fn ready_with(&self, c: ExecConfig) -> Executor {
        let mut e = self.exec_with(c);
        e.recover().await.unwrap();
        e
    }

    pub async fn ready(&self) -> Executor {
        self.ready_with(cfg()).await
    }

    pub fn mono(&self) -> f64 {
        use kalshi_exec::Clock;
        self.clock.mono()
    }
}

pub fn req(
    intent: &str,
    ticker: &str,
    side: Side,
    action: Action,
    shares: PyNum,
    limit: f64,
) -> OrderReq {
    OrderReq {
        intent: intent.into(),
        ticker: ticker.into(),
        side,
        action,
        shares,
        limit,
        tier: "kp".into(),
        coin: "BTC".into(),
        close_ts: T0 + 600.0,
        ts: T0,
        decision: Default::default(),
    }
}

pub fn row(e: &Executor, intent: &str) -> OrderRow {
    e.ledger()
        .rows()
        .unwrap()
        .into_iter()
        .find(|r| r.intent == intent)
        .expect("账本里有这张单")
}

pub fn kinds(e: &Executor, intent: &str) -> Vec<String> {
    e.ledger()
        .events()
        .unwrap()
        .into_iter()
        .filter(|x| x.intent.as_deref() == Some(intent))
        .map(|x| x.kind)
        .collect()
}

pub fn events_of(e: &Executor, kind: &str) -> Vec<EventRow> {
    e.ledger()
        .events()
        .unwrap()
        .into_iter()
        .filter(|x| x.kind == kind)
        .collect()
}

pub fn assert_no_secrets(path: &std::path::Path, ex: &FakeExchange) {
    let mut bytes = std::fs::read(path).unwrap_or_default();
    let wal = path.with_extension("sqlite-wal");
    bytes.extend(std::fs::read(&wal).unwrap_or_default());
    let text = String::from_utf8_lossy(&bytes);
    let sigs = ex.state().sigs;
    assert!(!sigs.is_empty());
    for s in sigs {
        assert!(!text.contains(&s), "账本里出现了签名值");
    }
    for bad in [
        "KALSHI-ACCESS-SIGNATURE",
        "KALSHI-ACCESS-KEY",
        "PRIVATE KEY",
        KEY_ID,
    ] {
        assert!(!text.contains(bad), "账本里出现了 {bad}");
    }
}

pub async fn ticks(e: &mut Executor, h: &H, n: usize) {
    for _ in 0..n {
        h.clock.advance(1.0);
        e.tick().await.unwrap();
    }
}

pub async fn balance_now(e: &mut Executor, h: &H) -> kalshi_exec::Balance {
    for _ in 0..120 {
        match e.balance().await {
            Ok(b) => return b,
            Err(kalshi_exec::CallError::Deferred(_)) => h.clock.advance(1.0),
            Err(x) => panic!("余额: {x}"),
        }
    }
    panic!("余额一直拿不到令牌")
}

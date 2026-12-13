//! The gateway against a local stand-in for the CLOB and the market API.

use journal::{Ledger, OrderStatus};
use market::{Action, Gateway, OrderIntent, Outcome, Side};
use poly_core::creds::Creds;
use poly_core::fake::{self, Request};
use poly_core::rest::{Account, Clob, Gamma};
use poly_core::sign::{Signer, EXCHANGE_V3};
use poly_exec::{Config, PolyGateway};
use serde_json::{json, Value};
use std::collections::HashMap;
use std::path::PathBuf;
use std::sync::{Arc, Mutex};

fn now() -> f64 {
    poly_core::now_ns() as f64 / 1e9
}

/// What the fake exchange answers, and what it was asked.
struct Venue {
    /// Answer to POST /order; `None` drops the connection.
    post: Option<(u16, Value)>,
    /// Looks at the ledger file when an order arrives.
    on_post: Option<PathBuf>,
    posts: Vec<Value>,
    cancels: Vec<Value>,
    orders: HashMap<String, (&'static str, f64)>,
    trades: Vec<Value>,
    balance: f64,
    approved: f64,
    closed_only: bool,
    /// `outcomePrices` once resolved.
    result: Option<[&'static str; 2]>,
}

type Shared = Arc<Mutex<Venue>>;

fn answer(v: &Shared, r: &Request) -> Option<(u16, Value)> {
    let mut v = v.lock().unwrap();
    let path = r.path.split('?').next()?;
    if path.starts_with("/data/") || path == "/order" || path == "/balance-allowance" {
        assert!(r.headers.contains("poly_signature: "), "unsigned {path}");
    }
    if let Some(slug) = path.strip_prefix("/markets/slug/") {
        let open: i64 = slug.rsplit('-').next()?.parse().ok()?;
        let end = rfc3339(open + 300);
        return Some((
            200,
            json!({
                "slug": slug, "version": "v2", "conditionId": "0xc0", "endDate": end,
                "outcomes": ["Up", "Down"], "outcomePrices": v.result.unwrap_or(["0.5", "0.5"]),
                "positionIds": ["11", "12"], "orderPriceMinTickSize": 0.01, "orderMinSize": 5,
                "negRisk": false, "feeSchedule": {"rate": 0.05, "exponent": 1},
                "resolutionStatus": if v.result.is_some() { "resolved" } else { "active" },
            }),
        ));
    }
    if let Some(id) = path.strip_prefix("/data/order/") {
        return Some(match v.orders.get(id) {
            Some((status, matched)) => (
                200,
                json!({"id": id, "status": status, "size_matched": matched.to_string()}),
            ),
            None => (404, json!({"error": "not found"})),
        });
    }
    Some(match (r.method.as_str(), path) {
        ("GET", "/time") => (200, json!(now() as i64)),
        ("GET", "/tick-size") => (200, json!({"minimum_tick_size": 0.01})),
        ("GET", "/auth/ban-status/closed-only") => (200, json!({"closed_only": v.closed_only})),
        ("GET", "/balance-allowance") => {
            let micro = |d: f64| ((d * 1e6) as u64).to_string();
            let exchanges = [poly_core::sign::EXCHANGE, EXCHANGE_V3];
            let approvals: HashMap<_, _> = exchanges.map(|e| (e, micro(v.approved))).into();
            (
                200,
                json!({"balance": micro(v.balance), "allowances": approvals}),
            )
        }
        ("GET", "/data/trades") => (200, json!({"data": v.trades, "next_cursor": "LTE="})),
        ("DELETE", "/order") => {
            let body: Value = serde_json::from_str(&r.body).unwrap();
            let id = body["orderID"].as_str().unwrap().to_string();
            v.orders.get_mut(&id).unwrap().0 = "CANCELED";
            v.cancels.push(body);
            (200, json!({"canceled": [id], "not_canceled": {}}))
        }
        ("POST", "/order") => {
            v.posts.push(serde_json::from_str(&r.body).unwrap());
            if let Some(path) = &v.on_post {
                let rows = Ledger::attach(path).unwrap().orders().unwrap();
                let row = rows.last().expect("sent before it was recorded");
                assert_eq!(row.status, OrderStatus::Submitting);
                assert!(row.order_id.is_some(), "the hash is stored before sending");
            }
            return v.post.clone();
        }
        other => panic!("unexpected request {other:?}"),
    })
}

fn rfc3339(ts: i64) -> String {
    chrono::DateTime::from_timestamp(ts, 0)
        .unwrap()
        .to_rfc3339()
}

struct Rig {
    venue: Shared,
    url: String,
    creds: String,
    ledger: PathBuf,
}

/// Every wait is zero, so each `tick` does everything that is due.
fn fast() -> Config {
    Config {
        funds_max_age_s: 0.0,
        unknown_poll_s: 0.0,
        settle_poll_s: 0.0,
        ..Config::default()
    }
}

impl Rig {
    async fn new(name: &str) -> Rig {
        let dir = std::env::temp_dir().join(format!("poly-exec-{}-{name}", std::process::id()));
        let _ = std::fs::remove_dir_all(&dir);
        std::fs::create_dir_all(&dir).unwrap();
        let ledger = dir.join("ledger.db");
        let venue = Arc::new(Mutex::new(Venue {
            post: None,
            on_post: Some(ledger.clone()),
            posts: vec![],
            cancels: vec![],
            orders: HashMap::new(),
            trades: vec![],
            balance: 100.0,
            approved: 1e6,
            closed_only: false,
            result: None,
        }));
        let v = venue.clone();
        let url = fake::serve(move |r| {
            let a = answer(&v, &r).map(|(code, body)| (code, body.to_string()));
            async move { a }
        })
        .await;
        let key: [u8; 32] = rand::random();
        assert!(Signer::from_bytes(&key).is_some());
        let creds = format!(
            "POLYMARKET_PRIVATE_KEY={}\nPOLYMARKET_FUNDER=0x{}\nPOLYMARKET_WALLET_TYPE=deposit\n\
             POLYMARKET_API_KEY=k\nPOLYMARKET_API_SECRET=c2VjcmV0\nPOLYMARKET_API_PASSPHRASE=p\n",
            poly_core::sign::hex0x(&key),
            "22".repeat(20),
        );
        Rig {
            venue,
            url,
            creds,
            ledger,
        }
    }

    async fn gateway(&self, cfg: Config) -> PolyGateway {
        let account = Account::connect(Clob::new(&self.url), Creds::parse(&self.creds).unwrap());
        let ledger = Ledger::open(&self.ledger, "test").unwrap();
        let account = account.await.unwrap();
        let mut g = PolyGateway::new(account, Gamma::new(&self.url), ledger, cfg);
        g.recover().await.unwrap();
        g
    }

    fn set(&self, f: impl FnOnce(&mut Venue)) {
        f(&mut self.venue.lock().unwrap());
    }

    fn posts(&self) -> usize {
        self.venue.lock().unwrap().posts.len()
    }
}

fn matched(making: &str, taking: &str) -> Option<(u16, Value)> {
    Some((
        200,
        json!({"success": true, "errorMsg": "", "orderID": "0x1", "status": "matched",
               "makingAmount": making, "takingAmount": taking}),
    ))
}

fn refused(code: u16, error: &str) -> Option<(u16, Value)> {
    Some((code, json!({ "error": error })))
}

fn intent(id: &str, action: Action, shares: u32, limit: f64) -> OrderIntent {
    // The market after the current one: it cannot close while the test runs.
    let open = (now() as i64 / 300 + 1) * 300;
    OrderIntent {
        id: id.into(),
        market: format!("btc-updown-5m-{open}"),
        asset: "BTC".into(),
        close_ts: open + 300,
        side: Side::Up,
        action,
        shares,
        limit,
        ts: now(),
        rule: "flip".into(),
        fair: 0.6,
    }
}

fn buy(id: &str) -> OrderIntent {
    intent(id, Action::Buy, 10, 0.52)
}

fn trade(order: &str, status: &str, size: &str, price: &str) -> Value {
    json!({"id": "t", "taker_order_id": order, "asset_id": "11", "status": status, "price": price,
           "size": size, "maker_orders": []})
}

fn id_of(g: &PolyGateway, intent: &str) -> String {
    g.ledger().order(intent).unwrap().unwrap().order_id.unwrap()
}

fn status(g: &PolyGateway, intent: &str) -> OrderStatus {
    g.ledger().order(intent).unwrap().unwrap().status
}

fn rejection(o: Outcome) -> String {
    match o {
        Outcome::Rejected { reason } => reason,
        o => panic!("{o:?}"),
    }
}

#[tokio::test]
async fn filled() {
    let rig = Rig::new("filled").await;
    let mut g = rig.gateway(fast()).await;
    // Cheaper than the limit, so more shares than asked for.
    rig.set(|v| v.post = matched("5.2", "10.4"));
    let it = buy("a");
    let Outcome::Done {
        shares,
        avg_px,
        fee,
    } = g.submit(&it).await.unwrap()
    else {
        panic!()
    };
    assert_eq!((shares, avg_px), (10.4, 0.5));
    assert!((fee - 0.05 * 10.4 * 0.25).abs() < 1e-9);
    assert_eq!(status(&g, "a"), OrderStatus::Filled);
    let p = g.position(&it.market, "").unwrap();
    assert_eq!((p.up, p.open_orders), (10.4, 0));
    assert!((p.spent_usd - 5.2 - fee).abs() < 1e-9);
    assert_eq!(g.position(&it.market, "other").unwrap().up, 0.0);

    let v = rig.venue.lock().unwrap();
    let o = &v.posts[0];
    assert_eq!((&o["orderType"], &o["owner"]), (&json!("FAK"), &json!("k")));
    let o = &o["order"];
    assert_eq!(
        (
            &o["makerAmount"],
            &o["takerAmount"],
            &o["side"],
            &o["tokenId"]
        ),
        (
            &json!("5200000"),
            &json!("10000000"),
            &json!("BUY"),
            &json!("11")
        )
    );
}

#[tokio::test]
async fn partial_fill() {
    let rig = Rig::new("partial").await;
    let mut g = rig.gateway(fast()).await;
    rig.set(|v| v.post = matched("2.08", "4"));
    let o = g.submit(&buy("a")).await.unwrap();
    assert!(matches!(o, Outcome::Done { shares: 4.0, .. }), "{o:?}");
    assert_eq!(status(&g, "a"), OrderStatus::Cancelled);
    assert_eq!(g.account(now()).unwrap().unknown, 0);
}

#[tokio::test]
async fn no_match() {
    let rig = Rig::new("no-match").await;
    let mut g = rig.gateway(fast()).await;
    let text = "no orders found to match with FAK order. FAK orders are partially filled or killed if no match is found.";
    rig.set(|v| v.post = refused(400, text));
    let o = g.submit(&buy("a")).await.unwrap();
    assert!(matches!(o, Outcome::Done { shares: 0.0, .. }), "{o:?}");
    assert_eq!(g.account(now()).unwrap().exposure_usd, 0.0);
}

#[tokio::test]
async fn rejections_in_a_row_halt() {
    let rig = Rig::new("rejected").await;
    let mut g = rig.gateway(fast()).await;
    rig.set(|v| v.post = refused(400, "not enough balance / allowance"));
    for i in 0..6 {
        let o = g.submit(&buy(&format!("funds{i}"))).await.unwrap();
        assert!(rejection(o).contains("not enough balance"));
    }
    assert_eq!(g.account(now()).unwrap().halted, None);
    rig.set(|v| v.post = refused(401, "Unauthorized/Invalid api key"));
    for i in 0..5 {
        rejection(g.submit(&buy(&format!("auth{i}"))).await.unwrap());
    }
    assert_eq!(status(&g, "auth0"), OrderStatus::Rejected);
    assert!(g.account(now()).unwrap().halted.is_some());
    let sent = rig.posts();
    assert!(rejection(g.submit(&buy("z")).await.unwrap()).contains("halted"));
    assert_eq!(rig.posts(), sent);
}

#[tokio::test]
async fn timeout_then_found() {
    let rig = Rig::new("found").await;
    let mut g = rig.gateway(fast()).await;
    let it = buy("a");
    assert_eq!(g.submit(&it).await.unwrap(), Outcome::Unknown);
    let before = g.account(now()).unwrap();
    assert_eq!(before.unknown, 1);
    assert!(
        (before.exposure_usd - 5.2 * 1.05).abs() < 1e-9,
        "counted at its cap"
    );

    g.tick(now()).await.unwrap();
    assert_eq!(
        status(&g, "a"),
        OrderStatus::Unknown,
        "not found proves nothing"
    );

    let id = id_of(&g, "a");
    rig.set(|v| {
        v.orders.insert(id.clone(), ("MATCHED", 8.0));
    });
    g.tick(now()).await.unwrap();
    assert_eq!(
        status(&g, "a"),
        OrderStatus::Unknown,
        "the trade list lags behind"
    );

    rig.set(|v| v.trades = vec![trade(&id, "MATCHED", "8", "0.51")]);
    g.tick(now()).await.unwrap();
    let row = g.ledger().order("a").unwrap().unwrap();
    assert_eq!(row.status, OrderStatus::Cancelled);
    assert_eq!((row.matched, row.avg_px), (8.0, Some(0.51)));
    assert!(row.fee > 0.0);
    assert_eq!(g.account(now()).unwrap().unknown, 0);
    assert_eq!(rig.posts(), 1);
}

#[tokio::test]
async fn a_trade_proves_an_order_the_exchange_forgot() {
    let rig = Rig::new("forgot").await;
    let mut g = rig.gateway(fast()).await;
    g.submit(&buy("a")).await.unwrap();
    let id = id_of(&g, "a");
    rig.set(|v| v.trades = vec![trade(&id, "CONFIRMED", "10", "0.5")]);
    g.tick(now()).await.unwrap();
    assert_eq!(
        status(&g, "a"),
        OrderStatus::Unknown,
        "the list may still grow"
    );
    g.tick(now()).await.unwrap();
    assert_eq!(status(&g, "a"), OrderStatus::Filled);
}

#[tokio::test]
async fn a_missing_trade_list_books_the_worst_price() {
    let rig = Rig::new("grace").await;
    let mut g = rig
        .gateway(Config {
            trades_grace_s: -1.0,
            ..fast()
        })
        .await;
    g.submit(&buy("a")).await.unwrap();
    let id = id_of(&g, "a");
    rig.set(|v| {
        v.orders.insert(id, ("MATCHED", 10.0));
    });
    g.tick(now()).await.unwrap();
    let row = g.ledger().order("a").unwrap().unwrap();
    assert_eq!((row.matched, row.avg_px), (10.0, Some(0.52)));
}

#[tokio::test]
async fn timeout_then_never_found() {
    let rig = Rig::new("lost").await;
    let mut g = rig
        .gateway(Config {
            unknown_halt_s: -1.0,
            ..fast()
        })
        .await;
    g.submit(&buy("a")).await.unwrap();
    g.tick(now()).await.unwrap();
    let a = g.account(now()).unwrap();
    assert_eq!(a.halted.as_deref(), Some("unknown_order"));
    assert_eq!(a.unknown, 1, "never assumed dead");
    assert!(a.exposure_usd > 5.2);
    drop(g);
    let g = rig.gateway(fast()).await;
    let a = g.account(now()).unwrap();
    assert!(
        a.halted.is_some() && a.unknown == 1,
        "the halt survives a restart"
    );
}

#[tokio::test]
async fn a_resting_order_is_cancelled() {
    let rig = Rig::new("resting").await;
    let mut g = rig.gateway(fast()).await;
    rig.set(|v| v.post = Some((200, json!({"success": true, "status": "live"}))));
    assert_eq!(g.submit(&buy("a")).await.unwrap(), Outcome::Unknown);
    let id = id_of(&g, "a");
    rig.set(|v| {
        v.orders.insert(id.clone(), ("LIVE", 0.0));
    });
    g.tick(now()).await.unwrap();
    assert_eq!(status(&g, "a"), OrderStatus::Open);
    assert_eq!(rig.venue.lock().unwrap().cancels, [json!({"orderID": id})]);
    g.tick(now()).await.unwrap();
    assert_eq!(status(&g, "a"), OrderStatus::Cancelled);
}

#[tokio::test]
async fn duplicate_intent() {
    let rig = Rig::new("duplicate").await;
    let mut g = rig.gateway(fast()).await;
    let it = buy("a");
    g.submit(&it).await.unwrap();
    assert!(g.submit(&it).await.is_err());
    drop(g);
    let mut g = rig.gateway(fast()).await;
    assert!(g.submit(&it).await.is_err());
    assert_eq!(rig.posts(), 1);
}

#[tokio::test]
async fn restart_with_an_unknown_order() {
    let rig = Rig::new("restart").await;
    let mut g = rig.gateway(fast()).await;
    let it = buy("a");
    g.submit(&it).await.unwrap();
    let id = id_of(&g, "a");
    drop(g);
    rig.set(|v| {
        v.orders.insert(id.clone(), ("MATCHED", 10.0));
        v.trades = vec![trade(&id, "MATCHED", "10", "0.52")];
    });
    let g = rig.gateway(fast()).await;
    assert_eq!(status(&g, "a"), OrderStatus::Filled);
    assert_eq!(g.position(&it.market, "").unwrap().up, 10.0);
    assert_eq!(rig.posts(), 1);
}

#[tokio::test]
async fn nothing_is_sent_before_recovery() {
    let rig = Rig::new("unrecovered").await;
    let creds = Creds::parse(&rig.creds).unwrap();
    let account = Account::connect(Clob::new(&rig.url), creds).await.unwrap();
    let ledger = Ledger::open(&rig.ledger, "test").unwrap();
    let mut g = PolyGateway::new(account, Gamma::new(&rig.url), ledger, fast());
    assert!(g.submit(&buy("a")).await.is_err());
    assert_eq!(rig.posts(), 0);
}

#[tokio::test]
async fn refusals_before_sending() {
    let rig = Rig::new("refusals").await;
    let mut g = rig.gateway(fast()).await;
    let mut n = 0;
    let mut check = |why: &str, o: Outcome| {
        n += 1;
        let reason = rejection(o);
        assert!(reason.contains(why), "{reason}");
    };
    let mut it = buy("old");
    it.ts -= 60.0;
    check("old", g.submit(&it).await.unwrap());
    let mut it = buy("closed");
    it.close_ts = now() as i64 - 1;
    check("closed", g.submit(&it).await.unwrap());
    let it = intent("small", Action::Buy, 2, 0.52);
    check("minimum", g.submit(&it).await.unwrap());
    rig.set(|v| v.closed_only = true);
    check("closed-only", g.submit(&buy("a")).await.unwrap());
    rig.set(|v| {
        v.closed_only = false;
        // Enough for the order, but not for its fee.
        v.balance = 5.21;
    });
    check("not enough balance", g.submit(&buy("b")).await.unwrap());
    rig.set(|v| {
        v.balance = 100.0;
        v.approved = 0.0;
    });
    check("not approved", g.submit(&buy("c")).await.unwrap());
    assert_eq!((n, rig.posts()), (6, 0));
    assert!(g.ledger().orders().unwrap().is_empty());
    assert_eq!(g.balance().await.unwrap(), 100.0);
}

#[tokio::test]
async fn sell_what_is_held_and_settle_the_rest() {
    let rig = Rig::new("sell").await;
    let mut g = rig.gateway(fast()).await;
    rig.set(|v| v.post = matched("5.2", "10"));
    g.submit(&buy("in")).await.unwrap();

    let o = g.submit(&intent("big", Action::Sell, 11, 0.4)).await;
    assert!(rejection(o.unwrap()).contains("only 10 can be sold"));
    assert_eq!(rig.posts(), 1);

    // Allowed although the account may not open new positions.
    rig.set(|v| {
        v.closed_only = true;
        v.post = matched("6", "2.7");
    });
    let it = intent("out", Action::Sell, 6, 0.4);
    let o = g.submit(&it).await.unwrap();
    assert!(
        matches!(o, Outcome::Done { shares: 6.0, avg_px, .. } if (avg_px - 0.45).abs() < 1e-9),
        "{o:?}"
    );
    {
        let v = rig.venue.lock().unwrap();
        let sent = &v.posts[1]["order"];
        assert_eq!(
            (&sent["makerAmount"], &sent["takerAmount"], &sent["side"]),
            (&json!("6000000"), &json!("2400000"), &json!("SELL"))
        );
    }
    assert_eq!(g.position(&it.market, "").unwrap().up, 4.0);

    let (bought, sold) = (id_of(&g, "in"), id_of(&g, "out"));
    let later = it.close_ts as f64 + 60.0;
    assert!(g.tick(later).await.unwrap().is_empty(), "no result yet");
    rig.set(|v| {
        v.trades = vec![
            trade(&bought, "CONFIRMED", "10", "0.52"),
            trade(&sold, "CONFIRMED", "6", "0.45"),
        ];
        v.result = Some(["1", "0"]);
    });
    let s = g.tick(later).await.unwrap();
    assert_eq!((s.len(), s[0].result), (1, Side::Up));
    let fees = 0.05 * (10.0 * 0.52 * 0.48 + 6.0 * 0.45 * 0.55);
    assert!((s[0].pnl - (4.0 - 5.2 + 2.7 - fees)).abs() < 1e-9, "{s:?}");
    assert_eq!(g.account(now()).unwrap().halted, None);
    assert!(g.tick(later).await.unwrap().is_empty(), "booked once");
}

#[tokio::test]
async fn a_trade_that_failed_on_chain_halts() {
    let rig = Rig::new("failed").await;
    let mut g = rig.gateway(fast()).await;
    rig.set(|v| v.post = matched("5.2", "10"));
    let it = buy("a");
    g.submit(&it).await.unwrap();
    let id = id_of(&g, "a");
    rig.set(|v| {
        v.trades = vec![trade(&id, "FAILED", "10", "0.52")];
        v.result = Some(["0", "1"]);
    });
    g.tick(it.close_ts as f64 + 60.0).await.unwrap();
    let halted = g.account(now()).unwrap().halted;
    assert_eq!(halted.as_deref(), Some("fill_mismatch"));
}

#[tokio::test]
async fn a_status_that_does_not_say_finished_never_closes_an_order() {
    let rig = Rig::new("delayed").await;
    let mut g = rig.gateway(fast()).await;
    rig.set(|v| v.post = Some((200, json!({"success": true, "status": "delayed"}))));
    g.submit(&buy("a")).await.unwrap();
    let id = id_of(&g, "a");
    rig.set(|v| {
        v.orders.insert(id.clone(), ("DELAYED", 0.0));
    });
    g.tick(now()).await.unwrap();
    assert!(status(&g, "a").is_active());
    assert!(g.account(now()).unwrap().exposure_usd > 0.0);
    // It fills after all, and the fill is found.
    rig.set(|v| {
        v.orders.insert(id.clone(), ("MATCHED", 10.0));
        v.trades = vec![trade(&id, "CONFIRMED", "10", "0.52")];
    });
    for _ in 0..5 {
        tokio::time::sleep(std::time::Duration::from_millis(30)).await;
        g.tick(now()).await.unwrap();
    }
    assert_eq!(status(&g, "a"), OrderStatus::Filled);
}

#[tokio::test]
async fn the_operator_can_state_a_buy_that_returned_more_for_the_same_money() {
    let rig = Rig::new("cheaper").await;
    let mut g = rig.gateway(fast()).await;
    rig.set(|v| v.post = None);
    g.submit(&buy("a")).await.unwrap(); // a budget of 10 x 0.52
    let state = |shares, avg_px| {
        let fill = journal::Fill {
            shares,
            avg_px,
            fee: 0.13,
        };
        let m = journal::Manual::Filled {
            fill,
            order_id: None,
        };
        Ledger::attach(&rig.ledger)
            .unwrap()
            .resolve_order("a", &m, "order page")
    };
    assert!(state(12.0, 0.5).is_err(), "more than the budget");
    assert_eq!(state(10.4, 0.5).unwrap(), OrderStatus::Filled);
}

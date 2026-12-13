use super::*;
use crate::flip_follow::FlipFollow;
use crate::midband::Midband;
use market::{Level, Venue};

const OPEN: i64 = 1_000;
const CLOSE: i64 = 1_900;

fn flip_cfg() -> FlipFollow {
    FlipFollow {
        flip_gap_s: 2,
        min_left_s: 7,
        max_left_s: 60,
        max_after_flip_s: 10,
        ask_min: 0.5,
        ask_max: 0.85,
        min_edge: 0.02,
        order_usd: 10.0,
        max_orders_per_market: 2,
        spacing_s: 3,
        walk: 0.05,
        limit_cap: 0.99,
    }
}

fn mid_cfg() -> Midband {
    Midband {
        min_left_s: 7,
        max_left_s: 57,
        min_fair: 0.8,
        ask_min: 0.7,
        ask_max: 0.9,
        walk: 0.06,
        limit_cap: 0.94,
        first_usd: 10.0,
        first_tries: 2,
        second_usd: 5.0,
        second_min_left_s: 20,
        second_max_left_s: 50,
        second_min_fair: 0.85,
        second_gap_s: 5.0,
        market_cap_usd: 20.0,
        stop_fair: 0.4,
        stop_confirm_s: 1,
        stop_walk: 0.05,
        stop_min_left_s: 3,
    }
}

fn cfg(flip: bool, mid: bool) -> Config {
    Config {
        fair: FairConfig {
            window_s: 60,
            hold_s: 3.0,
            max_age_s: 3.0,
            sigma_min_s: 15,
            sigma_max_s: 60,
            sigma_long_s: 0,
            sigma_long_mult: 1.0,
            sigma_floor_bp: 0.1,
            q_min: 0.001,
            q_max: 0.999,
        },
        flip_follow: flip.then(flip_cfg),
        midband: mid.then(mid_cfg),
    }
}

fn meta() -> MarketMeta {
    MarketMeta {
        venue: Venue::Kalshi,
        id: "M".into(),
        asset: "BTC".into(),
        open_ts: OPEN,
        close_ts: CLOSE,
        strike: Some(100.0),
        up_token: String::new(),
        down_token: String::new(),
        condition_id: String::new(),
        neg_risk: false,
        tick: 0.01,
        min_shares: 1.0,
        fee_rate: 0.07,
    }
}

fn book(up_bid: f64, down_bid: f64) -> Book {
    Book {
        up_bids: vec![Level {
            px: up_bid,
            sz: 500.0,
        }],
        down_bids: vec![Level {
            px: down_bid,
            sz: 500.0,
        }],
    }
}

struct Rig {
    e: Engine,
    /// What the rule itself holds, and what all rules hold together when that differs.
    pos: Position,
    all: Option<Position>,
}

impl Rig {
    fn new(c: Config, start: i64) -> Self {
        let mut e = Engine::new(c, start).unwrap();
        e.apply(&Event::Market {
            recv_ns: 0,
            meta: meta(),
        });
        Rig {
            e,
            pos: Position::default(),
            all: None,
        }
    }
    fn index(&mut self, from: i64, to: i64, px: f64) {
        for t in from..=to {
            self.e.apply(&Event::Index {
                recv_ns: t * 1_000_000_000,
                asset: "BTC".into(),
                px: px + (t % 2) as f64 * 0.01,
                src_ts: t as f64,
            });
        }
    }
    fn book(&mut self, b: Book) {
        self.e.apply(&Event::Book {
            recv_ns: 0,
            exch_ms: None,
            market: "M".into(),
            book: b,
        });
    }
    fn step(&mut self, t: i64) -> Decision {
        let (pos, all) = (self.pos, self.all.unwrap_or(self.pos));
        let mut d = self
            .e
            .step(t, |_, rule| if rule.is_empty() { all } else { pos });
        assert_eq!(d.len(), 1);
        d.remove(0)
    }
}

#[test]
fn buys_the_new_favourite_after_a_flip() {
    let mut r = Rig::new(cfg(true, false), OPEN);
    r.index(CLOSE - 200, CLOSE - 30, 101.0);
    r.book(book(0.40, 0.58));
    assert_eq!(r.step(CLOSE - 31).why, "no_flip");
    r.book(book(0.60, 0.38));
    let d = r.step(CLOSE - 30);
    assert_eq!(d.why, "order");
    let it = d.intent.unwrap();
    assert_eq!((it.side, it.action), (Side::Up, Action::Buy));
    assert!((it.limit - 0.67).abs() < 1e-9);
    assert_eq!(it.shares, 14); // floor(10 / 0.67)
    assert_eq!(it.id, "flip_follow|M|1870|up");

    // Not sent (risk said no): the next second may try again. Sent: spacing applies.
    r.index(CLOSE - 29, CLOSE - 29, 101.0);
    let d = r.step(CLOSE - 29);
    assert_eq!(d.why, "order");
    r.e.sent(&d.intent.unwrap());
    r.index(CLOSE - 28, CLOSE - 28, 101.0);
    assert_eq!(r.step(CLOSE - 28).why, "spacing");
}

#[test]
fn needs_edge_over_ask_and_fee() {
    let mut r = Rig::new(cfg(true, false), OPEN);
    r.index(CLOSE - 200, CLOSE - 30, 99.0); // model says Down
    r.book(book(0.40, 0.58));
    r.step(CLOSE - 31);
    r.book(book(0.60, 0.38)); // market flips Up
    assert_eq!(r.step(CLOSE - 30).why, "edge");
}

#[test]
fn a_market_already_open_at_startup_is_not_bought() {
    let mut r = Rig::new(cfg(true, false), OPEN + 1);
    r.index(CLOSE - 200, CLOSE - 30, 101.0);
    r.book(book(0.40, 0.58));
    r.step(CLOSE - 31);
    r.book(book(0.60, 0.38));
    assert_eq!(r.step(CLOSE - 30).why, "joined_late");
}

#[test]
fn disconnect_invalidates_books() {
    let mut r = Rig::new(cfg(true, false), OPEN);
    r.index(CLOSE - 200, CLOSE - 30, 101.0);
    r.book(book(0.60, 0.38));
    r.e.apply(&Event::Feed {
        recv_ns: 0,
        connected: false,
        detail: String::new(),
    });
    assert_eq!(r.step(CLOSE - 30).why, "no_book");
}

#[test]
fn missing_strike_comes_from_the_average_before_the_open() {
    let mut r = Rig::new(cfg(true, false), OPEN);
    let mut m = meta();
    m.strike = None;
    r.e.apply(&Event::Market {
        recv_ns: 0,
        meta: m,
    });
    r.index(OPEN - 60, OPEN - 1, 250.0);
    let k = r.step(OPEN).strike.unwrap();
    assert!((k - 250.005).abs() < 1e-9, "{k}");
}

#[test]
fn midband_enters_adds_and_stops() {
    // The stop also works in a process that joined late, the entries do not.
    let mut r = Rig::new(cfg(false, true), OPEN);
    r.index(CLOSE - 200, CLOSE - 45, 101.0);
    r.book(book(0.78, 0.20));
    let d = r.step(CLOSE - 45);
    assert_eq!((d.rule, d.why), ("midband_first", "order"));
    r.e.sent(&d.intent.unwrap());

    r.pos = Position {
        up: 11.0,
        spent_usd: 9.0,
        last_order_ts: (CLOSE - 45) as f64,
        ..Default::default()
    };
    r.index(CLOSE - 44, CLOSE - 40, 101.0);
    assert_eq!(r.step(CLOSE - 44).why, "gap");
    let d = r.step(CLOSE - 40);
    assert_eq!((d.rule, d.why), ("midband_second", "order"));
    let it = d.intent.unwrap();
    assert!(it.shares as f64 * it.limit <= 5.0);

    let mut late = Rig::new(cfg(false, true), OPEN + 1);
    late.pos = r.pos;
    late.index(CLOSE - 200, CLOSE - 30, 99.0);
    late.book(book(0.20, 0.78));
    assert_eq!(late.step(CLOSE - 30).why, "stop_confirming");
    late.index(CLOSE - 29, CLOSE - 29, 99.0);
    let d = late.step(CLOSE - 29);
    assert_eq!((d.rule, d.why), ("midband_stop", "order"));
    let it = d.intent.unwrap();
    assert_eq!(
        (it.action, it.side, it.shares),
        (Action::Sell, Side::Up, 11)
    );
    assert!((it.limit - 0.15).abs() < 1e-9);
}

#[test]
fn a_broken_config_is_refused() {
    let mut c = cfg(true, true);
    c.flip_follow.as_mut().unwrap().ask_max = 1.2;
    assert!(Engine::new(c, 0).is_err());
    assert!(serde_json::from_str::<Config>(r#"{"fair":{},"typo":1}"#).is_err());
}

#[test]
fn a_market_is_only_ever_held_on_one_side() {
    // The model favours Up. What the ledger says about the other side decides.
    let enter = |pos: Position, sent: Option<Side>| {
        let mut r = Rig::new(cfg(false, true), OPEN);
        r.index(CLOSE - 200, CLOSE - 45, 101.0);
        r.book(book(0.78, 0.20));
        if let Some(side) = sent {
            let mut it = r.step(CLOSE - 46).intent.unwrap();
            it.side = side;
            it.rule = "flip_follow".into();
            r.e.sent(&it);
        }
        r.all = Some(pos);
        r.step(CLOSE - 45).why
    };
    let none = Position::default();
    let down = Position { down: 3.0, ..none };
    let working = Position {
        open_orders: 1,
        ..none
    };
    assert_eq!(enter(none, None), "order");
    assert_eq!(enter(down, None), "other_side");
    assert_eq!(enter(working, Some(Side::Down)), "other_side");
    assert_eq!(enter(working, Some(Side::Up)), "order");
    assert_eq!(
        enter(none, Some(Side::Down)),
        "order",
        "that order bought nothing"
    );
}

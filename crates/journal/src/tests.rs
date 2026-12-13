use super::*;
use market::{Action, Side};
use std::sync::atomic::{AtomicU32, Ordering};

const DAY: f64 = 1_800_057_600.0; // 00:00 UTC

/// A fresh directory, removed at the end of the test.
struct Dir(PathBuf);

impl Dir {
    fn new() -> Self {
        static N: AtomicU32 = AtomicU32::new(0);
        let n = N.fetch_add(1, Ordering::Relaxed);
        let d = std::env::temp_dir().join(format!("journal-test-{}-{n}", std::process::id()));
        let _ = std::fs::remove_dir_all(&d);
        Dir(d)
    }
    fn db(&self) -> PathBuf {
        self.0.join("ledger.sqlite")
    }
}

impl Drop for Dir {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.0);
    }
}

fn open(d: &Dir) -> Ledger {
    let mut l = Ledger::open(d.db(), "test:live").unwrap();
    l.set_clock(|| DAY + 100.0);
    l
}

fn intent(id: &str, market: &str, action: Action, side: Side, shares: u32) -> OrderIntent {
    OrderIntent {
        id: id.into(),
        market: market.into(),
        asset: "BTC".into(),
        close_ts: DAY as i64 + 900,
        side,
        action,
        shares,
        limit: if action == Action::Buy { 0.6 } else { 0.3 },
        ts: DAY + 10.0,
        rule: "flip_follow".into(),
        fair: 0.7,
    }
}

fn buy(id: &str, market: &str, shares: u32) -> OrderIntent {
    intent(id, market, Action::Buy, Side::Up, shares)
}

fn fill(shares: f64, avg_px: f64, fee: f64) -> Fill {
    Fill {
        shares,
        avg_px,
        fee,
    }
}

fn finish(l: &Ledger, id: &str, status: OrderStatus, f: Fill) {
    assert!(l
        .update_order(id, status, None, Some(f), "ack", &json!({}))
        .unwrap());
}

/// Buy `shares` up at 0.5 with a fee of 0.1, fully matched.
fn bought(l: &Ledger, id: &str, market: &str, shares: u32) {
    l.insert_order(&buy(id, market, shares), 10.0).unwrap();
    finish(l, id, OrderStatus::Filled, fill(shares.into(), 0.5, 0.1));
}

fn close(a: f64, b: f64) {
    assert!((a - b).abs() < 1e-9, "{a} != {b}");
}

#[test]
fn an_intent_id_is_accepted_once() {
    let d = Dir::new();
    let l = open(&d);
    l.insert_order(&buy("a", "M1", 10), 6.2).unwrap();
    assert!(matches!(
        l.insert_order(&buy("a", "M1", 10), 6.2),
        Err(JournalError::Duplicate(i)) if i == "a"
    ));
    drop(l);
    // Also after a restart, and even once the order is over.
    let l = open(&d);
    finish(&l, "a", OrderStatus::Rejected, Fill::default());
    assert!(matches!(
        l.insert_order(&buy("a", "M1", 10), 6.2),
        Err(JournalError::Duplicate(_))
    ));
    let row = l.order("a").unwrap().unwrap();
    assert_eq!((row.shares, row.limit, row.cap), (10.0, 0.6, 6.2));
    assert_eq!(
        serde_json::from_str::<OrderIntent>(&row.decision).unwrap(),
        buy("a", "M1", 10)
    );
}

#[test]
fn bad_numbers_never_reach_the_table() {
    let d = Dir::new();
    let l = open(&d);
    let nan = OrderIntent {
        limit: f64::NAN,
        ..buy("n", "M1", 1)
    };
    assert!(l.insert_order(&nan, 1.0).is_err());
    assert!(l.insert_order(&buy("c", "M1", 1), f64::INFINITY).is_err());
    assert!(l.insert_order(&buy("c", "M1", 1), -1.0).is_err());
    assert!(l.insert_order(&buy("z", "M1", 0), 1.0).is_err());
    l.insert_order(&buy("ok", "M1", 1), 1.0).unwrap();
    for bad in [
        fill(f64::NAN, 0.5, 0.0),
        fill(-1.0, 0.5, 0.0),
        fill(1.0, 1.5, 0.0),
    ] {
        assert!(l
            .update_order(
                "ok",
                OrderStatus::Filled,
                None,
                Some(bad),
                "ack",
                &json!({})
            )
            .is_err());
        assert!(l.amend_fill("ok", bad, "fee", &json!({})).is_err());
    }
    assert_eq!(l.orders().unwrap().len(), 1);
}

#[test]
fn one_trading_process_per_ledger_and_one_configuration() {
    let d = Dir::new();
    let l = open(&d);
    assert!(matches!(
        Ledger::open(d.db(), "test:live"),
        Err(JournalError::Locked(_))
    ));
    // The operator can still look and act.
    assert!(Ledger::attach(d.db()).unwrap().halt().unwrap().is_none());
    drop(l);
    match Ledger::open(d.db(), "test:paper") {
        Err(JournalError::FingerprintMismatch { stored, .. }) => assert_eq!(stored, "test:live"),
        other => panic!("{:?}", other.err()),
    }
    open(&d);
    assert!(Ledger::attach(d.0.join("missing.sqlite")).is_err());
}

#[test]
fn unknown_schema_is_refused() {
    let d = Dir::new();
    drop(open(&d));
    Connection::open(d.db())
        .unwrap()
        .execute_batch("PRAGMA user_version=99")
        .unwrap();
    assert!(matches!(
        Ledger::open(d.db(), "test:live"),
        Err(JournalError::Schema(_))
    ));
}

#[test]
fn a_finished_order_is_final() {
    let d = Dir::new();
    let l = open(&d);
    l.insert_order(&buy("a", "M1", 10), 6.2).unwrap();
    assert!(l
        .update_order(
            "a",
            OrderStatus::Unknown,
            Some("x1"),
            None,
            "unknown",
            &json!({})
        )
        .unwrap());
    finish(&l, "a", OrderStatus::Filled, fill(10.0, 0.55, 0.2));
    let n = l.events().unwrap().len();
    assert!(!l
        .update_order(
            "a",
            OrderStatus::Unknown,
            Some("x2"),
            Some(Fill::default()),
            "late",
            &json!({})
        )
        .unwrap());
    let row = l.order("a").unwrap().unwrap();
    assert_eq!(row.status, OrderStatus::Filled);
    assert_eq!(row.order_id.as_deref(), Some("x1"));
    assert_eq!(row.fill(), fill(10.0, 0.55, 0.2));
    assert_eq!(l.events().unwrap().len(), n);
    assert!(l
        .update_order("nope", OrderStatus::Filled, None, None, "x", &json!({}))
        .is_err());
}

#[test]
fn a_failed_step_rolls_the_whole_transaction_back() {
    let d = Dir::new();
    let l = open(&d);
    for id in ["a", "b"] {
        l.insert_order(&buy(id, "M1", 1), 1.0).unwrap();
    }
    l.update_order("a", OrderStatus::Open, Some("x1"), None, "ack", &json!({}))
        .unwrap();
    let before = (l.orders().unwrap(), l.events().unwrap());
    // The exchange id is unique, so the second order cannot take it.
    let r = l.atomic(|| {
        l.latch_halt("inside", json!(null))?;
        l.update_order("b", OrderStatus::Open, Some("x1"), None, "ack", &json!({}))
    });
    assert!(r.is_err());
    assert_eq!(before, (l.orders().unwrap(), l.events().unwrap()));
    assert_eq!(l.halt().unwrap(), None);
}

#[test]
fn account_adds_fills_of_open_markets_and_caps_in_flight() {
    let d = Dir::new();
    let l = open(&d);
    assert_eq!(l.account(DAY).unwrap(), Account::default());
    bought(&l, "a", "M1", 10); // 5.1
    l.insert_order(&buy("b", "M1", 4), 2.5).unwrap(); // in flight: the cap, also when partly matched
    l.update_order(
        "b",
        OrderStatus::Open,
        None,
        Some(fill(1.0, 0.5, 0.01)),
        "ack",
        &json!({}),
    )
    .unwrap();
    l.insert_order(&buy("c", "M2", 4), 2.5).unwrap();
    l.update_order("c", OrderStatus::Unknown, None, None, "unknown", &json!({}))
        .unwrap();
    l.insert_order(&buy("r", "M2", 4), 2.5).unwrap();
    finish(&l, "r", OrderStatus::Rejected, Fill::default());
    let a = l.account(DAY + 1.0).unwrap();
    close(a.exposure_usd, 5.1 + 2.5 + 2.5);
    assert_eq!((a.day_orders, a.unknown), (4, 2));
    assert_eq!((a.day_pnl, a.total_pnl, a.halted), (0.0, 0.0, None));
    // Settled markets leave the exposure and enter the profit.
    finish(&l, "b", OrderStatus::Cancelled, fill(1.0, 0.5, 0.01));
    finish(&l, "c", OrderStatus::Cancelled, Fill::default());
    assert_eq!(
        l.settle_market("M1", Resolution::Win(Side::Up)).unwrap(),
        Settle::Settled { pnl: 11.0 - 5.61 }
    );
    l.latch_halt("why", json!(null)).unwrap();
    let a = l.account(DAY + 1.0).unwrap();
    close(a.exposure_usd, 0.0);
    close(a.day_pnl, 5.39);
    assert_eq!(a.halted.as_deref(), Some("why"));
}

#[test]
fn the_day_is_a_utc_day() {
    let d = Dir::new();
    let l = open(&d);
    for (id, ts) in [("y", DAY - 1.0), ("t", DAY), ("n", DAY + 86_400.0)] {
        let it = OrderIntent {
            ts,
            close_ts: ts as i64,
            ..buy(id, id, 2)
        };
        l.insert_order(&it, 2.0).unwrap();
        finish(&l, id, OrderStatus::Filled, fill(2.0, 0.5, 0.0));
        l.settle_market(id, Resolution::Win(Side::Up)).unwrap();
    }
    for now in [DAY, DAY + 86_399.9] {
        let a = l.account(now).unwrap();
        assert_eq!((a.day_orders, a.day_pnl, a.total_pnl), (1, 1.0, 3.0));
    }
}

#[test]
fn selling_is_limited_to_what_is_held() {
    let d = Dir::new();
    let l = open(&d);
    let sell = |id: &str, side, n| intent(id, "M1", Action::Sell, side, n);
    let refused = |r: Result<()>| assert!(matches!(r, Err(JournalError::Refused(_))), "{r:?}");
    refused(l.insert_order(&sell("s0", Side::Up, 1), 0.0));
    // A buy that is still in flight cannot be sold yet.
    l.insert_order(&buy("a", "M1", 10), 6.2).unwrap();
    refused(l.insert_order(&sell("s0", Side::Up, 1), 0.0));
    finish(&l, "a", OrderStatus::Filled, fill(10.0, 0.5, 0.1));
    refused(l.insert_order(&sell("s0", Side::Down, 1), 0.0));
    refused(l.insert_order(&sell("s0", Side::Up, 11), 0.0));
    assert!(
        l.order("s0").unwrap().is_none(),
        "a refused sell leaves no row"
    );
    l.insert_order(&sell("s1", Side::Up, 6), 0.0).unwrap();
    // The first sell may still take 6, so only 4 are free.
    refused(l.insert_order(&sell("s2", Side::Up, 5), 0.0));
    close(l.account(DAY).unwrap().exposure_usd, 5.1);
    finish(&l, "s1", OrderStatus::Cancelled, fill(4.0, 0.4, 0.05));
    l.insert_order(&sell("s2", Side::Up, 6), 0.0).unwrap();
    finish(&l, "s2", OrderStatus::Cancelled, fill(0.0, 0.0, 0.0));
    // 5.1 paid, 1.55 received back.
    close(l.account(DAY).unwrap().exposure_usd, 3.55);
    assert_eq!(
        l.settle_market("M1", Resolution::Win(Side::Up)).unwrap(),
        Settle::Settled { pnl: 6.0 - 3.55 }
    );
}

#[test]
fn a_position_sold_at_a_gain_frees_its_exposure_only() {
    let d = Dir::new();
    let l = open(&d);
    bought(&l, "a", "M1", 10);
    bought(&l, "b", "M2", 10);
    l.insert_order(&intent("s", "M1", Action::Sell, Side::Up, 10), 0.0)
        .unwrap();
    finish(&l, "s", OrderStatus::Filled, fill(10.0, 0.9, 0.1));
    // The gain on M1 must not hide what M2 can still lose.
    close(l.account(DAY).unwrap().exposure_usd, 5.1);
    assert_eq!(
        l.settle_market("M1", Resolution::Win(Side::Down)).unwrap(),
        Settle::Settled { pnl: 3.8 }
    );
}

#[test]
fn position_counts_one_rule_family() {
    let d = Dir::new();
    let l = open(&d);
    assert_eq!(l.position("M1", "").unwrap(), Position::default());
    bought(&l, "a", "M1", 10);
    let other = OrderIntent {
        rule: "late_%".into(),
        ts: DAY + 20.0,
        ..intent("b", "M1", Action::Buy, Side::Down, 3)
    };
    l.insert_order(&other, 2.0).unwrap();
    l.insert_order(&intent("s", "M1", Action::Sell, Side::Up, 4), 0.0)
        .unwrap();
    finish(&l, "s", OrderStatus::Filled, fill(4.0, 0.6, 0.1));
    let all = l.position("M1", "").unwrap();
    assert_eq!((all.up, all.down, all.open_orders), (6.0, 0.0, 1));
    close(all.spent_usd, 5.1 + 2.0);
    assert_eq!(all.last_order_ts, DAY + 20.0);
    assert_eq!(all.held(Side::Up), 6.0);
    let flip = l.position("M1", "flip").unwrap();
    assert_eq!((flip.up, flip.open_orders), (6.0, 0));
    close(flip.spent_usd, 5.1);
    assert_eq!(flip.last_order_ts, DAY + 10.0);
    assert_eq!(l.position("M1", "late_%").unwrap().open_orders, 1);
    // The prefix is text, not a pattern.
    assert_eq!(l.position("M1", "%").unwrap(), Position::default());
    assert_eq!(l.position("M2", "").unwrap(), Position::default());
}

#[test]
fn settlement_waits_for_orders_and_happens_once() {
    let d = Dir::new();
    let l = open(&d);
    bought(&l, "a", "M1", 10);
    l.insert_order(&buy("b", "M1", 1), 1.0).unwrap();
    let up = Resolution::Win(Side::Up);
    assert_eq!(l.settle_market("M1", up).unwrap(), Settle::OrdersInFlight);
    finish(&l, "b", OrderStatus::Cancelled, Fill::default());
    assert_eq!(l.open_markets().unwrap()[0].market, "M1");
    assert_eq!(
        l.settle_market("M1", Resolution::Win(Side::Down)).unwrap(),
        Settle::Settled { pnl: -5.1 }
    );
    assert_eq!(l.settle_market("M1", up).unwrap(), Settle::AlreadySettled);
    assert_eq!(l.settlement("M1").unwrap().unwrap().result, "down");
    assert!(l.open_markets().unwrap().is_empty());
    l.insert_order(&buy("c", "M2", 1), 1.0).unwrap();
    finish(&l, "c", OrderStatus::Cancelled, Fill::default());
    assert!(l.open_markets().unwrap().is_empty(), "nothing matched");
    assert_eq!(l.settle_market("M2", up).unwrap(), Settle::NoPosition);
    assert!(l.settlement("M2").unwrap().is_none());
}

#[test]
fn void_refunds_and_splits_pay_both_sides() {
    let d = Dir::new();
    let l = open(&d);
    bought(&l, "a", "M1", 10);
    bought(&l, "b", "M2", 10);
    assert_eq!(
        l.settle_market("M1", Resolution::Void).unwrap(),
        Settle::Settled { pnl: 0.0 }
    );
    assert!(l.settle_market("M2", Resolution::Split(1.5)).is_err());
    let Settle::Settled { pnl } = l.settle_market("M2", Resolution::Split(0.6)).unwrap() else {
        panic!()
    };
    close(pnl, 0.9);
    assert_eq!(l.account(DAY).unwrap().exposure_usd, 0.0);
    // A void stays a refund whatever the fill is corrected to.
    l.amend_fill("a", fill(10.0, 0.5, 0.2), "fee", &json!({}))
        .unwrap();
    assert_eq!(l.settlement("M1").unwrap().unwrap().pnl, 0.0);
}

#[test]
fn a_late_fee_correction_reaches_the_settled_profit() {
    let d = Dir::new();
    let l = open(&d);
    bought(&l, "a", "M1", 10);
    l.settle_market("M1", Resolution::Win(Side::Up)).unwrap();
    l.amend_fill("a", fill(10.0, 0.5, 0.25), "fee", &json!({}))
        .unwrap();
    close(l.settlement("M1").unwrap().unwrap().pnl, 4.75);
    assert_eq!(l.order("a").unwrap().unwrap().status, OrderStatus::Filled);
}

#[test]
fn halt_survives_restart_and_is_cleared_only_when_nothing_is_open() {
    let d = Dir::new();
    let l = open(&d);
    l.insert_order(&buy("a", "M1", 10), 6.2).unwrap();
    l.update_order("a", OrderStatus::Unknown, None, None, "unknown", &json!({}))
        .unwrap();
    assert!(l.latch_halt("unknown_order", json!(null)).unwrap());
    assert!(
        !l.latch_halt("second", json!(null)).unwrap(),
        "first reason stays"
    );
    drop(l);
    let l = open(&d);
    assert_eq!(l.halt().unwrap().as_deref(), Some("unknown_order"));
    assert!(matches!(
        l.clear_halt("looked"),
        Err(JournalError::Refused(m)) if m.contains("order a is UNKNOWN")
    ));
    let op = Ledger::attach(d.db()).unwrap();
    op.resolve_order("a", &Manual::NotFilled, "not on the exchange")
        .unwrap();
    assert!(matches!(op.clear_halt(" "), Err(JournalError::Refused(_))));
    assert_eq!(
        op.clear_halt("resolved by hand").unwrap().as_deref(),
        Some("unknown_order")
    );
    assert_eq!(l.halt().unwrap(), None, "the running bot sees it");
    assert_eq!(l.clear_halt("again").unwrap(), None);
    let kinds: Vec<String> = l
        .recent_events(2)
        .unwrap()
        .into_iter()
        .map(|e| e.kind)
        .collect();
    assert_eq!(kinds, ["operator_resolve", "operator_clear_halt"]);
}

#[test]
fn errors_in_a_row_halt_across_restarts() {
    let d = Dir::new();
    let l = open(&d);
    assert_eq!(l.note_order_result(false, 3).unwrap(), 1);
    l.note_order_result(true, 3).unwrap();
    l.note_order_result(false, 3).unwrap();
    l.note_order_result(false, 3).unwrap();
    assert_eq!(l.halt().unwrap(), None);
    drop(l);
    let l = open(&d);
    assert_eq!(l.note_order_result(false, 3).unwrap(), 3);
    assert_eq!(l.halt().unwrap().as_deref(), Some("order_errors"));
    l.clear_halt("key renewed").unwrap();
    assert_eq!(l.note_order_result(false, 3).unwrap(), 1);
}

#[test]
fn a_disputed_fill_blocks_until_the_operator_states_the_size() {
    let d = Dir::new();
    let l = open(&d);
    bought(&l, "a", "M1", 10);
    l.settle_market("M1", Resolution::Win(Side::Up)).unwrap();
    l.flag_mismatch("a", 8.0, json!({})).unwrap();
    assert_eq!(l.halt().unwrap().as_deref(), Some("fill_mismatch"));
    assert!(l.clear_halt("x").is_err());
    let truth = Manual::Filled {
        fill: fill(8.0, 0.5, 0.08),
        order_id: None,
    };
    assert_eq!(
        l.resolve_order("a", &truth, "order page says 8").unwrap(),
        OrderStatus::Cancelled
    );
    close(l.settlement("M1").unwrap().unwrap().pnl, 8.0 - 4.08);
    assert!(l.mismatched_orders().unwrap().is_empty());
    assert!(l.clear_halt("fixed").unwrap().is_some());
}

#[test]
fn the_operator_cannot_enter_nonsense() {
    let d = Dir::new();
    let l = open(&d);
    l.insert_order(&buy("a", "M1", 10), 6.2).unwrap();
    let filled = |s, p, f| Manual::Filled {
        fill: fill(s, p, f),
        order_id: Some("x9".into()),
    };
    let refused = |m: &Manual| {
        assert!(l.resolve_order("a", m, "checked").is_err(), "{m:?}");
    };
    refused(&Manual::NotFilled); // SUBMITTING belongs to the bot
    l.update_order(
        "a",
        OrderStatus::Open,
        None,
        Some(fill(2.0, 0.6, 0.0)),
        "ack",
        &json!({}),
    )
    .unwrap();
    refused(&filled(10.0, 0.6, 0.1)); // an open order while the bot trades on
    l.latch_halt("stuck", json!(null)).unwrap();
    refused(&Manual::NotFilled); // two are already confirmed
    refused(&filled(1.0, 0.6, 0.0));
    refused(&filled(11.0, 0.6, 0.0));
    refused(&filled(10.0, 0.61, 0.0)); // above the limit
    refused(&filled(10.0, 0.6, 0.3)); // above the cap
    refused(&filled(10.0, 0.6, -0.1));
    refused(&filled(0.0, 0.6, 0.0));
    assert!(l.resolve_order("a", &filled(10.0, 0.6, 0.1), "").is_err());
    assert!(l.resolve_order("b", &Manual::NotFilled, "x").is_err());
    assert_eq!(
        l.resolve_order("a", &filled(10.0, 0.59, 0.1), "order page")
            .unwrap(),
        OrderStatus::Filled
    );
    let row = l.order("a").unwrap().unwrap();
    assert_eq!(row.fill(), fill(10.0, 0.59, 0.1));
    assert_eq!(row.order_id.as_deref(), Some("x9"));
    refused(&Manual::NotFilled); // final and undisputed
}

#[test]
fn raw_fills_are_kept_once() {
    let d = Dir::new();
    let l = open(&d);
    assert!(l.add_fill("t1", "x1", &json!({"n": 1})).unwrap());
    assert!(!l.add_fill("t1", "x1", &json!({"n": 2})).unwrap());
    l.add_fill("t2", "x1", &json!({"n": 3})).unwrap();
    assert_eq!(l.fills("x1").unwrap(), [json!({"n": 1}), json!({"n": 3})]);
}

//! The safety properties, each against the fake exchange.

mod common;

use common::*;
use journal::{Fill, JournalError, Manual, OrderStatus};
use kalshi_exec::Clock;
use market::{Gateway, Outcome, Side};
use serde_json::json;
use std::time::Duration;

const MARKET_CLOSED: &str = r#"{"error":{"code":"market_closed"}}"#;

// ------------------------------------------------------------------ sending

#[tokio::test]
async fn orders_are_on_disk_before_they_are_sent_and_the_fee_becomes_exact() {
    let h = H::new().await;
    let mut g = h.ready().await;
    for (id, side, limit) in [("up", Side::Up, 0.81), ("down", Side::Down, 0.76)] {
        let o = g.submit(&h.buy(id, side, 50, limit)).await.unwrap();
        assert_done(&o, 50.0);
        assert_eq!(row(&g, id).avg_px, Some(limit));
    }
    assert_eq!(h.ex().ledger_at_send, [Some(OrderStatus::Submitting); 2]);
    assert_eq!(h.ex().bodies[1]["price"], "0.2400");
    // The answer has a fee per contract cut to four decimals; the read-back a second later is exact.
    assert_eq!(row(&g, "down").fee, 0.635);
    g.tick(h.clock.wall()).await.unwrap();
    assert_eq!(h.ex().count("GET"), 0, "not yet");
    h.run(&mut g, 1).await;
    near(row(&g, "down").fee, 0.07 * 0.24 * 0.76 * 50.0);
    assert_eq!(halt(&g), None);
    near(
        g.position(MK, "").unwrap().spent_usd,
        50.0 * (0.81 + 0.76) + 0.07 * 50.0 * (0.81 * 0.19 + 0.76 * 0.24),
    );
    let disk = h.disk();
    assert!(disk.contains("average_fee_paid"));
    for secret in [h.key_id(), "KALSHI-ACCESS", "PRIVATE"] {
        assert!(!disk.contains(secret), "{secret} reached the disk");
    }
}

#[tokio::test]
async fn partial_fill_no_fill_and_better_price() {
    let h = H::new().await;
    let mut g = h.ready().await;
    h.script(Script::Partial(2.0));
    h.script(Script::Partial(0.0));
    h.script(Script::FillAt(0.333333));
    for (id, want) in [("a", 2.0), ("b", 0.0), ("c", 3.0)] {
        let shares = if id == "c" { 3 } else { 5 };
        assert_done(
            &g.submit(&h.buy(id, Side::Up, shares, 0.43)).await.unwrap(),
            want,
        );
    }
    assert_eq!(row(&g, "a").status, OrderStatus::Cancelled);
    assert_eq!((row(&g, "b").avg_px, row(&g, "b").fee), (None, 0.0));
    assert_eq!(row(&g, "c").avg_px, Some(0.3333));
    h.run(&mut g, 3).await;
    near(row(&g, "c").avg_px.unwrap(), 0.333333);
    assert_eq!(halt(&g), None);
}

#[tokio::test]
async fn an_intent_is_sent_once_even_after_a_restart() {
    let h = H::new().await;
    let mut g = h.ready().await;
    let it = h.buy("a", Side::Up, 5, 0.5);
    g.submit(&it).await.unwrap();
    assert!(g.submit(&it).await.is_err());
    drop(g);
    let mut g = h.ready().await;
    assert!(g.submit(&it).await.is_err());
    assert_eq!(h.ex().creates(), 1);
}

#[tokio::test]
async fn what_must_not_be_sent_is_not_sent() {
    let h = H::new().await;
    let mut g = h.start();
    let ok = h.buy("a", Side::Up, 5, 0.5);
    assert!(g.submit(&ok).await.is_err(), "before recover");
    g.recover().await.unwrap();
    let with = |f: fn(&mut market::OrderIntent)| {
        let mut it = ok.clone();
        f(&mut it);
        it
    };
    for (it, why) in [
        (with(|i| i.ts -= 5.1), "old"),
        (with(|i| i.ts += 1.1), "future"),
        (with(|i| i.close_ts = T0 as i64), "closed"),
        (with(|i| i.limit = 0.995), "limit"),
        (with(|i| i.market = "../orders".into()), "ticker"),
        (h.sell("s", Side::Up, 1, 0.5), "can be sold"),
    ] {
        assert_rejected(&g.submit(&it).await.unwrap(), why);
    }
    g.halt("operator").unwrap();
    assert_rejected(&g.submit(&ok).await.unwrap(), "halted: operator");
    assert!(g.ledger().orders().unwrap().is_empty());
    assert!(h.ex().log.is_empty());
}

#[tokio::test]
async fn held_contracts_can_be_sold() {
    let h = H::new().await;
    let mut g = h.ready().await;
    g.submit(&h.buy("b", Side::Down, 10, 0.6)).await.unwrap();
    assert_rejected(
        &g.submit(&h.sell("s1", Side::Down, 11, 0.7)).await.unwrap(),
        "10 can be sold",
    );
    h.script(Script::Partial(4.0));
    assert_done(
        &g.submit(&h.sell("s2", Side::Down, 10, 0.7)).await.unwrap(),
        4.0,
    );
    let b = h.ex().bodies[1].clone();
    assert_eq!((&b["side"], &b["price"]), (&json!("bid"), &json!("0.3000")));
    assert_eq!(b["reduce_only"], true);
    h.run(&mut g, 3).await;
    assert_eq!(halt(&g), None);
    assert_eq!(g.position(MK, "").unwrap().held(Side::Down), 6.0);
    let fees = 0.07 * (0.24 * 10.0 + 0.21 * 4.0);
    near(g.account(T0).unwrap().exposure_usd, 6.0 - 2.8 + fees);
    h.ex().results.insert(MK.into(), json!({"result": "no"}));
    h.clock.advance(600.0);
    let s = h.run(&mut g, 2).await;
    near(s[0].pnl, 6.0 - 6.0 + 2.8 - fees);
}

// ------------------------------------------------------------------ refusals

#[tokio::test]
async fn refusals_in_a_row_halt_but_lack_of_money_does_not() {
    let h = H::new().await;
    let mut g = h.ready().await;
    for i in 0..6 {
        h.script(Script::Refuse(
            400,
            r#"{"code":"insufficient_balance"}"#.into(),
        ));
        let o = g.submit(&h.buy(&format!("m{i}"), Side::Up, 1, 0.5)).await;
        assert_rejected(&o.unwrap(), "insufficient_balance");
    }
    assert_eq!(halt(&g), None);
    for i in 0..5 {
        assert_eq!(halt(&g), None);
        h.script(Script::Refuse(400, MARKET_CLOSED.into()));
        let o = g.submit(&h.buy(&format!("r{i}"), Side::Up, 1, 0.5)).await;
        assert_rejected(&o.unwrap(), "market_closed");
        assert_eq!(row(&g, &format!("r{i}")).status, OrderStatus::Rejected);
    }
    assert_eq!(halt(&g).as_deref(), Some("order_errors"));
    let o = g.submit(&h.buy("z", Side::Up, 1, 0.5)).await.unwrap();
    assert_rejected(&o, "halted");
    assert_eq!(h.ex().creates(), 11);
    assert_eq!(g.account(T0).unwrap().exposure_usd, 0.0);
}

#[tokio::test]
async fn answers_that_prove_nothing_are_looked_up() {
    let cut = r#"{"order_id":"x1","fill_count":"5.00"}"#; // no remaining_count
    for (status, body) in [
        (500, "oops"),
        (503, MARKET_CLOSED),
        (408, ""),
        (409, MARKET_CLOSED),
        (400, "<html>"),
        (201, ""),
        (201, "{}"),
        (201, "[]"),
        (201, "not json"),
        (201, cut),
    ] {
        let h = H::new().await;
        let mut g = h.ready().await;
        h.script(Script::Answer(status, body.into()));
        let o = g.submit(&h.buy("a", Side::Up, 5, 0.5)).await.unwrap();
        assert_eq!(o, Outcome::Unknown, "{status} {body}");
        // The whole worst case is at risk until we know.
        let a = g.account(T0).unwrap();
        assert!(a.unknown == 1 && a.exposure_usd > 2.5, "{a:?}");
        h.run(&mut g, 1).await;
        let r = row(&g, "a");
        assert_eq!(
            (r.status, r.matched),
            (OrderStatus::Filled, 5.0),
            "{status} {body}"
        );
        assert_eq!(h.ex().creates(), 1);
    }
}

#[tokio::test]
async fn an_id_the_exchange_already_has_is_adopted() {
    let h = H::new().await;
    let mut g = h.ready().await;
    h.script(Script::Partial(3.0));
    g.submit(&h.buy("a", Side::Up, 5, 0.5)).await.unwrap();
    drop(g);
    // The ledger is lost, the exchange still knows the order.
    for f in std::fs::read_dir(&h.dir).unwrap() {
        std::fs::remove_file(f.unwrap().path()).unwrap();
    }
    let mut g = h.ready().await;
    let o = g.submit(&h.buy("a", Side::Up, 5, 0.5)).await.unwrap();
    assert_eq!(o, Outcome::Unknown);
    h.run(&mut g, 1).await;
    assert_eq!(row(&g, "a").matched, 3.0);
    assert_eq!(h.ex().orders.len(), 1);
}

// ------------------------------------------------------------------ unknown orders

#[tokio::test]
async fn a_timeout_is_followed_until_the_fill_shows_up() {
    let h = H::new().await;
    let mut g = h.ready().await;
    h.script(Script::Silent { accepted: true });
    h.ex().list_lags = true;
    let o = g.submit(&h.buy("a", Side::Down, 5, 0.6)).await.unwrap();
    assert_eq!(o, Outcome::Unknown);
    h.run(&mut g, 20).await;
    assert_eq!(
        row(&g, "a").status,
        OrderStatus::Unknown,
        "absence is not proof"
    );
    h.ex().list_lags = false;
    h.run(&mut g, 2).await;
    let r = row(&g, "a");
    assert_eq!(
        (r.status, r.matched, r.avg_px),
        (OrderStatus::Filled, 5.0, Some(0.6))
    );
    h.run(&mut g, 6).await;
    assert!(
        g.ledger().has_event("a", "reconcile").unwrap(),
        "read once more"
    );
    assert_eq!((h.ex().creates(), halt(&g)), (1, None));
}

#[tokio::test]
async fn an_order_that_never_shows_up_halts_and_waits_for_the_operator() {
    let h = H::new().await;
    let mut g = h.ready().await;
    h.script(Script::Silent { accepted: false });
    g.submit(&h.buy("a", Side::Up, 5, 0.5)).await.unwrap();
    h.run(&mut g, 59).await;
    assert_eq!(halt(&g), None);
    h.run(&mut g, 2).await;
    assert_eq!(halt(&g).as_deref(), Some("unknown_order"));
    h.run(&mut g, 300).await;
    assert_eq!(
        row(&g, "a").status,
        OrderStatus::Unknown,
        "never assumed dead"
    );
    let op = h.operator();
    assert!(matches!(
        op.clear_halt("trust me"),
        Err(JournalError::Refused(_))
    ));
    op.resolve_order("a", &Manual::NotFilled, "not on the order page")
        .unwrap();
    op.clear_halt("order checked").unwrap();
    let before = h.ex().count("GET");
    h.run(&mut g, 70).await;
    assert_eq!(h.ex().count("GET"), before, "no longer followed");
    assert_eq!(halt(&g), None);
    assert_done(&g.submit(&h.buy("b", Side::Up, 1, 0.5)).await.unwrap(), 1.0);
}

#[tokio::test]
async fn unusable_lookups_never_close_an_order() {
    let h = H::new().await;
    let mut g = h.ready().await;
    h.script(Script::Silent { accepted: true });
    g.submit(&h.buy("a", Side::Up, 5, 0.5)).await.unwrap();
    let cid = kalshi_exec::client_order_id("a");
    for body in [
        "".to_string(),
        "{}".into(),
        "[]".into(),
        r#"{"orders":null}"#.into(),
        r#"{"orders":[],"cursor":7}"#.into(),
        json!({"orders": [{"client_order_id": cid}]}).to_string(),
        json!({"orders": [{"client_order_id": cid, "status": "canceled"}]}).to_string(),
        json!({"orders": [{"client_order_id": cid, "status": "executed", "fill_count_fp": "5.00"}]}).to_string(),
    ] {
        h.ex().override_next("GET /portfolio/orders", 200, &body);
        h.run(&mut g, 2).await;
        let r = row(&g, "a");
        assert_eq!((r.status, r.matched), (OrderStatus::Unknown, 0.0), "{body}");
        assert!(h.ex().overrides.is_empty(), "it was asked");
    }
    h.run(&mut g, 2).await;
    assert_eq!(row(&g, "a").status, OrderStatus::Filled);
}

#[tokio::test]
async fn a_long_list_is_read_over_several_ticks() {
    let h = H::new().await;
    let mut g = h.ready().await;
    h.ex().page_size = 1;
    for id in ["a", "b", "c"] {
        g.submit(&h.buy(id, Side::Up, 1, 0.5)).await.unwrap();
    }
    h.script(Script::Silent { accepted: true });
    g.submit(&h.buy("d", Side::Up, 5, 0.5)).await.unwrap();
    h.run(&mut g, 4).await;
    assert_eq!(row(&g, "d").matched, 5.0);
    // A list that never ends is an error, not an absence.
    for i in 0..4 {
        g.submit(&h.buy(&format!("e{i}"), Side::Up, 1, 0.5))
            .await
            .unwrap();
    }
    h.script(Script::Silent { accepted: true });
    g.submit(&h.buy("f", Side::Up, 5, 0.5)).await.unwrap();
    h.run(&mut g, 30).await;
    assert_eq!(row(&g, "f").status, OrderStatus::Unknown);
    assert!(g.ledger().has_event("f", "lookup_failed").unwrap());
}

// ------------------------------------------------------------------ orders that keep working

#[tokio::test]
async fn a_working_remainder_is_cancelled_and_followed() {
    let h = H::new().await;
    let mut g = h.ready().await;
    h.script(Script::Rest(2.0));
    let o = g.submit(&h.buy("a", Side::Up, 5, 0.5)).await.unwrap();
    assert_eq!(o, Outcome::Unknown);
    assert_eq!(h.ex().count("DELETE"), 1);
    assert_eq!(row(&g, "a").status, OrderStatus::Open);
    // One more contract matched before the cancel arrived.
    h.ex().orders[0].filled = 3.0;
    h.run(&mut g, 7).await;
    let r = row(&g, "a");
    assert_eq!((r.status, r.matched), (OrderStatus::Cancelled, 3.0));
    assert_eq!(halt(&g), None);
}

#[tokio::test]
async fn an_order_that_cannot_be_cancelled_halts() {
    let h = H::new().await;
    let mut g = h.ready().await;
    h.ex().cancel_stuck = true;
    h.script(Script::Rest(0.0));
    g.submit(&h.buy("a", Side::Up, 5, 0.5)).await.unwrap();
    h.run(&mut g, 61).await;
    assert_eq!(halt(&g).as_deref(), Some("unknown_order"));
    assert!(h.ex().count("DELETE") > 10, "keeps trying");
    h.ex().cancel_stuck = false;
    h.run(&mut g, 4).await;
    assert_eq!(row(&g, "a").status, OrderStatus::Cancelled);
    assert!(halt(&g).is_some(), "only the operator resumes");
}

#[tokio::test]
async fn a_confirmed_fill_is_never_reduced() {
    let h = H::new().await;
    let mut g = h.ready().await;
    h.script(Script::Rest(2.0));
    g.submit(&h.buy("a", Side::Up, 5, 0.5)).await.unwrap();
    let mut o = h.ex().orders.pop().unwrap();
    h.run(&mut g, 2).await; // 404
    let r = row(&g, "a");
    assert_eq!((r.status, r.matched), (OrderStatus::Unknown, 2.0));
    (o.filled, o.resting) = (1.0, false);
    h.ex().orders.push(o);
    h.run(&mut g, 2).await;
    let r = row(&g, "a");
    assert_eq!((r.status, r.matched), (OrderStatus::Cancelled, 2.0));
    assert_eq!(halt(&g).as_deref(), Some("fill_mismatch"));
}

#[tokio::test]
async fn shutdown_cancels_what_is_working() {
    let h = H::new().await;
    let mut g = h.ready().await;
    h.ex().cancel_stuck = true;
    h.script(Script::Rest(0.0));
    g.submit(&h.buy("a", Side::Up, 5, 0.5)).await.unwrap();
    let n = h.ex().count("DELETE");
    g.shutdown().await.unwrap();
    assert_eq!(h.ex().count("DELETE"), n + 1);
}

// ------------------------------------------------------------------ restarts

#[tokio::test]
async fn a_crash_while_sending_is_resolved_by_lookup() {
    for reached in [true, false] {
        let h = H::new().await;
        let mut g = h.ready().await;
        h.script(Script::Silent { accepted: reached });
        let it = h.buy("a", Side::Up, 5, 0.5);
        // Abandon the request while it is on the wire, as a crash would.
        let cut = tokio::time::timeout(Duration::from_millis(100), g.submit(&it)).await;
        assert!(cut.is_err());
        assert_eq!(row(&g, "a").status, OrderStatus::Submitting);
        drop(g);
        h.clock.advance(10.0);
        let mut g = h.start();
        g.recover().await.unwrap();
        let want = if reached {
            OrderStatus::Filled
        } else {
            OrderStatus::Unknown
        };
        assert_eq!(row(&g, "a").status, want);
        assert!(g.submit(&it).await.is_err());
        assert_eq!(h.ex().creates(), 1);
    }
}

#[tokio::test]
async fn an_abandoned_submit_is_picked_up_without_a_restart() {
    let h = H::new().await;
    let mut g = h.ready().await;
    h.script(Script::Silent { accepted: true });
    let it = h.buy("a", Side::Up, 5, 0.5);
    let _ = tokio::time::timeout(Duration::from_millis(100), g.submit(&it)).await;
    h.run(&mut g, 1).await;
    assert_eq!(row(&g, "a").status, OrderStatus::Filled);
}

#[tokio::test]
async fn restarting_does_not_extend_the_deadline_of_an_unknown_order() {
    let h = H::new().await;
    let mut g = h.ready().await;
    h.script(Script::Silent { accepted: false });
    g.submit(&h.buy("a", Side::Up, 5, 0.5)).await.unwrap();
    h.run(&mut g, 40).await;
    drop(g);
    let mut g = h.ready().await;
    h.run(&mut g, 19).await;
    assert_eq!(halt(&g), None);
    h.run(&mut g, 3).await;
    assert!(halt(&g).is_some());
    drop(g);
    let g = h.ready().await;
    assert!(halt(&g).is_some(), "the halt survives as well");
}

#[tokio::test]
async fn a_clock_set_back_makes_unknown_orders_overdue() {
    let h = H::new().await;
    let mut g = h.ready().await;
    h.script(Script::Silent { accepted: false });
    g.submit(&h.buy("a", Side::Up, 5, 0.5)).await.unwrap();
    drop(g);
    h.clock.set_wall_back(3600.0);
    let g = h.ready().await;
    assert_eq!(halt(&g).as_deref(), Some("unknown_order"));
}

#[tokio::test]
async fn a_working_order_is_cancelled_on_restart() {
    let h = H::new().await;
    let mut g = h.ready().await;
    h.ex().cancel_stuck = true;
    h.script(Script::Rest(1.0));
    g.submit(&h.buy("a", Side::Up, 5, 0.5)).await.unwrap();
    drop(g);
    h.ex().cancel_stuck = false;
    let g = h.ready().await;
    let r = row(&g, "a");
    assert_eq!((r.status, r.matched), (OrderStatus::Cancelled, 1.0));
}

#[tokio::test]
async fn the_read_back_cut_off_by_a_crash_is_made_up_for() {
    let h = H::new().await;
    let mut g = h.ready().await;
    g.submit(&h.buy("a", Side::Up, 5, 0.5)).await.unwrap();
    drop(g); // before the read-back
    h.ex().orders[0].filled = 4.0;
    let mut g = h.ready().await;
    h.run(&mut g, 1).await;
    assert_eq!(halt(&g).as_deref(), Some("fill_mismatch"));
    let n = h.ex().log.len();
    drop(g);
    let mut g = h.ready().await;
    h.run(&mut g, 1).await;
    assert_eq!(
        h.ex().log.len(),
        n,
        "checked once, now it is the operator's"
    );
}

// ------------------------------------------------------------------ reading back

#[tokio::test]
async fn a_size_the_exchange_disputes_halts_until_corrected() {
    for (exchange, status) in [(5.0, OrderStatus::Filled), (2.0, OrderStatus::Cancelled)] {
        let h = H::new().await;
        let mut g = h.ready().await;
        h.script(Script::Partial(3.0));
        g.submit(&h.buy("a", Side::Up, 5, 0.5)).await.unwrap();
        h.ex().orders[0].filled = exchange;
        h.run(&mut g, 1).await;
        assert_eq!(halt(&g).as_deref(), Some("fill_mismatch"));
        assert_eq!(row(&g, "a").matched, 3.0, "not changed on its own");
        let op = h.operator();
        assert!(op.clear_halt("hm").is_err());
        let truth = Manual::Filled {
            fill: Fill {
                shares: exchange,
                avg_px: 0.5,
                fee: 0.02,
            },
            order_id: None,
        };
        assert_eq!(op.resolve_order("a", &truth, "order page").unwrap(), status);
        op.clear_halt("corrected").unwrap();
        h.run(&mut g, 30).await;
        assert_eq!((halt(&g), row(&g, "a").matched), (None, exchange));
    }
}

#[tokio::test]
async fn a_failing_read_back_is_retried_then_replaced_by_the_trades() {
    let h = H::new().await;
    let mut g = h.ready().await;
    g.submit(&h.buy("a", Side::Down, 50, 0.76)).await.unwrap();
    let path = "GET /portfolio/orders/x1";
    // A 429 is not a failed try.
    h.ex().override_next(path, 429, "");
    for _ in 0..4 {
        h.ex().override_next(path, 404, r#"{"code":"not_found"}"#);
    }
    h.run(&mut g, 40).await;
    assert_eq!(h.ex().count(path), 5);
    assert!(g.ledger().has_event("a", "fee_from_fills").unwrap());
    near(row(&g, "a").fee, 0.07 * 0.24 * 0.76 * 50.0);
    assert_eq!(halt(&g), None);
}

#[tokio::test]
async fn trades_that_disagree_with_the_ledger_halt() {
    let h = H::new().await;
    let mut g = h.ready().await;
    h.script(Script::Partial(3.0));
    g.submit(&h.buy("a", Side::Up, 5, 0.5)).await.unwrap();
    h.ex().orders[0].filled = 5.0;
    for _ in 0..4 {
        h.ex()
            .override_next("GET /portfolio/orders/x1", 404, r#"{"code":"not_found"}"#);
    }
    h.run(&mut g, 60).await;
    assert_eq!(halt(&g).as_deref(), Some("fill_mismatch"));
}

#[tokio::test]
async fn rate_limits_are_respected() {
    let h = H::new().await;
    let mut g = h.ready().await;
    h.script(Script::Refuse(429, "slow down".into()));
    let o = g.submit(&h.buy("a", Side::Up, 1, 0.5)).await.unwrap();
    assert_rejected(&o, "429");
    assert!(g.balance().await.is_err(), "the order's 429 counts");
    assert_eq!(h.ex().count("GET"), 0);
    h.clock.advance(3.1);
    near(g.balance().await.unwrap(), 123.45);
    // Ticks take at most the bucket, whatever there is to do.
    for i in 0..10 {
        g.submit(&h.buy(&format!("b{i}"), Side::Up, 1, 0.5))
            .await
            .unwrap();
    }
    let n = h.ex().count("GET");
    h.run(&mut g, 2).await;
    assert!(h.ex().count("GET") - n <= 4);
    h.run(&mut g, 10).await;
    for i in 0..10 {
        assert!(g.ledger().has_event(&format!("b{i}"), "reconcile").unwrap());
    }
}

#[tokio::test]
async fn a_ledger_failure_after_sending_halts_and_keeps_the_order_in_view() {
    let h = H::new().await;
    let mut g = h.ready().await;
    g.submit(&h.buy("a", Side::Up, 5, 0.5)).await.unwrap();
    // The exchange repeats an order id, which the ledger cannot store twice.
    h.ex().fixed_order_id = Some("x1".into());
    assert!(g.submit(&h.buy("b", Side::Up, 5, 0.5)).await.is_err());
    assert_eq!(halt(&g).as_deref(), Some("ledger_error"));
    assert_eq!(row(&g, "b").status, OrderStatus::Submitting);
    assert!(g.account(T0).unwrap().exposure_usd > 5.0);
    h.run(&mut g, 2).await;
    let r = row(&g, "b");
    assert_eq!(
        (r.status, r.order_id.as_deref()),
        (OrderStatus::Filled, Some("x2"))
    );
}

// ------------------------------------------------------------------ settlement

#[tokio::test]
async fn markets_settle_after_the_close_also_across_a_restart() {
    let h = H::new().await;
    let mut g = h.ready().await;
    for (m, result) in [
        ("M-WIN", json!({"result": "yes"})),
        ("M-LOSE", json!({"result": "no"})),
        ("M-VOID", json!({"result": "void"})),
        (
            "M-SPLIT",
            json!({"result": "scalar", "settlement_value_dollars": "0.5000"}),
        ),
        ("M-ODD", json!({"result": "???"})),
        ("M-NONE", json!({"result": "yes"})),
    ] {
        h.ex().results.insert(m.into(), result);
        let mut it = h.buy(m, Side::Up, 10, 0.4);
        it.market = m.into();
        if m == "M-NONE" {
            h.script(Script::Partial(0.0));
        }
        g.submit(&it).await.unwrap();
    }
    assert!(h.run(&mut g, 20).await.is_empty());
    assert_eq!(h.ex().count("GET /markets"), 0, "not before the close");
    drop(g);
    h.clock.advance(600.0);
    let mut g = h.ready().await;
    let mut s = h.run(&mut g, 30).await;
    s.sort_by(|a, b| a.market.cmp(&b.market));
    let fee = 0.07 * 0.24 * 10.0;
    assert_eq!(s.len(), 2);
    assert_eq!((s[0].market.as_str(), s[0].result), ("M-LOSE", Side::Down));
    near(s[0].pnl, -4.0 - fee);
    assert_eq!((s[1].market.as_str(), s[1].result), ("M-WIN", Side::Up));
    near(s[1].pnl, 6.0 - fee);
    near(g.ledger().settlement("M-VOID").unwrap().unwrap().pnl, 0.0);
    near(
        g.ledger().settlement("M-SPLIT").unwrap().unwrap().pnl,
        1.0 - fee,
    );
    assert_eq!(
        h.ex().count("GET /markets/M-NONE"),
        0,
        "nothing was bought there"
    );
    let a = g.account(h.clock.wall()).unwrap();
    near(a.total_pnl, 3.0 - 3.0 * fee);
    near(a.exposure_usd, 4.0 + fee); // the market whose result cannot be read stays at risk
}

#[tokio::test]
async fn settlement_waits_for_the_last_order() {
    let h = H::new().await;
    let mut g = h.ready().await;
    h.ex().results.insert(MK.into(), json!({"result": "yes"}));
    g.submit(&h.buy("a", Side::Up, 10, 0.4)).await.unwrap();
    h.clock.advance(595.0);
    h.script(Script::Silent { accepted: true });
    h.ex().list_lags = true;
    g.submit(&h.buy("b", Side::Up, 10, 0.4)).await.unwrap();
    assert!(h.run(&mut g, 20).await.is_empty());
    h.ex().list_lags = false;
    let s = h.run(&mut g, 6).await;
    near(s[0].pnl, 2.0 * (6.0 - 0.07 * 0.24 * 10.0));
}

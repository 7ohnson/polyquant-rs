mod common;

use common::*;
use kalshi_collector::fake::{FakeOrder, OrderScript};
use kalshi_exec::{
    client_order_id, Action, CallError, ExecError, ExecHooks, ManualResolution, RejectClass, Side,
    SubmitOutcome,
};
use kalshi_journal::{py_json_loads, OrderStatus, PyNum};
use std::sync::{Arc, Mutex};
use std::time::Duration;

const MK: &str = "KXBTC15M-26NOV240115-15";

fn data(e: &kalshi_exec::Executor, intent: &str, kind: &str) -> serde_json::Value {
    let ev = e
        .ledger()
        .events()
        .unwrap()
        .into_iter()
        .rev()
        .find(|x| x.intent.as_deref() == Some(intent) && x.kind == kind)
        .unwrap_or_else(|| panic!("没有 {kind} 事件"));
    py_json_loads(&ev.data).unwrap()
}

#[tokio::test]
async fn fill_up_and_down_then_reconcile_fee() {
    let h = H::new(1000.0, "fill").await;
    let mut e = h.ready().await;
    let up = req("kp|a|1|up", MK, Side::Up, Action::Buy, PyNum::Int(50), 0.81);
    let dn = req(
        "kp|a|1|down",
        MK,
        Side::Down,
        Action::Buy,
        PyNum::Int(50),
        0.76,
    );
    let out = e.submit_many(vec![up, dn]).await;
    assert!(matches!(
        out[0],
        Ok(SubmitOutcome::Acked {
            status: OrderStatus::Filled,
            ..
        })
    ));
    assert!(matches!(
        out[1],
        Ok(SubmitOutcome::Acked {
            status: OrderStatus::Filled,
            ..
        })
    ));
    let r = row(&e, "kp|a|1|up");
    assert_eq!(
        (
            r.status.as_str(),
            r.matched.as_deref(),
            r.avg_price.as_deref()
        ),
        ("FILLED", Some("50.0"), Some("0.81"))
    );
    assert!(r.order_id.is_some());
    let r = row(&e, "kp|a|1|down");
    assert_eq!(r.avg_price.as_deref(), Some("0.76"));
    let body = String::from_utf8(h.ex.state().bodies[1].clone()).unwrap();
    assert!(
        body.contains(r#""side": "ask""#) && body.contains(r#""price": "0.2400""#),
        "{body}"
    );
    let ack_fee = r.fee.clone().unwrap();
    assert_eq!(e.pending_reconciles(), 2);
    h.clock.advance(0.5);
    assert_eq!(e.tick().await.unwrap().reconciled, 0, "不到 1 秒不查");
    h.clock.advance(0.5);
    assert_eq!(e.tick().await.unwrap().reconciled, 2);
    let r = row(&e, "kp|a|1|down");
    assert_eq!(r.fee.as_deref(), Some("0.638400"), "交易所费原文");
    assert_ne!(Some(ack_fee), r.fee);
    assert_eq!(
        r.charge.as_deref(),
        Some("38.6384"),
        "sqlite 文本:50×0.76+0.6384"
    );
    assert_eq!(
        kinds(&e, "kp|a|1|down"),
        ["SUBMITTING", "ack", "FILLED", "reconcile"]
    );
    let rc = data(&e, "kp|a|1|down", "reconcile");
    assert_eq!(rc["status"], "executed");
    assert_eq!(rc["fill"], "50.00");
    assert_eq!(rc["cost"], "38.000000");
    assert_eq!((e.err_streak(), e.unknown_streak()), (0, 0));
    assert_eq!(h.ex.creates(), 2);
    assert_no_secrets(&h.path, &h.ex);
}

#[tokio::test]
async fn partial_nofill_price_improvement() {
    let h = H::new(1000.0, "partial").await;
    let mut e = h.ready().await;
    h.ex.push_script(OrderScript::Partial { filled: 2.0 });
    h.ex.push_script(OrderScript::NoFill);
    h.ex.push_script(OrderScript::FillAt { yes_price: 0.40 });
    let a = e
        .submit(req("p1", MK, Side::Up, Action::Buy, PyNum::Int(5), 0.43))
        .await
        .unwrap();
    let b = e
        .submit(req(
            "p2",
            MK,
            Side::Up,
            Action::Buy,
            PyNum::Float(2.5),
            0.43,
        ))
        .await
        .unwrap();
    let c = e
        .submit(req("p3", MK, Side::Up, Action::Buy, PyNum::Int(5), 0.43))
        .await
        .unwrap();
    assert!(
        matches!(a, SubmitOutcome::Acked { status: OrderStatus::Cancelled, matched, .. } if matched == 2.0)
    );
    assert!(
        matches!(b, SubmitOutcome::Acked { status: OrderStatus::Cancelled, matched, .. } if matched == 0.0)
    );
    assert!(matches!(
        c,
        SubmitOutcome::Acked {
            status: OrderStatus::Filled,
            ..
        }
    ));
    let r = row(&e, "p1");
    assert_eq!(
        (
            r.status.as_str(),
            r.matched.as_deref(),
            r.avg_price.as_deref()
        ),
        ("CANCELLED", Some("2.0"), Some("0.43"))
    );
    let r = row(&e, "p2");
    assert_eq!(
        (
            r.quantity.as_str(),
            r.matched.as_deref(),
            r.avg_price.as_deref(),
            r.charge.as_deref()
        ),
        ("2.5", Some("0.0"), None, Some("0.0"))
    );
    assert_eq!(r.fee.as_deref(), Some("0.0"));
    assert_eq!(row(&e, "p3").avg_price.as_deref(), Some("0.4"));
    h.clock.advance(1.0);
    e.tick().await.unwrap();
    assert_eq!(row(&e, "p2").fee.as_deref(), Some("0.000000"));
    assert_eq!(e.counters().reconcile_mismatch, 0);
    assert_eq!(h.ex.creates(), 3);
}

struct Zero(Arc<Mutex<Vec<String>>>);
impl ExecHooks for Zero {
    fn balance_zero(&mut self, t: &str) {
        self.0.lock().unwrap().push(t.to_string());
    }
}

#[tokio::test]
async fn rejects_three_classes() {
    let h = H::new(1000.0, "rejects").await;
    let mut e = h
        .ready_with(kalshi_exec::ExecConfig {
            shard_index: Some(2),
            ..cfg()
        })
        .await;
    let zeroed = Arc::new(Mutex::new(Vec::new()));
    e.set_hooks(Box::new(Zero(zeroed.clone())));
    h.ex.push_script(OrderScript::RejectFunds);
    h.ex.push_script(OrderScript::RejectShard);
    h.ex.push_script(OrderScript::RejectOther);
    h.ex.push_script(OrderScript::RejectFunds);
    let a = e
        .submit(req("r1", MK, Side::Up, Action::Buy, PyNum::Int(5), 0.5))
        .await
        .unwrap();
    assert_eq!(
        a,
        SubmitOutcome::Rejected {
            class: RejectClass::Funds,
            code: 400
        }
    );
    assert_eq!(
        kinds(&e, "r1"),
        ["SUBMITTING", "rejected", "REJECTED", "balance_insufficient"]
    );
    assert_eq!(e.err_streak(), 0, "资金类不计连错");
    let b = e
        .submit(req("r2", MK, Side::Up, Action::Buy, PyNum::Int(5), 0.5))
        .await
        .unwrap();
    assert_eq!(
        b,
        SubmitOutcome::Rejected {
            class: RejectClass::ShardFunds,
            code: 404
        }
    );
    assert_eq!(
        kinds(&e, "r2"),
        [
            "SUBMITTING",
            "rejected",
            "REJECTED",
            "shard_balance_missing"
        ]
    );
    assert_eq!(
        data(&e, "r2", "shard_balance_missing"),
        serde_json::json!({"ticker": MK, "shard": 2})
    );
    let c = e
        .submit(req("r3", MK, Side::Up, Action::Buy, PyNum::Int(5), 0.5))
        .await
        .unwrap();
    assert_eq!(
        c,
        SubmitOutcome::Rejected {
            class: RejectClass::Other,
            code: 400
        }
    );
    assert_eq!(kinds(&e, "r3"), ["SUBMITTING", "rejected", "REJECTED"]);
    assert_eq!(e.err_streak(), 1);
    let d = e
        .submit(req("r4", MK, Side::Up, Action::Sell, PyNum::Int(5), 0.5))
        .await
        .unwrap();
    assert_eq!(
        d,
        SubmitOutcome::Rejected {
            class: RejectClass::Other,
            code: 400
        }
    );
    assert_eq!(e.err_streak(), 2);
    assert_eq!(
        *zeroed.lock().unwrap(),
        vec![MK.to_string(), MK.to_string()]
    );
    let r = row(&e, "r1");
    assert_eq!(
        (
            r.status.as_str(),
            r.matched.as_deref(),
            r.charge.as_deref(),
            r.order_id.as_deref()
        ),
        ("REJECTED", Some("0.0"), Some("0.0"), None)
    );
    let err = data(&e, "r1", "rejected")["error"]
        .as_str()
        .unwrap()
        .to_string();
    assert!(
        err.starts_with("HTTP 400: ") && err.contains("insufficient_balance"),
        "{err}"
    );
    assert_eq!(e.counters().balance_insufficient, 2);
    assert_eq!(h.ex.creates(), 4);
}

#[tokio::test]
async fn error_streak_halts_and_blocks_new_orders() {
    let h = H::new(1000.0, "errhalt").await;
    let mut e = h.ready().await;
    for i in 0..5 {
        h.ex.push_script(OrderScript::RejectOther);
        e.submit(req(
            &format!("e{i}"),
            MK,
            Side::Up,
            Action::Buy,
            PyNum::Int(1),
            0.5,
        ))
        .await
        .unwrap();
    }
    assert_eq!(e.err_streak(), 5);
    assert_eq!(
        e.ledger().halt().unwrap().as_deref(),
        Some("order_errors:5")
    );
    let halts = events_of(&e, "halt");
    assert_eq!(halts.len(), 1);
    assert_eq!(halts[0].data, r#"{"code": "order_errors", "n": 5}"#);
    let x = e
        .submit(req("e9", MK, Side::Up, Action::Buy, PyNum::Int(1), 0.5))
        .await;
    assert!(matches!(x, Err(ExecError::Halted(_))));
    assert_eq!(h.ex.creates(), 5, "停机后不再发");
    assert!(
        e.ledger().rows().unwrap().iter().all(|r| r.intent != "e9"),
        "停机拦下的不写账本"
    );
}

#[tokio::test]
async fn timeout_executed_is_found_and_filled() {
    let h = H::new(1000.0, "to-yes").await;
    let mut e = h.ready().await;
    h.ex.push_script(OrderScript::Timeout {
        executed: true,
        hold: Duration::from_secs(3),
    });
    let o = e
        .submit(req("t1", MK, Side::Down, Action::Buy, PyNum::Int(5), 0.6))
        .await
        .unwrap();
    assert_eq!(o, SubmitOutcome::Unknown);
    let r = row(&e, "t1");
    assert_eq!(
        (
            r.status.as_str(),
            r.matched.as_deref(),
            r.order_id.as_deref()
        ),
        ("UNKNOWN", Some("0.0"), None)
    );
    let u = data(&e, "t1", "unknown");
    assert!(u["error"].as_str().unwrap().starts_with("Timeout: "), "{u}");
    assert_eq!(u["client_id"], client_order_id("t1"));
    assert_eq!(
        (e.err_streak(), e.unknown_streak(), e.unresolved_unknown()),
        (1, 1, 1)
    );
    let rep = e.tick().await.unwrap();
    assert_eq!(rep.resolved, 1);
    let r = row(&e, "t1");
    assert_eq!(
        (
            r.status.as_str(),
            r.matched.as_deref(),
            r.avg_price.as_deref()
        ),
        ("FILLED", Some("5.0"), Some("0.6"))
    );
    assert!(r.order_id.is_some());
    assert_eq!(
        r.fee.as_deref(),
        Some("0.084000"),
        "交易所费原文(0.07×5×0.4×0.6)"
    );
    assert_eq!(
        kinds(&e, "t1"),
        [
            "SUBMITTING",
            "unknown",
            "UNKNOWN",
            "unknown_resolved",
            "FILLED",
            "reconcile"
        ]
    );
    assert_eq!(e.unresolved_unknown(), 0);
    assert_eq!(
        e.unknown_streak(),
        1,
        "追查查清不清零连续状态不明计数;下一笔确定答复才清"
    );
    assert_eq!(h.ex.creates(), 1);
    assert_eq!(h.ex.state().duplicate_arrivals, 0);
    e.submit(req("t2", MK, Side::Up, Action::Buy, PyNum::Int(1), 0.5))
        .await
        .unwrap();
    assert_eq!((e.err_streak(), e.unknown_streak()), (0, 0));
}

#[tokio::test]
async fn timeout_not_executed_stays_unknown_halts_then_operator() {
    let h = H::new(1000.0, "to-no").await;
    let mut e = h.ready().await;
    h.ex.push_script(OrderScript::Timeout {
        executed: false,
        hold: Duration::from_secs(3),
    });
    assert_eq!(
        e.submit(req("t1", MK, Side::Up, Action::Buy, PyNum::Int(5), 0.6))
            .await
            .unwrap(),
        SubmitOutcome::Unknown
    );
    let mut halted = false;
    for _ in 0..40 {
        h.clock.advance(2.0);
        if e.tick().await.unwrap().unknown_halt {
            halted = true;
            break;
        }
        assert_eq!(row(&e, "t1").status, "UNKNOWN");
    }
    assert!(halted);
    assert_eq!(row(&e, "t1").status, "UNKNOWN");
    assert_eq!(e.ledger().halt().unwrap().as_deref(), Some("unknown_order"));
    assert!(events_of(&e, "unknown_not_found").is_empty());
    let st = e
        .operator_resolve(
            "t1",
            ManualResolution::NotPlaced,
            "ops",
            "演示环境核过:交易所没有这张单",
        )
        .unwrap();
    assert_eq!(st, OrderStatus::Cancelled);
    let r = row(&e, "t1");
    assert_eq!(
        (r.status.as_str(), r.matched.as_deref()),
        ("CANCELLED", Some("0.0"))
    );
    let d = data(&e, "t1", "operator_resolve");
    assert_eq!(d["operator"], "ops");
    assert_eq!(d["resolution"]["kind"], "not_placed");
    assert_eq!(
        e.ledger().halt().unwrap().as_deref(),
        Some("unknown_order"),
        "操作员定终态不清闩锁"
    );
    assert_eq!(e.unresolved_unknown(), 0);
    assert_eq!(h.ex.creates(), 1);
}

#[tokio::test]
async fn read_delay_then_found() {
    let h = H::new(1000.0, "readdelay").await;
    let mut e = h.ready().await;
    h.ex.with(|s| s.read_delay = 2);
    h.ex.push_script(OrderScript::Timeout {
        executed: true,
        hold: Duration::from_secs(3),
    });
    e.submit(req("t1", MK, Side::Up, Action::Buy, PyNum::Int(5), 0.6))
        .await
        .unwrap();
    for _ in 0..2 {
        e.tick().await.unwrap();
        h.clock.advance(2.0);
    }
    assert_eq!(row(&e, "t1").status, "UNKNOWN");
    e.tick().await.unwrap();
    assert_eq!(row(&e, "t1").status, "FILLED");
}

#[tokio::test]
async fn half_response_both_ways() {
    let h = H::new(1000.0, "half").await;
    let mut e = h.ready().await;
    h.ex.push_script(OrderScript::HalfResponse { executed: true });
    h.ex.push_script(OrderScript::HalfResponse { executed: false });
    assert_eq!(
        e.submit(req("h1", MK, Side::Up, Action::Buy, PyNum::Int(3), 0.5))
            .await
            .unwrap(),
        SubmitOutcome::Unknown
    );
    assert_eq!(
        e.submit(req("h2", MK, Side::Up, Action::Buy, PyNum::Int(3), 0.5))
            .await
            .unwrap(),
        SubmitOutcome::Unknown
    );
    assert_eq!((e.unknown_streak(), e.err_streak()), (2, 2));
    e.tick().await.unwrap();
    assert_eq!(row(&e, "h1").status, "FILLED");
    for _ in 0..16 {
        h.clock.advance(2.0);
        e.tick().await.unwrap();
    }
    assert_eq!(row(&e, "h2").status, "UNKNOWN", "查不到不自动判没下");
    assert_eq!(h.ex.creates(), 2);
}

#[tokio::test]
async fn unknown_unresolved_halts_after_60s() {
    let h = H::new(1000.0, "unk-halt").await;
    let mut e = h.ready().await;
    h.ex.push_script(OrderScript::Timeout {
        executed: true,
        hold: Duration::from_secs(3),
    });
    e.submit(req("u1", MK, Side::Up, Action::Buy, PyNum::Int(3), 0.5))
        .await
        .unwrap();
    h.ex.with(|s| {
        s.get_429
            .extend(std::iter::repeat_n(Some("1".to_string()), 200))
    });
    let m0 = h.clock_mono();
    let mut halted = false;
    for _ in 0..100 {
        h.clock.advance(2.0);
        let rep = e.tick().await.unwrap();
        if rep.unknown_halt {
            assert!(h.clock_mono() - m0 > 60.0);
            halted = true;
            break;
        }
        assert!(h.clock_mono() - m0 <= 60.0 + 60.0, "该停没停");
    }
    assert!(halted);
    assert_eq!(e.ledger().halt().unwrap().as_deref(), Some("unknown_order"));
    assert_eq!(
        events_of(&e, "halt")[0].data,
        r#"{"code": "unknown_order"}"#
    );
    assert_eq!(
        events_of(&e, "unknown_lookup_failed").len(),
        1,
        "查单失败只记第一次"
    );
    let x = e
        .submit(req("u2", MK, Side::Up, Action::Buy, PyNum::Int(3), 0.5))
        .await;
    assert!(matches!(x, Err(ExecError::Halted(_))));
    assert_eq!(h.ex.creates(), 1);
    h.ex.with(|s| s.get_429.clear());
    for _ in 0..60 {
        h.clock.advance(2.0);
        e.tick().await.unwrap();
        if row(&e, "u1").status == "FILLED" {
            break;
        }
    }
    assert_eq!(row(&e, "u1").status, "FILLED");
}

#[tokio::test]
async fn rate_limit_on_create_and_get() {
    let h = H::new(1000.0, "429").await;
    let mut e = h.ready().await;
    h.ex.push_script(OrderScript::RateLimit {
        retry_after: Some("7".into()),
    });
    let o = e
        .submit(req("l1", MK, Side::Up, Action::Buy, PyNum::Int(1), 0.5))
        .await
        .unwrap();
    assert_eq!(
        o,
        SubmitOutcome::Rejected {
            class: RejectClass::Other,
            code: 429
        }
    );
    assert_eq!(kinds(&e, "l1"), ["SUBMITTING", "rejected", "REJECTED"]);
    assert_eq!(e.err_streak(), 1);
    let lim = e.limiter();
    assert_eq!(
        (lim.n429, lim.by_endpoint.get("order_create").copied()),
        (1, Some(1))
    );
    let m0 = h.clock_mono();
    assert!(matches!(e.balance().await, Err(CallError::Deferred(s)) if s > 6.0));
    assert_eq!(h.clock_mono(), m0, "不睡");
    assert_eq!(e.counters().balance_errors, 0);
    balance_now(&mut e, &h).await;
    assert!(h.clock_mono() - m0 >= 7.0 - 1e-9, "退避过完才发");
    h.ex.push_script(OrderScript::RateLimit { retry_after: None });
    e.submit(req("l2", MK, Side::Up, Action::Buy, PyNum::Int(1), 0.5))
        .await
        .unwrap();
    assert!(e.limiter().backoff_left(h.clock_mono()) > 0.0);
    h.clock.advance(100.0);
    h.ex.with(|s| s.get_429.push_back(Some("2".into())));
    h.ex.with(|s| s.get_429.push_back(None));
    assert_eq!(
        e.balance().await.unwrap_err(),
        CallError::RateLimited(Some(2.0))
    );
    assert!(
        matches!(e.balance().await, Err(CallError::Deferred(_))),
        "退避里不发"
    );
    h.clock.advance(2.0);
    assert_eq!(e.balance().await.unwrap_err(), CallError::RateLimited(None));
    let m0 = h.clock_mono();
    let b = balance_now(&mut e, &h).await;
    assert!(h.clock_mono() - m0 >= 2.0);
    assert!((b.cash - 1000.0).abs() < 1e-9);
    assert_eq!(e.limiter().n429, 0, "GET 成功清零");
    assert_eq!(e.counters().balance_errors, 2);
}

#[tokio::test]
async fn ack_and_lookup_disagree_on_count() {
    let h = H::new(1000.0, "mismatch").await;
    let mut e = h.ready().await;
    h.ex.push_script(OrderScript::AckMismatch { ack_fill: 4.0 });
    e.submit(req("m1", MK, Side::Up, Action::Buy, PyNum::Int(5), 0.5))
        .await
        .unwrap();
    assert_eq!(
        (
            row(&e, "m1").status.as_str(),
            row(&e, "m1").matched.as_deref()
        ),
        ("CANCELLED", Some("4.0"))
    );
    h.clock.advance(1.0);
    e.tick().await.unwrap();
    let r = row(&e, "m1");
    assert_eq!(r.matched.as_deref(), Some("4.0"), "只记不改");
    assert_eq!(e.counters().reconcile_mismatch, 1);
    assert_eq!(
        data(&e, "m1", "reconcile_mismatch"),
        serde_json::json!({"ledger": "4.0", "exchange": "5.00"})
    );
    assert_eq!(
        kinds(&e, "m1"),
        [
            "SUBMITTING",
            "ack",
            "CANCELLED",
            "reconcile_mismatch",
            "halt",
            "reconcile"
        ]
    );
    assert_eq!(
        e.ledger().halt().unwrap().as_deref(),
        Some("reconcile_fill_above_ledger")
    );
}

#[tokio::test]
async fn duplicate_client_order_id_detected_and_never_resent() {
    let h = H::new(1000.0, "dup").await;
    let mut e = h.ready().await;
    e.submit(req("d1", MK, Side::Up, Action::Buy, PyNum::Int(2), 0.5))
        .await
        .unwrap();
    let again = e
        .submit(req("d1", MK, Side::Up, Action::Buy, PyNum::Int(2), 0.5))
        .await;
    assert!(matches!(again, Err(ExecError::AlreadySent(_))), "{again:?}");
    assert_eq!(h.ex.creates(), 1);
    let h2_path = tmp_ledger("dup-other");
    let led2 = kalshi_journal::Ledger::open(&h2_path, "fp-test", "live").unwrap();
    let mut e2 = kalshi_exec::Executor::new(led2, h.rest(), h.clock.clone(), cfg()).unwrap();
    e2.recover().await.unwrap();
    let o = e2
        .submit(req("d1", MK, Side::Up, Action::Buy, PyNum::Int(2), 0.5))
        .await
        .unwrap();
    assert_eq!(o, SubmitOutcome::Duplicate);
    let st = h.ex.state();
    assert_eq!(
        st.duplicate_arrivals, 1,
        "交易所检测到同一 client_order_id 第二次到达"
    );
    assert_eq!(st.cid_arrivals.get(&client_order_id("d1")), Some(&2));
    assert_eq!(st.orders.len(), 1, "交易所只有一张单");
    assert_eq!(
        kinds(&e2, "d1"),
        ["SUBMITTING", "duplicate_client_order_id", "UNKNOWN"]
    );
    assert_eq!((e2.err_streak(), e2.counters().duplicate_rejects), (0, 1));
    e2.tick().await.unwrap();
    let r = row(&e2, "d1");
    assert_eq!(
        (
            r.status.as_str(),
            r.matched.as_deref(),
            r.avg_price.as_deref()
        ),
        ("FILLED", Some("2.0"), Some("0.5"))
    );
    assert_eq!(r.order_id, row(&e, "d1").order_id, "同一张交易所单");
    assert!(events_of(&e2, "rejected").is_empty());
}

#[tokio::test]
async fn invalid_requests_never_touch_ledger_or_exchange() {
    let h = H::new(1000.0, "invalid").await;
    let mut e = h.ready().await;
    let bad = [
        req("i1", MK, Side::Up, Action::Buy, PyNum::Int(0), 0.5),
        req("i2", MK, Side::Up, Action::Buy, PyNum::Float(f64::NAN), 0.5),
        req("i3", MK, Side::Up, Action::Buy, PyNum::Float(-1.0), 0.5),
        req("i4", MK, Side::Up, Action::Buy, PyNum::Int(1), 0.0),
        req("i5", MK, Side::Up, Action::Buy, PyNum::Int(1), 1.0),
        req("i6", MK, Side::Up, Action::Buy, PyNum::Int(1), 0.995),
        req("i7", "", Side::Up, Action::Buy, PyNum::Int(1), 0.5),
        req("i8", "KX/../x", Side::Up, Action::Buy, PyNum::Int(1), 0.5),
        req("i9", MK, Side::Up, Action::Buy, PyNum::Float(0.001), 0.5),
        req("", MK, Side::Up, Action::Buy, PyNum::Int(1), 0.5),
        req(
            "i10",
            MK,
            Side::Up,
            Action::Buy,
            PyNum::Float(f64::INFINITY),
            0.5,
        ),
        req("i11", MK, Side::Up, Action::Buy, PyNum::Int(1), 0.00999),
    ];
    for r in bad {
        assert!(matches!(e.submit(r).await, Err(ExecError::Invalid(_))));
    }
    assert!(e.ledger().rows().unwrap().is_empty());
    assert!(e.ledger().events().unwrap().is_empty());
    assert_eq!(h.ex.creates(), 0);
}

#[tokio::test]
async fn settlement_delay_and_pnl() {
    let h = H::new(1000.0, "settle").await;
    let mut e = h.ready().await;
    h.ex.add_market(MK, "no", 2);
    e.submit(req("s1", MK, Side::Down, Action::Buy, PyNum::Int(10), 0.7))
        .await
        .unwrap();
    e.submit(req("s2", MK, Side::Up, Action::Buy, PyNum::Int(4), 0.3))
        .await
        .unwrap();
    h.clock.advance(1.0);
    e.tick().await.unwrap();
    h.clock.set_wall(T0 + 602.9);
    assert!(e.poll_settlements().await.unwrap().is_empty());
    assert!(h.ex.state().markets[MK].polls == 0);
    h.clock.set_wall(T0 + 603.0);
    assert!(e.poll_settlements().await.unwrap().is_empty());
    h.clock.advance(1.0);
    assert!(e.poll_settlements().await.unwrap().is_empty());
    h.clock.advance(1.0);
    let s = e.poll_settlements().await.unwrap();
    assert_eq!(s.len(), 1);
    let st = e.ledger().settlement(MK).unwrap().unwrap();
    let pnl = -(10.0 * 0.7 + 0.147) - (4.0 * 0.3 + 0.0588) + 10.0;
    assert_eq!(
        st.pnl.as_deref(),
        Some(kalshi_core::pyfmt::py_float_repr(kalshi_core::pyfmt::py_round_n(pnl, 6)).as_str())
    );
    assert_eq!(
        (
            st.result.as_deref(),
            st.source.as_deref(),
            st.expiration_value.as_deref()
        ),
        (Some("no"), Some("rest"), Some("60000.00"))
    );
    let ev = events_of(&e, "settled");
    assert_eq!(ev.len(), 1);
    let d = py_json_loads(&ev[0].data).unwrap();
    assert_eq!(d["market"], MK);
    assert!(e.poll_settlements().await.unwrap().is_empty(), "只结一次");
    assert_eq!(h.ex.state().markets[MK].polls, 3);
}

#[tokio::test]
async fn settlement_waits_for_active_orders() {
    let h = H::new(1000.0, "settle-active").await;
    let mut e = h.ready().await;
    h.ex.add_market(MK, "yes", 0);
    e.submit(req("a1", MK, Side::Up, Action::Buy, PyNum::Int(2), 0.5))
        .await
        .unwrap();
    h.ex.push_script(OrderScript::Timeout {
        executed: false,
        hold: Duration::from_secs(3),
    });
    e.submit(req("a2", MK, Side::Up, Action::Buy, PyNum::Int(2), 0.5))
        .await
        .unwrap();
    h.clock.set_wall(T0 + 604.0);
    assert!(
        e.poll_settlements().await.unwrap().is_empty(),
        "还有在途单不结"
    );
    assert!(e.ledger().settlement(MK).unwrap().is_none());
    for _ in 0..3 {
        h.clock.advance(15.0);
        e.tick().await.unwrap();
    }
    assert_eq!(row(&e, "a2").status, "UNKNOWN", "查不到不自动判没下");
    assert!(e.poll_settlements().await.unwrap().is_empty());
    e.operator_resolve("a2", ManualResolution::NotPlaced, "ops", "核过没有")
        .unwrap();
    h.clock.advance(1.0);
    let s = e.poll_settlements().await.unwrap();
    assert_eq!(s.len(), 1);
}

#[tokio::test]
async fn exit_cancels_open_orders() {
    let h = H::new(1000.0, "exit").await;
    let mut e = h.ready().await;
    h.ex.push_script(OrderScript::Resting);
    h.ex.push_script(OrderScript::Timeout {
        executed: false,
        hold: Duration::from_secs(3),
    });
    h.ex.with(|s| s.delete_5xx = 1);
    let o = e
        .submit(req("x1", MK, Side::Up, Action::Buy, PyNum::Int(2), 0.5))
        .await
        .unwrap();
    assert!(matches!(
        o,
        SubmitOutcome::Acked {
            status: OrderStatus::Open,
            ..
        }
    ));
    e.submit(req("x2", MK, Side::Up, Action::Buy, PyNum::Int(2), 0.5))
        .await
        .unwrap();
    assert!(kinds(&e, "x1").contains(&"cancel_open_failed".to_string()));
    let n = e.cancel_on_exit().await.unwrap();
    assert_eq!(n, 1);
    assert_eq!(
        kinds(&e, "x1").last().map(String::as_str),
        Some("cancel_on_exit")
    );
    assert_eq!(
        data(&e, "x2", "exit_with_unsent_or_unknown"),
        serde_json::json!({"status": "UNKNOWN"})
    );
    assert_eq!(h.ex.state().orders[0].status, "canceled");
    assert!(h
        .ex
        .state()
        .requests
        .iter()
        .any(|(m, p)| m == "DELETE" && p.starts_with("/portfolio/events/orders/")));
}

#[tokio::test]
async fn bad_signature_is_rejected_by_fake() {
    let h = H::new(1000.0, "badsig").await;
    let other = std::sync::Arc::new(kalshi_core::sign::Signer::Ed25519(Box::new(
        ed25519_dalek::SigningKey::from_bytes(&[9u8; 32]),
    )));
    let rest =
        kalshi_core::rest::Rest::new(&h.srv.rest_base(), Some((KEY_ID.into(), other))).unwrap();
    let mut e = kalshi_exec::Executor::new(h.ledger(), rest, h.clock.clone(), cfg()).unwrap();
    e.recover().await.unwrap();
    let o = e
        .submit(req("b1", MK, Side::Up, Action::Buy, PyNum::Int(1), 0.5))
        .await
        .unwrap();
    assert_eq!(
        o,
        SubmitOutcome::Rejected {
            class: RejectClass::Other,
            code: 401
        }
    );
    assert_eq!(h.ex.state().auth_fail, 1);
    assert_eq!(h.ex.creates(), 0);
    let bare = kalshi_core::rest::Rest::new(&h.srv.rest_base(), None).unwrap();
    assert!(kalshi_exec::Executor::new(h.ledger(), bare, h.clock.clone(), cfg()).is_err());
}

#[tokio::test]
async fn preexisting_fake_order_helper_shape() {
    let h = H::new(1000.0, "shape").await;
    let mut e = h.ready().await;
    e.submit(req("o1", MK, Side::Up, Action::Buy, PyNum::Int(1), 0.5))
        .await
        .unwrap();
    let oid = row(&e, "o1").order_id.unwrap();
    let raw = h
        .rest()
        .send_signed(
            "GET",
            &format!("/portfolio/orders/{oid}"),
            &[],
            None,
            Duration::from_secs(3),
        )
        .await
        .unwrap();
    let v = py_json_loads(&raw.text).unwrap();
    for k in [
        "order_id",
        "user_id",
        "client_order_id",
        "ticker",
        "outcome_side",
        "book_side",
        "type",
        "status",
        "yes_price_dollars",
        "no_price_dollars",
        "fill_count_fp",
        "remaining_count_fp",
        "initial_count_fp",
        "taker_fees_dollars",
        "maker_fees_dollars",
        "taker_fill_cost_dollars",
        "maker_fill_cost_dollars",
    ] {
        assert!(v["order"].get(k).is_some(), "缺 {k}");
    }
    let _unused: Option<FakeOrder> = None;
}

trait MonoExt {
    fn clock_mono(&self) -> f64;
}
impl MonoExt for H {
    fn clock_mono(&self) -> f64 {
        use kalshi_exec::Clock;
        self.clock.mono()
    }
}

//! Markets on Predict's second protocol (wallet::Protocol::Predict): the orders it takes, what becomes of them, their fee in USDT
//! on top of the price, the approval its exchange needs once, a market moved there while it is followed. The fake checks every
//! order it is asked for as Predict documents it (FakePredict::check_second); how the orders are signed and what their bodies
//! look like is checked against others' in parity.rs and wallet.rs.
use super::*;
use crate::rules::{cost, net, order_avg, order_cost, order_fee, order_most, order_protocol};
use crate::taker::journal;

const FEE: f64 = 0.02;

/// How many requests began with ``what`` so far.
fn asked(r: &Rig, what: &str) -> usize {
    r.api.calls.borrow().iter().filter(|c| c.starts_with(what)).count()
}

/// An hour before gold's first shut window, its market found on the second protocol.
async fn second_rig(pairs: &[(&str, &str)]) -> Rig {
    let r = rig(start() - 3_600_000, pairs);
    r.found_second().await;
    r
}

/// presend_rig() on the second protocol.
async fn presend_second(after_ms: i64, pairs: &[(&str, &str)]) -> Rig {
    let mut all = vec![("RULE_LEAD_MINUTES", "300")];
    all.extend_from_slice(pairs);
    let r = rig(moment() + after_ms, &all);
    r.found_second().await;
    r.me.borrow().track.get(&slug_of(start())).unwrap().borrow_mut().open_ms = r.clock.get();
    presend_quiet(with_feed(r)).await
}

/// The plan made now, and one turn: what the approvals' reads and the looks started, over.
async fn planned(r: &Rig) {
    r.me.borrow_mut().planned_ms = 0;
    flow::turn(&r.me).await;
    let task = r.me.borrow_mut().allowance_task.take();
    if let Some(task) = task {
        task.await.unwrap();
    }
}

fn close(a: f64, b: f64) -> bool {
    (a - b).abs() < 1e-9
}

/// The shares of each order sent.
fn sizes(r: &Rig) -> Vec<u128> {
    (0..r.created().len()).map(|i| r.taker_amount(i) / WEI).collect()
}

// -- an order from its offer to its result --

#[test]
fn a_window_on_the_second_protocol_is_bought_followed_priced_and_settled() {
    run(async {
        let r = second_rig(&[]).await;
        let (fake, tg) = notices(&r);
        r.api.fill_on_create.set(30.0);
        r.push(MID, book(&[("0.55", "100")], &[]));
        assert_eq!(r.created().len(), 1, "{}", r.word());
        r.sends().await;
        // its own endpoint, its own body: not wrapped, its outcome by its id there, its expiry a number, nothing of a taking one's
        assert_eq!((asked(&r, "POST /v2/orders"), asked(&r, "POST /orders")), (1, 0));
        let body = r.created()[0].clone();
        assert_eq!((&body["timeInForce"], &body["price"]), (&json!("GTD"), &json!((58 * WEI / 100).to_string())));
        assert_eq!(body["order"]["positionId"], POSITION_UP);
        assert_eq!((&body["order"]["makerAmount"], r.taker_amount(0)), (&json!((29 * WEI).to_string()), 50 * WEI));
        assert_eq!(body["order"]["expiration"], json!(start() / 1000 - taker::EXPIRY_BEFORE_S));
        assert!(body["data"].is_null() && body["slippageBps"].is_null() && body["reservedBalancePolicy"].is_null(), "{body}");
        // taken: the record says where it was placed
        let o = r.order(0);
        assert_eq!((o.state(), o.s("protocol").as_str(), o.i("fee_exp"), order_protocol(&o)), ("open", "PREDICT", 1, Protocol::Predict));
        // while it is out it may cost its limit and 2% on top: that much of the balance held
        assert!(close(order_most(&o, 50.0), 29.0 * 1.02), "{}", order_most(&o, 50.0));
        // read by its hash there, its rest withdrawn there
        r.advance(taker::FILL_READ_MS);
        orders::follow(&r.me).await;
        assert_eq!((r.order(0).f("filled"), r.order(0).state()), (30.0, "cancelling"));
        assert_eq!(asked(&r, &format!("GET /v2/orders/{}", o.s("hash"))), 1);
        assert_eq!((asked(&r, "POST /v2/orders/remove"), r.api.removed.borrow().clone()), (1, vec!["id1".to_string()]));
        // its fills not priced yet: at the limit, the fee as the rate asks — on top; every share bought is held
        let o = r.order(0);
        let at_limit = 30.0 * FEE * 0.58 * 0.42;
        assert!(close(order_fee(&o), at_limit) && close(order_cost(&o), 30.0 * 0.58 + at_limit), "{o:?}");
        // the sellers asked 55¢: its match events there, their fee in USDT
        r.api.exec_price.set(55 * WEI / 100);
        orders::executions(&r.me).await;
        assert_eq!(asked(&r, &format!("GET /v2/orders/matches?first=150&orderHashes={}", o.s("hash"))), 1);
        let (o, fee) = (r.order(0), 30.0 * FEE * 0.55 * 0.45);
        assert_eq!((o.f("avg"), o.is_true("avg_stated"), o.f("fee"), order_avg(&o)), (0.55, true, 0.0, 0.55));
        assert!(close(o.f("fee_usdt"), fee) && close(order_fee(&o), fee), "{o:?}");
        let fills = told(&fake, &tg, "成交").await;
        assert_eq!(fills.len(), 1, "{fills:?}");
        assert!(fills[0].contains("买涨 55.0¢ × 30 份（累计 30/50；黄金休市 4 档 ≤58¢）"), "{}", fills[0]);
        // to its end: what it took of the balance is the shares' price and the fee
        r.advance(1_000);
        orders::follow(&r.me).await;
        r.advance(taker::LATE_FILL_MS);
        orders::follow(&r.me).await;
        assert_eq!(r.order(0).state(), "final");
        {
            let t = r.me.borrow();
            let rec = t.record(&slug_of(start()), Some("on")).unwrap();
            assert!(close(cost(rec), 16.5 + fee) && close(net(rec), 30.0), "{} {}", cost(rec), net(rec));
            assert!(close(crate::rules::avg_price(rec), 0.55));
            assert!(close(t.usd(None).unwrap(), 1000.0 - 16.5 - fee), "{:?}", t.usd(None));
            assert!(close(t.spent_today(t.now(), "on"), 16.5 + fee));
        }
        // won: every share pays 1
        r.api.markets.borrow_mut().get_mut(MID).unwrap()["outcomes"][0]["status"] = json!("WON");
        r.clock.set(start() + 15 * 60_000 + taker::SETTLE_AFTER_MS);
        orders::settle(&r.me).await;
        let pnl = r.me.borrow().record(&slug_of(start()), Some("on")).unwrap().f("pnl");
        assert!((pnl - (30.0 - 16.5 - fee)).abs() < 1e-6, "{pnl}");
        let text = control::self_check(&r.me).await;
        assert!(text.contains("✅ 记账：1 张有成交的单，成交价都按 Predict 的成交记录核对过"), "{text}");
        // nothing of all this was asked of the first protocol's endpoints
        assert_eq!((asked(&r, "GET /orders/"), asked(&r, "POST /orders"), r.me.borrow().pricing.len()), (0, 0, 0));
    });
}

#[test]
fn an_order_signed_beforehand_there_is_the_one_sent() {
    run(async {
        let r = second_rig(&[("RULE_FAST_HOURS", "00:00-24:00")]).await;
        {
            let mut t = r.me.borrow_mut();
            let now = t.now();
            let _ = t.pace(now);
            look::presign(&mut t, now);
            assert_eq!((t.presigned, t.signed.len()), (1, 1));
        }
        r.push(MID, book(&[("0.55", "100")], &[]));
        r.sends().await;
        assert_eq!((r.created().len(), r.order(0).state(), r.me.borrow().presign_hits), (1, "open", 1));
        let signed: Vec<String> = r.me.borrow().signed.values().map(|(hash, _)| hash.clone()).collect();
        assert_eq!(signed, vec![order_in(&r.created()[0])["hash"].as_str().unwrap().to_string()]);
    });
}

/// The recording states the fee as it was taken, and /replay tells it so: in USDT, not in shares.
#[test]
fn the_recording_states_the_fee_in_usdt() {
    run(async {
        let (r, dir) = recording_rig("record-second", &[]);
        r.found_second().await;
        r.api.fill_on_create.set(30.0);
        r.push(MID, book(&[("0.55", "100")], &[]));
        r.sends().await;
        r.advance(taker::FILL_READ_MS);
        orders::follow(&r.me).await;
        r.api.exec_price.set(55 * WEI / 100);
        orders::executions(&r.me).await;
        let recorder = r.me.borrow().recorder.clone().unwrap();
        assert!(recorder.flush(5.0));
        let lines = crate::replay::read(&dir.join("books").join(format!("{}.jsonl", slug_of(start()))));
        let price = lines.iter().find(|l| l["e"] == "price").unwrap();
        assert!(close(price.f("fee_usdt"), 30.0 * FEE * 0.55 * 0.45) && price.f("fee") == 0.0, "{price}");
        let text = crate::replay::timeline(&lines, &crate::replay::Opts { all: true, ..Default::default() });
        assert!(text.contains("我们  成交价：均价 55¢ × 30 份，手续费 $0.1485（Predict 的成交记录）"), "{text}");
    });
}

#[test]
fn a_paper_order_there_costs_the_fee_on_top_too() {
    run(async {
        let r = second_rig(&[("RULE_TAKER", "paper")]).await;
        r.push(MID, book(&[("0.55", "100")], &[]));
        assert!(r.created().is_empty());
        let t = r.me.borrow();
        let rec = t.record(&slug_of(start()), Some("paper")).unwrap();
        let o = crate::rules::orders(rec).next().unwrap();
        assert_eq!((o.s("protocol").as_str(), o.f("filled"), o.f("avg")), ("PREDICT", 50.0, 0.55));
        assert!(close(cost(rec), 50.0 * (0.55 + FEE * 0.55 * 0.45)) && close(net(rec), 50.0), "{} {}", cost(rec), net(rec));
    });
}

/// The fee counts against the balance, the day's cap and the loss line, at its most, before an order goes out.
#[test]
fn the_sizes_leave_room_for_the_fee_on_top() {
    run(async {
        // $29 a day, or to lose in one: 50 shares at 58¢ fit on the first protocol; here 49 — each may cost 58¢ and 2% of it
        for cap in ["RULE_MAX_DAY_USD", "RULE_MAX_DAILY_LOSS_USD"] {
            for (second, shares) in [(false, 50), (true, 49)] {
                let r = rig(start() - 3_600_000, &[(cap, "29")]);
                if second { r.found_second().await } else { r.found().await }
                r.push(MID, book(&[("0.55", "100")], &[]));
                r.sends().await;
                assert_eq!(sizes(&r), [shares], "{cap} {second}: {}", r.word());
            }
        }
        // the balance: $29.50 is enough for 50 at 58¢, not for the fee of them
        for (second, shares) in [(false, 50), (true, 49)] {
            let r = rig(start() - 3_600_000, &[]);
            r.me.borrow_mut().usdt = Some(295 * WEI / 10);
            if second { r.found_second().await } else { r.found().await }
            r.push(MID, book(&[("0.55", "100")], &[]));
            r.sends().await;
            assert_eq!(sizes(&r), [shares], "{second}: {}", r.word());
        }
        // … and a day's cap that holds no order with its fee ($1.17: two at 58¢, not their fee) says so
        let r = second_rig(&[("RULE_MAX_DAY_USD", "1.17")]).await;
        r.push(MID, book(&[("0.55", "100")], &[]));
        r.sends().await;
        assert!(r.created().is_empty() && r.word().contains("不够一张最小订单"), "{}", r.word());
        // … signed beforehand for as many: the one sent
        let r = second_rig(&[("RULE_FAST_HOURS", "00:00-24:00")]).await;
        r.me.borrow_mut().usdt = Some(295 * WEI / 10);
        {
            let mut t = r.me.borrow_mut();
            let now = t.now();
            let _ = t.pace(now);
            look::presign(&mut t, now);
        }
        r.push(MID, book(&[("0.55", "100")], &[]));
        r.sends().await;
        assert_eq!((sizes(&r), r.me.borrow().presign_hits), (vec![49], 1));
        // the approval: $29.20 is enough for 50 at 58¢, not for the fee of them — the exchange would refuse the order
        for (tenths, sent) in [(292, 0), (296, 1)] {
            let r = second_rig(&[]).await;
            r.api.allowed_by.borrow_mut().insert(PREDICT_EXCHANGE, tenths * WEI / 10);
            r.me.borrow_mut().allowance.insert(PREDICT_EXCHANGE.into(), (r.clock.get(), tenths * WEI / 10));
            r.push(MID, book(&[("0.55", "100")], &[]));
            r.sends().await;
            assert_eq!(r.created().len(), sent, "{tenths}: {}", r.word());
        }
        for (cents, sent) in [(585, 0), (592, 1)] {
            let r = presend_second(2_000, &[]).await;
            r.api.allowed_by.borrow_mut().insert(PREDICT_EXCHANGE, cents * WEI / 100);
            r.me.borrow_mut().allowance.insert(PREDICT_EXCHANGE.into(), (r.clock.get(), cents * WEI / 100));
            presend_turn(&r).await;
            assert_eq!(r.created().len(), sent, "{cents}: {}", r.word());
        }
        // a pre-sent order of 10 at 58¢ takes $5.916 there: with $5.90 none goes
        for (usd, sent) in [(590, 0), (592, 1)] {
            let r = presend_second(2_000, &[]).await;
            r.me.borrow_mut().usdt = Some(usd * WEI / 100);
            presend_turn(&r).await;
            assert_eq!(r.created().len(), sent, "${usd}: {}", r.word());
            assert_eq!(r.word().contains("不够一张预发单"), sent == 0, "${usd}: {}", r.word());
        }
        // … and how many of them the money leaves on their way at once: $29.10 holds five of $5.80, four of $5.916
        for (second, out) in [(false, 5), (true, 4)] {
            let r = if second { presend_second(2_000, &[]).await } else { presend_rig(2_000, &[]).await };
            r.me.borrow_mut().usdt = Some(291 * WEI / 10);
            let t = r.me.borrow();
            assert_eq!(t.presend_pace(t.now()).map(|(n, ..)| n), Some(out), "{second}");
        }
        // and judged once more as its bytes leave: another window's order meanwhile, and the cap holds the fee as well
        let r = second_rig(&[("RULE_MAX_DAY_USD", "49.5")]).await;
        r.api.connect_delay.set(0.05);
        r.push(MID, book(&[("0.55", "100")], &[]));
        assert_eq!(r.order(0).f("shares"), 50.0); // ($29.58 of the day's $49.50)
        {
            let mut t = r.me.borrow_mut();
            let (now, other) = (t.now(), start() + 15 * 60_000);
            let rec = json!({"slug": slug_of(other), "mode": "on", "start_ms": other, "orders": [
                {"hash": format!("0x{}", "ef".repeat(32)), "state": "final", "shares": 40.0, "limit": 0.5, "filled": 40.0,
                 "avg": 0.5, "at": now}]});
            t.recs.insert(slug_of(other), rec.as_object().unwrap().clone());
        }
        r.sends().await; // ($20 more: $29.00 would have fitted, $29.58 does not)
        assert_eq!((r.created().len(), r.order(0).state()), (0, "not_sent"), "{:?}", r.order(0));
    });
}

/// The balance is judged with the fee once more as an order's bytes leave: $29.30 left by then, 50 shares at 58¢ take $29.58.
#[test]
fn an_order_the_balance_no_longer_holds_with_its_fee_is_not_sent() {
    run(async {
        for (tenths, sent) in [(293, 0), (296, 1)] {
            let r = second_rig(&[]).await;
            r.api.connect_delay.set(0.05);
            r.push(MID, book(&[("0.55", "100")], &[]));
            assert_eq!(r.order(0).f("shares"), 50.0);
            r.me.borrow_mut().usdt = Some(tenths * WEI / 10);
            r.sends().await;
            assert_eq!(r.created().len(), sent, "{tenths}: {:?}", r.order(0));
            // (on the book it holds as much: the status' open money)
            let open = crate::rules::open_cost(r.me.borrow().recs.open().into_iter().map(|(_, rec)| rec));
            assert!(close(open, if sent == 1 { 29.58 } else { 0.0 }), "{open}");
        }
        // … and bought, until its window is settled, what the fills cost with their fee
        let rec = json!({"mode": "on", "orders": [{"protocol": "PREDICT", "state": "final", "shares": 50.0, "limit": 0.58, "filled": 50.0, "avg": 0.55}]});
        assert!(close(crate::rules::open_cost([rec.as_object().unwrap()]), 27.5 + 50.0 * FEE * 0.55 * 0.45));
    });
}

/// An order that waits for the approval's read before it is signed: counted, and for the exchange it was read for, after it.
#[test]
fn an_order_is_judged_anew_after_what_it_waited_for() {
    let waiting = |r: &Rig, exchange: &'static str| {
        r.api.allowed_by.borrow_mut().insert(exchange, 100 * WEI);
        r.me.borrow_mut().allowance.insert(exchange.into(), (r.clock.get() - taker::ALLOWANCE_MS - 1, 100 * WEI));
        r.api.chain_delay.set(0.05);
        r.push(MID, book(&[("0.55", "100")], &[]));
        assert!(r.me.borrow().record(&slug_of(start()), Some("on")).is_none(), "nothing signed yet");
    };
    let over = |r: Rig| async move {
        crate::sync::sleep(0.12).await;
        r.sends().await;
        r
    };
    run(async {
        // another window's $20 meanwhile, $29 of the day's $49 left: 49 shares with their fee, not the 50 there was room for
        let r = second_rig(&[("RULE_MAX_DAY_USD", "49")]).await;
        waiting(&r, PREDICT_EXCHANGE);
        {
            let mut t = r.me.borrow_mut();
            let (now, other) = (t.now(), start() + 15 * 60_000);
            let rec = json!({"slug": slug_of(other), "mode": "on", "start_ms": other, "orders": [
                {"hash": format!("0x{}", "ef".repeat(32)), "state": "final", "shares": 40.0, "limit": 0.5, "filled": 40.0,
                 "avg": 0.5, "at": now}]});
            t.recs.insert(slug_of(other), rec.as_object().unwrap().clone());
        }
        let r = over(r).await;
        assert_eq!(sizes(&r), [49], "{}", r.word());
        // the market on the other protocol meanwhile: no order for its new exchange on the approval of the one before …
        let r = rig(start() - 3_600_000, &[]);
        r.found().await;
        waiting(&r, "CTF_EXCHANGE");
        migrate(&r);
        let there = r.api.markets.borrow()[MID].clone();
        let w = window(&r);
        let named = |mut m: Obj| {
            m.insert("_protocol".into(), json!("PREDICT"));
            m
        };
        w.borrow_mut().market = Some(named(there));
        let r = over(r).await;
        assert_eq!(r.created().len(), 0, "{}", r.word());
        // … the next look's, asked of that one
        r.push(MID, next_book(&[("0.54", "100")], &[]));
        let r = over(r).await;
        assert_eq!((asked(&r, "POST /v2/orders"), asked(&r, "POST /orders")), (1, 0), "{}", r.word());
    });
}

/// The shares a rule must win at for no loss, by what its orders really cost: the fee in shares on the first protocol, in USDT on
/// top on the second.
/// What Predict's match events state of the fee is what counts, not what the rate would come to; of events for more shares than
/// the order's record shows the record's part; short of its fills, and by the market's own curve, what the rate comes to.
#[test]
fn the_fee_counted_is_the_one_predict_states() {
    let order = |curve: i64| {
        let o = json!({"protocol": "PREDICT", "fee_exp": curve, "fee_bps": 200, "limit": 0.58, "shares": 50.0, "filled": 10.0});
        o.as_object().cloned().unwrap()
    };
    let exec = |shares: f64, value: f64, fee: f64| crate::predict::Execution { shares, value, fee_usdt: fee, ..Default::default() };
    for (events, whole, fee, cost) in [
        (exec(10.0, 5.5, 0.03), true, 0.03, 5.53),
        (exec(20.0, 11.0, 0.06), true, 0.03, 5.53),
        (exec(4.0, 2.2, 0.001), false, 10.0 * FEE * 0.568 * 0.432, 5.68 + 10.0 * FEE * 0.568 * 0.432),
    ] {
        let mut o = order(1);
        assert_eq!(crate::rules::book_execution(&mut o, &events), whole);
        assert!(close(order_fee(&o), fee) && close(order_cost(&o), cost), "{events:?}: {o:?}");
    }
    assert!(close(order_fee(&order(2)), 10.0 * FEE * (0.58_f64 * 0.42).powi(2)));
    // (a fee stated, and shares filled since: not the whole of it any more)
    let mut o = order(1);
    crate::rules::book_execution(&mut o, &exec(10.0, 5.5, 0.03));
    o.insert("filled".into(), json!(20.0));
    o.insert("avg_stated".into(), json!(false));
    assert!(close(order_fee(&o), 20.0 * FEE * 0.55 * 0.45), "{o:?}");
    // (what was bought in a window's course cost its fee as well)
    let mut live = order(1);
    live.insert("live".into(), json!(true));
    let rec = json!({"orders": [order(1), live], "result": "up", "side": "up", "pnl": 1.0});
    let (shares, spent, kept) = crate::rules::course_part(rec.as_object().unwrap());
    let cost = 5.8 + 10.0 * FEE * 0.58 * 0.42;
    assert!(shares == 10.0 && close(spent, cost) && kept.is_some_and(|k| close(k, 10.0 - cost)), "{shares} {spent} {kept:?}");
}

#[test]
fn a_rule_s_break_even_counts_the_fee_as_each_protocol_takes_it() {
    let record = |n: i64, protocol: &str| {
        let end = start() + n * 900_000;
        let mut o = json!({"id": "1", "hash": format!("0x{n}"), "state": "final", "shares": 100.0, "limit": 0.55, "filled": 100.0,
                           "avg": 0.55, "avg_stated": true, "at": end});
        if protocol == "PREDICT" {
            o["protocol"] = json!(protocol);
            o["fee_usdt"] = json!(100.0 * FEE * 0.55 * 0.45);
        } else {
            o["fee"] = json!(100.0 * FEE * 0.45 / 0.55);
        }
        (format!("w{n}"), json!({"rule": "gold_shut", "mode": "on", "end_ms": end, "pnl": 1.0, "orders": [o]}))
    };
    for (protocol, even) in [("LEGACY", 0.55 / (1.0 - FEE * 0.45 / 0.55)), ("PREDICT", 0.55 + FEE * 0.55 * 0.45)] {
        let r = rig(start(), &[]);
        let mut t = r.me.borrow_mut();
        for n in 0..crate::rules::FORM_WINDOWS as i64 {
            let (key, rec) = record(n, protocol);
            t.recs.insert(key, rec.as_object().unwrap().clone());
        }
        let form = crate::rules::recent_form(&t.recs, "gold_shut", crate::rules::FORM_WINDOWS).unwrap();
        assert!((form.f("even") - even).abs() < 1e-4 && (form.f("avg") - 0.55).abs() < 1e-6, "{protocol}: {form:?}, {even}");
    }
}

// -- the withdrawals --

/// What the book has not confirmed yet ("pending"), or cannot take off yet ("rejected"), is on it still: asked again.
#[test]
fn a_removal_not_confirmed_there_is_asked_again() {
    for mode in ["pending", "rejected"] {
        run(async {
            let r = second_rig(&[]).await;
            r.push(MID, book(&[("0.55", "100")], &[]));
            r.sends().await;
            r.api.remove_mode.set(mode);
            r.advance(taker::FILL_READ_MS);
            orders::follow(&r.me).await;
            let o = r.order(0);
            assert_eq!((o.i("removes"), o.t("removed")), (1, false), "{mode}: {o:?}");
            assert_eq!(r.api.orders.borrow()[&o.s("hash")].s("status"), "OPEN");
            r.advance(taker::FOLLOW_EVERY_MS);
            orders::follow(&r.me).await;
            assert_eq!(r.order(0).i("removes"), 2, "{mode}");
            r.api.remove_mode.set("");
            r.advance(taker::FOLLOW_EVERY_MS);
            orders::follow(&r.me).await;
            assert!(r.order(0).t("removed"), "{mode}: {:?}", r.order(0));
            assert_eq!(r.api.orders.borrow()[&o.s("hash")].s("status"), "CANCELLED");
        });
    }
}

/// Orders of both protocols on the book at once (the day a market moves): each withdrawn by its own endpoint, by one request each.
#[test]
fn a_pause_withdraws_the_orders_of_both_protocols() {
    run(async {
        let r = second_rig(&[]).await;
        r.push(MID, book(&[("0.55", "100")], &[]));
        r.sends().await;
        another_resting(&r, "id2"); // (a copy of the first one, on the first protocol)
        let (new, old) = (r.order(0).s("hash"), r.order(1).s("hash"));
        r.me.borrow_mut().order_mut(&slug_of(start()), &old).unwrap().shift_remove("protocol");
        let line = orders::withdraw_all(&r.me, "暂停").await;
        assert_eq!((asked(&r, "POST /v2/orders/remove"), asked(&r, "POST /orders/remove")), (1, 1), "{line}");
        let mut removed = r.api.removed.borrow().clone();
        removed.sort();
        assert_eq!(removed, ["id1", "id2"]);
        for hash in [&new, &old] {
            assert_eq!(r.api.orders.borrow()[hash].s("status"), "CANCELLED", "{hash}");
        }
        assert!(r.order(0).t("removed") && r.order(1).t("removed"), "{line}");
        // one of them not taken off: it alone is asked again
        let r = second_rig(&[]).await;
        r.push(MID, book(&[("0.55", "100")], &[]));
        r.sends().await;
        r.api.remove_mode.set("pending");
        orders::withdraw_all(&r.me, "暂停").await;
        assert!(!r.order(0).t("removed") && r.order(0).i("removes") >= 1, "{:?}", r.order(0));
        // … or the request failed: said, with what it failed for
        r.api.fail.borrow_mut().insert("remove");
        let line = orders::withdraw_all(&r.me, "暂停").await;
        assert!(line.contains("1 张没撤成（") && line.contains("remove unavailable"), "{line}");
    });
}

/// What goes to its endpoints has the ways out the first protocol's has: the orders' own slots — none waits on the reads', nor on
/// the pre-sent orders' —, and a rest asked off the book though every key cools.
#[test]
fn orders_there_have_slots_of_their_own_and_are_withdrawn_while_every_key_cools() {
    run(async {
        let r = second_rig(&[]).await;
        r.push(MID, book(&[("0.55", "100")], &[]));
        r.sends().await;
        let api = r.me.borrow().api.clone();
        let (body, landed) = (Rc::new(r.api.created.borrow()[0].clone()), r.created().len());
        r.api.create_delay.set(0.3); // (each answered 0.3 s on)
        let tasks: Vec<_> = (0..PredictApi::ORDER_PARALLEL + 2)
            .map(|_| {
                let (api, body) = (api.clone(), body.clone());
                tokio::task::spawn_local(async move { drop(api.create_order(Protocol::Predict, body, None).await) })
            })
            .collect();
        crate::sync::sleep(0.03).await;
        assert_eq!(r.created().len() - landed, PredictApi::ORDER_PARALLEL);
        let read = tokio::time::timeout(std::time::Duration::from_millis(100), api.orderbook(MID)).await;
        assert!(read.is_ok_and(|got| got.is_ok()), "a read behind none of them");
        for task in tasks {
            task.await.unwrap();
        }
        // the main key told to wait: a read goes out no more, the withdrawal does — and is asked again as often as it takes
        let hash = r.order(0).s("hash");
        r.api.limited_keys.borrow_mut().insert("k".into());
        assert!(api.order(Protocol::Predict, "id1", &hash).await.is_err() && api.cooling() > 0.0);
        let calls = api.calls.get();
        r.advance(taker::FILL_READ_MS);
        orders::follow(&r.me).await;
        assert_eq!((r.order(0).i("removes"), api.calls.get() - calls), (1, 1), "{:?}", r.order(0));
        r.api.limited_keys.borrow_mut().clear();
        r.advance(taker::FOLLOW_EVERY_MS);
        orders::follow(&r.me).await;
        assert!(api.cooling() > 0.0 && r.order(0).t("removed"), "{:?}", r.order(0));
        assert_eq!((asked(&r, "POST /v2/orders/remove"), api.calls.get() - calls), (1, 2));
        assert!(api.order(Protocol::Predict, "id1", &hash).await.unwrap_err().msg.contains("限流冷却中"));
        assert_eq!(api.calls.get() - calls, 2);
    });
}

#[test]
fn an_order_whose_answer_was_lost_there_is_found_by_its_hash_and_withdrawn() {
    run(async {
        let r = second_rig(&[]).await;
        r.api.lose_answer.set(true);
        r.push(MID, book(&[("0.55", "100")], &[]));
        r.sends().await;
        assert_eq!(r.order(0).state(), "unknown");
        r.advance(taker::FILL_READ_MS);
        orders::follow(&r.me).await;
        assert_eq!((r.order(0).s("id").as_str(), r.api.removed.borrow().clone()), ("id1", vec!["id1".to_string()]));
        // the same with a pause coming before any read of it: looked for there first
        let r = second_rig(&[]).await;
        r.api.lose_answer.set(true);
        r.push(MID, book(&[("0.55", "100")], &[]));
        r.sends().await;
        orders::withdraw_all(&r.me, "暂停").await;
        assert_eq!((asked(&r, "GET /v2/orders/0x"), asked(&r, "GET /orders/0x")), (1, 0));
        assert_eq!(*r.api.removed.borrow(), ["id1"]);
    });
}

// -- the pre-sent orders --

#[test]
fn a_pre_sent_order_there_is_a_taking_one_and_its_fills_are_followed() {
    run(async {
        let r = presend_second(2_000, &[]).await;
        r.api.market_ask.set(55 * WEI / 100);
        presend_turn(&r).await;
        assert_eq!((r.created().len(), asked(&r, "POST /v2/orders")), (1, 1), "{}", r.word());
        let body = r.created()[0].clone();
        assert_eq!((&body["timeInForce"], &body["slippageBps"], &body["isMinAmountOut"]), (&json!("IOC"), &json!(0), &json!(false)));
        assert_eq!(body["reservedBalancePolicy"], "SKIP_RESERVED_BALANCE_CHECKS");
        assert_eq!((r.order(0).s("protocol").as_str(), r.order(0).t("presend")), ("PREDICT", true));
        // matched: by its events, then its record and its match events
        r.advance(300);
        r.api.trip();
        presend_turn(&r).await;
        assert!(presend_over(&r) && r.order(0).f("matched") == 10.0, "{:?}", r.order(0));
        r.api.exec_price.set(55 * WEI / 100);
        r.advance(taker::FILL_READ_MS);
        orders::follow(&r.me).await;
        orders::executions(&r.me).await;
        let o = r.order(0);
        assert_eq!((o.state(), o.f("filled"), o.f("avg")), ("final", 10.0, 0.55));
        assert!(close(o.f("fee_usdt"), 10.0 * FEE * 0.55 * 0.45) && r.api.removed.borrow().is_empty(), "{o:?}");
    });
}

#[test]
fn a_pre_sent_order_that_met_no_offer_there_is_let_go_and_looked_for_once_more() {
    run(async {
        let r = presend_second(2_000, &[]).await;
        presend_turn(&r).await;
        r.advance(50);
        presend_turn(&r).await;
        // (one of them as if it had been sent before the market moved here)
        let (new, old) = (r.order(0).s("hash"), r.order(1).s("hash"));
        r.me.borrow_mut().order_mut(&slug_of(start()), &old).unwrap().shift_remove("protocol");
        for hash in [&new, &old] {
            let event = json!({"type": "orderNotAccepted", "orderHash": hash, "reason": "noMarketMatch"});
            r.me.borrow_mut().presend_event(&event, 0);
        }
        assert!(rec_orders(&r).is_empty() && rec_i(&r, "presend_gone") == 2);
        let due = r.me.borrow().let_go.values().map(|go| go.due_ms).max().unwrap();
        r.clock.set(due);
        // each looked for among the matches of its own protocol — and the one here had bought after all
        r.api.orders.borrow_mut().get_mut(&new).unwrap().insert("amountFilled".into(), json!((10 * WEI).to_string()));
        r.api.exec_price.set(55 * WEI / 100);
        journal::check_let_go(&r.me);
        let task = r.me.borrow_mut().checking_let_go.take().unwrap();
        task.await.unwrap();
        assert_eq!(asked(&r, &format!("GET /v2/orders/matches?first=150&orderHashes={new}")), 1);
        assert_eq!(asked(&r, &format!("GET /orders/matches?first=150&orderHashes={old}")), 1);
        assert_eq!((r.me.borrow().let_go.len(), rec_i(&r, "presend_gone"), r.order(0).s("hash")), (0, 1, new));
    });
}

/// "orderNotAccepted" with a settlementId: one of its fills failed to settle, others may stand — never taken for "bought nothing".
#[test]
fn a_fill_that_failed_to_settle_is_no_word_that_nothing_was_bought() {
    run(async {
        let r = presend_second(2_000, &[]).await;
        presend_turn(&r).await;
        let hash = r.order(0).s("hash");
        let event = json!({"type": "orderNotAccepted", "orderHash": hash, "reason": "noMarketMatch", "settlementId": "s-1"});
        let now = r.clock.get();
        r.me.borrow_mut().presend_event(&event, now);
        let o = r.order(0);
        assert_eq!((o.state(), o.i("next_ms"), rec_i(&r, "presend_gone")), ("open", now + taker::FILL_READ_MS, 0));
        assert!(!presend_over(&r));
        // read then: 4 of its 10 had settled
        {
            let mut orders = r.api.orders.borrow_mut();
            let row = orders.get_mut(&hash).unwrap();
            row.insert("status".into(), json!("CANCELLED"));
            row.insert("amountFilled".into(), json!((4 * WEI).to_string()));
        }
        r.advance(taker::FILL_READ_MS);
        orders::follow(&r.me).await;
        assert_eq!(r.order(0).f("filled"), 4.0, "{:?}", r.order(0));
    });
}

// -- the records --

#[test]
fn a_restart_goes_on_with_an_order_placed_there() {
    for lost in [false, true] {
        restarted(lost);
    }
}

fn restarted(lost: bool) {
    run(async {
        let (dir, path) = store_at(if lost { "second-lost" } else { "second-kept" });
        let api = FakePredict::new();
        let r = rig_with(start() - 3_600_000, Store::open(&path).unwrap(), api.clone(), &[]);
        r.found_second().await;
        r.push(MID, book(&[("0.55", "100")], &[]));
        r.sends().await;
        let hash = r.order(0).s("hash");
        assert!(r.me.borrow().store.flush(10.0));
        drop(r);
        if lost {
            // (a crash before the store's writer got to its record: the journal's line brings it back)
            let mut store = Store::open(&path).unwrap();
            let keys: Vec<String> = store.take_prefix("rule:").into_iter().map(|(k, _)| k).collect();
            store.delete_keys(&keys);
            assert!(store.flush(10.0));
        }
        let again = rig_with(start() - 3_500_000, Store::open(&path).unwrap(), api, &[]);
        let o = again.order(0);
        let state = if lost { "unknown" } else { "open" };
        assert_eq!((o.s("hash"), o.state(), order_protocol(&o), o.i("fee_exp")), (hash.clone(), state, Protocol::Predict, 1));
        // read, and its rest withdrawn, there
        again.advance(taker::UNKNOWN_EVERY_MS);
        orders::follow(&again.me).await;
        assert_eq!((asked(&again, &format!("GET /v2/orders/{hash}")), asked(&again, "GET /orders/")), (1, 0));
        assert_eq!(*again.api.removed.borrow(), ["id1"]);
        let _ = std::fs::remove_dir_all(dir);
    });
}

/// The fills' prices of both protocols: a read for each, in turns after each other, and the correction told once both are in.
#[test]
fn the_fills_of_both_protocols_are_priced_by_a_read_each() {
    run(async {
        let r = rig(start() + 3_600_000, &[]);
        let (fake, tg) = notices(&r);
        for (k, protocol) in ["PREDICT", "", "PREDICT", ""].iter().enumerate() {
            let hash = format!("0xf{k}");
            let mut row = json!({"id": format!("id{k}"), "status": "FILLED", "amount": (10 * WEI).to_string(),
                                 "amountFilled": (10 * WEI).to_string(), "order": {"hash": hash}});
            let mut rec = old_record(start() - k as i64 * 900_000, &hash, 10.0, false);
            if !protocol.is_empty() {
                row["protocol"] = json!(protocol);
                rec["orders"][0]["protocol"] = json!(protocol);
            }
            r.api.orders.borrow_mut().insert(hash.clone(), row.as_object().unwrap().clone());
            r.me.borrow_mut().recs.insert(slug_of(start() - k as i64 * 900_000), rec.as_object().unwrap().clone());
            r.me.borrow_mut().pricing.insert((slug_of(start() - k as i64 * 900_000), hash));
        }
        r.api.exec_price.set(53 * WEI / 100);
        orders::executions(&r.me).await;
        assert_eq!((asked(&r, "GET /v2/orders/matches"), asked(&r, "GET /orders/matches")), (1, 0));
        assert!(told(&fake, &tg, "记账更正").await.is_empty(), "the other protocol's to read yet");
        orders::executions(&r.me).await;
        assert_eq!((asked(&r, "GET /v2/orders/matches"), asked(&r, "GET /orders/matches")), (1, 1));
        let fixed = told(&fake, &tg, "记账更正").await;
        assert!(fixed.len() == 1 && fixed[0].contains("4 张单的成交价"), "{fixed:?}");
        assert!(r.me.borrow().pricing.is_empty());
    });
}

// -- a market moved there while it is followed --

/// The window's market moved to the second protocol under its id, as Predict does it: its category names the protocol, its
/// outcomes have ids of their own there, its open orders are void.
fn migrate(r: &Rig) {
    r.api.list_second(MID, &slug_of(start()), "OPEN");
    for row in r.api.orders.borrow_mut().values_mut().filter(|row| !second(row) && row.sv("status") == "OPEN") {
        row.insert("status".into(), json!("INVALIDATED"));
    }
}

fn window(r: &Rig) -> taker::W {
    r.me.borrow().track.get(&slug_of(start())).cloned().unwrap()
}

fn on_protocol(r: &Rig) -> Option<Protocol> {
    window(r).borrow().market.as_ref().and_then(crate::predict::protocol_of)
}

/// A read of the market says it moved: held no more, its book watched no more, found again as what it is — and bought there.
#[test]
fn a_market_that_moved_is_found_again_and_bought_there() {
    run(async {
        let r = rig(start() - 3_600_000, &[]);
        r.found().await;
        assert_eq!(on_protocol(&r), Some(Protocol::Legacy));
        migrate(&r);
        {
            let w = window(&r);
            let mut b = w.borrow_mut();
            // (what its book and its status showed there)
            (b.rushed, b.rush_reads, b.offer, b.offer_orderable, b.open_ms) = (true, 9, true, true, r.clock.get());
        }
        flow::verify_status(r.me.clone(), slug_of(start()), window(&r)).await;
        assert!(window(&r).borrow().market.is_none() && r.word().contains("换到了另一种协议上"), "{}", r.word());
        {
            let w = window(&r);
            let b = w.borrow();
            assert_eq!((b.rushed, b.rush_reads, b.offer, b.offer_orderable, b.open_ms), (false, 0, false, false, 0), "begun anew");
        }
        assert!(!r.me.borrow().by_market.contains_key(MID));
        assert!(r.me.borrow().error.contains("Predict 把市场换到了另一种协议上，重新找"), "{}", r.me.borrow().error);
        flow::turn(&r.me).await;
        assert_eq!(on_protocol(&r), Some(Protocol::Predict));
        assert_eq!(window(&r).borrow().market.as_ref().unwrap().s("categorySlug"), slug_of(start()));
        r.push(MID, next_book(&[("0.55", "100")], &[]));
        r.sends().await;
        assert_eq!((asked(&r, "POST /v2/orders"), asked(&r, "POST /orders"), r.order(0).state()), (1, 0, "open"), "{}", r.word());
        // read again since, it is the same market: kept, its protocol with it
        flow::verify_status(r.me.clone(), slug_of(start()), window(&r)).await;
        assert_eq!((on_protocol(&r), window(&r).borrow().moves), (Some(Protocol::Predict), 1));
    });
}

/// Moved is a market whose outcomes have other ids than before — not one read without them, nor in another order.
#[test]
fn a_market_read_without_its_ids_has_not_moved() {
    let market = |outcomes: Value| json!({"id": MID, "outcomes": outcomes}).as_object().unwrap().clone();
    let of = |name: &str, set: i64, id: &str| json!({"name": name, "indexSet": set, "onChainId": id});
    let held = market(json!([of("Up", 1, "11"), of("Down", 2, "22")]));
    for (read, gone) in [
        (json!([]), false),
        (json!([{"name": "Up", "indexSet": 1}, {"name": "Down", "indexSet": 2}]), false),
        (json!([of("Up", 1, "11"), {"name": "Down", "indexSet": 2}]), false),
        (json!([of("Down", 2, "22"), of("Up", 1, "11")]), false),
        (json!([of("Up", 1, "33"), of("Down", 2, "44")]), true),
    ] {
        assert_eq!(crate::predict::moved(&held, &market(read.clone())), gone, "{read}");
    }
}

/// The other two reads of a market say it as well: the one of a market whose status is long known, before its moment, and the
/// hurried ones while an offer waits for the matching to open — the offer is bought there all the same.
#[test]
fn every_read_of_a_market_sees_it_moved() {
    run(async {
        let r = rig(start() - 7 * 3_600_000, &[("RULE_LEAD_MINUTES", "300")]);
        r.found().await;
        migrate(&r);
        r.clock.set(start() - 5 * 3_600_000 - 60_000); // (a minute before its makers' moment: its status asked again)
        flow::warm(r.me.clone()).await;
        assert!(window(&r).borrow().market.is_none() && window(&r).borrow().moves == 1, "{}", r.word());
        flow::turn(&r.me).await;
        assert_eq!((on_protocol(&r), window(&r).borrow().moves), (Some(Protocol::Predict), 1));
    });
    run(async {
        let r = rig(start() - 3_600_000, &[]);
        r.api.list(MID, &slug_of(start()), "MATCHING_NOT_ENABLED");
        planned(&r).await;
        r.push(MID, book(&[("0.55", "100")], &[])); // (looked at: not open — its status asked again and again)
        assert!(r.word().contains("等撮合开启") && r.created().is_empty(), "{}", r.word());
        migrate(&r);
        crate::sync::sleep(0.4).await;
        assert!(window(&r).borrow().market.is_none() && window(&r).borrow().moves == 1, "{}", r.word());
        flow::turn(&r.me).await; // (found there, open: the offer still on its book)
        r.sends().await;
        assert_eq!((asked(&r, "POST /v2/orders"), asked(&r, "POST /orders"), r.order(0).state()), (1, 0, "open"), "{}", r.word());
    });
}

/// Nothing read it since: the order for it is refused by name — the market is found again at once and the next order goes there.
#[test]
fn an_order_refused_because_its_market_moved_goes_out_again_there() {
    run(async {
        let r = rig(start() - 3_600_000, &[]);
        r.found().await;
        migrate(&r);
        r.push(MID, book(&[("0.55", "100")], &[]));
        r.sends().await;
        assert_eq!((asked(&r, "POST /orders"), r.order(0).state()), (1, "rejected"));
        assert!(window(&r).borrow().market.is_none() && window(&r).borrow().look_ms == 0, "{}", r.word());
        flow::turn(&r.me).await; // (the market found: its book read in the same look, and bought off)
        r.sends().await;
        assert_eq!((asked(&r, "POST /v2/orders"), r.order(1).state(), order_protocol(&r.order(1))), (1, "open", Protocol::Predict), "{}", r.word());
        // the first one bought nothing and holds nothing
        assert_eq!(crate::rules::held(r.me.borrow().record(&slug_of(start()), Some("on")).unwrap()), 50.0);
    });
}

/// Refused by that name (each protocol has its own) though its category still says the same protocol — the ids were read wrong,
/// say —: found again once; the next refusal is one like any other, the window's pause after it.
#[test]
fn an_order_refused_again_for_its_outcome_is_not_sent_on_and_on() {
    for (there, code, way) in [
        (false, "create_order_market_token_not_found", "POST /orders"),
        (true, "create_order_position_not_found", "POST /v2/orders"),
    ] {
        run(async {
            refused_again(there, code, way).await;
        });
    }
}

async fn refused_again(there: bool, code: &str, way: &str) {
    {
        let r = rig(start() - 3_600_000, &[]);
        if there {
            r.found_second().await;
        } else {
            r.found().await;
        }
        let refuse = || *r.api.create_error.borrow_mut() = Some(refusal(code));
        let stands = || {
            let w = window(&r);
            let b = w.borrow();
            (b.market.is_some(), b.moves, b.look_ms, r.api.calls.borrow().iter().filter(|c| *c == way).count())
        };
        refuse();
        r.push(MID, book(&[("0.55", "100")], &[]));
        r.sends().await;
        assert_eq!(stands(), (false, 1, 0, 1));
        // found again as it was, bought off its book again, refused again: this time the window waits
        refuse();
        flow::turn(&r.me).await;
        r.sends().await;
        let paused = r.clock.get() + taker::REJECT_PAUSE_MS;
        assert_eq!(stands(), (true, 1, paused, 2));
        r.push(MID, next_book(&[("0.55", "120")], &[]));
        flow::turn(&r.me).await;
        r.sends().await;
        assert_eq!(stands(), (true, 1, paused, 2), "the pause holds");
    }
}

/// The pre-sent orders of the makers' moment: the ones refused because the market moved end nothing — it is found again and the
/// next ones go out there. Refused again on the same protocol: over, as after any refusal.
#[test]
fn pre_sending_goes_on_where_the_market_moved_to() {
    run(async {
        let r = presend_rig(2_000, &[]).await;
        presend_turn(&r).await;
        assert_eq!(asked(&r, "POST /orders"), 1);
        migrate(&r);
        r.advance(50);
        presend_turn(&r).await;
        assert_eq!((asked(&r, "POST /orders"), presend_over(&r), window(&r).borrow().market.is_none()), (2, false, true));
        r.advance(50);
        presend_turn(&r).await; // (no market yet: none sent)
        assert_eq!(asked(&r, "POST /orders") + asked(&r, "POST /v2/orders"), 2);
        flow::turn(&r.me).await; // (found, and its first one out in the same turn)
        r.sends().await;
        assert_eq!((on_protocol(&r), asked(&r, "POST /v2/orders"), presend_over(&r)), (Some(Protocol::Predict), 1, false), "{}", r.word());
        r.advance(50);
        presend_turn(&r).await;
        assert_eq!((asked(&r, "POST /v2/orders"), asked(&r, "POST /orders"), presend_over(&r)), (2, 2, false), "{}", r.word());
        // (an answer for the first protocol coming late: about the market before, nothing of this one)
        let w = window(&r);
        assert!(r.me.borrow_mut().refused_as_moved(&w, Protocol::Legacy) && w.borrow().market.is_some());
        // refused there for the same: no move any more
        *r.api.create_error.borrow_mut() = Some(refusal("create_order_position_not_found"));
        r.advance(50);
        presend_turn(&r).await;
        assert!(presend_over(&r) && r.me.borrow().error.contains("Predict 拒收预发单"), "{}", r.me.borrow().error);
    });
}

// -- the approval --

/// The new exchange not approved: nothing is sent, the reason in words, an alarm hours before the window; approved, the orders go
/// and the alarm ends — nobody having to do anything here.
#[test]
fn an_exchange_not_approved_is_told_long_before_and_noticed_once_it_is() {
    run(async {
        let pairs = [("RULE_LEAD_MINUTES", "300"), ("RULE_PRESEND_MS", "50"), ("RULE_GOLD_SHUT_1745_CENTS", "0")];
        let r = rig(start() - 7 * 3_600_000, &pairs);
        let tg = listening(&r);
        r.api.allowed_by.borrow_mut().insert(PREDICT_EXCHANGE, 0);
        r.found_second().await;
        planned(&r).await;
        assert_eq!(r.me.borrow().allowance.get(PREDICT_EXCHANGE).map(|a| a.1), Some(0), "asked for as the market was found");
        // the alarm: five minutes on, hours before the makers' moment, once
        let told = |r: &Rig| r.me.borrow_mut().watch_troubles(r.clock.get());
        told(&r);
        for _ in 0..40 {
            r.advance(10_000);
            told(&r);
        }
        let said = taken(&tg);
        assert_eq!(said.len(), 1, "{said:?}");
        let want = "🚨 规则吃单：Predict 新协议的交易所还没授权（在 Predict 网站用这个账户、在同类市场上手动买一次最小的单，网站会顺带授权；只要一次），到时一张都买不到：黄金休市 4 档（1 场，最早 11-19 06:00）。";
        assert!(said[0].1 && said[0].0.starts_with(want), "{said:?}");
        // the makers' moment: neither a pre-sent order nor the window's own goes out, and why is said
        r.clock.set(moment() + 2_000);
        window(&r).borrow_mut().open_ms = r.clock.get();
        let r = presend_quiet(with_feed(r)).await;
        presend_turn(&r).await;
        assert!(r.created().is_empty() && r.word().starts_with("预发：Predict 新协议的交易所还没授权"), "{}", r.word());
        r.push(MID, book(&[("0.55", "100")], &[]));
        r.sends().await;
        crate::sync::sleep(0.01).await;
        assert!(r.created().is_empty() && r.word().starts_with("Predict 新协议的交易所还没授权"), "{}", r.word());
        // approved on the website: read within the minute, the order goes out, the alarm is over
        r.api.allowed_by.borrow_mut().insert(PREDICT_EXCHANGE, u128::MAX);
        r.advance(60_000);
        planned(&r).await;
        assert!(r.me.borrow().approval_texts().is_empty());
        r.push(MID, next_book(&[("0.55", "120")], &[]));
        r.sends().await;
        assert_eq!(r.created().len(), 1, "{}", r.word());
        for _ in 0..8 {
            r.advance(10_000);
            told(&r);
        }
        let said = taken(&tg);
        assert!(said.iter().any(|(text, _)| text.starts_with("✅ 规则吃单：新协议授权恢复了")), "{said:?}");
    });
}

/// Which exchanges are asked for, for whom, and how much: an order's shares at its rule's highest price, the fee with it — and
/// none of what a rule only records.
#[test]
fn the_real_orders_say_what_each_exchange_must_be_approved_for() {
    run(async {
        let r = rig(start() - 3 * 3_600_000, &[("RULE_GOLD_SHARES", "100"), ("RULE_GOLD_SHUT_CENTS", "58")]);
        let second = start() + 15 * 60_000;
        r.api.list("77002", &slug_of(second), "OPEN");
        r.found_second().await; // (06:00 there, 06:15 on the first protocol)
        let of = |r: &Rig, key: &str| r.me.borrow().real_orders().get(key).cloned();
        let (new, old) = (of(&r, PREDICT_EXCHANGE).unwrap(), of(&r, "CTF_EXCHANGE").unwrap());
        assert!(close(new.usd, 58.0 * 1.02) && close(old.usd, 58.0), "{new:?} {old:?}");
        assert_eq!((new.windows, new.first, old.first), (1, start(), second));
        // approved for $58.50: enough for the first protocol's, short of the fee here
        let approved = 585 * WEI / 10;
        for key in [PREDICT_EXCHANGE, "CTF_EXCHANGE"] {
            r.me.borrow_mut().allowance.insert(key.into(), (r.clock.get(), approved));
        }
        let short: Vec<&str> = r.me.borrow().approval_texts().into_iter().map(|(key, _)| key).collect();
        assert_eq!(short, [PREDICT_EXCHANGE]);
        // (one not read yet: nothing known against it)
        let read = std::mem::take(&mut r.me.borrow_mut().allowance);
        assert!(r.me.borrow().approval_texts().is_empty());
        r.me.borrow_mut().allowance = read;
        // … and the first one's own words when it is
        r.me.borrow_mut().allowance.insert("CTF_EXCHANGE".into(), (r.clock.get(), WEI));
        let named: Vec<(&str, String)> = r.me.borrow().troubles_now(r.clock.get());
        let text = |name: &str| named.iter().find(|(n, _)| *n == name).map(|(_, t)| t.clone()).unwrap_or_default();
        assert!(text("交易所授权").starts_with("交易所授权额度不足（") && text("交易所授权").contains("（1 场，最早 11-19 06:15）"), "{named:?}");
        assert!(text("新协议授权").contains("（1 场，最早 11-19 06:00）"), "{named:?}");
        // the last window of the first protocol moved as well: what its exchange was needed for is no more
        r.advance(10_000);
        r.me.borrow_mut().watch_troubles(r.clock.get());
        assert!(r.me.borrow().needed.contains_key("CTF_EXCHANGE"));
        r.api.list_second("77002", &slug_of(second), "OPEN");
        let other = r.me.borrow().track[&slug_of(second)].clone();
        flow::verify_status(r.me.clone(), slug_of(second), other).await;
        flow::turn(&r.me).await;
        let needs = r.me.borrow().needs();
        assert_eq!((needs.len(), needs[PREDICT_EXCHANGE].windows), (1, 2), "{needs:?}");
        // the warm-up before the busy minutes reads the new exchange's as well
        r.me.borrow_mut().allowance.clear();
        flow::warm(r.me.clone()).await;
        assert!(r.me.borrow().allowance.contains_key(PREDICT_EXCHANGE), "{:?}", r.me.borrow().allowance);
        // a rule that only records asks for nothing
        let r = rig(start() - 3 * 3_600_000, &[("RULE_PAPER_RULES", "gold_shut")]);
        r.api.allowed_by.borrow_mut().insert(PREDICT_EXCHANGE, 0);
        r.found_second().await;
        planned(&r).await;
        assert!(r.me.borrow().real_orders().is_empty() && r.me.borrow().allowance.is_empty());
        assert!(!r.me.borrow().troubles_now(r.clock.get()).iter().any(|(n, _)| n.contains("授权")));
    });
}

// -- the operator's checks and tests --

/// What an exchange must be approved for is its dearest order: of all the windows' the most, what a window's course may cost
/// counted, and the fee on top.
#[test]
fn the_dearest_order_is_what_an_exchange_must_be_approved_for() {
    run(async {
        let open = start() + 4 * 15 * 60_000;
        for (live, usd) in [("0", 58.0), ("70", 70.0)] {
            let pairs = [
                ("RULE_GOLD_SHARES", "100"),
                ("RULE_GOLD_SHUT_CENTS", "58"),
                ("RULE_GOLD_SHUT_LIVE_CENTS", live),
                ("RULE_GOLD_OPEN_CENTS", "50"),
            ];
            let r = rig(start() - 3 * 3_600_000, &pairs);
            r.api.list_second("77002", &slug_of(open), "OPEN");
            r.found_second().await;
            let t = r.me.borrow();
            let of = &t.real_orders()[PREDICT_EXCHANGE];
            assert!(close(of.usd, usd * 1.02), "{of:?}");
            assert_eq!((of.windows, of.first, of.names.len()), (2, start(), 2), "{of:?}");
        }
    });
}

#[test]
fn the_self_check_says_where_the_new_exchange_stands() {
    run(async {
        // no market there yet, not approved: a word ahead, the check good
        let r = rig(start() - 3_600_000, &[]);
        r.found().await;
        r.api.allowed_by.borrow_mut().insert(PREDICT_EXCHANGE, 0);
        let text = control::self_check(&r.me).await;
        assert!(text.contains("ℹ️ 授权：新协议交易所 还没授权——现在用不到（跟踪的市场都还在旧协议上）") && text.contains("结论：✅"), "{text}");
        assert!(text.contains("✅ 授权：标准交易所 USDT 额度已授权") && !text.contains("新协议的下单接口"), "{text}");
        assert_eq!((asked(&r, "POST /v2/orders"), asked(&r, "GET /v2/orders?")), (0, 0));
        // … approved ahead of time
        r.api.allowed_by.borrow_mut().clear();
        let text = control::self_check(&r.me).await;
        assert!(text.contains("✅ 授权：新协议交易所 USDT 额度已授权"), "{text}");
        // a market there: in use — its endpoint asked with an empty order, its open orders counted with the others
        let r = second_rig(&[]).await;
        r.push(MID, book(&[("0.55", "100")], &[]));
        r.sends().await;
        let text = control::self_check(&r.me).await;
        assert!(text.contains("✅ 授权：新协议交易所 USDT 额度已授权") && !text.contains("标准交易所"), "{text}");
        assert!(text.contains("✅ 新协议的下单接口") && text.contains("结论：✅"), "{text}");
        assert_eq!((r.created().len(), asked(&r, "GET /v2/orders?first=150&status=OPEN"), asked(&r, "GET /orders?")), (1, 1, 0), "{text}");
        assert!(text.contains("✅ 挂单：Predict 上这个账户有 1 张，都在这边的记录里"), "{text}");
        // windows on both: the endpoints of both asked, the open orders of both counted
        let r = rig(start() - 3_600_000, &[]);
        r.api.list("77002", &slug_of(start() + 15 * 60_000), "OPEN");
        r.found_second().await;
        r.push(MID, book(&[("0.55", "100")], &[]));
        r.sends().await;
        another_resting(&r, "id2");
        let old = r.order(1).s("hash");
        r.me.borrow_mut().order_mut(&slug_of(start()), &old).unwrap().shift_remove("protocol");
        let text = control::self_check(&r.me).await;
        assert!(text.contains("✅ 挂单：Predict 上这个账户有 2 张，都在这边的记录里"), "{text}");
        assert!(text.contains("✅ 新协议的下单接口") && text.contains("✅ 下单接口"), "{text}");
        // the balance beside what one window may take, the fee with it
        for (usd, short) in [(295, true), (296, false)] {
            let r = second_rig(&[]).await;
            r.api.chain_usdt.set(usd * WEI / 10);
            let text = control::self_check(&r.me).await;
            assert_eq!(text.contains("不够买满一场（最多要 $29.58）"), short, "{text}");
        }
        // not approved: the check fails, what to do in it
        r.api.allowed_by.borrow_mut().insert(PREDICT_EXCHANGE, 0);
        let text = control::self_check(&r.me).await;
        assert!(text.contains("❌ 授权：Predict 新协议的交易所还没授权（在 Predict 网站用这个账户") && text.contains("结论：❌"), "{text}");
    });
}

/// The bot's order test in a market there: placed, read, withdrawn, read again on its endpoints; not approved, none is sent.
#[test]
fn the_order_test_works_in_a_market_there() {
    run(async {
        let r = second_rig(&[]).await;
        r.api.books.borrow_mut().insert(MID.into(), json!({"bids": [["0.40", "10"]], "asks": [["0.60", "10"]]}));
        r.api.allowed_by.borrow_mut().insert(PREDICT_EXCHANGE, 0);
        let text = control::order_test(&r.me).await;
        assert!(text.contains("Predict 新协议的交易所还没授权") && r.created().is_empty(), "{text}");
        r.api.allowed_by.borrow_mut().clear();
        r.advance(60_000);
        let text = control::order_test(&r.me).await;
        assert!(text.contains("1/4 下单成功") && text.contains("撤单成功"), "{text}");
        assert_eq!((asked(&r, "POST /v2/orders/remove"), asked(&r, "POST /orders"), r.api.removed.borrow().len()), (1, 0, 1), "{text}");
        assert!(asked(&r, "GET /v2/orders/0x") >= 2 && asked(&r, "GET /orders/") == 0, "{text}");
        let body = &r.created()[0];
        assert_eq!((&body["timeInForce"], &body["order"]["positionId"]), (&json!("GTD"), &json!(POSITION_UP)));
        // what it may have cost is counted with the fee on top
        let kept = json!({"price": 0.02, "most": 0.0204, "filled": 10.0});
        assert!(close(control::test_spent("test:1", &kept), 0.204));
        assert!(close(control::test_spent("test:1", &json!({"price": 0.02, "filled": 10.0})), 0.2));
        let kept: Vec<Value> = r.me.borrow().store.items("test:").map(|(_, t)| t.clone()).collect();
        assert!(kept.len() == 1 && close(kept[0].f("most"), kept[0].f("price") * 1.02), "{kept:?}");
        // the market moved since it was found: no order on the outcomes of before
        let r = rig(start() - 3_600_000, &[]);
        r.found().await;
        r.api.books.borrow_mut().insert(MID.into(), json!({"bids": [["0.40", "10"]], "asks": [["0.60", "10"]]}));
        migrate(&r);
        let text = control::order_test(&r.me).await;
        assert!(text.contains("Predict 刚把它换到了另一种协议上") && r.created().is_empty(), "{text}");
    });
}

/// trial_rig() with the BTC market of the moment on the second protocol.
fn trial_second(pairs: &[(&str, &str)]) -> Rig {
    let r = trial_rig(pairs);
    let was = r.api.markets.borrow()[MID].clone();
    r.api.list_second(MID, was.sv("categorySlug"), "OPEN");
    let mut markets = r.api.markets.borrow_mut();
    for k in ["question", "speedBump"] {
        markets.get_mut(MID).unwrap().insert(k.into(), was[k].clone());
    }
    drop(markets);
    r
}

#[test]
fn the_trial_works_in_a_market_there() {
    run(async {
        let r = trial_second(&[]);
        let text = taker::trial::trial(&r.me, "").await;
        assert!(text.contains("✅ 找不到卖单的市价单：Predict 收下"), "{text}");
        assert!(text.contains("连发：默认余额检查收下 10/10 张；跳过在途单的余额占用收下 10/10 张"), "{text}");
        assert!(r.created().len() == 21 && r.created().iter().all(|b| b["timeInForce"] == "IOC"), "{text}");
        assert_eq!((asked(&r, "POST /orders"), asked(&r, "GET /orders"), asked(&r, "GET /v2/orders?first=150&status=CANCELLED")), (0, 0, 0));
        assert!(!text.contains("0x") && !text.contains(POSITION_UP), "{text}");
        // … buying: at the ask, its price and the fee in USDT out of the match events there
        let r = trial_second(&[]);
        r.api.market_ask.set(WEI / 2);
        r.api.exec_price.set(WEI / 2);
        let text = taker::trial::trial(&r.me, "buy").await;
        assert!(text.contains("手续费") && asked(&r, "GET /v2/orders/matches?first=150&orderHashes=") >= 1, "{text}");
        assert_eq!(asked(&r, "GET /orders/matches"), 0);
        let (spent, counted, kept) = {
            let t = r.me.borrow();
            let (key, kept) = t.store.items("trial:").next().unwrap();
            (control::test_spent(key, kept), t.tests[key].1, kept.clone())
        };
        let bought = r.created().last().map(|b| order_in(b)["takerAmount"].as_str().unwrap().parse::<f64>().unwrap() / 1e18).unwrap();
        assert!(close(spent, bought * (0.5 + FEE * 0.25)) && close(counted, spent), "{spent} {counted} {bought} {kept}");
        // not approved: nothing sent
        let r = trial_second(&[]);
        r.api.allowed_by.borrow_mut().insert(PREDICT_EXCHANGE, 0);
        let text = taker::trial::trial(&r.me, "").await;
        assert!(text.starts_with("❌ 小单实测没做：Predict 新协议的交易所还没授权") && r.created().is_empty(), "{text}");
        // … nor with a balance, or an approval, that holds the orders and not their fee
        let need = taker::trial::TRIAL_USD * 1.01;
        let r = trial_second(&[]);
        r.me.borrow_mut().usdt = Some(crate::wallet::to_wei(need));
        let text = taker::trial::trial(&r.me, "").await;
        assert!(text.starts_with("❌ 可用余额 $") && r.created().is_empty(), "{text}");
        let r = trial_second(&[]);
        r.api.allowed_by.borrow_mut().insert(PREDICT_EXCHANGE, crate::wallet::to_wei(need));
        let text = taker::trial::trial(&r.me, "").await;
        assert!(text.contains("Predict 新协议的交易所还没授权") && r.created().is_empty(), "{text}");
        // a test order that rests there all the same: withdrawn there
        let r = trial_second(&[]);
        r.api.market_rests.set(true);
        let text = taker::trial::trial(&r.me, "").await;
        assert!(asked(&r, "POST /v2/orders/remove") >= 1 && asked(&r, "POST /orders/remove") == 0, "{text}");
        assert!(text.contains("真撤掉 1 张"), "{text}");
        // a purchase whose match events were not read yet: at its limit, with the most the fee may be
        let r = trial_second(&[]);
        r.api.market_ask.set(WEI / 2);
        r.api.match_mode.set("error");
        let text = taker::trial::trial(&r.me, "buy").await;
        let (spent, cap, shares) = {
            let t = r.me.borrow();
            let (key, kept) = t.store.items("trial:").next().unwrap();
            let step = kept.arr("steps").iter().find(|s| s.sv("kind") == "buy").unwrap();
            let shares: f64 = step.arr("orders").iter().map(|o| o.f("filled")).sum();
            (control::test_spent(key, kept), step.f("cap") / 100.0, shares)
        };
        assert!(shares > 0.0 && close(spent, shares * cap * 1.02), "{spent} {shares} {cap}: {text}");
    });
}

const A: &str = "0x67194289998db97cc170409612776f80939a1487";

/// A match event there: A's buy of ``shares`` at ``cents`` with the fee on top.
fn fill_there(market: i64, at: i64, position: &str, shares: u128, cents: u128) -> Value {
    let (amount, price) = ((shares * WEI).to_string(), cents * WEI / 100);
    let fee = shares * (200 * (price * (WEI - price) / WEI) / 10_000);
    json!({"marketId": market, "amountFilled": amount, "priceExecuted": price.to_string(), "transactionHash": format!("0x{at}{market}"),
           "settlementId": format!("s{at}"), "executedAt": iso(at), "makers": [],
           "taker": {"hash": "0xt", "signer": A, "side": "BID", "positionId": position, "amount": amount, "price": price.to_string(),
                     "fee": fee.to_string()}})
}

/// /peers: an account's fills on both protocols; a second-protocol event names its market by its id alone — read off the windows'
/// own categories, once — and one of a market not among them is counted as such.
#[test]
fn the_accounts_fills_there_are_counted_with_the_others() {
    run(async {
        // the evening of 12-21 in New York: 06:00–07:00 Beijing on 12-22 the break
        let six = crate::clock::et_wall_ms(crate::util::Date::ymd(2026, 12, 21), 17, 0);
        assert!(six > control::SECOND_PROTOCOL_MS);
        let r = rig(six + 3 * 3_600_000, &[("RULE_PEERS", &format!("Early={A}"))]);
        let gold = |n: i64| format!("xau-updown-15m-{}", (six + n * 15 * 60_000) / 1000);
        r.api.list_second("501", &gold(0), "CLOSED");
        r.api.list_second("502", &gold(1), "CLOSED");
        r.api.markets.borrow_mut().get_mut("501").unwrap()["outcomes"][0]["status"] = json!("WON");
        r.api.markets.borrow_mut().get_mut("502").unwrap()["outcomes"][1]["status"] = json!("LOST");
        r.api.second_events.borrow_mut().insert(
            A.to_string(),
            vec![
                fill_there(501, six - 18_000_000 + 5_080, POSITION_UP, 100, 56),
                fill_there(502, six + 60_000, POSITION_DOWN, 50, 40),
                fill_there(999, six + 61_000, POSITION_UP, 7, 50),
            ],
        );
        r.api.account_events.borrow_mut().insert(
            A.to_string(),
            vec![account_event(A, &gold(2), six + 30 * 60_000 - 60_000, ("Bid", "Up", 10.0, 50.0), false, Some("Up"))],
        );
        r.api.account_page.set(2);
        let text = control::command(&r.me, "/peers", "").await;
        // 100 shares at 56¢ and the fee on top: 56.4928 paid, 100 back; the first protocol's 10 at 50¢ as ever, its 1.5 of them
        assert!(text.contains("Early：买涨 100 份 56.0¢") && text.contains("→ +$43.51"), "{text}");
        assert!(text.contains("Early：买涨 10 份 50.0¢") && text.contains("→ +$3.50"), "{text}");
        // (… what they cost in all with the fees in USDT: 56.4928, 20.24 with no result yet, 5)
        assert!(text.contains("Early：3 场，赢 2 输 0，花 $81.73，盈亏 +$47.01"), "{text}");
        assert!(text.contains("（另有 1 笔在新协议的别的市场上，没算）"), "{text}");
        assert!(text.contains("Early：买跌 50 份 40.0¢"), "{text}");
        let reads = |slug: &str| asked(&r, &format!("GET /categories/{slug}"));
        assert_eq!((reads(&gold(0)), reads(&gold(1))), (1, 1), "each window's market read once");
        assert_eq!((asked(&r, "GET /v2/orders/matches?first=150&signerAddress="), asked(&r, "GET /orders/matches?first=150&signerAddress=")), (2, 1));
    });
}

// -- as the test network gives it --

/// Predict answering ``0`` to whatever is asked, the requests' addresses in ``1``.
struct Says(Value, Rc<RefCell<Vec<String>>>);

impl Transport for Says {
    fn request(&self, req: Req) -> LocalBoxFuture<'_, Res<Vec<u8>>> {
        self.1.borrow_mut().push(req.url.clone());
        let raw = self.0.to_string().into_bytes();
        Box::pin(async move { Ok(raw) })
    }
}

/// The windows of before Predict listed any market there are not read for the fills there.
#[test]
fn windows_of_before_the_second_protocol_are_not_read_for_its_fills() {
    run(async {
        // 09:00 Beijing on 12-18, three days asked for: 12-16 and 12-17's early windows are from before it
        let six = crate::clock::et_wall_ms(crate::util::Date::ymd(2026, 12, 17), 17, 0);
        let r = rig(six + 3 * 3_600_000, &[("RULE_PEERS", &format!("Early={A}"))]);
        r.api.list_second("501", &format!("xau-updown-15m-{}", six / 1000), "CLOSED");
        r.api.second_events.borrow_mut().insert(A.to_string(), vec![fill_there(501, six - 18_000_000 + 5_080, POSITION_UP, 100, 56)]);
        let text = control::command(&r.me, "/peers", "3").await;
        assert!(text.contains("Early：1 场") && text.contains("花 $56.49"), "{text}");
        let read: Vec<i64> = r
            .api
            .calls
            .borrow()
            .iter()
            .filter_map(|c| c.strip_prefix("GET /categories/")?.rsplit('-').next()?.parse::<i64>().ok())
            .map(|s| s * 1000)
            .collect();
        assert!(read.contains(&six) && read.iter().all(|at| *at >= control::SECOND_PROTOCOL_MS), "{read:?}");
    });
}

/// A span of more windows than are read for the fills there (the newest PEER_MARKETS): what the accounts bought in the older
/// ones went with "another market's", and nothing said the totals of those days were short. Said, with how many were not read.
#[test]
fn a_span_of_more_windows_than_are_read_for_the_fills_there_says_so() {
    run(async {
        // thirty days asked for, six weeks after the second protocol began: more windows than are read
        let six = crate::clock::et_wall_ms(crate::util::Date::ymd(2027, 1, 27), 17, 0);
        let r = rig(six + 3 * 3_600_000, &[("RULE_PEERS", &format!("Early={A}"))]);
        r.api.list_second("501", &format!("xau-updown-15m-{}", six / 1000), "CLOSED");
        r.api.second_events.borrow_mut().insert(A.to_string(), vec![fill_there(501, six - 18_000_000 + 5_080, POSITION_UP, 100, 56)]);
        let reads = |r: &Rig| r.api.calls.borrow().iter().filter(|c| c.starts_with("GET /categories/")).count();
        let text = control::command(&r.me, "/peers", "30").await;
        let note = text.split("\n\n注意：").nth(1).unwrap_or_default();
        assert!(note.starts_with(&format!("新协议上的市场只查了最近 {} 场，更早的 ", control::PEER_MARKETS)), "{text}");
        assert!(note.contains(" 场没查") && note.contains("/peers 12-22"), "{note}");
        assert!(reads(&r) >= control::PEER_MARKETS, "{}", reads(&r));
        // a span they are all read for — two weeks', a week's —: no such word
        for days in ["14", "7", "3"] {
            let text = control::command(&r.me, "/peers", days).await;
            assert!(text.contains("Early") && !text.contains("只查了最近"), "{days}: {text}");
        }
        assert!(control::command(&r.me, "/peers", "3").await.contains("Early：1 场"));
        // (whatever the weeks: the most windows two of them hold — weeks without a holiday, 60 each — are all read)
        let monday = crate::clock::et_wall_ms(crate::util::Date::ymd(2027, 2, 1), 0, 0);
        let week = crate::peers::rows(monday, monday + 7 * 86_400_000).len();
        assert_eq!(week, 60);
        assert!(2 * week <= control::PEER_MARKETS);
    });
}

/// A maker's part of a fill there is named and counted as a taker's is. A market of the first protocol is not noted for it: its
/// events name themselves.
#[test]
fn a_maker_s_part_of_a_fill_there_is_named_too() {
    let v = crate::parity::vectors("predict-rust.json");
    let slug = v["category"]["slug"].as_str().unwrap();
    let mut market = v["category"]["markets"][0].as_object().unwrap().clone();
    let mut markets = crate::peers::Markets::default();
    for (protocol, noted) in [("LEGACY", 0), ("PREDICT", 1)] {
        market.insert("_protocol".into(), json!(protocol));
        crate::peers::note_market(&mut markets, slug, &market);
        assert_eq!(markets.len(), noted, "{protocol}");
    }
    let mut events = [v["match"].clone()];
    assert_eq!(crate::peers::named(&mut events, &markets), 0);
    let of = |p: &Value| (p["outcome"]["name"].clone(), p["quoteType"].clone());
    assert_eq!(of(&events[0]["taker"]), (json!("Down"), json!("BID")));
    assert_eq!(of(&events[0]["makers"][0]), (json!("Up"), json!("BID")));
}

/// A category and a match event of the second protocol as Predict's test network answered them (tests/vectors/predict-rust.json).
#[test]
fn a_real_category_and_a_real_match_there_are_read() {
    run(async {
        let v = crate::parity::vectors("predict-rust.json");
        let api = |said: Value| {
            let urls = Rc::new(RefCell::new(vec![]));
            let api = PredictApi::new("https://api.predict.fun/v1", "k", None, 0.0, Rc::new(Says(said, urls.clone())));
            (api, urls)
        };
        let slug = v["category"]["slug"].as_str().unwrap();
        let (predict, urls) = api(json!({"success": true, "data": v["category"]}));
        let market = predict.category_market(slug).await.unwrap().unwrap();
        assert_eq!(*urls.borrow(), [format!("https://api.predict.fun/v1/categories/{slug}")], "(the whole listing: no second read)");
        let info = crate::predict::parse_market(&market, 77);
        assert_eq!((info.protocol, info.exchange(), info.fee_bps, info.fee_exp), (Protocol::Predict, PREDICT_EXCHANGE, 200, 1));
        assert_eq!((info.market_id.as_str(), info.outcomes[0].token.as_str()), ("5466392", POSITION_UP));
        assert_eq!((info.outcomes[1].name.as_str(), info.outcomes[1].token.as_str()), ("Down", POSITION_DOWN));
        assert_eq!(crate::predict::outcome_for_side("down", &info.outcomes).0.unwrap().token, POSITION_DOWN);
        // its outcomes by the ids' new name: alone, the listing as whole as ever — and before the old one, were they to differ
        for old in [None, Some("1")] {
            let mut listed = v["category"].clone();
            for outcome in listed["markets"][0]["outcomes"].as_array_mut().unwrap() {
                match old {
                    None => drop(outcome.as_object_mut().unwrap().shift_remove("onChainId")),
                    Some(id) => outcome["onChainId"] = json!(id),
                }
            }
            let (predict, urls) = api(json!({"success": true, "data": listed}));
            let market = predict.category_market(slug).await.unwrap().unwrap();
            assert_eq!(urls.borrow().len(), 1, "no second read of it: {old:?}");
            assert_eq!(crate::predict::parse_market(&market, 0).outcomes[0].token, POSITION_UP, "{old:?}");
        }
        // its fee's curve as the market states it, one out of any reason left alone
        for (curve, taken) in [(json!(2), 2), (json!(0), 1), (json!(77), 1), (Value::Null, 1)] {
            let mut stated = market.clone();
            stated.insert("feeExponent".into(), curve.clone());
            assert_eq!(crate::predict::parse_market(&stated, 0).fee_exp, taken, "{curve}");
        }
        // one with a word unknown for its protocol is nobody's
        let mut named = v["category"].clone();
        named["protocol"] = json!("PREDICT_V3");
        let (predict, _) = api(json!({"success": true, "data": named}));
        let unknown = predict.category_market(slug).await.unwrap().unwrap();
        assert_eq!(crate::predict::protocol_of(&unknown), None);
        assert!(crate::predict::parse_market(&unknown, 0).outcomes.iter().all(|o| o.token.is_empty()));
        // the match: the taker's 10 Down at 60¢, its fee in USDT — asked of the second protocol's own endpoint
        let hash = v["match"]["taker"]["hash"].as_str().unwrap().to_string();
        let (predict, urls) = api(json!({"success": true, "cursor": null, "data": [v["match"]]}));
        let (rows, more) = predict.matches(Protocol::Predict, std::slice::from_ref(&hash)).await.unwrap();
        assert_eq!(*urls.borrow(), [format!("https://api.predict.fun/v2/orders/matches?first=150&orderHashes={hash}")]);
        let got = crate::predict::order_execution(&rows, &hash);
        assert!(!more && got.shares == 10.0 && close(got.value, 6.0) && close(got.fee_usdt, 0.0432) && got.fee_shares == 0.0, "{got:?}");
        // … its maker's 10 Up at 40¢, with none
        let maker = v["match"]["makers"][0]["hash"].as_str().unwrap();
        let got = crate::predict::order_execution(&rows, maker);
        assert!(close(got.value, 4.0) && got.fee_usdt == 0.0 && got.fee_shares == 0.0 && got.unread == 0, "{got:?}");
        // (were makers to pay one: USDT as well)
        let mut paying = v["match"].clone();
        paying["makers"][0]["fee"] = json!((WEI / 100).to_string());
        let (predict, _) = api(json!({"success": true, "cursor": null, "data": [paying]}));
        let (rows, _) = predict.matches(Protocol::Predict, &[maker.to_string()]).await.unwrap();
        let got = crate::predict::order_execution(&rows, maker);
        assert!(close(got.fee_usdt, 0.01) && got.fee_shares == 0.0 && got.shares == 10.0, "{got:?}");
    });
}

//! Market data and timing: a clock that is off or set back, a market halted after it opened, connections kept ready, a US stock
//! window's one look and what its batch may cost, two sides of one market, samples no cap cuts short.
use super::*;
use crate::rules::rid;
use crate::util::mono;

fn window(r: &Rig, key: &str) -> taker::W {
    r.me.borrow().track.get(key).cloned().expect("the window is followed")
}

fn noted(r: &Rig, word: &str) -> bool {
    r.me.borrow().errors.iter().any(|(_, n)| n.contains(word))
}

// -- the clock --

#[test]
fn a_clock_apart_from_predict_s_is_told_in_the_troubles_and_the_self_check() {
    run(async {
        let r = rig(start() - 3_600_000, &[]);
        r.found().await;
        let named = |r: &Rig| r.me.borrow().troubles_now(r.clock.get()).into_iter().find(|(n, _)| *n == "时钟").map(|(_, text)| text);
        for _ in 0..40 {
            r.stream.push_lag(mono(), 45);
        }
        assert_eq!(named(&r), None);
        let check = control::self_check(&r.me).await;
        assert!(!check.contains("这台机器的时间比 Predict"), "{check}");
        // (a stamp ahead of our clock counts whole: this machine 1.3 s behind)
        for _ in 0..100 {
            r.stream.push_lag(mono(), -1_300);
        }
        let said = named(&r).expect("told");
        assert!(said.starts_with("这台机器的时间比 Predict 慢 1.3 秒。到点发单"), "{said}");
        let check = control::self_check(&r.me).await;
        assert!(check.contains("⚠️ 时钟：这台机器的时间比 Predict 慢 1.3 秒"), "{check}");
        for _ in 0..400 {
            r.stream.push_lag(mono(), 1_000);
        }
        assert!(named(&r).is_some_and(|s| s.starts_with("这台机器的时间比 Predict 快 1.0 秒，或者推送都晚到这么久")));
    });
}

#[test]
fn a_clock_set_back_holds_up_neither_the_withdrawal_of_a_rest_nor_the_plan() {
    run(async {
        let r = rig(start() - 3_600_000, &[]);
        r.found().await;
        r.push(MID, book(&[("0.55", "100")], &[]));
        r.sends().await;
        assert_eq!(r.order(0).state(), "open");
        r.advance(1_000);
        flow::turn(&r.me).await;
        assert!(r.api.removed.borrow().is_empty(), "its fills are read 1.5 s on");
        // a second later the clock is set back ten minutes: the order's next read is ten minutes away by it
        r.clock.set(r.clock.get() + 1_000 - 600_000);
        let next = r.order(0).i("next_ms");
        assert!(next - r.clock.get() > 590_000, "{next}");
        flow::turn(&r.me).await;
        assert!(r.order(0).i("next_ms") <= r.clock.get() + taker::FOLLOW_EVERY_MS, "{:?}", r.order(0));
        r.advance(taker::FOLLOW_EVERY_MS);
        flow::turn(&r.me).await;
        assert_eq!(*r.api.removed.borrow(), vec!["id1".to_string()], "its rest withdrawn all the same");
        let t = r.me.borrow();
        assert!(t.planned_ms > 0 && t.planned_ms <= r.clock.get(), "planned by the clock as it is now");
        assert!(t.errors.iter().any(|(_, n)| n.contains("时间往回调了 599.0 秒")), "{:?}", t.errors);
        drop(t);
        // the window's own reads: due now, not ten minutes on
        let (w, now) = (window(&r, &slug_of(start())), r.clock.get());
        {
            let mut b = w.borrow_mut();
            (b.look_ms, b.probe_ms, b.status_ms) = (now + 5_000, now + 60_000, now - 1);
        }
        r.clock.set(now - 600_000);
        r.me.borrow_mut().mind_clock();
        let b = w.borrow();
        assert_eq!((b.look_ms, b.probe_ms, b.status_ms), (0, 0, 0));
    });
}

#[test]
fn a_clock_that_only_goes_on_changes_nothing_that_is_due() {
    run(async {
        let r = rig(start() - 3_600_000, &[]);
        r.found().await;
        let look = window(&r, &slug_of(start())).borrow().look_ms;
        // half a second back (the time service's own small steps): left as it is
        r.clock.set(r.clock.get() - 500);
        r.me.borrow_mut().mind_clock();
        assert_eq!(window(&r, &slug_of(start())).borrow().look_ms, look);
        // … and an hour on
        r.advance(3_600_000);
        r.me.borrow_mut().mind_clock();
        assert!(!noted(&r, "往回调"));
        // a turn held up ten seconds, the clock five on: what it is behind by is less than the turn took — nothing waits longer
        {
            let mut t = r.me.borrow_mut();
            t.clock_seen = (t.now() - 5_000, mono() - 10.0);
            t.mind_clock();
        }
        assert!(!noted(&r, "往回调"));
    });
}

// -- a market halted after it opened --

#[test]
fn a_market_seen_open_long_ago_is_asked_again_before_its_makers_moment() {
    run(async {
        // found open seven hours before the start, two before its makers' moment
        let r = rig(start() - 7 * 3_600_000, &[("RULE_LEAD_MINUTES", "300")]);
        r.found().await;
        let w = window(&r, &slug_of(start()));
        assert!(w.borrow().open_ms != 0);
        let asked = |r: &Rig| r.api.calls.borrow().iter().filter(|c| c.as_str() == format!("GET /markets/{MID}")).count();
        let before = asked(&r);
        // an hour on, its moment an hour away: open as far as anyone needs to know
        r.advance(3_600_000);
        flow::warm(r.me.clone()).await;
        assert_eq!(asked(&r), before);
        // a minute before its moment: read again — open still, once
        r.clock.set(start() - 5 * 3_600_000 - 60_000);
        flow::warm(r.me.clone()).await;
        assert_eq!((asked(&r), w.borrow().open_ms != 0), (before + 1, true));
        r.advance(30_000);
        flow::warm(r.me.clone()).await;
        assert_eq!(asked(&r), before + 1, "read half a minute ago");
        // the same before its start, Predict having halted it meanwhile: an order would only be refused — none, until it is
        // open again
        r.clock.set(start() - 14 * 60_000);
        r.api.markets.borrow_mut().get_mut(MID).unwrap().insert("tradingStatus".into(), json!("HALTED"));
        flow::warm(r.me.clone()).await;
        assert_eq!((asked(&r), w.borrow().open_ms), (before + 2, 0));
        assert!(noted(&r, "撮合开过，现在又停了（HALTED）"));
        r.push(MID, next_book(&[("0.55", "100")], &[]));
        settle_tasks().await;
        assert!(r.created().is_empty() && r.word().contains("等撮合开启就买（现在 HALTED"), "{}", r.word());
        r.api.markets.borrow_mut().get_mut(MID).unwrap().insert("tradingStatus".into(), json!("OPEN"));
        r.advance(2_000);
        r.push(MID, next_book(&[("0.55", "100")], &[]));
        for _ in 0..40 {
            settle_tasks().await;
            if !r.created().is_empty() {
                break;
            }
        }
        assert_eq!(r.created().len(), 1, "{}", r.word());
        r.sends().await;
    });
}

#[test]
fn a_status_not_told_or_not_read_leaves_an_open_market_open() {
    run(async {
        for answer in [None, Some("")] {
            let r = rig(start() - 7 * 3_600_000, &[("RULE_LEAD_MINUTES", "300")]);
            r.found().await;
            r.clock.set(start() - 5 * 3_600_000 - 60_000);
            match answer {
                None => drop(r.api.markets.borrow_mut().remove(MID)), // (404)
                Some(status) => {
                    r.api.markets.borrow_mut().get_mut(MID).unwrap().insert("tradingStatus".into(), json!(status));
                }
            }
            let now = r.clock.get();
            assert!(r.me.borrow().status_old(&window(&r, &slug_of(start())).borrow(), now));
            // (the warm-up goes on to the sign-in, the allowance and the balance)
            r.me.borrow_mut().allowance.clear();
            flow::warm(r.me.clone()).await;
            assert!(window(&r, &slug_of(start())).borrow().open_ms != 0, "{answer:?}");
            assert!(!r.me.borrow().allowance.is_empty(), "{answer:?}: {:?}", r.me.borrow().errors);
        }
    });
}

// -- connections kept ready --

#[test]
fn before_the_pre_sent_orders_and_a_batch_of_stocks_connections_enough_are_kept_ready() {
    run(async {
        // the pre-sent orders: from two seconds before the first one
        let r = presend_rig(-3_000, &[]).await;
        let from = r.me.borrow().presend_span().0;
        let wanted = |r: &Rig, after: i64| {
            r.clock.set(moment() + after);
            r.me.borrow().conns_wanted(r.clock.get())
        };
        assert_eq!(wanted(&r, from - taker::WARM_AHEAD_MS - 1), 0);
        assert_eq!(wanted(&r, from - taker::WARM_AHEAD_MS), taker::WARM_CONNS);
        assert_eq!(wanted(&r, from - 1), taker::WARM_CONNS);
        assert_eq!(wanted(&r, from), 0, "the orders themselves keep them used");
        r.clock.set(moment() + from - 1_000);
        r.api.prewarms.set(0);
        flow::keep_warm(&r.me, r.clock.get());
        settle_tasks().await;
        assert_eq!((r.api.prewarms.get(), r.api.prewarmed.get()), (1, taker::WARM_CONNS));
        // none for a window whose rule only records, none with pre-sending off, none while paused
        r.me.borrow_mut().settings.paper_rules.push("gold_shut".into());
        assert_eq!(r.me.borrow().conns_wanted(r.clock.get()), 0);
        r.me.borrow_mut().settings.paper_rules.clear();
        r.me.borrow_mut().paused = "测试暂停".into();
        flow::keep_warm(&r.me, r.clock.get());
        settle_tasks().await;
        assert_eq!(r.api.prewarms.get(), 1);
        r.me.borrow_mut().paused.clear();
        r.me.borrow_mut().settings.presend.ms = 0.0;
        assert_eq!(r.me.borrow().conns_wanted(r.clock.get()), 0);
    });
    run(async {
        // the stocks: one for each window that may still have a signal, just before their one moment — by the first judge those
        // whose D reached its threshold, by the gap's those half-way to theirs a minute before (8 basis points here)
        for (judge, enough, short) in [("ds", 7.5, 7.4), ("gap", 4.0, 3.9)] {
            let r = stock_batch(&["AVGO", "TSM", "NVDA"], &[("RULE_STOCK_JUDGE", judge)]).await;
            for (sym, d) in [("AVGO", enough), ("TSM", -enough), ("NVDA", short)] {
                let w = window(&r, &stock_key(sym));
                let mut b = w.borrow_mut();
                let st = b.stock.get_or_insert_with(Obj::new);
                st.insert("d".into(), json!(d));
                st.insert("vol".into(), json!(16.0));
            }
            for (before, want) in [(6_640 + taker::WARM_AHEAD_MS + 1, 0), (6_640 + taker::WARM_AHEAD_MS, 2), (6_641, 2), (6_640, 0)] {
                r.clock.set(start() - before);
                assert_eq!(r.me.borrow().conns_wanted(r.clock.get()), want, "{judge}, {before} ms before");
            }
            // the signals in: those with a side alone
            for sym in ["AVGO", "TSM", "NVDA"] {
                let w = window(&r, &stock_key(sym));
                w.borrow_mut().stock.as_mut().unwrap().insert("s_asked".into(), json!(true));
            }
            window(&r, &stock_key("NVDA")).borrow_mut().chosen = "down";
            r.clock.set(start() - 6_700);
            assert_eq!(r.me.borrow().conns_wanted(r.clock.get()), 1, "{judge}");
        }
    });
}

// -- the US stocks --

fn stock_key(sym: &str) -> String {
    format!("{}-updown-15m-{}", sym.to_lowercase(), start() / 1000)
}

/// The market id stock_batch() lists ``sym``'s window under.
fn stock_mid(sym: &str) -> String {
    format!("mid-{}", sym.to_lowercase())
}

/// The windows of ``symbols`` starting together, three minutes before their start, each market found and open, real orders on;
/// ``pairs`` over that.
async fn stock_batch(symbols: &[&str], pairs: &[(&str, &str)]) -> Rig {
    stock_batch_on(symbols, pairs, false).await
}

/// stock_batch(), its markets on Predict's second protocol (``second``) or on the first.
async fn stock_batch_on(symbols: &[&str], pairs: &[(&str, &str)], second: bool) -> Rig {
    let list = symbols.join(",");
    let mut all = vec![("RULE_GOLD", "off"), ("RULE_OIL", "off"), ("RULE_STOCK", "on"), ("RULE_STOCK_SYMBOLS", list.as_str())];
    all.extend_from_slice(pairs);
    let r = rig(start() - 3 * 60_000, &all);
    for sym in symbols {
        if second {
            r.api.list_second(&stock_mid(sym), &stock_key(sym), "OPEN");
        } else {
            r.api.list(&stock_mid(sym), &stock_key(sym), "OPEN");
        }
    }
    {
        let mut t = r.me.borrow_mut();
        let now = t.now();
        t.plan(now);
        t.planned_ms = now;
    }
    flow::turn(&r.me).await;
    for sym in symbols {
        assert!(window(&r, &stock_key(sym)).borrow().market.is_some(), "{sym}");
    }
    r
}

/// ``sym``'s signal set as Binance's reads would have: Up, its record made.
fn stock_up(r: &Rig, sym: &str) {
    let w = window(r, &stock_key(sym));
    {
        let mut b = w.borrow_mut();
        b.chosen = "up";
        // (what the reads leave: by either judge Up — a gap of 9 basis points, over half its usual move of 16; D 9.9, S 11.9)
        let st = json!({"d": 9.9, "mean": 2.0, "close": 100.09, "vol": 16.0, "p8": 100.11, "p8_age": 500, "m": 2.0, "s": 11.9,
                        "i8": 100.0, "i8_age": 400, "gap": 9.0, "side": "up", "why": "", "s_asked": true});
        b.stock = st.as_object().cloned();
    }
    r.me.borrow_mut().stock_record(&stock_key(sym), &w.borrow());
}

fn stock_said(r: &Rig, sym: &str) -> String {
    let t = r.me.borrow();
    let rec = t.record(&stock_key(sym), Some("on")).expect("the signal's record");
    rec.obj("stock").map(|s| s.s("why")).unwrap_or_default()
}

#[test]
fn a_stock_window_s_book_not_read_at_once_is_read_again_within_its_one_look() {
    run(async {
        let r = stock_batch(&["AVGO"], &[]).await;
        stock_up(&r, "AVGO");
        let mid = stock_mid("AVGO");
        // no book pushed; the first two reads fail, the third brings it
        r.api.books.borrow_mut().insert(mid.clone(), book(&[("0.52", "40")], &[]));
        r.api.book_script.borrow_mut().extend([json!("error"), json!("error")]);
        r.clock.set(start() - 6_640);
        stock_steps(&r).await;
        assert_eq!(r.created().len(), 1, "{}", window(&r, &stock_key("AVGO")).borrow().word);
        assert_eq!(r.taker_amount(0), 25 * WEI);
        // in a stretch checked every second, its book asked for by another read a moment ago that brought nothing: its one look
        // is not spent on waiting for that one
        let r = stock_batch(&["AVGO"], &[]).await;
        stock_up(&r, "AVGO");
        crate::sync::sleep(0.01).await;
        r.stream.books.borrow_mut().remove(&mid); // (what the reads since it was found brought)
        assert!(r.stream.book(&mid).is_none() && r.stream.held(&mid).is_none());
        r.me.borrow_mut().fast = true;
        window(&r, &stock_key("AVGO")).borrow_mut().rest_at = Some(mono() - 5.0);
        r.api.books.borrow_mut().insert(mid.clone(), book(&[("0.52", "40")], &[]));
        r.clock.set(start() - 6_640);
        stock_steps(&r).await;
        assert_eq!(r.created().len(), 1, "{}", window(&r, &stock_key("AVGO")).borrow().word);
        // every read failing until its last moment: nothing, and why on its record
        let r = stock_batch(&["AVGO"], &[]).await;
        stock_up(&r, "AVGO");
        r.api.books.borrow_mut().insert(mid.clone(), book(&[("0.52", "40")], &[]));
        r.api.fail.borrow_mut().insert("book");
        r.api.book_ms.set(100); // (each read takes a tenth of a second off the clock)
        r.clock.set(start() - 6_640);
        stock_steps(&r).await;
        assert!(r.created().is_empty());
        assert!(stock_said(&r, "AVGO").starts_with("盘口没读到（"), "{}", stock_said(&r, "AVGO"));
        let reads = r.api.calls.borrow().iter().filter(|c| c.ends_with("/orderbook")).count();
        assert!((6..=8).contains(&reads), "{reads}"); // (640 ms of them)
        assert!(!r.me.borrow().record(&stock_key("AVGO"), Some("on")).unwrap().obj("stock").unwrap().t("depth"));
        // a book pushed while a read is being tried again: taken
        let r = stock_batch(&["AVGO"], &[]).await;
        stock_up(&r, "AVGO");
        r.api.fail.borrow_mut().insert("book");
        r.clock.set(start() - 6_640);
        taker::stock::stock_tick(&r.me);
        crate::sync::sleep(0.01).await;
        r.push(&mid, next_book(&[("0.53", "25")], &[]));
        stock_steps(&r).await;
        assert_eq!(r.created().len(), 1, "{}", window(&r, &stock_key("AVGO")).borrow().word);
        // a read whose answer would come after its last moment: not waited for
        let r = stock_batch(&["AVGO"], &[]).await;
        stock_up(&r, "AVGO");
        r.api.books.borrow_mut().insert(mid.clone(), book(&[("0.52", "40")], &[]));
        *r.api.slow.borrow_mut() = vec![("/markets/mid-avgo/orderbook", 8.0)];
        r.clock.set(start() - 6_640);
        let began = mono();
        stock_steps(&r).await;
        assert!((0.6..6.0).contains(&(mono() - began)), "{}", mono() - began); // (640 ms were left)
        assert!(r.created().is_empty());
        assert_eq!(stock_said(&r, "AVGO"), "盘口没读到（开场前 6 秒还没读回来），这一场不买");
    });
}

#[test]
fn a_stock_window_s_shares_are_bought_whole_by_the_money_left_as_its_order_goes_out() {
    run(async {
        // $20 at hand, two windows of 25 at 53¢ ($13.25 each) at one moment: the first whole, the second not a part of its own
        let r = stock_batch(&["AVGO", "TSM"], &[]).await;
        r.me.borrow_mut().usdt = Some(20 * WEI);
        for sym in ["AVGO", "TSM"] {
            stock_up(&r, sym);
            r.push(&stock_mid(sym), next_book(&[("0.52", "40")], &[]));
        }
        r.clock.set(start() - 6_640);
        stock_steps(&r).await;
        assert_eq!(r.created().len(), 1);
        assert_eq!(r.taker_amount(0), 25 * WEI);
        let said: Vec<String> = ["AVGO", "TSM"].iter().map(|s| stock_said(&r, s)).filter(|s| !s.is_empty()).collect();
        assert_eq!(said, ["余额或额度只够 12 份，不够 25 份整笔，这一场不买"]);
    });
    run(async {
        // signing in while another window's order takes the money: judged again right before its own goes out
        let r = stock_batch(&["AVGO"], &[]).await;
        stock_up(&r, "AVGO");
        r.push(&stock_mid("AVGO"), next_book(&[("0.52", "40")], &[]));
        r.me.borrow().api.jwt_exp.set(crate::util::now_ms() / 1000 - 600);
        *r.api.slow.borrow_mut() = vec![("/auth", 0.05)];
        r.clock.set(start() - 6_640);
        taker::stock::stock_tick(&r.me);
        crate::sync::sleep(0.01).await;
        r.me.borrow_mut().usdt = Some(10 * WEI);
        stock_steps(&r).await;
        assert!(r.created().is_empty(), "a part of a stock window's shares was bought");
        assert_eq!(stock_said(&r, "AVGO"), "余额或额度只够 18 份，不够 25 份整笔，这一场不买");
    });
}

#[test]
fn a_batch_of_stocks_costs_no_more_together_than_it_may() {
    run(async {
        // $30 for the windows of one start: two of $13.25, not the third
        let r = stock_batch(&["AVGO", "NVDA", "TSM"], &[("RULE_STOCK_MOST_USD", "30")]).await;
        for sym in ["AVGO", "NVDA", "TSM"] {
            stock_up(&r, sym);
            r.push(&stock_mid(sym), next_book(&[("0.52", "40")], &[]));
        }
        r.clock.set(start() - 6_640);
        stock_steps(&r).await;
        assert_eq!(r.created().len(), 2);
        let said: Vec<String> = ["AVGO", "NVDA", "TSM"].iter().map(|s| stock_said(&r, s)).filter(|s| !s.is_empty()).collect();
        assert_eq!(said, ["同一时刻开场的美股已经买了 $26.50，再买 $13.25 会超过合计上限 $30（RULE_STOCK_MOST_USD），这一场不买"]);
        // what an order over really cost, not what it was sent for: one bought nothing at all — its $13.25 free again
        let key = rid(&stock_key("AVGO"), "on");
        let hash = r.me.borrow().recs.get(&key).map(|rec| crate::rules::orders(rec).next().unwrap().s("hash")).unwrap_or_default();
        let over = |r: &Rig| r.me.borrow().stock_over(start(), 13.25);
        if !hash.is_empty() {
            assert!(!over(&r).is_empty());
            r.me.borrow_mut().order_mut(&key, &hash).unwrap().insert("state".into(), json!("final"));
            assert_eq!(over(&r), "");
        }
        // the next start's own: apart
        assert_eq!(r.me.borrow().stock_over(start() + 900_000, 29.0), "");
        // the status and the page say it
        assert!(r.me.borrow().status().contains("≤53¢ 整笔 25 份，同一时刻合计最多 $30｜"), "{}", r.me.borrow().status());
        assert_eq!(crate::console::current(&r.me.borrow().settings, 0.0)["RULE_STOCK_MOST_USD"], "30");
        // no cap (as it comes): all three
        let r = stock_batch(&["AVGO", "NVDA", "TSM"], &[]).await;
        for sym in ["AVGO", "NVDA", "TSM"] {
            stock_up(&r, sym);
            r.push(&stock_mid(sym), next_book(&[("0.52", "40")], &[]));
        }
        r.clock.set(start() - 6_640);
        stock_steps(&r).await;
        assert_eq!(r.created().len(), 3);
        let bad = crate::config::RuleSettings::parse(&env_of(&[("RULE_STOCK_MOST_USD", "-1")]), None).unwrap_err();
        assert!(bad.contains("RULE_STOCK_MOST_USD"), "{bad}");
    });
}

/// On Predict's second protocol the fee comes on top: a window of $13.25 may take $13.515 — of the start's cap, and of the money.
#[test]
fn a_batch_of_stocks_there_counts_the_fee_on_top() {
    let batch = |pairs: &'static [(&'static str, &'static str)], usd: u128| async move {
        let r = stock_batch_on(&["AVGO", "NVDA"], pairs, true).await;
        r.me.borrow_mut().usdt = Some(usd * WEI / 100);
        for sym in ["AVGO", "NVDA"] {
            stock_up(&r, sym);
            r.push(&stock_mid(sym), next_book(&[("0.52", "40")], &[]));
        }
        r.clock.set(start() - 6_640);
        stock_steps(&r).await;
        let said: Vec<String> = ["AVGO", "NVDA"].iter().map(|s| stock_said(&r, s)).filter(|s| !s.is_empty()).collect();
        (r.created().len(), said)
    };
    run(async move {
        let (sent, said) = batch(&[("RULE_STOCK_MOST_USD", "27")], 100_000).await;
        assert_eq!((sent, said.len()), (1, 1), "{said:?}");
        assert!(said[0].starts_with("同一时刻开场的美股已经买了 $13.5") && said[0].contains("合计上限 $27（"), "{said:?}");
        assert_eq!(batch(&[("RULE_STOCK_MOST_USD", "27.03")], 100_000).await, (2, vec![]));
        // $26.90 at hand, for the day, or to lose in it: enough for two of $13.25, not with their fee — the second not a part of
        // its own
        for pairs in [&[][..], &[("RULE_MAX_DAY_USD", "26.9")], &[("RULE_MAX_DAILY_LOSS_USD", "26.9")]] {
            let (sent, said) = batch(pairs, if pairs.is_empty() { 2_690 } else { 100_000 }).await;
            assert_eq!((sent, said), (1, vec!["余额或额度只够 24 份，不够 25 份整笔，这一场不买".to_string()]), "{pairs:?}");
        }
        // the first of them bought and over: what it cost is its price and the fee, $13.37 — with $13.52 more, $26.89
        let r = stock_batch_on(&["AVGO", "NVDA"], &[("RULE_STOCK_MOST_USD", "26.8")], true).await;
        stock_up(&r, "AVGO");
        {
            let mut t = r.me.borrow_mut();
            let order = json!({"protocol": "PREDICT", "hash": "0xa", "state": "final", "shares": 25.0, "limit": 0.53, "filled": 25.0,
                               "avg": 0.53, "at": start() - 6_000});
            t.recs.get_mut(&rid(&stock_key("AVGO"), "on")).unwrap().insert("orders".into(), json!([order]));
        }
        let over = r.me.borrow().stock_over(start(), 13.515);
        assert!(over.starts_with("同一时刻开场的美股已经买了 $13.37，再买 $13.52"), "{over}");
    });
}

fn avgo_at(start: i64) -> String {
    format!("avgo-updown-15m-{}", start / 1000)
}

/// A US stock window is followed for minutes, a batch every quarter hour. Its exchange not approved: told once — not over, and
/// told anew, with every batch —, asked again between the batches, and over once it is approved.
#[test]
fn the_new_exchange_not_approved_is_one_alarm_over_all_the_batches_of_stocks() {
    run(async {
        let r = stock_batch_on(&["AVGO"], &[], true).await;
        r.api.allowed_by.borrow_mut().insert(PREDICT_EXCHANGE, 0);
        let tg = listening(&r);
        // (each quarter hour's window listed; the plan every minute, the watch every ten seconds, as the service does them)
        let start = start();
        for quarter in 1..=6 {
            r.api.list_second(&format!("8800{quarter}"), &avgo_at(start + quarter * 15 * 60_000), "OPEN");
        }
        let until = |minute: i64| {
            let (r, tg) = (&r, &tg);
            async move {
                let mut said = vec![];
                while r.clock.get() < start + minute * 60_000 {
                    r.advance(10_000);
                    flow::turn(&r.me).await;
                    let task = r.me.borrow_mut().allowance_task.take();
                    if let Some(task) = task {
                        task.await.unwrap();
                    }
                    said.extend(taken(tg).into_iter().map(|(text, _)| text).filter(|text| text.contains("授权")));
                }
                said
            }
        };
        let followed = || r.me.borrow().track.len();
        let said = until(3).await; // (its window begun: followed no more)
        assert_eq!((said.len(), followed()), (1, 0), "{said:?}");
        assert!(said[0].starts_with("🚨 规则吃单：Predict 新协议的交易所还没授权") && said[0].contains("（1 场，最早"), "{said:?}");
        let short = r.me.borrow().approval_texts();
        assert!(short.len() == 1 && short[0].1.contains("（最近一场 "), "{short:?}");
        assert_eq!(until(63).await, Vec::<String>::new(), "four batches on: said already");
        // approved between two batches: read within the minute, and its end told as what it is
        r.api.allowed_by.borrow_mut().insert(PREDICT_EXCHANGE, u128::MAX);
        assert_eq!(followed(), 0);
        let said = until(67).await;
        assert!(said.len() == 1 && said[0].starts_with("✅ 规则吃单：新协议授权恢复了（坏了 1 小时"), "{said:?}");
        assert!(r.me.borrow().approval_texts().is_empty());
    });
    // the rule only recording from now on: nothing needs the approval — over, and not said to be there
    run(async {
        let r = stock_batch_on(&["AVGO"], &[], true).await;
        r.me.borrow_mut().allowance.insert(PREDICT_EXCHANGE.into(), (r.clock.get(), 0));
        let tg = listening(&r);
        let watch = |steps: usize| {
            for _ in 0..steps {
                r.advance(10_000);
                r.me.borrow_mut().watch_troubles(r.clock.get());
            }
            taken(&tg).into_iter().map(|(text, _)| text).collect::<Vec<_>>()
        };
        assert_eq!(watch(8).len(), 1);
        r.me.borrow_mut().settings.stock.mode = "paper".into();
        let said = watch(8);
        assert!(said.len() == 1 && said[0] == "ℹ️ 规则吃单：新协议授权还没做，但现在没有真实单要用到它，先不提醒了", "{said:?}");
        assert!(r.me.borrow().needs().is_empty() && r.me.borrow().needed.is_empty());
    });
}

/// The same of windows on a protocol unknown here: one alarm for all the batches, and its end not called a recovery.
#[test]
fn stocks_on_a_protocol_unknown_are_one_alarm_too() {
    run(async {
        let pairs = [("RULE_GOLD", "off"), ("RULE_OIL", "off"), ("RULE_STOCK", "on"), ("RULE_STOCK_SYMBOLS", "AVGO")];
        let r = rig(start() - 5 * 60_000, &pairs);
        for quarter in 0..4 {
            let slug = avgo_at(start() + quarter * 15 * 60_000);
            r.api.list(&format!("8800{quarter}"), &slug, "OPEN");
            r.api.protocols.borrow_mut().insert(slug, "PREDICT_V3".into());
        }
        let tg = listening(&r);
        let mut said = vec![];
        while r.clock.get() < start() + 75 * 60_000 {
            r.advance(10_000);
            flow::turn(&r.me).await;
            said.extend(taken(&tg).into_iter().map(|(text, _)| text).filter(|text| text.contains("协议")));
        }
        // (told again after half an hour, as any lasting failure with windows near)
        assert!(said.len() == 3 && said[0].starts_with("🚨") && said[1].starts_with("🚨"), "{said:?}");
        assert!(said[2].starts_with("ℹ️ 规则吃单：现在盯着的场次里没有那种协议的市场了（持续了 "), "{said:?}");
    });
}

#[test]
fn a_stock_window_keeps_the_taker_busy_until_its_own_last_moment() {
    run(async {
        let r = stock_batch(&["AVGO"], &[]).await;
        for (before, busy) in [(60_000, true), (15_000, true), (6_001, true), (6_000, false)] {
            r.clock.set(start() - before);
            assert_eq!(r.me.borrow().busy_in(r.clock.get()) == Some(0), busy, "{before} ms before its start");
        }
    });
}

// -- two sides of one market --

#[test]
fn neither_side_of_a_market_is_bought_while_the_other_s_order_may_rest() {
    run(async {
        // the hedge's Down order is out: Up for sale at the break rule's price is left alone while it may rest …
        let (r, feed) = hedge_rig(hstart() - 30_000, &[]).await;
        hedge_index(&r, &feed, "3000", None, "2999.7");
        r.push(HEDGE_MID, next_book(&[("0.70", "100")], &[("0.46", "100")]));
        r.sends().await;
        assert_eq!(r.created().len(), 1, "{}", hedge_word(&r));
        // (at its look already: nothing is read for an order that cannot go)
        r.me.borrow_mut().allowance.clear();
        let asked = r.api.nodes_asked.borrow().len();
        r.push(HEDGE_MID, next_book(&[("0.55", "100")], &[("0.40", "100")]));
        r.sends().await;
        assert_eq!(r.created().len(), 1, "bought against its own rest");
        assert_eq!(r.api.nodes_asked.borrow().len(), asked);
        let word = |r: &Rig| window(r, &slug_of(hstart())).borrow().word.clone();
        assert_eq!(word(&r), "同一场反方向的单还没有结果或没撤完，等它撤掉再买（不和自己的单成交）");
        // … and bought once that is withdrawn (Predict: off the book)
        for _ in 0..3 {
            r.advance(taker::FILL_READ_MS);
            hedge_index(&r, &feed, "3000", None, "2999.7");
            orders::follow(&r.me).await;
        }
        assert_eq!(r.api.removed.borrow().len(), 1);
        r.push(HEDGE_MID, next_book(&[("0.55", "120")], &[("0.40", "100")]));
        r.sends().await;
        assert_eq!(r.created().len(), 2, "{}", word(&r));
        assert_eq!(r.created()[1]["data"]["order"]["tokenId"], TOKEN_UP);
        // the other way round: the break rule's Up order out, the hedge waits — one pre-sent never rests
        let key = hedge_key();
        assert!(r.me.borrow().other_side_out(&key));
        let up = rid(&slug_of(hstart()), "on");
        let hash = r.me.borrow().recs.get(&up).map(|rec| crate::rules::orders(rec).last().unwrap().s("hash")).unwrap();
        r.me.borrow_mut().order_mut(&up, &hash).unwrap().insert("presend".into(), json!(true));
        assert!(!r.me.borrow().other_side_out(&key));
    });
    run(async {
        // both sides on offer in one push, neither's order out yet, the token run out: both wait for the sign-in — one goes out,
        // the other is held back at its own last check
        let (r, feed) = hedge_rig(hstart() - 30_000, &[]).await;
        hedge_index(&r, &feed, "3000", None, "2999.7");
        r.me.borrow().api.jwt_exp.set(crate::util::now_ms() / 1000 - 600);
        *r.api.slow.borrow_mut() = vec![("/auth", 0.05)];
        r.push(HEDGE_MID, next_book(&[("0.55", "100")], &[("0.46", "100")]));
        assert!(r.created().is_empty(), "not signed in");
        for _ in 0..4 {
            settle_tasks().await;
        }
        r.sends().await;
        assert_eq!(r.created().len(), 1, "{} / {}", window(&r, &slug_of(hstart())).borrow().word, hedge_word(&r));
        let words = [window(&r, &slug_of(hstart())).borrow().word.clone(), hedge_word(&r)];
        assert!(words.iter().any(|w| w.starts_with("同一场反方向的单还没有结果")), "{words:?}");
    });
}

// -- samples --

#[test]
fn what_a_rule_only_records_is_cut_short_by_no_day_cap() {
    run(async {
        // $10 a day: a real order of 17 at 58¢, a recorded one of the window's whole 50
        let bought = |mode: &'static str| async move {
            let r = rig(start() - 3_600_000, &[("RULE_MAX_DAY_USD", "10"), ("RULE_TAKER", mode)]);
            r.found().await;
            r.push(MID, book(&[("0.55", "100")], &[]));
            r.sends().await;
            let t = r.me.borrow();
            let rec = t.record(&slug_of(start()), Some(mode)).expect("a record");
            crate::rules::orders(rec).map(|o| o.f("shares")).sum::<f64>()
        };
        assert_eq!(bought("on").await, 17.0);
        assert_eq!(bought("paper").await, 50.0);
    });
}

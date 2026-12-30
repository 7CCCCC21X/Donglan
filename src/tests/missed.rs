//! Why an oil window that chose a side bought nothing (2026-12-30: 06:00 chose Up at 55¢ and bought nothing — the day's loss
//! line, three gold windows not settled yet, left $0.07 — and its review said "没买到", no more): each look that ends without
//! an order says what kept it, on the window's record; the review line and /peers say it. Told only: nothing that orders reads it.
use super::*;

/// follow_rig() on a store of its own, the market listed with ``status`` ("": not listed yet).
async fn follow_rig_in(store: Store, clock_ms: i64, pairs: &[(&str, &str)], status: &str) -> (Rig, Rc<crate::index::IndexFeed>) {
    let feed =
        Rc::new(crate::index::IndexFeed::new(&["CLUSDT"], "https://fapi.binance.test", "wss://fstream.binance.test/market"));
    let mut all = vec![("RULE_GOLD", "off"), ("RULE_OIL_SHUT_CENTS", "60"), ("RULE_OIL_OPEN_CENTS", "0")];
    all.extend_from_slice(pairs);
    let r = rig_full(clock_ms, store, FakePredict::new(), &all, Some(feed.clone()));
    {
        let mut t = r.me.borrow_mut();
        let now = t.now();
        t.plan(now);
        t.planned_ms = now;
    }
    if !status.is_empty() {
        r.api.list(OIL_MID, &oil_slug(), status);
    }
    flow::turn(&r.me).await;
    (r, feed)
}

/// What the oil window's record holds of the looks that bought nothing.
fn missed(r: &Rig) -> Vec<Obj> {
    let t = r.me.borrow();
    let Some(rec) = t.record(&oil_slug(), Some("on")) else { return vec![] };
    rec.obj("lean").map(|l| l.arr("missed").iter().filter_map(|v| v.as_object().cloned()).collect()).unwrap_or_default()
}

/// The oil window's review line, from "｜没买到" (or "｜没下单") on.
fn why(r: &Rig) -> String {
    let line = crate::rules::follow_review(&oil_rec(r, "on"));
    let at = line.find("｜没买到").or(line.find("｜没下单")).unwrap_or_else(|| panic!("{line}"));
    line[at..].to_string()
}

/// A real window of another market bought and not settled: ``shares`` at ``price`` — what the day's loss line counts as lost.
fn at_stake(r: &Rig, shares: f64, price: f64) {
    let now = r.clock.get();
    let rec = json!({"slug": "xau-held", "name": "xau-held", "mode": "on", "rule": "gold_shut", "side": "up", "index_set": 1,
        "market_id": "m-held", "start_ms": start(), "end_ms": start() + 900_000, "result": "", "pnl": null,
        "orders": [{"hash": "0xheld", "id": "", "state": "final", "shares": shares, "filled": shares, "limit": price,
                    "avg": price, "fee_bps": 0, "at": now - 1_000}]});
    r.me.borrow_mut().recs.insert("xau-held".into(), rec.as_object().cloned().unwrap());
}

/// An order of window ``slug``'s other side out on the book: a record under the key a rule buying that side there would have.
fn other_side(r: &Rig, slug: &str) {
    let key = crate::rules::rid(&format!("{slug}{}", crate::rules::HEDGE_SUFFIX), "on");
    let out = json!({"hash": "0xother", "id": "9", "state": "open", "shares": 10.0, "filled": 0.0, "limit": 0.4, "at": r.clock.get()});
    let rec = json!({"slug": format!("{slug}{}", crate::rules::HEDGE_SUFFIX), "mode": "on", "side": "down", "orders": [out]});
    r.me.borrow_mut().recs.insert(key, rec.as_object().cloned().unwrap());
}

/// The oil window's order of ``shares`` at its 60¢ made ready and sent as the look would have it (look::place), then what
/// kept it — if anything did — told as after a look.
async fn place_now(r: &Rig, shares: i64) {
    place_at(r, &oil_slug(), shares, "0.60").await;
}

/// place_now() for window ``slug``, at ``limit``.
async fn place_at(r: &Rig, slug: &str, shares: i64, limit: &str) {
    let w = r.me.borrow().track.get(slug).unwrap().clone();
    let rule = w.borrow().rule();
    let levels = [(dec("0.55"), dec("100"))];
    taker::look::place(&r.me, slug, &w, rule, &levels, rust_decimal::Decimal::from(shares), dec(limit), false).await.unwrap();
    taker::look::note_miss(&r.me, slug, &w);
}

/// The oil market's two outcomes named so that neither says which is Up's — as Predict lists it, and as the window holds it.
fn unnamed(r: &Rig) {
    let rename = |market: &mut Obj| {
        let Some(Value::Array(outcomes)) = market.get_mut("outcomes") else { panic!("no outcomes") };
        for (outcome, name) in outcomes.iter_mut().zip(["Rise", "Fall"]) {
            outcome["name"] = json!(name);
        }
    };
    rename(r.api.markets.borrow_mut().get_mut(OIL_MID).unwrap());
    let t = r.me.borrow();
    rename(t.track.get(&oil_slug()).unwrap().borrow_mut().market.as_mut().unwrap());
}

/// How often the taker saved a row so far (a store on disk).
fn saves(r: &Rig) -> u64 {
    r.me.borrow().store.waiting().1
}

#[test]
fn a_price_too_high_is_told_once_with_the_cheapest_offer_met() {
    run(async {
        let (_dir, path) = store_at("missed-price");
        let (r, feed) = follow_rig_in(Store::open(&path).unwrap(), start() - 120_000, &[], "OPEN").await;
        // +10 over the index: Up; the cheapest Up 62¢, over the 60¢
        binance(&r, &feed, "60.001", "60.061");
        r.push(OIL_MID, next_book(&[("0.62", "100")], &[]));
        assert!(r.created().is_empty());
        let list = missed(&r);
        assert_eq!(list.len(), 1, "{list:?}");
        let e = &list[0];
        assert_eq!((e.s("kind").as_str(), e.s("side").as_str(), e.i("cents")), ("price", "up", 60), "{e:?}");
        assert_eq!((e.f("best"), e.f("low"), e.i("at"), e.t("live")), (0.62, 0.62, -119_900, false), "{e:?}");
        assert_eq!(why(&r), "｜没买到：涨高于 60¢（最低到过 62¢）｜结果待定");
        // looked at again on a dearer book, and on the same one: nothing new — nothing written, not a row saved
        let before = saves(&r);
        r.push(OIL_MID, next_book(&[("0.63", "100")], &[]));
        r.push(OIL_MID, next_book(&[("0.62", "40")], &[]));
        assert_eq!((saves(&r), missed(&r)), (before, list.clone()));
        // nobody selling it for a moment: no cheaper offer, nothing new
        r.push(OIL_MID, next_book(&[], &[]));
        assert_eq!((saves(&r), missed(&r)), (before, list));
        // a cheaper one, still over the price: the cheapest met — the first sight stays as it was
        r.push(OIL_MID, next_book(&[("0.61", "100")], &[]));
        let list = missed(&r);
        assert_eq!((list.len(), list[0].f("best"), list[0].f("low"), list[0].i("at")), (1, 0.62, 0.61, -119_900), "{list:?}");
        assert_eq!(saves(&r), before + 1);
        assert_eq!(why(&r), "｜没买到：涨高于 60¢（最低到过 61¢）｜结果待定");
        // the window, as the status's review and the bot's /peers tell it
        let status = r.me.borrow().status();
        assert!(status.contains("｜开场前 120 秒第一次选涨，涨当时最低 62¢，高于 60¢｜没买到：涨高于 60¢（最低到过 61¢）｜结果待定"), "{status}");
        // the service begun again (the window followed anew, nothing of it in memory): the record's own entry is the one kept
        let again = {
            let t = r.me.borrow();
            let w = t.track.get(&oil_slug()).unwrap().borrow();
            (w.missed, w.miss_low)
        };
        assert_eq!(again, (taker::Miss::Price { best: None, cents: 0 }.bit(false), [610, 0]));
        {
            let t = r.me.borrow();
            let mut w = t.track.get(&oil_slug()).unwrap().borrow_mut();
            (w.missed, w.miss_low, w.miss_side) = (0, [0, 0], "");
        }
        let before = saves(&r);
        r.push(OIL_MID, next_book(&[("0.64", "100")], &[]));
        let list = missed(&r);
        assert_eq!((list.len(), list[0].f("low"), saves(&r)), (1, 0.61, before), "{list:?}");
        assert_eq!(r.me.borrow().track.get(&oil_slug()).unwrap().borrow().miss_low, [610, 0]);
    });
}

#[test]
fn a_restart_tells_nothing_twice_and_goes_on_from_the_cheapest_offer_on_the_record() {
    run(async {
        let (dir, path) = store_at("missed-restart");
        let (r, feed) = follow_rig_in(Store::open(&path).unwrap(), start() - 120_000, &[], "OPEN").await;
        binance(&r, &feed, "60.001", "60.061");
        r.push(OIL_MID, next_book(&[("0.62", "100")], &[]));
        let list = missed(&r);
        assert_eq!(list.len(), 1, "{list:?}");
        assert!(r.me.borrow().store.flush(10.0));
        drop((r, feed));
        // the service started again a minute before the start: what its record tells already is there. Its first look, before
        // Binance's index is back, can choose no side — told, the window having chosen one before
        let (r, feed) = follow_rig_in(Store::open(&path).unwrap(), start() - 60_000, &[], "OPEN").await;
        let after = missed(&r);
        assert_eq!(after.len(), 2, "{after:?}");
        assert_eq!(after[0], list[0]);
        let e = &after[1];
        assert_eq!((e.s("kind").as_str(), e.s("why").as_str(), e.i("at"), e.t("side")), ("noside", "还没有币安实时指数", -60_000, false));
        // the same price too high met again — on a dearer book, on the same one — is not told a second time, nor a row saved
        binance(&r, &feed, "60.001", "60.061");
        r.push(OIL_MID, next_book(&[("0.63", "100")], &[]));
        assert_eq!(missed(&r), after);
        let before = saves(&r);
        r.push(OIL_MID, next_book(&[("0.62", "100")], &[]));
        r.push(OIL_MID, next_book(&[("0.625", "100")], &[]));
        assert_eq!((saves(&r), missed(&r)), (before, after.clone()));
        // a cheaper one, still over the price: the entry of before the restart keeps it — its moment and its first sight stay
        r.push(OIL_MID, next_book(&[("0.61", "100")], &[]));
        let now = missed(&r);
        assert_eq!((now.len(), &now[1]), (2, &after[1]), "{now:?}");
        assert_eq!((now[0].f("best"), now[0].f("low"), now[0].i("at")), (0.62, 0.61, -119_900), "{now:?}");
        assert_eq!(saves(&r), before + 1);
        assert_eq!(why(&r), "｜没买到：涨高于 60¢（最低到过 61¢）；开场前 60 秒时不再选边（还没有币安实时指数）｜结果待定");
        let _ = std::fs::remove_dir_all(dir);
    });
}

#[test]
fn nobody_selling_the_side_is_told_and_then_the_first_offer_over_the_price() {
    run(async {
        let (r, feed) = follow_rig(start() - 120_000, &[]).await;
        binance(&r, &feed, "60.001", "60.061");
        r.push(OIL_MID, next_book(&[], &[]));
        let list = missed(&r);
        assert_eq!((list.len(), list[0].s("kind").as_str(), list[0].none("best"), list[0].contains_key("low")), (1, "price", true, false));
        assert_eq!(why(&r), "｜没买到：没人卖涨｜结果待定");
        r.push(OIL_MID, next_book(&[("0.7", "30")], &[]));
        let list = missed(&r);
        assert_eq!((list.len(), list[0].none("best"), list[0].f("low")), (1, true, 0.7), "{list:?}");
        assert_eq!(why(&r), "｜没买到：涨高于 60¢（最低到过 70¢）｜结果待定");
    });
}

#[test]
fn an_offer_under_the_least_order_is_told() {
    run(async {
        // under a share: no order takes it
        let (r, feed) = follow_rig(start() - 120_000, &[]).await;
        binance(&r, &feed, "60.001", "60.061");
        r.push(OIL_MID, next_book(&[("0.55", "0.4")], &[]));
        assert!(r.created().is_empty());
        let list = missed(&r);
        assert_eq!((list.len(), list[0].s("kind").as_str(), list[0].f("shares"), list[0].i("cents")), (1, "crumb", 0.4, 60), "{list:?}");
        assert_eq!(why(&r), "｜没买到：≤60¢ 的涨只有 0.4 份，不够一张最小订单｜结果待定");
        // a share and a half at 60¢: under Predict's 1 USDT
        let (r, feed) = follow_rig(start() - 120_000, &[]).await;
        binance(&r, &feed, "60.001", "60.061");
        r.push(OIL_MID, next_book(&[("0.55", "1.5")], &[]));
        assert!(r.created().is_empty(), "{}", oil_word(&r));
        assert_eq!(why(&r), "｜没买到：≤60¢ 的涨只有 1.5 份，不够一张最小订单｜结果待定");
    });
}

#[test]
fn the_day_s_loss_line_is_told_with_its_numbers() {
    run(async {
        // 12-30 06:00's: all but 56¢ of the day's $40 at stake in a window not settled — the offer is there, nothing may go on it
        let (r, feed) = follow_rig(start() - 120_000, &[("RULE_MAX_DAILY_LOSS_USD", "40")]).await;
        at_stake(&r, 68.0, 0.58);
        binance(&r, &feed, "60.001", "60.061");
        r.push(OIL_MID, next_book(&[("0.55", "100")], &[]));
        assert!(r.created().is_empty());
        assert!(oil_word(&r).starts_with("算上没结算的仓位 $39.44，今天最坏情况已到 RULE_MAX_DAILY_LOSS_USD 的停机线 −$40.00"), "{}", oil_word(&r));
        let list = missed(&r);
        assert_eq!(list.len(), 1, "{list:?}");
        let e = &list[0];
        assert_eq!((e.s("kind").as_str(), e.f("pnl"), e.f("open"), e.f("floor"), e.f("left")), ("stop", 0.0, 39.44, -40.0, 0.56), "{e:?}");
        let line = crate::rules::follow_review(&oil_rec(&r, "on"));
        assert!(
            line.ends_with("｜开场前 120 秒第一次选涨，涨当时最低 55¢｜没买到：停机线拦住（没结算的 $39.44 按全亏算，离 −$40.00 只剩 $0.56）｜结果待定"),
            "{line}"
        );
        // $1.05 left: a share, not Predict's least order (2 shares at 60¢, $1.20) — the offer is worth an order, the line cut it
        let (r, feed) = follow_rig(start() - 120_000, &[("RULE_MAX_DAILY_LOSS_USD", "40")]).await;
        at_stake(&r, 95.0, 0.41);
        binance(&r, &feed, "60.001", "60.061");
        r.push(OIL_MID, next_book(&[("0.55", "100")], &[]));
        assert!(r.created().is_empty());
        assert!(oil_word(&r).contains("不够一张最小订单（或额度、余额剩得不够）"), "{}", oil_word(&r));
        assert_eq!(why(&r), "｜没买到：停机线拦住（没结算的 $38.95 按全亏算，离 −$40.00 只剩 $1.05）｜结果待定");
        // $2 left: 3 shares go out — nothing is told of a look that orders
        let (r, feed) = follow_rig(start() - 120_000, &[("RULE_MAX_DAILY_LOSS_USD", "40")]).await;
        at_stake(&r, 100.0, 0.38);
        binance(&r, &feed, "60.001", "60.061");
        r.push(OIL_MID, next_book(&[("0.55", "100")], &[]));
        assert_eq!(r.created().len(), 1, "{}", oil_word(&r));
        assert_eq!(r.taker_amount(0), 3 * WEI);
        assert!(missed(&r).is_empty());
        assert!(r.me.borrow().track.get(&oil_slug()).unwrap().borrow().miss.is_none());
    });
}

#[test]
fn a_window_whose_looks_were_refused_from_the_first_says_so_not_that_the_premium_was_short() {
    run(async {
        // more at stake than the day's line: no order may go out at all — the look ends before the premium is judged
        let (r, feed) = follow_rig(start() - 400_000, &[("RULE_MAX_DAILY_LOSS_USD", "40")]).await;
        at_stake(&r, 100.0, 0.58);
        binance(&r, &feed, "60.001", "60.061");
        r.push(OIL_MID, next_book(&[("0.55", "100")], &[]));
        // (400 s before the start: not its seconds yet — nothing told, no record made)
        assert!(r.me.borrow().record(&oil_slug(), Some("on")).is_none());
        r.clock.set(start() - 120_000);
        binance(&r, &feed, "60.001", "60.061");
        r.push(OIL_MID, next_book(&[("0.55", "90")], &[]));
        assert!(r.created().is_empty());
        assert!(oil_word(&r).starts_with("算上没结算的仓位 $58.00，再下这张 $0.00"), "{}", oil_word(&r));
        let rec = oil_rec(&r, "on");
        assert!(rec.obj("lean").is_some_and(|l| !l.contains_key("chose")), "{rec:?}");
        let list = missed(&r);
        assert_eq!((list.len(), list[0].s("kind").as_str(), list[0].f("open"), list[0].f("left")), (1, "stop", 58.0, -18.0), "{list:?}");
        let line = crate::rules::follow_review(&rec);
        assert!(line.ends_with("｜没下单：停机线拦住（没结算的 $58.00 按全亏算，已超过 −$40.00）｜结果待定"), "{line}");
        assert!(!line.contains("一直没到门槛"), "{line}");
        // paused: the pause as it is said; lifted, the side is chosen — its price too high told after it, with its moment
        let (r, feed) = follow_rig(start() - 120_000, &[]).await;
        r.me.borrow_mut().paused = "手动".into();
        binance(&r, &feed, "60.001", "60.061");
        r.push(OIL_MID, next_book(&[("0.62", "100")], &[]));
        assert_eq!(why(&r), "｜没下单：已暂停（手动）｜结果待定");
        r.me.borrow_mut().paused.clear();
        r.advance(5_000);
        binance(&r, &feed, "60.002", "60.062");
        r.push(OIL_MID, next_book(&[("0.62", "100")], &[]));
        let line = crate::rules::follow_review(&oil_rec(&r, "on"));
        assert!(
            line.ends_with("｜开场前 115 秒第一次选涨，涨当时最低 62¢，高于 60¢｜没买到：已暂停（手动）；开场前 115 秒时涨高于 60¢（最低到过 62¢）｜结果待定"),
            "{line}"
        );
    });
}

#[test]
fn a_refusal_before_the_market_is_found_is_not_told() {
    run(async {
        // its seconds, orders refused, its market not listed yet: no record is made for it (one without its market would
        // never learn how the window settled)
        let (r, _feed) = follow_rig_in(Store::memory(), start() - 120_000, &[], "").await;
        r.me.borrow_mut().paused = "手动".into();
        flow::turn(&r.me).await;
        r.advance(10_000);
        flow::turn(&r.me).await;
        let t = r.me.borrow();
        let w = t.track.get(&oil_slug()).expect("oil's window is followed").borrow();
        assert!(w.market.is_none() && w.word == "已暂停（手动）", "{}", w.word);
        assert!(w.miss.is_none() && w.missed == 0);
        assert!(t.record(&oil_slug(), Some("on")).is_none());
    });
}

#[test]
fn the_premium_turned_to_the_other_side_tells_that_side_s_price_apart() {
    run(async {
        // Up chosen, 62¢ over the 60¢; nothing ordered; the premium turns: Down, for sale at 70¢ (the best bid 30¢)
        let (r, feed) = follow_rig(start() - 120_000, &[]).await;
        binance(&r, &feed, "60.001", "60.061");
        r.push(OIL_MID, next_book(&[("0.62", "100")], &[("0.30", "100")]));
        r.advance(5_000);
        binance(&r, &feed, "60.003", "59.943");
        assert!(r.created().is_empty(), "{}", oil_word(&r));
        assert!(oil_word(&r).contains("盘口没有 ≤60¢ 的跌（最低 70¢）"), "{}", oil_word(&r));
        let list = missed(&r);
        let told: Vec<(String, String, f64)> = list.iter().map(|e| (e.s("kind"), e.s("side"), e.f("low"))).collect();
        assert_eq!(told, [("price".to_string(), "up".to_string(), 0.62), ("price".to_string(), "down".to_string(), 0.7)]);
        {
            let t = r.me.borrow();
            let w = t.track.get(&oil_slug()).unwrap().borrow();
            assert_eq!((w.miss_side, w.miss_low), ("down", [700, 0]));
        }
        assert_eq!(why(&r), "｜没买到：涨高于 60¢（最低到过 62¢）；开场前 115 秒时跌高于 60¢（最低到过 70¢）｜结果待定");
        // back to Up, a cent cheaper: the Up entry's own cheapest — Down's stays as it was, no third entry
        r.advance(5_000);
        binance(&r, &feed, "60.004", "60.064");
        r.push(OIL_MID, next_book(&[("0.61", "100")], &[("0.30", "100")]));
        let list = missed(&r);
        let told: Vec<(String, f64)> = list.iter().map(|e| (e.s("side"), e.f("low"))).collect();
        assert_eq!(told, [("up".to_string(), 0.61), ("down".to_string(), 0.7)]);
        assert_eq!(why(&r), "｜没买到：涨高于 60¢（最低到过 61¢）；开场前 115 秒时跌高于 60¢（最低到过 70¢）｜结果待定");
    });
}

#[test]
fn the_day_s_cap_and_the_usdt_at_hand_are_told() {
    run(async {
        // $49.50 of the day's $50 spent
        let (r, feed) = follow_rig(start() - 120_000, &[("RULE_MAX_DAY_USD", "50")]).await;
        at_stake(&r, 90.0, 0.55);
        binance(&r, &feed, "60.001", "60.061");
        r.push(OIL_MID, next_book(&[("0.55", "100")], &[]));
        assert!(r.created().is_empty());
        assert!(oil_word(&r).starts_with("今天已花 $49.50，到了每天上限 $50"), "{}", oil_word(&r));
        assert_eq!(why(&r), "｜没买到：到了每天上限（今天已花 $49.50，上限 $50）｜结果待定");
        // $1.10 of it left: a share, under the least order
        let (r, feed) = follow_rig(start() - 120_000, &[("RULE_MAX_DAY_USD", "50")]).await;
        at_stake(&r, 100.0, 0.489);
        binance(&r, &feed, "60.001", "60.061");
        r.push(OIL_MID, next_book(&[("0.55", "100")], &[]));
        assert!(r.created().is_empty());
        assert_eq!(why(&r), "｜没买到：到了每天上限（今天已花 $48.90，上限 $50）｜结果待定");
        // 50¢ in the account
        let (r, feed) = follow_rig(start() - 120_000, &[]).await;
        r.me.borrow_mut().usdt = Some(WEI / 2);
        binance(&r, &feed, "60.001", "60.061");
        r.push(OIL_MID, next_book(&[("0.55", "100")], &[]));
        assert!(r.created().is_empty());
        assert!(oil_word(&r).starts_with("USDT 余额 $0.50 不够一张最小订单"), "{}", oil_word(&r));
        assert_eq!(why(&r), "｜没买到：USDT 不够（可用 $0.50）｜结果待定");
        // … all of it, and more, taken by an order gone out since the balance was read: no order at all, as the look says it
        let (r, feed) = follow_rig(start() - 120_000, &[]).await;
        at_stake(&r, 68.0, 0.58);
        r.me.borrow_mut().usdt = Some(WEI);
        binance(&r, &feed, "60.001", "60.061");
        r.push(OIL_MID, next_book(&[("0.55", "100")], &[]));
        assert!(r.created().is_empty());
        assert_eq!(why(&r), "｜没下单：USDT 余额 $-38.44 不足本单 $0.00｜结果待定");
        // (what is at hand is never told as less than nothing)
        let (r, feed) = follow_rig(start() - 120_000, &[]).await;
        binance(&r, &feed, "60.001", "60.061");
        r.push(OIL_MID, next_book(&[("0.62", "100")], &[]));
        {
            let mut t = r.me.borrow_mut();
            let w = t.track.get(&oil_slug()).unwrap().clone();
            t.note_miss(&oil_slug(), &mut w.borrow_mut(), taker::Miss::Money { usd: -38.44 });
        }
        assert_eq!(why(&r), "｜没买到：涨高于 60¢（最低到过 62¢）；开场前 120 秒时USDT 不够（可用 $0.00）｜结果待定");
    });
}

#[test]
fn matching_not_open_and_the_other_side_out_are_told() {
    run(async {
        let (r, feed) = follow_rig_in(Store::memory(), start() - 120_000, &[], "PAUSED").await;
        binance(&r, &feed, "60.001", "60.061");
        r.push(OIL_MID, next_book(&[("0.55", "100")], &[]));
        assert!(r.created().is_empty());
        assert!(oil_word(&r).contains("等撮合开启就买（现在 PAUSED"), "{}", oil_word(&r));
        assert_eq!(why(&r), "｜没买到：撮合还没开启（Predict 状态 PAUSED）｜结果待定");
        // an order of the market's other side still out (no oil rule buys beside this one: a record under the key such a rule's
        // window would have, as gold's 跌后买跌 has beside 休市 4 档): the look ends there
        let (r, feed) = follow_rig(start() - 120_000, &[]).await;
        other_side(&r, &oil_slug());
        binance(&r, &feed, "60.001", "60.061");
        r.push(OIL_MID, next_book(&[("0.55", "100")], &[]));
        assert!(r.created().is_empty());
        assert!(oil_word(&r).starts_with("同一场反方向的单还没有结果或没撤完"), "{}", oil_word(&r));
        assert_eq!(why(&r), "｜没买到：反方向的单还没撤完｜结果待定");
        // … and the order's own check of it, as it is about to leave (the other side's order gone out since the look)
        let (r, feed) = follow_rig(start() - 120_000, &[]).await;
        binance(&r, &feed, "60.001", "60.061");
        r.push(OIL_MID, next_book(&[("0.62", "100")], &[]));
        other_side(&r, &oil_slug());
        r.advance(2_000);
        place_now(&r, 50).await;
        assert!(r.created().is_empty());
        assert!(oil_word(&r).starts_with("同一场反方向的单还没有结果或没撤完"), "{}", oil_word(&r));
        assert_eq!(why(&r), "｜没买到：涨高于 60¢（最低到过 62¢）；开场前 118 秒时反方向的单还没撤完｜结果待定");
    });
}

#[test]
fn a_refusal_at_the_order_itself_is_told_as_it_was_said() {
    run(async {
        // the exchange's USDT approval gone: the order is made ready, then not sent
        let (r, feed) = follow_rig(start() - 120_000, &[]).await;
        r.api.chain_allowed.set(0);
        r.me.borrow_mut().allowance.clear();
        binance(&r, &feed, "60.001", "60.061");
        r.push(OIL_MID, next_book(&[("0.55", "100")], &[]));
        crate::sync::sleep(0.01).await;
        assert!(r.created().is_empty());
        assert!(oil_word(&r).starts_with("交易所授权额度不足"), "{}", oil_word(&r));
        let list = missed(&r);
        assert_eq!((list.len(), list[0].s("kind").as_str(), list[0].s("why")), (1, "blocked", oil_word(&r)), "{list:?}");
        assert!(why(&r).starts_with("｜没买到：交易所授权额度不足（在 Predict 网站用这个账户交易一次"), "{}", why(&r));
        // an order over what the day's loss line leaves, as it is about to leave: the line's numbers
        let (r, feed) = follow_rig(start() - 120_000, &[("RULE_MAX_DAILY_LOSS_USD", "40")]).await;
        binance(&r, &feed, "60.001", "60.061");
        r.push(OIL_MID, next_book(&[("0.62", "100")], &[]));
        at_stake(&r, 50.0, 0.58);
        r.advance(2_000);
        place_now(&r, 50).await;
        assert!(r.created().is_empty());
        assert!(oil_word(&r).starts_with("算上没结算的仓位 $29.00，再下这张 $30.00，今天最坏亏到 −$59.00"), "{}", oil_word(&r));
        let list = missed(&r);
        assert_eq!((list.len(), list[1].s("kind").as_str(), list[1].f("open"), list[1].f("left")), (2, "stop", 29.0, 11.0), "{list:?}");
        // paused while the order was made ready (a sign-in to wait for): refused as it is about to leave — in those words
        let (r, feed) = follow_rig(start() - 120_000, &[]).await;
        r.me.borrow().api.jwt.borrow_mut().clear();
        r.api.slow.borrow_mut().push(("/auth", 0.05));
        binance(&r, &feed, "60.001", "60.061");
        r.push(OIL_MID, next_book(&[("0.55", "100")], &[]));
        assert!(r.created().is_empty() && missed(&r).is_empty(), "the order waits for its sign-in");
        r.me.borrow_mut().paused = "手动".into();
        crate::sync::sleep(0.3).await;
        r.sends().await;
        assert!(r.created().is_empty());
        assert_eq!(oil_word(&r), "已暂停（手动）");
        assert_eq!(why(&r), "｜没买到：已暂停（手动）｜结果待定");
        // the market's outcomes named so that the side's token cannot be told: no order — said as the look says it
        let (r, feed) = follow_rig(start() - 120_000, &[]).await;
        unnamed(&r);
        binance(&r, &feed, "60.001", "60.061");
        r.push(OIL_MID, next_book(&[("0.55", "100")], &[]));
        assert!(r.created().is_empty());
        assert!(oil_word(&r).starts_with("认不出涨的代币：按结果顺序推定"), "{}", oil_word(&r));
        assert_eq!(why(&r), format!("｜没买到：{}｜结果待定", oil_word(&r)));
        // … renamed while the order was made ready: the same at its last check
        let (r, feed) = follow_rig(start() - 120_000, &[]).await;
        r.me.borrow().api.jwt.borrow_mut().clear();
        r.api.slow.borrow_mut().push(("/auth", 0.05));
        binance(&r, &feed, "60.001", "60.061");
        r.push(OIL_MID, next_book(&[("0.55", "100")], &[]));
        assert!(r.created().is_empty() && missed(&r).is_empty(), "the order waits for its sign-in");
        unnamed(&r);
        crate::sync::sleep(0.3).await;
        r.sends().await;
        assert!(r.created().is_empty());
        assert_eq!(oil_word(&r), "认不出涨的代币");
        assert_eq!(why(&r), "｜没买到：认不出涨的代币｜结果待定");
        // block()'s own refusals: the day's loss line in its numbers, any other in its words
        let (r, _feed) = follow_rig(start() - 120_000, &[("RULE_MAX_DAILY_LOSS_USD", "40")]).await;
        at_stake(&r, 68.0, 0.58);
        let t = r.me.borrow();
        let said = t.block(5.0, None);
        assert!(said.starts_with(taker::LOSS_LINE_WORD), "{said}");
        match t.block_miss(&said) {
            taker::Miss::Stop { pnl, open, floor, left } => {
                assert!(pnl == 0.0 && (open - 39.44).abs() < 1e-9 && floor == -40.0 && (left - 0.56).abs() < 1e-9, "{open} {left}")
            }
            other => panic!("{other:?}"),
        }
        assert_eq!(t.block_miss("已暂停（手动）"), taker::Miss::Blocked { why: "已暂停（手动）".into() });
        // (no line set: its words are no loss line's, whatever they begin with)
        drop(t);
        r.me.borrow_mut().loss_cap = 0.0;
        let t = r.me.borrow();
        assert_eq!(t.stop_miss(), None);
        assert_eq!(t.block_miss(&said), taker::Miss::Blocked { why: said.clone() });
        // the money's limits, the tightest of those under the least order: none short — nothing told
        assert_eq!(t.short_miss(t.now(), 1.2), None);
        drop(t);
        // … three short at once — $1.16 above the loss line, 56¢ under the day's cap, a dollar in the account: the cap
        let (r, _feed) = follow_rig(start() - 120_000, &[("RULE_MAX_DAILY_LOSS_USD", "40.6"), ("RULE_MAX_DAY_USD", "40")]).await;
        at_stake(&r, 68.0, 0.58);
        r.me.borrow_mut().usdt = Some(WEI * 4044 / 100); // (the $39.44 of the order gone out since the balance was read, and $1)
        {
            let t = r.me.borrow();
            match t.short_miss(t.now(), 1.2) {
                Some(taker::Miss::Cap { spent, cap }) => assert!((spent - 39.44).abs() < 1e-9 && cap == 40.0, "{spent} {cap}"),
                other => panic!("{other:?}"),
            }
            // (none of them under an order of 50¢)
            assert_eq!(t.short_miss(t.now(), 0.5), None);
        }
        // (the loss line the tightest — the first asked —, then the account — the last)
        r.me.borrow_mut().loss_cap = 39.6;
        assert!(matches!(r.me.borrow().short_miss(r.clock.get(), 1.2), Some(taker::Miss::Stop { .. })));
        r.me.borrow_mut().usdt = Some(WEI * 3954 / 100);
        match r.me.borrow().short_miss(r.clock.get(), 1.2) {
            Some(taker::Miss::Money { usd }) => assert!((usd - 0.1).abs() < 1e-9, "{usd}"),
            other => panic!("{other:?}"),
        }
        // … a dollar in the account: short of two shares at 60¢, not of an order of a dollar
        let (r, _feed) = follow_rig(start() - 120_000, &[]).await;
        r.me.borrow_mut().usdt = Some(WEI);
        let t = r.me.borrow();
        assert_eq!(t.short_miss(t.now(), 1.2), Some(taker::Miss::Money { usd: 1.0 }));
        assert_eq!(t.short_miss(t.now(), 1.0), None);
    });
}

#[test]
fn an_order_that_met_nothing_is_told_and_a_window_that_bought_tells_no_more() {
    run(async {
        // the order out on the offer, taken back by Predict with nothing matched
        let (r, feed) = follow_rig(start() - 120_000, &[]).await;
        r.api.stp_cancel.set(true);
        binance(&r, &feed, "60.001", "60.061");
        r.push(OIL_MID, next_book(&[("0.55", "100")], &[]));
        assert_eq!(r.created().len(), 1, "{}", oil_word(&r));
        r.sends().await;
        assert!(missed(&r).is_empty());
        // (on its way: said so)
        assert!(why(&r).starts_with("｜没买到：开场前 120 秒下了 50 份，还没有结果｜"), "{}", why(&r));
        // (closed by Predict's word, its late fills still waited for: over with nothing matched all the same — and once final)
        for wait in [taker::FILL_READ_MS, taker::LATE_FILL_MS] {
            r.advance(wait);
            orders::follow(&r.me).await;
            let line = crate::rules::follow_review(&oil_rec(&r, "on"));
            assert!(
                line.ends_with("｜开场前 120 秒第一次选涨，涨当时最低 55¢｜没买到：开场前 120 秒下了 50 份没成交（卖单已被别人吃掉或撤走）｜结果待定"),
                "{line}"
            );
        }
        assert_eq!(crate::rules::orders(&oil_rec(&r, "on")).next().map(|o| o.s("state")), Some("final".to_string()));
        // bought: what it bought is its review — nothing more is told of its looks, however they end
        let (r, feed) = follow_rig(start() - 120_000, &[]).await;
        r.api.fill_on_create.set(0.2);
        binance(&r, &feed, "60.001", "60.061");
        r.push(OIL_MID, next_book(&[("0.55", "100")], &[]));
        r.sends().await;
        r.advance(taker::FILL_READ_MS);
        orders::follow(&r.me).await;
        assert!(crate::rules::filled(&oil_rec(&r, "on")) > 0.0);
        r.advance(taker::LATE_FILL_MS + 1_000);
        orders::follow(&r.me).await; // (what it did not fill is free again)
        binance(&r, &feed, "60.002", "60.062");
        r.push(OIL_MID, next_book(&[("0.62", "100")], &[]));
        assert!(oil_word(&r).contains("盘口没有 ≤60¢ 的涨（最低 62¢）"), "{}", oil_word(&r));
        assert!(missed(&r).is_empty());
        assert_eq!(r.me.borrow().track.get(&oil_slug()).unwrap().borrow().missed, taker::MISS_OVER);
        let line = crate::rules::follow_review(&oil_rec(&r, "on"));
        assert!(line.contains("｜实际买涨：") && !line.contains("没买到"), "{line}");
    });
}

#[test]
fn a_look_with_no_side_is_told_only_after_a_side_was_chosen() {
    run(async {
        // between the thresholds from the first: its marks say so — nothing told of what kept it
        let (r, feed) = follow_rig(start() - 120_000, &[]).await;
        binance(&r, &feed, "60.000", "60.018");
        r.push(OIL_MID, next_book(&[("0.62", "100")], &[]));
        assert!(oil_word(&r).contains("不到门槛 5 基点，不买"), "{}", oil_word(&r));
        assert!(missed(&r).is_empty());
        assert!(r.me.borrow().track.get(&oil_slug()).unwrap().borrow().missed == 0);
        // Up chosen, too dear; then the premium back between the thresholds, a cheap offer there: not bought — and said why
        r.advance(1_000);
        binance(&r, &feed, "60.001", "60.061");
        assert_eq!(missed(&r).len(), 1);
        r.advance(20_000);
        binance(&r, &feed, "60.002", "60.020");
        r.push(OIL_MID, next_book(&[("0.55", "100")], &[]));
        assert!(r.created().is_empty());
        let list = missed(&r);
        assert_eq!(list.len(), 2, "{list:?}");
        assert_eq!((list[1].s("kind").as_str(), list[1].contains_key("side"), list[1].i("at")), ("noside", false, -98_700), "{list:?}");
        assert_eq!(
            why(&r),
            "｜没买到：涨高于 60¢（最低到过 62¢）；开场前 99 秒时不再选边（溢价 +3.0 基点，预期领先 4.0 基点，不到门槛 5 基点，不买）｜结果待定"
        );
    });
}

#[test]
fn in_the_course_each_kind_is_told_again_and_said_once() {
    run(async {
        // chosen in the course (Down by the index's own way and the premium), the cheapest Down 90¢ over the course's 80¢
        let pairs = [("RULE_OIL_SHUT_LIVE_CENTS", "80"), ("RULE_OIL_SHUT_LIVE_BPS", "4")];
        let (r, feed) = follow_rig(start() - 120_000, &pairs).await;
        binance(&r, &feed, "60.000", "59.940");
        r.push(OIL_MID, next_book(&[], &[("0.30", "100")])); // (Down for sale at 70¢, over the 60¢ before the start)
        assert_eq!(why(&r), "｜没买到：跌高于 60¢（最低到过 70¢）｜结果待定");
        // two minutes in, the premium pointing nowhere (the usual there): on the record, and not said beside the rest
        r.clock.set(start() + 120_000);
        feed.candles.borrow_mut().insert(("CLUSDT".into(), start() - 60_000), dec("60.00"));
        binance(&r, &feed, "60.003", "60.009");
        r.push(OIL_MID, next_book(&[], &[("0.10", "100")])); // (Down for sale at 90¢ now, over the course's 80¢)
        assert!(oil_word(&r).contains("不到盘中门槛 4 基点"), "{}", oil_word(&r));
        let list = missed(&r);
        assert_eq!((list.len(), list[1].s("kind").as_str(), list[1].t("live")), (2, "noside", true), "{list:?}");
        assert_eq!(why(&r), "｜没买到：跌高于 60¢（最低到过 70¢）｜结果待定");
        // Down again, by the index's own way and the premium: its price in the course is another — said apart, with its moment
        r.advance(1_000);
        binance(&r, &feed, "59.95", "59.89");
        assert!(r.created().is_empty(), "{}", oil_word(&r));
        assert!(oil_word(&r).contains("盘中：盘口没有 ≤80¢ 的跌（最低 90¢）"), "{}", oil_word(&r));
        let list = missed(&r);
        assert_eq!(list.len(), 3, "{list:?}");
        assert_eq!((list[2].s("kind").as_str(), list[2].t("live"), list[2].i("cents"), list[2].f("low")), ("price", true, 80, 0.9), "{list:?}");
        assert_eq!(r.me.borrow().track.get(&oil_slug()).unwrap().borrow().miss_low, [700, 900]);
        assert_eq!(why(&r), "｜没买到：跌高于 60¢（最低到过 70¢）；开场后 121 秒时跌高于 80¢（最低到过 90¢）｜结果待定");
    });
}

#[test]
fn the_review_line_says_each_thing_once_in_the_order_it_was_met() {
    let obj = |v: Value| v.as_object().cloned().unwrap();
    let rec = |missed: Value, orders: Value| {
        obj(json!({"start_ms": start(), "follow": true, "side": "up", "result": "up",
            "lean": {"marks": [], "chose": {"at": -300_000, "side": "up", "best": 0.9, "limit": 0.58}, "missed": missed},
            "orders": orders}))
    };
    let said = |missed: Value, orders: Value| crate::rules::missed_text(&rec(missed, orders)).unwrap_or_default();
    // a price too high before the start and in the course, one price: once, the cheapest of the two
    let both = json!([{"at": -300_000, "kind": "price", "side": "up", "best": 0.9, "low": 0.84, "cents": 58},
                      {"at": 5_000, "kind": "price", "side": "up", "best": 0.8, "low": 0.71, "cents": 58, "live": true}]);
    assert_eq!(said(both, json!([])), "涨高于 58¢（最低到过 71¢）");
    // the day's loss line before the start and in the course: once, as first met; settled already: said; the line reached
    let stops = json!([{"at": -300_000, "kind": "stop", "side": "up", "pnl": -231.37, "open": 150.0, "floor": -400.0, "left": 18.63},
                       {"at": 4_000, "kind": "stop", "side": "up", "pnl": 0.0, "open": 400.0, "floor": -400.0, "left": 0.0, "live": true}]);
    assert_eq!(said(stops, json!([])), "停机线拦住（已结算 −$231.37、没结算的 $150.00 按全亏算，离 −$400.00 只剩 $18.63）");
    let reached = json!([{"at": 4_000, "kind": "stop", "pnl": 0.0, "open": 400.0, "floor": -400.0, "left": 0.0, "live": true}]);
    assert_eq!(said(reached, json!([])), "停机线拦住（没结算的 $400.00 按全亏算，已到 −$400.00）");
    // a refusal: as it was said — the same words once, other words again
    let refused = json!([{"at": -310_000, "kind": "blocked", "why": "已暂停（手动）"},
                         {"at": 3_000, "kind": "blocked", "why": "已暂停（手动）", "live": true},
                         {"at": 9_000, "kind": "blocked", "why": "Predict 接口限流冷却中（3 秒后重试）", "live": true}]);
    assert_eq!(said(refused, json!([])), "已暂停（手动）；开场后 9 秒时Predict 接口限流冷却中（3 秒后重试）");
    // a look with no side in the course: alone, said; beside anything else, not
    let alone = json!([{"at": 4_000, "kind": "noside", "why": "溢价 +1.0 基点，不买", "live": true}]);
    assert_eq!(said(alone, json!([])), "不再选边（溢价 +1.0 基点，不买）");
    let beside = json!([{"at": -200_000, "kind": "crumb", "side": "up", "shares": 0.4, "cents": 58},
                        {"at": -100_000, "kind": "noside", "why": "溢价 +2.0 基点，不买"},
                        {"at": 4_000, "kind": "noside", "why": "溢价 +1.0 基点，不买", "live": true}]);
    assert_eq!(said(beside, json!([])), "≤58¢ 的涨只有 0.4 份，不够一张最小订单；开场前 100 秒时不再选边（溢价 +2.0 基点，不买）");
    // an offer under the least order: once a side (before the start and in the course both), the other side's again
    let crumbs = json!([{"at": -200_000, "kind": "crumb", "side": "up", "shares": 0.4, "cents": 58},
                        {"at": -90_000, "kind": "crumb", "side": "down", "shares": 0.7, "cents": 58},
                        {"at": 9_000, "kind": "crumb", "side": "up", "shares": 0.2, "cents": 58, "live": true}]);
    assert_eq!(said(crumbs, json!([])), "≤58¢ 的涨只有 0.4 份，不够一张最小订单；开场前 90 秒时≤58¢ 的跌只有 0.7 份，不够一张最小订单");
    // orders that came to nothing, among what the looks said, by their moments: those Predict took and matched nothing of, those
    // it never took (the first one's refusal), one on its way; an order of an earlier version with no time of its own last
    let dead = |state: &str, at: Option<i64>, more: Value| {
        let mut o = json!({"state": state, "shares": 50.0, "filled": 0.0, "limit": 0.58, "avg": null});
        if let Some(at) = at {
            o["at"] = json!(start() + at);
        }
        for (k, v) in more.as_object().unwrap() {
            o[k] = v.clone();
        }
        o
    };
    let price = json!([{"at": -200_000, "kind": "price", "side": "up", "best": 0.9, "low": 0.9, "cents": 58}]);
    let orders = json!([dead("final", Some(-290_000), json!({})), dead("closing", Some(-250_000), json!({"closed_as": "CANCELLED"})),
                        dead("rejected", Some(-150_000), json!({"error": "余额不足"})), dead("open", Some(-20_000), json!({}))]);
    assert_eq!(
        said(price.clone(), orders),
        "开场前 290 秒起下了 2 张共 100 份，都没成交（卖单已被别人吃掉或撤走）；开场前 200 秒时涨高于 58¢（最低到过 90¢）；\
         开场前 150 秒50 份的单没下成（余额不足）；开场前 20 秒下了 50 份，还没有结果"
    );
    assert_eq!(said(json!([]), json!([dead("final", None, json!({}))])), "下了 50 份没成交（卖单已被别人吃掉或撤走）");
    assert_eq!(
        said(price.clone(), json!([dead("final", None, json!({}))])),
        "涨高于 58¢（最低到过 90¢）；下了 50 份没成交（卖单已被别人吃掉或撤走）"
    );
    // an order recorded only, or one that bought, is no order that came to nothing
    let fine = json!([{"state": "final", "shares": 50.0, "filled": 50.0}, {"state": "final", "shares": 50.0, "filled": 0.0, "paper": true}]);
    assert_eq!(crate::rules::missed_text(&rec(json!([]), fine)), None);
    // MISSED_SHOWN at the most, the rest counted; a kind not known here is passed over
    let many = json!([{"at": -300_000, "kind": "price", "side": "up", "best": null, "cents": 58},
                      {"at": -290_000, "kind": "crumb", "side": "up", "shares": 1.5, "cents": 58},
                      {"at": -280_000, "kind": "money", "usd": 0.52},
                      {"at": -270_000, "kind": "cap", "spent": 1998.5, "cap": 2000.0},
                      {"at": -265_000, "kind": "later", "why": "?"},
                      {"at": -260_000, "kind": "closed", "status": "PAUSED"},
                      {"at": -250_000, "kind": "other"}]);
    assert_eq!(
        said(many, json!([])),
        "没人卖涨；开场前 290 秒时≤58¢ 的涨只有 1.5 份，不够一张最小订单；开场前 280 秒时USDT 不够（可用 $0.52）；\
         开场前 270 秒时到了每天上限（今天已花 $1,998.50，上限 $2000）；…（还有 2 项）"
    );
    // no side chosen: a refusal from the first — not ordered; an order all the same (a record of an earlier version) — not bought
    let unchosen = |missed: Value, orders: Value| {
        let mut rec = rec(missed, orders);
        rec.get_mut("lean").and_then(Value::as_object_mut).unwrap().shift_remove("chose");
        rec
    };
    let paused = json!([{"at": -310_000, "kind": "blocked", "why": "已暂停（手动）"}]);
    let line = crate::rules::follow_review(&unchosen(paused.clone(), json!([])));
    assert!(line.ends_with("前 15 秒 没记到｜没下单：已暂停（手动）｜结果涨"), "{line}");
    let line = crate::rules::follow_review(&unchosen(json!([]), json!([dead("final", Some(-100_000), json!({}))])));
    assert!(line.ends_with("前 15 秒 没记到｜没买到：开场前 100 秒下了 50 份没成交（卖单已被别人吃掉或撤走）｜结果涨"), "{line}");
    assert!(crate::rules::follow_review(&unchosen(json!([]), json!([]))).ends_with("前 15 秒 没记到｜一直没到门槛，没选边｜结果涨"));
    // the bot's /peers, this account's line of such a window: the side chosen and why not bought, or why not ordered
    let row = crate::peers::Row { slug: oil_slug(), start: start(), name: "原油休市 4 档", market: "原油" };
    let own = |rec: &Obj| crate::peers::own_text(Some(rec), &row);
    assert_eq!(own(&rec(price.clone(), json!([]))), "没买到（开场前 300 秒第一次选涨，涨当时最低 90¢，高于 58¢）：涨高于 58¢（最低到过 90¢）");
    assert_eq!(own(&rec(json!([]), json!([]))), "没买到（开场前 300 秒第一次选涨，涨当时最低 90¢，高于 58¢）");
    assert_eq!(own(&unchosen(paused, json!([]))), "没下单：已暂停（手动）");
    assert_eq!(own(&unchosen(json!([]), json!([]))), "没买（溢价一直没到门槛，没选边）");
    // a record of an earlier version (no "missed", no order): as it was said before
    let old = rec(json!([]), json!([]));
    assert!(crate::rules::follow_review(&old).ends_with("｜开场前 300 秒第一次选涨，涨当时最低 90¢，高于 58¢｜没买到｜结果涨（买了会赢）"));
    // … and a window that bought says what it bought, whatever its looks said before and whatever orders of its came to nothing
    let fill = json!({"state": "final", "shares": 50.0, "filled": 50.0, "limit": 0.58, "avg": 0.55, "at": start() - 100_000});
    let mut bought = rec(price.clone(), json!([dead("final", Some(-200_000), json!({})), fill.clone()]));
    bought.insert("pnl".into(), json!(22.5));
    let line = crate::rules::follow_review(&bought);
    assert!(line.contains("｜实际买涨：开场前 100 秒 50 份 @55.0¢｜结果涨，+$22.50") && !line.contains("没买到"), "{line}");
    let mut bought = unchosen(price, json!([dead("final", Some(-200_000), json!({})), fill]));
    bought.insert("pnl".into(), json!(22.5));
    let line = crate::rules::follow_review(&bought);
    assert!(line.contains("｜实际买涨：") && !line.contains("没买到") && !line.contains("没下单"), "{line}");
    assert!(own(&bought).starts_with("买涨 50 份 55.0¢"), "{}", own(&bought));
}

#[test]
fn only_a_follow_rule_s_looks_are_told_and_every_kind_has_a_bit_of_its_own() {
    use taker::Miss;
    let kinds = [
        Miss::Price { best: None, cents: 0 },
        Miss::Crumb { shares: 0.0, cents: 0 },
        Miss::Stop { pnl: 0.0, open: 0.0, floor: 0.0, left: 0.0 },
        Miss::Cap { spent: 0.0, cap: 0.0 },
        Miss::Money { usd: 0.0 },
        Miss::Closed { status: String::new() },
        Miss::Other,
        Miss::NoSide { why: String::new() },
        Miss::Blocked { why: String::new() },
    ];
    let mut bits: Vec<u32> = kinds.iter().flat_map(|k| [k.bit(false), k.bit(true)]).collect();
    let mut names: Vec<&str> = kinds.iter().map(|k| k.kind()).collect();
    bits.sort_unstable();
    bits.dedup();
    names.sort_unstable();
    names.dedup();
    assert_eq!((bits.len(), names.len()), (18, 9));
    assert!(bits.iter().all(|b| b.count_ones() == 1 && *b < taker::MISS_OVER));
    run(async {
        // gold's window (a rule with a side of its own), two minutes before its start, however its look ends: nothing told,
        // nothing of a review on its record
        let untold = |r: &Rig, word: &str| {
            let t = r.me.borrow();
            let w = t.track.get(&slug_of(start())).unwrap().borrow();
            assert!(w.word.contains(word), "{word}: {}", w.word);
            assert!(r.created().is_empty(), "{word}");
            assert!(w.miss.is_none() && w.missed == 0 && w.miss_low == [0, 0] && w.miss_side.is_empty(), "{word}");
            let rec = t.record(&slug_of(start()), Some("on"));
            assert!(rec.is_none_or(|rec| rec.obj("lean").is_none() && !rec.t("follow")), "{word}: {rec:?}");
        };
        let gold = |pairs: &'static [(&'static str, &'static str)], status: &'static str| async move {
            let r = rig(start() - 120_000, pairs);
            {
                let mut t = r.me.borrow_mut();
                let now = t.now();
                t.plan(now);
                t.planned_ms = now;
            }
            r.api.list(MID, &slug_of(start()), status);
            flow::turn(&r.me).await;
            r
        };
        let offer = || book(&[("0.55", "100")], &[]);
        // its offer too dear; an offer under a share
        let r = gold(&[], "OPEN").await;
        r.push(MID, book(&[("0.70", "100")], &[]));
        untold(&r, "盘口没有 ≤58¢ 的涨（最低 70¢）");
        let r = gold(&[], "OPEN").await;
        r.push(MID, book(&[("0.55", "0.4")], &[]));
        untold(&r, "只有 0.4 份，不够一张最小订单");
        // no real order at all (paused); matching not open; the other side's order still out
        let r = gold(&[], "OPEN").await;
        r.me.borrow_mut().paused = "手动".into();
        r.push(MID, offer());
        untold(&r, "已暂停（手动）");
        let r = gold(&[], "PAUSED").await;
        r.push(MID, offer());
        untold(&r, "等撮合开启就买（现在 PAUSED");
        let r = gold(&[], "OPEN").await;
        other_side(&r, &slug_of(start()));
        r.push(MID, offer());
        untold(&r, "同一场反方向的单还没有结果或没撤完");
        // the money: the account, the day's cap, the day's loss line (reached; a share left of it, under the least order;
        // passed — no order at all)
        let r = gold(&[], "OPEN").await;
        r.me.borrow_mut().usdt = Some(WEI / 2);
        r.push(MID, offer());
        untold(&r, "USDT 余额 $0.50 不够一张最小订单");
        let r = gold(&[("RULE_MAX_DAY_USD", "50")], "OPEN").await;
        at_stake(&r, 90.0, 0.55);
        r.push(MID, offer());
        untold(&r, "今天已花 $49.50，到了每天上限 $50");
        for (shares, price, word) in [
            (68.0, 0.58, "算上没结算的仓位 $39.44，今天最坏情况已到"),
            (95.0, 0.41, "不够一张最小订单（或额度、余额剩得不够）"),
            (100.0, 0.58, "算上没结算的仓位 $58.00，再下这张 $0.00"),
        ] {
            let r = gold(&[("RULE_MAX_DAILY_LOSS_USD", "40")], "OPEN").await;
            at_stake(&r, shares, price);
            r.push(MID, offer());
            untold(&r, word);
        }
        // … and as its order is about to leave: more than the day's loss line leaves; paused during its sign-in
        let r = gold(&[("RULE_MAX_DAILY_LOSS_USD", "40")], "OPEN").await;
        at_stake(&r, 50.0, 0.58);
        place_at(&r, &slug_of(start()), 50, "0.58").await;
        untold(&r, "算上没结算的仓位 $29.00，再下这张 $29.00");
        let r = gold(&[], "OPEN").await;
        r.me.borrow().api.jwt.borrow_mut().clear();
        r.api.slow.borrow_mut().push(("/auth", 0.05));
        r.push(MID, offer());
        r.me.borrow_mut().paused = "手动".into();
        crate::sync::sleep(0.3).await;
        r.sends().await;
        untold(&r, "已暂停（手动）");
    });
}

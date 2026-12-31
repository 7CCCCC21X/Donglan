//! The review of 12-23 (of 580346c): what it found, each with tests of its own.
use super::*;

// -- the US stock batch: its cap, its signal on the settings in force --
/// The settings of a running rig changed as a saved /set changes them: ``pairs`` the whole of them.
pub(super) fn set_to(r: &Rig, pairs: &[(&str, &str)]) {
    let settings = crate::config::RuleSettings::parse(&env_of(pairs), None).unwrap();
    r.me.borrow_mut().configure(settings);
}

const STOCK_ALONE: [(&str, &str); 3] = [("RULE_GOLD", "off"), ("RULE_OIL", "off"), ("RULE_STOCK_JUDGE", "ds")];
const MU_MID: &str = "77032";

fn mu_slug(start: i64) -> String {
    format!("mu-updown-15m-{}", start / 1000)
}

/// AVGO's order out at its moment, MU's trade held back (its signal, and with it its look, come once the event is set): both of
/// one start, 25 shares at 53¢ ($13.25) each, $20 the most for the two.
async fn batch_rig(store: Store, extra: &[(&str, &str)]) -> (Rig, Rc<crate::sync::Event>) {
    let t0 = start();
    let (feed, _) = stock_feed(t0, 100.1, 100.12);
    let (quick, let_go) = (feed.getter.borrow().clone().unwrap(), Rc::new(crate::sync::Event::new()));
    let held = let_go.clone();
    let getter: crate::index::Getter = Rc::new(move |path: String, params: Vec<(String, String)>| {
        let slow = path == "aggTrades" && params.iter().any(|(k, v)| k == "symbol" && v == "MUUSDT");
        let (answer, held) = (quick(path, params), held.clone());
        Box::pin(async move {
            if slow {
                held.wait().await;
            }
            answer.await
        })
    });
    *feed.getter.borrow_mut() = Some(getter);
    let mut pairs = STOCK_ALONE.to_vec();
    pairs.extend([("RULE_STOCK", "on"), ("RULE_STOCK_SYMBOLS", "AVGO,MU"), ("RULE_STOCK_MOST_USD", "20")]);
    pairs.extend_from_slice(extra);
    let r = rig_full(t0 - 3 * 60_000, store, FakePredict::new(), &pairs, Some(feed));
    {
        let mut t = r.me.borrow_mut();
        let now = t.now();
        t.plan(now);
        t.planned_ms = now;
    }
    r.api.list(STOCK_MID, &avgo_slug(t0), "OPEN");
    r.api.list(MU_MID, &mu_slug(t0), "OPEN");
    flow::turn(&r.me).await;
    r.clock.set(t0 - 57_000);
    stock_steps(&r).await;
    for mid in [STOCK_MID, MU_MID] {
        r.push(mid, next_book(&[("0.52", "30")], &[]));
    }
    r.clock.set(t0 - 7_800);
    taker::stock::stock_tick(&r.me);
    crate::sync::sleep(0.02).await;
    r.clock.set(t0 - 6_640);
    taker::stock::stock_tick(&r.me);
    crate::sync::sleep(0.05).await;
    r.sends().await;
    assert_eq!(r.created().len(), 1, "AVGO's alone");
    (r, let_go)
}

/// MU's trade in at last, 6.2 s before the start: its signal, its look, whatever comes of it.
async fn mu_comes(r: &Rig, let_go: &crate::sync::Event) {
    r.clock.set(start() - 6_200);
    let_go.set();
    crate::sync::sleep(0.05).await;
    r.sends().await;
}

/// RULE_STOCK_MOST_USD: what the windows of one start may cost together counts every order sent for it — by the records, its
/// stock still in RULE_STOCK_SYMBOLS or not.
#[test]
fn the_us_stocks_cap_counts_an_order_whose_stock_left_the_list() {
    run(async {
        let t0 = start();
        let all = |symbols: &'static str| {
            let mut pairs = STOCK_ALONE.to_vec();
            pairs.extend([("RULE_STOCK", "on"), ("RULE_STOCK_SYMBOLS", symbols), ("RULE_STOCK_MOST_USD", "20")]);
            pairs
        };
        // as it is: the second would take the two past the cap
        let (r, let_go) = batch_rig(Store::memory(), &[]).await;
        mu_comes(&r, &let_go).await;
        assert_eq!(r.created().len(), 1);
        let why = |r: &Rig| r.me.borrow().record(&mu_slug(t0), Some("on")).unwrap().obj("stock").unwrap().s("why");
        assert!(why(&r).contains("已经买了 $13.25，再买 $13.25 会超过合计上限 $20"), "{}", why(&r));
        // AVGO taken out of the list once its order is out: followed no more, its cost counted all the same
        let (r, let_go) = batch_rig(Store::memory(), &[]).await;
        set_to(&r, &all("MU"));
        assert!(!r.me.borrow().track.contains_key(&avgo_slug(t0)));
        mu_comes(&r, &let_go).await;
        assert_eq!(r.created().len(), 1, "$26.50 bought with $20 the most");
        assert!(why(&r).contains("会超过合计上限 $20"), "{}", why(&r));
        // … and put back
        let (r, let_go) = batch_rig(Store::memory(), &[]).await;
        set_to(&r, &all("MU"));
        set_to(&r, &all("AVGO,MU"));
        mu_comes(&r, &let_go).await;
        assert_eq!(r.created().len(), 1);
        // a window of its own that something holds in the very moment it is summed: counted, never taken for none
        let (r, _) = batch_rig(Store::memory(), &[]).await;
        let avgo = r.me.borrow().track.get(&avgo_slug(t0)).cloned().unwrap();
        let busy = avgo.borrow_mut();
        assert!(!r.me.borrow().stock_over(t0, 13.25).is_empty());
        drop(busy);
    });
}

/// What each order counts for in that sum: on its way or on the book the most it may cost, over what it came to — Predict's fee
/// on top of it on the second protocol —; nothing for one that bought nothing, was never placed, is recorded only, or is another
/// start's; and all of it again after a restart.
#[test]
fn the_us_stocks_cap_counts_each_order_at_what_it_costs_or_may() {
    run(async {
        let t0 = start();
        let (r, _) = batch_rig(Store::memory(), &[]).await;
        let with = |edit: &dyn Fn(&mut Obj)| {
            let mut t = r.me.borrow_mut();
            let rec = t.recs.get_mut(&avgo_slug(t0)).unwrap();
            let o = rec.get_mut("orders").unwrap().as_array_mut().unwrap()[0].as_object_mut().unwrap();
            edit(o);
        };
        let left = |usd: f64| r.me.borrow().stock_over(t0, usd).is_empty();
        let put = |o: &mut Obj, state: &str, filled: f64, avg: f64| {
            o.insert("state".into(), json!(state));
            o.insert("filled".into(), json!(filled));
            o.insert("avg".into(), json!(avg));
        };
        // on its way, or on the book with a part filled: its 25 shares at 53¢ — $6.75 left of the $20
        for state in ["placing", "open", "unknown"] {
            with(&|o| put(o, state, 10.0, 0.5));
            assert!(left(6.75) && !left(6.77), "{state}");
        }
        // over with 10 of them at 50¢: $5 — the rest never came
        with(&|o| put(o, "final", 10.0, 0.5));
        assert!(left(15.0) && !left(15.02));
        // withdrawn with nothing bought, or never placed: nothing
        for state in ["final", "not_sent", "rejected", "not_found"] {
            with(&|o| put(o, state, 0.0, 0.0));
            assert!(left(20.0), "{state}");
        }
        // the second protocol: its fee on top in USDT — on its way 2% of the $13.25 at the most; over, 2% × 0.53 × 0.47 a share
        with(&|o| {
            put(o, "open", 0.0, 0.0);
            o.insert("protocol".into(), json!("PREDICT"));
        });
        assert!(left(20.0 - 13.515) && !left(20.0 - 13.515 + 0.02));
        with(&|o| put(o, "final", 25.0, 0.53));
        let cost = 25.0 * (0.53 + 0.02 * 0.53 * 0.47); // (13.3746)
        assert!(left(20.0 - cost) && !left(20.0 - cost + 0.02));
        // another start's order, and one recorded only: none of this start's money
        {
            let mut t = r.me.borrow_mut();
            let mut rec = t.recs.shift_remove(&avgo_slug(t0)).unwrap();
            t.recs.insert(avgo_slug(t0 - 900_000), rec.clone());
            rec.insert("mode".into(), json!("paper"));
            t.recs.insert(format!("paper:{}", avgo_slug(t0)), rec);
        }
        assert!(left(20.0));
        assert!(!r.me.borrow().stock_over(t0 - 900_000, 13.25).is_empty());
        // a restart between the two orders: read back from the disk, counted all the same
        let dir = std::env::temp_dir().join(format!("ruletaker-batch-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&dir);
        let path = dir.join("state.sqlite3").to_string_lossy().to_string();
        let (r, _) = batch_rig(Store::open(&path).unwrap(), &[]).await;
        assert!(r.me.borrow().store.flush(10.0));
        drop(r);
        let mut pairs = STOCK_ALONE.to_vec();
        pairs.extend([("RULE_STOCK", "on"), ("RULE_STOCK_SYMBOLS", "MU"), ("RULE_STOCK_MOST_USD", "20")]);
        let again = rig_full(t0 - 6_500, Store::open(&path).unwrap(), FakePredict::new(), &pairs, None);
        assert!(!again.me.borrow().stock_over(t0, 13.25).is_empty());
        drop(again);
        let _ = std::fs::remove_dir_all(&dir);
    });
}

/// A US stock window with its signal set 7.8 s before the start — by ``feed``'s numbers under ``pairs`` —, the clock 7 s before
/// it: the settings may change before its look.
async fn signalled(feed: Rc<crate::index::IndexFeed>, pairs: &[(&str, &str)]) -> Rig {
    let t0 = start();
    let mut all = vec![("RULE_STOCK", "on")];
    all.extend_from_slice(pairs);
    let r = stock_rig(t0, feed, &all).await;
    for at in [57_000, 7_800, 7_000] {
        r.clock.set(t0 - at);
        stock_steps(&r).await;
    }
    r
}

/// A US stock window's signal is judged again at its look, on the settings in force then: what they no longer buy is not bought,
/// and its record says why.
#[test]
fn a_us_stock_signal_is_judged_again_on_the_settings_in_force_at_its_look() {
    run(async {
        let t0 = start();
        let stock = |pairs: &[(&'static str, &'static str)]| {
            let mut all = vec![("RULE_GOLD", "off"), ("RULE_OIL", "off"), ("RULE_STOCK", "on"), ("RULE_STOCK_SYMBOLS", "AVGO")];
            all.extend_from_slice(pairs);
            all
        };
        let gap = ("RULE_STOCK_JUDGE", "gap");
        let ds = ("RULE_STOCK_JUDGE", "ds");
        let up_ds = || stock_feed(t0, 100.1, 100.12).0; // (D +9.9, S +11.9)
        let down_ds = || stock_feed(t0, 99.9, 99.88).0;
        let up_gap = || gap_feed(t0, 16.0, 9.0, 400).0; // (9 basis points, 0.56 times its usual move; D 0)
        type Case = (&'static str, Rc<crate::index::IndexFeed>, (&'static str, &'static str), &'static str, Vec<(&'static str, &'static str)>, &'static str);
        let cases: Vec<Case> = vec![
            ("Up, then only Down", up_ds(), ds, "up", stock(&[ds, ("RULE_STOCK_SIDES", "down")]), "RULE_STOCK_SIDES 不买这边"),
            ("Down, then only Up", down_ds(), ds, "down", stock(&[ds, ("RULE_STOCK_SIDES", "up")]), "RULE_STOCK_SIDES 不买这边"),
            ("D's threshold raised", up_ds(), ds, "up", stock(&[ds, ("RULE_STOCK_D_BPS", "10")]), "D +9.9 不到 ±10"),
            ("S's threshold raised", up_ds(), ds, "up", stock(&[ds, ("RULE_STOCK_S_BPS", "12")]), "S +11.9 不到 ±12"),
            ("the gap's raised", up_gap(), gap, "up", stock(&[gap, ("RULE_STOCK_GAP_BPS", "10")]), "缺口 +9.0 基点，不到 ±10.0"),
            ("the gap's times raised", up_gap(), gap, "up", stock(&[gap, ("RULE_STOCK_GAP", "0.6")]), "缺口 +9.0 基点，不到 ±9.6"),
            ("the gap judge no more", up_gap(), gap, "up", stock(&[ds]), "不到 ±7.5"),
            ("the gap judge now", up_ds(), ds, "up", stock(&[gap]), "没读币安指数"),
        ];
        for (what, feed, judge, side, then, why) in cases {
            let r = signalled(feed, &[judge]).await;
            assert_eq!(stock_win(&r).borrow().chosen, side, "{what}");
            // (its book holds both sides at the rule's price)
            r.push(STOCK_MID, next_book(&[("0.52", "40")], &[("0.48", "40")]));
            set_to(&r, &then);
            r.push(STOCK_MID, next_book(&[("0.52", "41")], &[("0.48", "41")])); // (looked at before its moment)
            assert!(stock_word(&r).contains(why), "{what}: {}", stock_word(&r));
            r.clock.set(t0 - 6_640);
            stock_steps(&r).await;
            assert!(r.created().is_empty(), "{what}: {}", stock_word(&r));
            let rec = r.me.borrow().record(&avgo_slug(t0), Some("on")).cloned().expect("the signal's record");
            assert!(rec.obj("stock").unwrap().s("why").contains(why), "{what}: {rec:?}");
            assert_eq!(rec.s("side"), side, "{what}");
            // its one look is over: the settings put back buy nothing more
            set_to(&r, &stock(&[judge]));
            r.push(STOCK_MID, next_book(&[("0.51", "40")], &[("0.49", "40")]));
            stock_steps(&r).await;
            assert!(r.created().is_empty(), "{what}: {}", stock_word(&r));
        }
        // changed and put back before its look, or changed in what does not touch it: bought
        for then in [stock(&[ds]), stock(&[ds, ("RULE_STOCK_SIDES", "up")]), stock(&[ds, ("RULE_STOCK_S_BPS", "11")])] {
            let r = signalled(up_ds(), &[ds]).await;
            r.push(STOCK_MID, next_book(&[("0.52", "40")], &[]));
            set_to(&r, &stock(&[ds, ("RULE_STOCK_SIDES", "down")]));
            set_to(&r, &then);
            r.clock.set(t0 - 6_640);
            stock_steps(&r).await;
            assert_eq!(r.created().len(), 1, "{}", stock_word(&r));
        }
        // its price and its shares: the ones in force at the look
        let r = signalled(up_ds(), &[ds]).await;
        r.push(STOCK_MID, next_book(&[("0.50", "40")], &[]));
        set_to(&r, &stock(&[ds, ("RULE_STOCK_CENTS", "51"), ("RULE_STOCK_SHARES", "10")]));
        r.clock.set(t0 - 6_640);
        stock_steps(&r).await;
        assert_eq!(r.created().len(), 1, "{}", stock_word(&r));
        assert_eq!(r.created()[0]["data"]["pricePerShare"], (51 * 10u128.pow(16)).to_string());
        assert_eq!(r.created()[0]["data"]["order"]["takerAmount"], (10 * 10u128.pow(18)).to_string());
    });
}

/// RULE_STOCK switched to paper, or the stock, its hours or the whole rule switched off, once the signal is set: no order — recorded
/// where the mode in force records it, or the reason on the signal's record.
#[test]
fn a_us_stock_signal_left_behind_by_the_settings_says_so() {
    run(async {
        let t0 = start();
        let base = [("RULE_GOLD", "off"), ("RULE_OIL", "off"), ("RULE_STOCK_JUDGE", "ds")];
        let with = |pairs: &[(&'static str, &'static str)]| {
            let mut all = base.to_vec();
            all.extend_from_slice(pairs);
            all
        };
        // on, then paper: what it would buy, on the paper record with its signal's numbers; the real one says why it holds none
        let r = signalled(stock_feed(t0, 100.1, 100.12).0, &[]).await;
        r.push(STOCK_MID, next_book(&[("0.52", "40")], &[]));
        set_to(&r, &with(&[("RULE_STOCK", "paper"), ("RULE_STOCK_SYMBOLS", "AVGO")]));
        r.clock.set(t0 - 6_640);
        stock_steps(&r).await;
        assert!(r.created().is_empty(), "{}", stock_word(&r));
        let paper = r.me.borrow().record(&avgo_slug(t0), Some("paper")).cloned().expect("recorded only");
        assert_eq!((crate::rules::filled(&paper), paper.s("side")), (25.0, "up".to_string()));
        assert!((paper.obj("stock").expect("the signal's numbers").f("s") - 11.914).abs() < 0.01, "{paper:?}");
        let real = r.me.borrow().record(&avgo_slug(t0), Some("on")).cloned().expect("the signal's record");
        assert!(crate::rules::orders(&real).next().is_none());
        assert!(real.obj("stock").unwrap().s("why").contains("只记录"), "{real:?}");
        // paper, then on: a real order, its record with the signal's numbers
        let r = signalled(stock_feed(t0, 100.1, 100.12).0, &[("RULE_STOCK", "paper")]).await;
        r.push(STOCK_MID, next_book(&[("0.52", "40")], &[]));
        set_to(&r, &with(&[("RULE_STOCK", "on"), ("RULE_STOCK_SYMBOLS", "AVGO")]));
        r.clock.set(t0 - 6_640);
        stock_steps(&r).await;
        assert_eq!(r.created().len(), 1, "{}", stock_word(&r));
        assert!(r.me.borrow().record(&avgo_slug(t0), Some("on")).unwrap().obj("stock").is_some());
        // not followed any more: its stock, its hours, the rule, the taker switched off
        for (what, then) in [
            ("its stock", with(&[("RULE_STOCK", "on"), ("RULE_STOCK_SYMBOLS", "MU")])),
            ("its hours", with(&[("RULE_STOCK", "on"), ("RULE_STOCK_SYMBOLS", "AVGO"), ("RULE_STOCK_HOURS", "regular")])),
            ("the rule", with(&[("RULE_STOCK", "off"), ("RULE_STOCK_SYMBOLS", "AVGO")])),
            ("the taker", with(&[("RULE_TAKER", "off"), ("RULE_STOCK", "on"), ("RULE_STOCK_SYMBOLS", "AVGO")])),
        ] {
            for mode in ["on", "paper"] {
                let r = signalled(stock_feed(t0, 100.1, 100.12).0, &[("RULE_STOCK", mode)]).await;
                r.push(STOCK_MID, next_book(&[("0.52", "40")], &[]));
                set_to(&r, &then);
                r.clock.set(t0 - 6_640);
                stock_steps(&r).await;
                assert!(r.created().is_empty(), "{what}");
                let rec = r.me.borrow().record(&avgo_slug(t0), Some(mode)).cloned().expect("the signal's record");
                assert!(rec.obj("stock").unwrap().s("why").contains("设置改了"), "{what} {mode}: {rec:?}");
            }
        }
        // (one whose order is out keeps its record as it is)
        let r = signalled(stock_feed(t0, 100.1, 100.12).0, &[]).await;
        r.push(STOCK_MID, next_book(&[("0.52", "40")], &[]));
        r.clock.set(t0 - 6_640);
        stock_steps(&r).await;
        assert_eq!(r.created().len(), 1);
        set_to(&r, &with(&[("RULE_STOCK", "on"), ("RULE_STOCK_SYMBOLS", "MU")]));
        assert!(!r.me.borrow().record(&avgo_slug(t0), Some("on")).unwrap().obj("stock").unwrap().t("why"));
    });
}

/// The settings changed while a US stock window's one look waits for its book: looked at again at once on the ones in force — the
/// side they leave out not bought, their price and shares the ones bought at.
#[test]
fn a_us_stock_look_the_settings_changed_under_is_made_again_on_the_new_ones() {
    run(async {
        let t0 = start();
        let with = |pairs: &[(&'static str, &'static str)]| {
            let mut all = vec![("RULE_GOLD", "off"), ("RULE_OIL", "off"), ("RULE_STOCK", "on"), ("RULE_STOCK_SYMBOLS", "AVGO"), ("RULE_STOCK_JUDGE", "ds")];
            all.extend_from_slice(pairs);
            all
        };
        let look = async |then: Vec<(&'static str, &'static str)>| {
            let r = signalled(stock_feed(t0, 100.1, 100.12).0, &[]).await;
            // (nothing pushed: the look reads its book, 60 ms on its way)
            r.stream.books.borrow_mut().remove(STOCK_MID);
            r.api.books.borrow_mut().insert(STOCK_MID.into(), book(&[("0.52", "40")], &[]));
            r.api.slow.borrow_mut().push(("/markets/77031/orderbook", 0.06));
            r.clock.set(t0 - 6_640);
            taker::stock::stock_tick(&r.me);
            crate::sync::sleep(0.02).await;
            assert!(r.created().is_empty() && stock_state(&r).t("looked"), "{}", stock_word(&r));
            set_to(&r, &then);
            r.clock.set(t0 - 6_560);
            stock_steps(&r).await;
            r
        };
        let r = look(with(&[("RULE_STOCK_SIDES", "down")])).await;
        assert!(r.created().is_empty(), "{}", stock_word(&r));
        let why = r.me.borrow().record(&avgo_slug(t0), Some("on")).unwrap().obj("stock").unwrap().s("why");
        assert!(why.contains("RULE_STOCK_SIDES 不买这边"), "{why}");
        let r = look(with(&[("RULE_STOCK_CENTS", "52"), ("RULE_STOCK_SHARES", "30")])).await;
        assert_eq!(r.created().len(), 1, "{}", stock_word(&r));
        assert_eq!(r.created()[0]["data"]["pricePerShare"], (52 * 10u128.pow(16)).to_string());
        assert_eq!(r.created()[0]["data"]["order"]["takerAmount"], (30 * 10u128.pow(18)).to_string());
        let r = look(with(&[("RULE_STOCK_CENTS", "51")])).await;
        assert!(r.created().is_empty(), "{}", stock_word(&r));
        assert!(stock_word(&r).contains("盘口没有 ≤51¢ 的涨（最低 52¢），这一场不买"), "{}", stock_word(&r));
        // changed between the decision and the bytes: the order held back, the window looked at again on the new settings (``own``:
        // by the check of its signal alone, whatever the order was decided under)
        for (then, sent, own) in [
            (with(&[("RULE_STOCK_SIDES", "down")]), 0, false),
            (with(&[("RULE_STOCK_SHARES", "10")]), 1, false),
            (with(&[("RULE_STOCK_SIDES", "down")]), 0, true),
        ] {
            let r = signalled(stock_feed(t0, 100.1, 100.12).0, &[]).await;
            r.push(STOCK_MID, next_book(&[("0.52", "40")], &[]));
            let (me, once) = (Rc::downgrade(&r.me), Cell::new(false));
            let settings = crate::config::RuleSettings::parse(&env_of(&then), None).unwrap();
            let api = r.me.borrow().api.clone();
            *api.pre_send.borrow_mut() = Some(Rc::new(move || {
                if let (Some(me), false) = (me.upgrade(), once.replace(true)) {
                    me.borrow_mut().configure(settings.clone());
                    if own {
                        me.borrow_mut().decided.clear();
                    }
                }
            }));
            r.clock.set(t0 - 6_640);
            stock_steps(&r).await;
            crate::sync::sleep(0.02).await;
            stock_steps(&r).await;
            assert_eq!(r.created().len(), sent, "{}", stock_word(&r));
            let rec = r.me.borrow().record(&avgo_slug(t0), Some("on")).cloned().unwrap();
            let first = crate::rules::orders(&rec).next().unwrap();
            let by = if own { "美股信号：设置刚改过：" } else { taker::SETTINGS_MOVED };
            assert!(first.state() == "not_sent" && first.s("error").starts_with(by), "{rec:?}");
            if sent == 1 {
                assert_eq!(r.created()[0]["data"]["order"]["takerAmount"], (10 * 10u128.pow(18)).to_string());
            } else {
                assert!(rec.obj("stock").unwrap().s("why").contains("RULE_STOCK_SIDES 不买这边"), "{rec:?}");
            }
        }
        // … held back once its look was over (a handshake waited for): looked at again there and then — no tick comes in time
        let r = signalled(stock_feed(t0, 100.1, 100.12).0, &[]).await;
        r.push(STOCK_MID, next_book(&[("0.52", "40")], &[]));
        r.api.connect_delay.set(0.05);
        r.clock.set(t0 - 6_640);
        taker::stock::stock_tick(&r.me);
        crate::sync::sleep(0.02).await;
        assert!(r.created().is_empty() && !stock_win(&r).borrow().busy, "{}", stock_word(&r));
        set_to(&r, &with(&[("RULE_STOCK_SHARES", "10")]));
        r.api.connect_delay.set(0.0);
        crate::sync::sleep(0.08).await;
        r.sends().await;
        assert_eq!(r.created().len(), 1, "{}", stock_word(&r));
        assert_eq!(r.created()[0]["data"]["order"]["takerAmount"], (10 * 10u128.pow(18)).to_string());
    });
}

/// The last check before a US stock order's bytes leave, whatever it was decided under: its window's signal as the settings in
/// force judge it, and what the windows of its start cost with it in them — once.
#[test]
fn a_us_stock_order_is_judged_once_more_as_it_leaves() {
    run(async {
        let t0 = start();
        let r = signalled(stock_feed(t0, 100.1, 100.12).0, &[]).await;
        r.push(STOCK_MID, next_book(&[("0.52", "40")], &[]));
        r.clock.set(t0 - 6_640);
        stock_steps(&r).await;
        assert_eq!(r.created().len(), 1, "{}", stock_word(&r));
        let rec = r.me.borrow().record(&avgo_slug(t0), Some("on")).cloned().unwrap();
        let hash = crate::rules::orders(&rec).next().unwrap().s("hash");
        r.me.borrow_mut().sending.insert(hash.clone(), avgo_slug(t0));
        let said = |pairs: &[(&'static str, &'static str)]| {
            let mut all = vec![("RULE_GOLD", "off"), ("RULE_OIL", "off"), ("RULE_STOCK", "on"), ("RULE_STOCK_SYMBOLS", "AVGO"), ("RULE_STOCK_JUDGE", "ds")];
            all.extend_from_slice(pairs);
            set_to(&r, &all);
            r.me.borrow_mut().decided.remove(&hash);
            r.me.borrow().before_send(&hash)
        };
        assert_eq!(said(&[]), "");
        for (pairs, why) in [
            ([("RULE_STOCK_SIDES", "down")], "RULE_STOCK_SIDES 不买这边"),
            ([("RULE_STOCK_D_BPS", "10")], "D +9.9 不到 ±10"),
            // (25 shares at 53¢)
            ([("RULE_STOCK_MOST_USD", "13")], "算上这张单，同一时刻开场的美股要花 $13.25，超过合计上限 $13（RULE_STOCK_MOST_USD）"),
        ] {
            let word = said(&pairs);
            assert!(word.starts_with("美股信号：") && word.contains(why), "{word}");
        }
        assert_eq!(said(&[("RULE_STOCK_MOST_USD", "13.25")]), "");
        // its window held by something in that very moment: not judged, not sent
        let w = stock_win(&r);
        let busy = w.borrow_mut();
        let word = r.me.borrow().before_send(&hash);
        assert!(!word.is_empty(), "{word}");
        drop(busy);
        assert_eq!(r.me.borrow().before_send(&hash), "");
    });
}

/// A signal the settings turn round — D's judge says Up, the gap's Down on the same numbers — is none to buy the first side on.
#[test]
fn a_us_stock_signal_turned_round_by_the_settings_buys_neither_side() {
    let stock = |judge: &str| crate::config::RuleSettings::parse(&env_of(&[("RULE_STOCK", "on"), ("RULE_STOCK_JUDGE", judge)]), None).unwrap().stock;
    let st = json!({"d": 9.9, "close": 100.0, "p8": 100.02, "i8": 100.2, "i8_age": 500, "mean": 0.0, "vol": 10.0}).as_object().cloned().unwrap();
    let changed = |chosen: &str, judge: &str| taker::stock::stock_changed(&st, chosen, &stock(judge));
    assert_eq!((changed("up", "ds"), changed("down", "gap")), (String::new(), String::new()));
    assert_eq!(changed("up", "gap"), "设置刚改过：现在的信号是买跌，和原来的相反");
    assert_eq!(changed("down", "ds"), "设置刚改过：现在的信号是买涨，和原来的相反");
}

// -- RULE_INDEX_HOLD_S: counted on Binance's own samples --

/// One pushed pair of Binance's, the whole message as its socket gives it, ``at`` its own time.
pub(super) fn sample(feed: &crate::index::IndexFeed, symbol: &str, index: &str, mark: &str, at: i64) {
    let data = json!({"e": "markPriceUpdate", "s": symbol, "i": index, "p": mark, "E": at});
    feed.take(&json!({"stream": "x", "data": data}).to_string());
}

/// The oil break rule's window two minutes before its start, ``hold`` its RULE_INDEX_HOLD_S; one sample a second before (the
/// first held is no move of the index: nothing is judged on it) — the next is the first that says anything.
async fn hold_rig(hold: &str) -> (Rig, Rc<crate::index::IndexFeed>, i64) {
    let t0 = start() - 120_000;
    let (r, feed) = follow_rig(t0, &[("RULE_INDEX_HOLD_S", hold)]).await;
    sample(&feed, "CLUSDT", "60.000", "60.060", t0 - 1_000);
    r.push(OIL_MID, next_book(&[("0.55", "100"), ("0.58", "1")], &[("0.45", "100")])); // (either side at 55¢)
    (r, feed, t0)
}

const OIL_UP: (&str, &str) = ("60.001", "60.061"); // 10 basis points over: Up
const OIL_DOWN: (&str, &str) = ("60.001", "59.941"); // 10 under: Down
const OIL_NONE: (&str, &str) = ("60.001", "60.001"); // neither

/// The oil rule's order is out ``n`` times, its word otherwise.
fn oil_sent(r: &Rig, n: usize) {
    assert_eq!(r.created().len(), n, "{}", oil_word(r));
}

fn oil_left(r: &Rig, left: &str) {
    oil_sent(r, 0);
    assert!(oil_word(r).contains(&format!("（还差 {left} 秒）")), "{}", oil_word(r));
}

/// One sample of Binance's, looked at again and again while the market's book moves for five seconds: one second of the hold at
/// no point — the order waits for samples, not for looks.
#[test]
fn one_sample_of_binance_s_is_no_three_seconds_however_often_it_is_looked_at() {
    run(async {
        let (r, feed, t0) = hold_rig("3").await;
        sample(&feed, "CLUSDT", OIL_UP.0, OIL_UP.1, t0);
        for k in 0..50 {
            r.advance(99);
            r.push(OIL_MID, next_book(&[("0.55", "100"), ("0.58", &(k + 2).to_string())], &[]));
            // (the same sample again — a push repeated, a REST read of the same moment — is none)
            sample(&feed, "CLUSDT", OIL_UP.0, OIL_UP.1, t0);
            oil_left(&r, "3.0");
        }
        // and past the five seconds a sample is good for: none at all
        r.advance(200);
        r.push(OIL_MID, next_book(&[("0.55", "100"), ("0.58", "90")], &[]));
        oil_sent(&r, 0);
        assert!(oil_word(&r).contains("秒没更新"), "{}", oil_word(&r));
    });
}

/// A new sample each second counts whether its price moved or not — and one that did not wakes the window that waits for it:
/// the order goes in that sample's own turn, no book's change and no tick needed.
#[test]
fn a_new_sample_of_the_same_price_counts_and_wakes_the_window_that_waits() {
    run(async {
        for (hold, last) in [("0", 0), ("1", 1), ("3", 3), ("5", 5), ("10", 10)] {
            let (r, feed, t0) = hold_rig(hold).await;
            // (Binance's own times are a hair off the whole second, either way)
            for k in 0..=last {
                let hair = [0, 3, -4, 2, -1, 6, -7, 0, 5, -6, -8][k as usize];
                r.clock.set(t0 + k * 1000 + 40);
                sample(&feed, "CLUSDT", OIL_UP.0, OIL_UP.1, t0 + k * 1000 + hair);
                if k < last {
                    oil_left(&r, &format!("{}.0", last - k));
                }
            }
            oil_sent(&r, 1);
            assert_eq!(r.created()[0]["data"]["order"]["tokenId"], TOKEN_UP, "hold {hold}");
        }
        // (less than the second between two samples: the first alone is none of it all the same)
        let (r, feed, t0) = hold_rig("0.2").await;
        r.clock.set(t0 + 40);
        sample(&feed, "CLUSDT", OIL_UP.0, OIL_UP.1, t0);
        oil_left(&r, "0.2");
        r.clock.set(t0 + 1_040);
        sample(&feed, "CLUSDT", OIL_UP.0, OIL_UP.1, t0 + 1_000);
        oil_sent(&r, 1);
    });
}

/// A sample of the same prices is looked at only by a window whose hold it carries on: once that is whole nothing it could
/// change is left — the book's own changes and the prices' moves are looked at as ever.
#[test]
fn a_sample_of_the_same_prices_wakes_no_window_that_has_held() {
    run(async {
        let (r, feed, t0) = hold_rig("3").await;
        r.push(OIL_MID, next_book(&[("0.70", "100")], &[("0.45", "100")])); // (nothing to buy)
        let looks = |k: i64, price: (&str, &str)| {
            let before = r.me.borrow().index_looks;
            r.clock.set(t0 + k * 1000 + 40);
            sample(&feed, "CLUSDT", price.0, price.1, t0 + k * 1000);
            r.me.borrow().index_looks - before
        };
        assert_eq!([looks(0, OIL_UP), looks(1, OIL_UP), looks(2, OIL_UP), looks(3, OIL_UP)], [1, 1, 1, 1]);
        assert_eq!([looks(4, OIL_UP), looks(5, OIL_UP)], [0, 0]);
        assert_eq!(looks(6, ("60.002", "60.062")), 1);
        oil_sent(&r, 0);
    });
}

/// A run that has held is carried on by the samples of the same prices no one looks at: the offer that shows seconds later is
/// bought in its own turn — not after the whole hold over again (the run was a thing of the past 2.5 s after its last look).
/// By samples alone: none for longer than the gap, and it begins again as ever; one that comes late carries nothing on.
#[test]
fn a_run_that_has_held_is_carried_on_by_samples_of_the_same_prices() {
    run(async {
        let nothing = || next_book(&[("0.70", "100")], &[("0.45", "100")]);
        let offer = || next_book(&[("0.55", "100")], &[("0.45", "100")]);
        let (r, feed, t0) = hold_rig("3").await;
        r.push(OIL_MID, nothing());
        for k in 0..=9 {
            r.clock.set(t0 + k * 1000 + 40);
            sample(&feed, "CLUSDT", OIL_UP.0, OIL_UP.1, t0 + k * 1000);
        }
        oil_sent(&r, 0);
        r.clock.set(t0 + 9_500);
        r.push(OIL_MID, offer());
        oil_sent(&r, 1);
        assert_eq!(r.created()[0]["data"]["order"]["tokenId"], TOKEN_UP);
        // no sample for four seconds: the one after them carries nothing on, the look begins the run again
        let (r, feed, t0) = hold_rig("3").await;
        r.push(OIL_MID, nothing());
        for at in [0, 1_000, 2_000, 3_000, 4_000, 8_000] {
            r.clock.set(t0 + at + 40);
            sample(&feed, "CLUSDT", OIL_UP.0, OIL_UP.1, t0 + at);
        }
        r.clock.set(t0 + 8_500);
        r.push(OIL_MID, offer());
        oil_left(&r, "3.0");
        // samples that reach this machine two seconds old are no word of now: none of them counts
        let (r, feed, t0) = hold_rig("3").await;
        r.push(OIL_MID, nothing());
        for k in 0..=9 {
            r.clock.set(t0 + k * 1000 + if k <= 3 { 40 } else { 2_000 });
            sample(&feed, "CLUSDT", OIL_UP.0, OIL_UP.1, t0 + k * 1000);
        }
        assert_eq!(r.me.borrow().track.get(&oil_slug()).unwrap().borrow().streak_seen, t0 + 3_000);
    });
}

/// The feed tells a sample of the same prices apart from one that moved either (on_same, on_change) — a newer one alone: one it
/// has already, or an older one come late, is neither.
#[test]
fn the_feed_tells_a_newer_sample_of_the_same_prices_once() {
    let feed = crate::index::IndexFeed::new(&["XAUUSDT"], "https://fapi.binance.test", "wss://fstream.binance.test/market");
    let told = Rc::new(RefCell::new(vec![]));
    for (moved, on) in [(true, &feed.on_change), (false, &feed.on_same)] {
        let told = told.clone();
        *on.borrow_mut() = Some(Rc::new(move |symbol: &str, at: i64| told.borrow_mut().push((symbol.to_string(), moved, at))));
    }
    let said = |index: &str, mark: &str, at: i64| {
        sample(&feed, "XAUUSDT", index, mark, at);
        std::mem::take(&mut *told.borrow_mut()).into_iter().map(|(symbol, moved, at)| (symbol == "XAUUSDT", moved, at)).collect::<Vec<_>>()
    };
    said("3000", "3001", 996_000); // (its first)
    assert_eq!(said("3000", "3001", 997_000), [(true, false, 997_000)]);
    assert_eq!(said("3000", "3001", 997_000), []);
    assert_eq!(said("3000", "3001", 996_500), []);
    assert_eq!(said("3000", "3002", 998_000), [(true, true, 998_000)]);
    assert_eq!(said("3001", "3002", 999_000), [(true, true, 999_000)]);
    assert_eq!(said("0", "3002", 999_500), []);
}

/// A sample that comes late begins the hold again only when more than 2.5 s went by on Binance's clock; one missed is let pass.
#[test]
fn samples_more_than_two_and_a_half_seconds_apart_begin_the_hold_again() {
    run(async {
        // one missed (2 s apart), then on: held at the third second all the same
        let (r, feed, t0) = hold_rig("3").await;
        for (k, left) in [(0, "3.0"), (2, "1.0")] {
            r.clock.set(t0 + k * 1000 + 40);
            sample(&feed, "CLUSDT", OIL_UP.0, OIL_UP.1, t0 + k * 1000);
            oil_left(&r, left);
        }
        r.clock.set(t0 + 3_040);
        sample(&feed, "CLUSDT", OIL_UP.0, OIL_UP.1, t0 + 3_000);
        oil_sent(&r, 1);
        // 2.6 s apart: from there again — the looks between on the old sample change nothing
        let (r, feed, t0) = hold_rig("3").await;
        for (at, left) in [(0, "3.0"), (1_000, "2.0"), (3_600, "3.0"), (4_600, "2.0"), (5_600, "1.0")] {
            r.clock.set(t0 + at - 300);
            r.push(OIL_MID, next_book(&[("0.55", "100"), ("0.58", &(at / 100 + 2).to_string())], &[]));
            oil_sent(&r, 0);
            r.clock.set(t0 + at + 40);
            sample(&feed, "CLUSDT", OIL_UP.0, OIL_UP.1, t0 + at);
            oil_left(&r, left);
        }
        r.clock.set(t0 + 6_640);
        sample(&feed, "CLUSDT", OIL_UP.0, OIL_UP.1, t0 + 6_600);
        oil_sent(&r, 1);
        // the pushes down for 20 s: the first sample after them the first of a new run, however good those before
        let (r, feed, t0) = hold_rig("3").await;
        for (at, left) in [(0, "3.0"), (1_000, "2.0"), (2_000, "1.0"), (22_000, "3.0"), (23_000, "2.0"), (24_000, "1.0")] {
            r.clock.set(t0 + at + 40);
            sample(&feed, "CLUSDT", OIL_UP.0, OIL_UP.1, t0 + at);
            oil_left(&r, left);
        }
    });
}

/// Back between the thresholds, or to the other side: the hold begins again with the first sample that says so.
#[test]
fn a_sample_that_says_otherwise_begins_the_hold_again() {
    run(async {
        let (r, feed, t0) = hold_rig("3").await;
        let steps = [(OIL_UP, "3.0"), (OIL_UP, "2.0"), (OIL_NONE, ""), (OIL_UP, "3.0"), (OIL_UP, "2.0"), (OIL_UP, "1.0"), (OIL_DOWN, "3.0"), (OIL_DOWN, "2.0"), (OIL_DOWN, "1.0")];
        for (k, ((index, mark), left)) in steps.iter().enumerate() {
            let at = t0 + k as i64 * 1000;
            r.clock.set(at + 40);
            sample(&feed, "CLUSDT", index, mark, at);
            if left.is_empty() {
                oil_sent(&r, 0);
                assert!(oil_word(&r).contains("不到门槛"), "{}", oil_word(&r));
            } else {
                oil_left(&r, left);
            }
        }
        let at = t0 + steps.len() as i64 * 1000;
        r.clock.set(at + 40);
        sample(&feed, "CLUSDT", OIL_DOWN.0, OIL_DOWN.1, at);
        oil_sent(&r, 1);
        assert_eq!(r.created()[0]["data"]["order"]["tokenId"], TOKEN_DOWN);
    });
}

/// A premium is the mark price over the index: one of the two renewed alone, the other as it was, is no new sample.
#[test]
fn a_premium_s_hold_needs_the_index_and_the_mark_price_renewed_both() {
    run(async {
        for index_alone in [true, false] {
            let (r, feed, t0) = hold_rig("3").await;
            sample(&feed, "CLUSDT", OIL_UP.0, OIL_UP.1, t0);
            for k in 1..=3 {
                let at = t0 + k * 1000;
                r.clock.set(at + 40);
                if index_alone {
                    feed.push_index("CLUSDT", dec(["60.002", "60.003", "60.004"][k as usize - 1]), at, at + 40);
                } else {
                    feed.push_mark("CLUSDT", dec(["60.062", "60.063", "60.064"][k as usize - 1]), at);
                }
                r.push(OIL_MID, next_book(&[("0.55", "100"), ("0.58", &(k + 2).to_string())], &[]));
                oil_left(&r, "3.0");
            }
            // further apart than 3 s: not of one moment, nothing judged on them
            r.clock.set(t0 + 4_040);
            if index_alone {
                feed.push_index("CLUSDT", dec("60.005"), t0 + 4_000, t0 + 4_040);
            } else {
                feed.push_mark("CLUSDT", dec("60.065"), t0 + 4_000);
            }
            r.push(OIL_MID, next_book(&[("0.55", "100"), ("0.58", "9")], &[]));
            oil_sent(&r, 0);
            assert!(oil_word(&r).contains("不是同一刻的"), "{}", oil_word(&r));
        }
    });
}

/// Gold's course: on either judge the hold counts samples as well — the index's own, or the pair's.
#[test]
fn gold_s_course_holds_on_binance_s_samples_on_either_judge() {
    run(async {
        for judge in ["lead", "premium"] {
            let t0 = start() + 90_000;
            let (r, feed) = gold_premium_rig(start() - 60_000, &[("RULE_INDEX_HOLD_S", "3"), ("RULE_GOLD_LIVE_JUDGE", judge)]);
            r.found().await;
            feed.candles.borrow_mut().insert(("XAUUSDT".into(), start() - 60_000), dec("4000"));
            r.clock.set(t0 - 960);
            r.me.borrow().track.get(&slug_of(start())).unwrap().borrow_mut().look_ms = 0;
            sample(&feed, "XAUUSDT", "4000.01", "4000.01", t0 - 1_000);
            let (index, mark) = ("4004.41", "4008.41"); // 11 basis points over the start line, the mark price 10 over it
            r.clock.set(t0 + 40);
            sample(&feed, "XAUUSDT", index, mark, t0);
            for k in 0..45 {
                r.advance(100);
                r.push(MID, next_book(&[("0.70", "100"), ("0.79", &(k + 1).to_string())], &[]));
                assert!(r.created().is_empty() && r.word().contains("（还差 3.0 秒）"), "{judge}: {}", r.word());
            }
            for k in 5..=8 {
                assert!(r.created().is_empty(), "{judge}: {}", r.word());
                r.clock.set(t0 + k * 1000 + 40);
                sample(&feed, "XAUUSDT", index, mark, t0 + k * 1000);
            }
            assert_eq!(r.created().len(), 1, "{judge}: {}", r.word());
        }
    });
}

/// The hedge before its start goes by the index of the moment: held on its samples. From the start on by a candle that closed —
/// a result that changes no more: bought at the first look, nothing to wait out.
#[test]
fn the_hedge_holds_its_moment_s_index_and_not_a_quarter_that_closed() {
    run(async {
        let t0 = hstart() - 30_000;
        let (r, feed) = hedge_rig(t0, &[("RULE_INDEX_HOLD_S", "3")]).await;
        feed.candles.borrow_mut().insert(("XAUUSDT".into(), hstart() - 16 * 60_000), dec("3000"));
        sample(&feed, "XAUUSDT", "2999.7", "2999.7", t0);
        for k in 0..45 {
            r.advance(100);
            r.push(HEDGE_MID, next_book(&[("0.70", "100")], &[("0.46", "100"), ("0.40", &(k + 1).to_string())]));
            assert!(r.created().is_empty() && hedge_word(&r).contains("（还差 3.0 秒）"), "{}", hedge_word(&r));
        }
        for k in 5..=8 {
            assert!(r.created().is_empty(), "{}", hedge_word(&r));
            r.clock.set(t0 + k * 1000 + 40);
            sample(&feed, "XAUUSDT", "2999.7", "2999.7", t0 + k * 1000);
        }
        assert_eq!(r.created().len(), 1, "{}", hedge_word(&r));

        // three seconds into its course, the quarter before it closed 1 basis point down
        let (r, feed) = hedge_rig(hstart() - 30_000, &[("RULE_INDEX_HOLD_S", "3"), ("RULE_GOLD_HEDGE_LIVE_CENTS", "55")]).await;
        {
            let mut candles = feed.candles.borrow_mut();
            candles.insert(("XAUUSDT".into(), hstart() - 16 * 60_000), dec("3000"));
            candles.insert(("XAUUSDT".into(), hstart() - 60_000), dec("2999.7"));
        }
        r.clock.set(hstart() + 3_100);
        sample(&feed, "XAUUSDT", "2999.7", "2999.7", hstart() + 3_000);
        r.push(HEDGE_MID, next_book(&[("0.70", "100")], &[("0.46", "100")]));
        assert_eq!(r.created().len(), 1, "{}", hedge_word(&r));
        assert_eq!(r.created()[0]["data"]["order"]["tokenId"], TOKEN_DOWN);
    });
}

/// The last check before the bytes leave: the run that decided the order is still on. A sample that said otherwise since then
/// ended it — the next that says the same again is the first of a new one, and the order in hand does not go on it.
#[test]
fn an_order_decided_on_a_run_since_broken_does_not_go() {
    run(async {
        let (r, feed, t0) = hold_rig("3").await;
        for k in 0..=3 {
            r.clock.set(t0 + k * 1000 + 40);
            sample(&feed, "CLUSDT", OIL_UP.0, OIL_UP.1, t0 + k * 1000);
        }
        oil_sent(&r, 1);
        r.sends().await;
        let hash = crate::rules::orders(&oil_rec(&r, "on")).next().unwrap().s("hash");
        r.me.borrow_mut().sending.insert(hash.clone(), oil_slug());
        assert_eq!(r.me.borrow().before_send(&hash), "");
        // (looked at all the while: more shares wanted than the order holds)
        set_to(
            &r,
            &[("RULE_GOLD", "off"), ("RULE_OIL_SHUT_CENTS", "60"), ("RULE_OIL_OPEN_CENTS", "0"), ("RULE_INDEX_HOLD_S", "3"), ("RULE_OIL_SHARES", "200")],
        );
        r.me.borrow_mut().decided.remove(&hash);
        for (k, (index, mark)) in [(4, OIL_NONE), (5, OIL_UP)] {
            r.clock.set(t0 + k * 1000 + 40);
            sample(&feed, "CLUSDT", index, mark, t0 + k * 1000);
            let why = r.me.borrow().before_send(&hash);
            assert!(why.starts_with("按价差："), "{k}: {why}");
        }
        let why = r.me.borrow().before_send(&hash);
        assert!(why.contains("要连续 3 秒都是这样才买（还差 3.0 秒）"), "{why}");
        for k in 6..=8 {
            r.clock.set(t0 + k * 1000 + 40);
            sample(&feed, "CLUSDT", OIL_UP.0, OIL_UP.1, t0 + k * 1000);
        }
        assert_eq!(r.me.borrow().before_send(&hash), "");
    });
}

// -- the review: worked out where the orders go out --

/// ``n`` windows' records, the latest 15 minutes before ``now``, one a quarter of an hour: gold's, oil's (its break rule buys
/// either side) and US stocks', real and recorded only, bought, missed, lost, won, still to settle — each with what a run
/// writes on it.
pub fn many(n: usize, now: i64) -> crate::rules::Recs {
    const KINDS: [(&str, &str); 9] = [
        ("gold_shut", "xau-updown-15m"),
        ("gold_open", "xau-updown-15m"),
        ("gold_hedge", "xau-updown-15m"),
        ("oil_shut", "cl-updown-15m"),
        ("oil_open", "cl-updown-15m"),
        ("gold_0500", "xau-updown-15m"),
        ("stock_avgo", "avgo-updown-15m"),
        ("stock_mu", "mu-updown-15m"),
        ("stock_nvda", "nvda-updown-15m"),
    ];
    let mut recs = crate::rules::Recs::new();
    for k in 0..n {
        let start = (now / 900_000 - 1 - k as i64) * 900_000;
        let (rule, market) = KINDS[(k * 7 + k / 9) % KINDS.len()];
        let mode = if (k * 5 + k / 11) % 4 == 0 { "paper" } else { "on" };
        let side = if rule == "gold_open" || rule == "gold_hedge" || rule == "oil_open" || (k * 3) % 5 < 2 && (rule == "oil_shut" || rule.starts_with("stock_")) { "down" } else { "up" };
        let (bought, won) = (k % 3 != 1, (k * 11) % 7 < 4);
        let shown = start - 18_000_000 + 5_000 + (k as i64 % 13) * 311;
        let orders: Vec<Value> = (0..1 + k % 4)
            .map(|i| {
                let sent = shown + 60 + i as i64 * 45;
                let filled = if bought { 40.0 - (k + i) as f64 % 9.0 } else { 0.0 };
                json!({
                    "hash": format!("0x{:064x}", k * 16 + i), "id": (90_000 + k * 16 + i).to_string(), "at": sent - 3, "state": if k == 3 { "open" } else { "final" },
                    "shares": 40.0, "limit": 0.58, "filled": filled, "avg": 0.55 + (k % 3) as f64 / 100.0, "fee_bps": 200, "exp_ms": start - 5_000,
                    "expires": start / 1000 - 5, "book_ts": shown + 2, "seen_wall": sent - 4, "look_wall": sent - 4, "signed_wall": sent - 1, "sent_wall": sent,
                    "wrote_wall": sent, "answered_wall": sent + 50 + k as i64 % 40, "queued_ms": 0, "connect_ms": Value::Null, "presigned": k % 2 == 0, "fresh": i == 0,
                    "live": i == 3, "via": if k % 6 == 0 { "rest" } else { "" }, "avg_stated": k % 5 != 0, "fee": filled * 0.0164, "confirmed": k % 5 != 0,
                    "premium": 7.25, "edge": 8.25, "index_wall": sent - 5, "salt": format!("{}", 1_000_003 * (k + 1)), "paper": mode == "paper", "presend": i == 1 && rule == "gold_shut",
                    "error": "", "signature": format!("0x{}", "ab".repeat(65)), "token": "1".repeat(77), "closed_as": "FILLED",
                })
            })
            .collect();
        let mut rec = json!({
            "slug": format!("{market}-{}", start / 1000), "rule": rule, "card": market, "side": side, "mode": mode, "name": format!("第 {k} 场"),
            "start_ms": start, "end_ms": start + 900_000, "market_id": (77_000 + k).to_string(), "index_set": 1, "cents": 58, "created_ms": shown,
            "result": if k == 3 { "" } else if won { side } else if side == "up" { "down" } else { "up" }, "pnl": Value::Null, "orders": orders,
            "presend_sent": if rule == "gold_shut" { 95 } else { 0 }, "presend_gone": if rule == "gold_shut" { 93 } else { 0 },
        });
        if !rule.starts_with("stock_") && !rule.ends_with("hedge") && k % 5 != 4 {
            rec["seen"] = json!({
                "start_ms": start, "cents": 58, "offer_ms": shown + 40, "offer_ts": shown, "offer_max": 299.1, "best": 0.55, "cut_ms": shown + 120, "cut_ts": shown + 80,
                "gone_ms": shown + 320, "gone_ts": shown + 280, "open_ms": start - 20_000_000, "bought": if bought { 80.0 } else { 0.0 }, "open": k == 3, "listed_ms": start - 80_000_000,
            });
        }
        if rule == "oil_shut" {
            rec["follow"] = json!(true);
            rec["lean"] = json!({"marks": [{"before": 300_000, "at": -300_000, "premium": 7.1, "edge": 8.1, "side": side, "toward": side, "bps": 5.0},
                {"before": 120_000, "at": -120_000, "premium": 6.1, "edge": 7.1, "side": side, "toward": side, "bps": 5.0}],
                "chose": {"at": -299_000, "side": side, "premium": 7.1, "edge": 8.1, "best": 0.55, "limit": 0.58}});
        }
        if rule.starts_with("stock_") {
            rec["stock"] = json!({"d": 0.4, "s": 3.1, "mean": 1.2, "side": side, "judge": "gap", "gap": 9.5, "gap_bps": 5.0, "p8": 340.1, "i8": 339.8, "vol": 21.0, "at": start - 7_800});
        }
        if k != 3 && bought {
            let spent: f64 = rec["orders"].as_array().unwrap().iter().map(|o| o["filled"].as_f64().unwrap() * o["avg"].as_f64().unwrap()).sum();
            let shares: f64 = rec["orders"].as_array().unwrap().iter().map(|o| o["filled"].as_f64().unwrap()).sum();
            rec["pnl"] = json!(crate::util::round_to(if won { shares * 0.98 - spent } else { -spent }, 4));
        }
        recs.insert(crate::rules::rid(&rec.s("slug"), mode), rec.as_object().cloned().unwrap());
    }
    recs
}

/// The review gives the numbers it gave when the records were copied for each rule and side: every row's watch, course and
/// bought windows counted here on copies of just those records, the races by the page's own count.
#[test]
fn the_review_by_reference_counts_as_it_did_on_copies() {
    use crate::rules::{Recs, course_stats, filled, races, rule_of, watch_stats};
    let now = start();
    let pairs = [("RULE_STOCK", "on"), ("RULE_GOLD_HEDGE_CENTS", "55"), ("RULE_OIL_SHUT_LIVE_CENTS", "60")];
    let settings = crate::config::RuleSettings::parse(&env_of(&pairs), None).unwrap();
    let recs = many(700, now);
    for days in [0, 3] {
        let since = crate::review::since_of(now, days);
        let data = crate::review::review(&recs, &settings, now, days);
        let mut seen = std::collections::BTreeSet::new();
        for row in data["rules"].as_array().unwrap().iter().filter(|x| x["rule"] != "stock") {
            let row = row.as_object().unwrap();
            let (rule, mode, side) = (rule_of(&row.s("rule")).unwrap(), row.s("mode"), row.s("side"));
            let ours = |r: &Obj| r.i("start_ms") >= since && r.s("rule") == rule.key && (!rule.follow || r.s("side") == side);
            let part: Recs = recs.iter().filter(|(_, r)| ours(r)).map(|(k, r)| (k.clone(), r.clone())).collect();
            assert_eq!(row["watch"], Value::Object(watch_stats(&part, rule.key, &mode, since, settings.top_price(rule.key))));
            assert_eq!(row["course"], Value::Object(course_stats(&part, rule.key, &mode, since)));
            let bought: Vec<&Obj> = part.values().filter(|r| r.s("mode") == mode && filled(r) > crate::util::DUST).collect();
            assert_eq!(row.i("windows"), bought.len() as i64, "{} {mode} {side}", rule.key);
            let won: f64 = bought.iter().map(|r| r.f("pnl")).sum();
            assert!((row.f("pnl") - won).abs() < 1e-3, "{} {mode} {side}: {} {won}", rule.key, row.f("pnl"));
            seen.insert((rule.key, mode, side));
        }
        // (either side of the rule that buys both, real and recorded only)
        for (mode, side) in [("on", "up"), ("on", "down"), ("paper", "up"), ("paper", "down")] {
            assert!(seen.contains(&("oil_shut", mode.to_string(), side.to_string())), "{seen:?}");
        }
        // the latest 80 real races, then the latest 40 recorded only
        let (on, paper) = (races(&recs, "on", since), races(&recs, "paper", since));
        assert!(on.len() > 80 && (days != 0 || paper.len() > 40), "{} {}", on.len(), paper.len());
        let want: Vec<Value> = on.into_iter().take(80).chain(paper.into_iter().take(40)).map(Value::Object).collect();
        assert_eq!(data["races"], Value::Array(want));
    }
}

/// A US stock window's last seconds — its signal's reads, its look, its order — are the race's like the others': nothing that
/// holds the one thread for milliseconds is worked out in them; a signal recorded only no less (its price is those seconds').
#[test]
fn the_us_stock_seconds_are_the_race_s_too() {
    run(async {
        let t0 = start();
        for (taker, stock) in [("on", "on"), ("on", "paper"), ("paper", "on")] {
            let (feed, _) = stock_feed(t0, 100.1, 100.12);
            let r = stock_rig(t0, feed, &[("RULE_STOCK", stock), ("RULE_TAKER", taker)]).await;
            for (before, left) in [(60_000, 0), (8_301, 0), (8_300, 2_300), (7_800, 1_800), (6_640, 640), (6_001, 1), (6_000, 0), (-1, 0)] {
                // (the whole taker recording only: no race anywhere, as ever)
                let left = if taker == "on" { left } else { 0 };
                r.clock.set(t0 - before);
                assert_eq!(r.me.borrow().quiet_ms(t0 - before), left, "taker {taker}, stocks {stock}, {before} ms before");
            }
        }
        // no US stocks: none of it
        let r = rig(t0 - 7_000, &[("RULE_STOCK", "off")]);
        assert_eq!(r.me.borrow().quiet_ms(t0 - 7_000), 0);
    });
}

/// … so there the review gives the one it holds, however old, and works out no other; the CSV waits — and the stock's order goes
/// out at its moment all the same. Both come once those seconds are over.
#[test]
fn the_review_and_the_csv_wait_out_the_us_stock_seconds_while_the_order_goes() {
    run(async {
        let t0 = start();
        let (feed, _) = stock_feed(t0, 100.1, 100.12);
        let r = stock_rig(t0, feed, &[("RULE_STOCK", "on")]).await;
        for (key, rec) in many(300, t0 - 86_400_000) {
            r.me.borrow_mut().recs.insert(key, rec);
        }
        r.clock.set(t0 - 57_000);
        stock_steps(&r).await;
        r.push(STOCK_MID, next_book(&[("0.52", "30")], &[]));
        let held = r.me.borrow_mut().review_data(30);
        assert_eq!(held["computed_ms"], t0 - 57_000);
        r.clock.set(t0 - 8_000);
        assert_eq!(r.me.borrow_mut().review_data(30), held, "49 s old: given again, not worked out anew");
        let put_off = r.me.borrow_mut().review_data(7);
        assert!(put_off["busy"].as_str().is_some_and(|x| x.contains("稍后再刷新")), "{put_off}");
        let me = r.me.clone();
        let csv = tokio::task::spawn_local(async move {
            crate::server::route(&me, "", "GET", "/api/records.csv", &HashMap::new(), &HashMap::new(), b"").await
        });
        r.clock.set(t0 - 7_800);
        stock_steps(&r).await;
        crate::sync::sleep(0.3).await;
        assert!(!csv.is_finished(), "the CSV worked out in the stock's seconds");
        r.clock.set(t0 - 6_640);
        stock_steps(&r).await;
        assert_eq!(r.created().len(), 1, "{}", stock_word(&r));
        r.clock.set(t0 - 5_999);
        let csv = tokio::time::timeout(std::time::Duration::from_secs(2), csv).await.unwrap().unwrap();
        assert!(csv.status == 200 && csv.body.lines().count() > 300, "{} {}", csv.status, csv.body.lines().count());
        let fresh = r.me.borrow_mut().review_data(7);
        assert!(fresh["computed_ms"] == t0 - 5_999 && fresh.get("busy").is_none(), "{fresh}");
    });
}

/// The review of a month and more of mixed records, by hand (cargo test --release bench_review -- --ignored --nocapture): how
/// long the one thread the orders go out on is held.
#[test]
#[ignore]
fn bench_review() {
    let now = start();
    let settings = crate::config::RuleSettings::parse(&env_of(&[("RULE_STOCK", "on"), ("RULE_GOLD_HEDGE_CENTS", "55")]), None).unwrap();
    for n in [1_000usize, 4_000, 10_000] {
        let recs = many(n, now);
        let mut took: Vec<f64> = (0..15)
            .map(|_| {
                let began = std::time::Instant::now();
                std::hint::black_box(crate::review::review(&recs, &settings, now, 0));
                began.elapsed().as_secs_f64() * 1e3
            })
            .collect();
        took.sort_by(f64::total_cmp);
        let mut csv: Vec<f64> = (0..15)
            .map(|_| {
                let began = std::time::Instant::now();
                std::hint::black_box(crate::review::records_csv(&recs));
                began.elapsed().as_secs_f64() * 1e3
            })
            .collect();
        csv.sort_by(f64::total_cmp);
        println!("BENCH review of {n} records: median {:.1} ms, worst {:.1} ms; CSV: median {:.1} ms, worst {:.1} ms", took[7], took[14], csv[7], csv[14]);
    }
}

// -- US stocks: what a day came to, by each record's own mode --

/// A US stock window ``n`` quarters before ``now``: a signal of ``side`` kept as ``mode``, ``shares`` of its order filled (None:
/// no order; ``short``: its look found too little), settled as ``result`` (none yet: "").
fn stock_rec(now: i64, n: i64, mode: &str, side: &str, shares: Option<f64>, short: bool, result: &str) -> (String, Obj) {
    let start = (now / 900_000 - n) * 900_000;
    let (slug, bought) = (format!("mu-updown-15m-{}", start / 1000), shares.unwrap_or(0.0));
    let orders = match shares {
        Some(filled) => json!([{"hash": format!("0x{mode}{n}"), "state": if filled > 0.0 { "final" } else { "rejected" }, "shares": 25.0,
            "limit": 0.52, "filled": filled, "avg": 0.52, "fee_bps": 0, "at": start - 6_640, "paper": mode == "paper"}]),
        None => json!([]),
    };
    let pnl = if result.is_empty() || bought == 0.0 { Value::Null } else { json!(if result == side { bought * 0.48 } else { -bought * 0.52 }) };
    let rec = json!({"slug": slug, "rule": "stock_mu", "mode": mode, "side": side, "name": "MU", "start_ms": start, "end_ms": start + 900_000,
        "market_id": format!("8{n}"), "index_set": 1, "cents": 52, "result": result, "pnl": pnl, "orders": orders,
        "stock": {"d": 9.0, "s": 11.0, "side": side, "ask": if short { 58.0 } else { 51.0 }, "depth": 30.0, "short": short}});
    (crate::rules::rid(&slug, mode), rec.as_object().cloned().unwrap())
}

/// Seven signals of one day: four real — bought and right, bought and wrong, refused by Predict, too little offered —, three
/// recorded only — all "bought", two right, one still to settle.
fn mixed_day(r: &Rig, now: i64) {
    let recs = [
        stock_rec(now, 2, "on", "up", Some(25.0), false, "up"),
        stock_rec(now, 3, "on", "down", Some(25.0), false, "up"),
        stock_rec(now, 4, "on", "up", Some(0.0), false, "up"),
        stock_rec(now, 5, "on", "up", None, true, "down"),
        stock_rec(now, 6, "paper", "up", Some(25.0), false, "up"),
        stock_rec(now, 7, "paper", "down", Some(25.0), false, "down"),
        stock_rec(now, 1, "paper", "down", Some(25.0), false, ""),
    ];
    let mut t = r.me.borrow_mut();
    for (key, rec) in recs {
        t.recs.insert(key, rec);
    }
}

/// The bot, its messages kept.
fn a_bot() -> (Rc<FakeTelegram>, Rc<crate::telegram::Telegram>) {
    let fake = FakeTelegram::new(|_| Ok(br#"{"ok":true,"result":true}"#.to_vec()));
    let tg = Rc::new(crate::telegram::Telegram::new("111:notify", &[(-100, 0)], 42, true, true, "222:commands", fake.clone()));
    (fake, tg)
}

const REAL_DAY: &str = "信号 4 场（涨 3、跌 1），买到 2 场（下单 3 场，1 场没成交），盘口不够整笔 1 场；看盘口时最低卖价中位 51¢；\
    已结算 4 场，方向对 2（50%；买涨 2/3，买跌 0/1）；买到的已结算 2 场，对 1 场，−$1.00";
const PAPER_DAY: &str = "信号 3 场（涨 1、跌 2），买到 3 场；看盘口时最低卖价中位 51¢；\
    已结算 2 场，方向对 2（100%；买涨 1/1，买跌 1/1）；买到的已结算 2 场，对 2 场，+$24.00";

/// The day's message and the status say of each window what its own record is, real or recorded only — never what the setting is
/// now: switched between the two in the middle of a day, the two are told apart and nothing of one is counted in the other.
#[test]
fn the_us_stocks_day_is_told_by_each_record_s_own_mode() {
    run(async {
        let t0 = start();
        let evening = t0 + 3 * 3_600_000 + 11 * 60_000; // (20:11 New York)
        for now in ["on", "paper"] {
            let (fake, tg) = a_bot();
            let r = rig(evening, &[("RULE_GOLD", "off"), ("RULE_OIL", "off"), ("RULE_STOCK", now)]);
            r.me.borrow_mut().telegram = Some(tg.clone());
            mixed_day(&r, evening);
            r.me.borrow_mut().stock_day(evening);
            tg.drain(2.0).await;
            let told = fake.last("sendMessage")["text"].as_str().unwrap().to_string();
            assert!(told.contains("📊 美股 15 分钟，过去一天："), "RULE_STOCK={now}: {told}");
            assert!(told.contains(&format!("· 真实下单：{REAL_DAY}")), "RULE_STOCK={now}: {told}");
            assert!(told.contains(&format!("· 只记录（没下单）：{PAPER_DAY}")), "RULE_STOCK={now}: {told}");
            let status = r.me.borrow().status();
            for label in ["今天", "近 7 天"] {
                assert!(status.contains(&format!("· {label}（真实）：{REAL_DAY}")), "RULE_STOCK={now}: {status}");
                assert!(status.contains(&format!("· {label}（只记录）：{PAPER_DAY}")), "RULE_STOCK={now}: {status}");
            }
            assert!(!status.contains("· 近 30 天"), "nothing more in it than in the 7 days: {status}");
        }
        // one mode's alone: said once, by the records' mode again
        for (now, kept, label) in [("on", "paper", "（只记录，没下单）"), ("paper", "on", "（真实下单）")] {
            let (fake, tg) = a_bot();
            let r = rig(evening, &[("RULE_GOLD", "off"), ("RULE_OIL", "off"), ("RULE_STOCK", now)]);
            r.me.borrow_mut().telegram = Some(tg.clone());
            let (key, rec) = stock_rec(evening, 2, kept, "up", Some(25.0), false, "up");
            r.me.borrow_mut().recs.insert(key, rec);
            r.me.borrow_mut().stock_day(evening);
            tg.drain(2.0).await;
            let told = fake.last("sendMessage")["text"].as_str().unwrap().to_string();
            assert!(told.contains(&format!("📊 美股 15 分钟，过去一天{label}：信号 1 场（涨 1、跌 0），买到 1 场；")), "RULE_STOCK={now}: {told}");
        }
    });
}

/// D 0 — the perpetual level with its index — is a D that was read: only a number that is not there counts as Binance's data
/// missing, in the status and in the self-check alike.
#[test]
fn a_us_stock_s_d_of_zero_was_read() {
    run(async {
        let r = rig(start() - 3_600_000, &[("RULE_STOCK", "paper")]);
        for (d, read) in [
            (Some(json!(0)), true),
            (Some(json!(0.0)), true),
            (Some(json!(-0.0)), true),
            (Some(json!(-3.2)), true),
            (Some(json!(7)), true),
            (None, false),
            (Some(Value::Null), false),
            (Some(json!("读不到")), false),
        ] {
            let mut row = json!({"sym": "MU", "side": "", "why": "没读到"});
            if let Some(d) = &d {
                row["d"] = d.clone();
            }
            r.me.borrow_mut().stock_log_batch(start() - 7_200_000, vec![row.as_object().cloned().unwrap()]);
            let status = r.me.borrow().status();
            assert!(status.contains("· 上一批 ") && status.contains("1 只，都没到门槛"), "{status}");
            assert_eq!(status.contains("；1 只没读到币安数据"), !read, "D {d:?}: {status}");
            let check = control::self_check(&r.me).await;
            assert!(check.contains(&format!("{} 只读到了币安 K 线", read as i64)), "D {d:?}: {check}");
            assert_eq!(check.contains("，1 只没有（没读到）"), !read, "D {d:?}: {check}");
        }
    });
}

//! The US stock rule's speed record (2026-12-30: 43 of the week's 82 signals found less than a whole lot at their one look, and
//! nothing said whether one had been there a moment before): how long Binance took, when the signal was set and the one look
//! made, what the book held at the rule's price meanwhile — on the signal's record once its window is let go, and in the status.
//! Told only: nothing that orders reads it.
use super::review::set_to;
use super::*;
use crate::rules::{Level, depth_at, offered, rid};
use crate::taker::stock::{StockLot, StockOffers, StockSpeed, stock_lot};
use rust_decimal::Decimal;

fn dec(s: &str) -> Decimal {
    s.parse().unwrap()
}

fn levels(rows: &[(&str, &str)]) -> Vec<Level> {
    rows.iter().map(|(p, q)| (dec(p), dec(q))).collect()
}

/// The AVGO window three minutes before its start, RULE_STOCK ``mode``; Binance as stock_feed() has it — its signal Up (D +9.9,
/// S +11.9) — unless ``last`` and ``p8`` say otherwise.
async fn avgo(mode: &'static str, pairs: &[(&'static str, &'static str)]) -> Rig {
    avgo_on(mode, pairs, 100.1, 100.12).await
}

async fn avgo_on(mode: &'static str, pairs: &[(&'static str, &'static str)], last: f64, p8: f64) -> Rig {
    let mut all = vec![("RULE_STOCK", mode)];
    all.extend_from_slice(pairs);
    stock_rig(start(), stock_feed(start(), last, p8).0, &all).await
}

/// The rig's clock ``before`` ms before the start, the stock rule's steps due then run.
async fn at(r: &Rig, before: i64) {
    r.clock.set(start() - before);
    stock_steps(r).await;
}

/// A book pushed ``before`` ms before the start: ``shares`` of Up for sale at 53¢ — the rule's own price; "0": none —, 100 more
/// a cent above it.
fn offer(r: &Rig, before: i64, shares: &str) {
    r.clock.set(start() - before);
    let mut asks = vec![("0.54", "100")];
    if shares != "0" {
        asks.insert(0, ("0.53", shares));
    }
    r.push(STOCK_MID, next_book(&asks, &[]));
}

/// The window let go, 5.9 s before its start: by the round that plans the windows.
async fn let_go(r: &Rig) {
    r.clock.set(start() - 5_900);
    flow::turn(&r.me).await;
    assert!(r.me.borrow().track.is_empty());
}

/// The AVGO signal's stock numbers on its record of ``mode``.
fn stock_of(r: &Rig, mode: &str) -> Obj {
    let t = r.me.borrow();
    t.record(&avgo_slug(start()), Some(mode)).and_then(|rec| rec.obj("stock")).cloned().unwrap_or_default()
}

fn speed_of(r: &Rig, mode: &str) -> Obj {
    stock_of(r, mode).obj("speed").cloned().unwrap_or_default()
}

/// ``speed`` less how long the reads took (the real clock's): what the rig's clock alone decides.
fn timed(speed: &Obj) -> Value {
    let mut rest = speed.clone();
    for k in ["d_ms", "s_ms", "book_ms"] {
        rest.shift_remove(k);
    }
    Value::Object(rest)
}

/// The status's line beginning with ``head`` ("": none).
fn line(r: &Rig, head: &str) -> String {
    r.me.borrow().status().lines().find(|l| l.starts_with(head)).unwrap_or_default().to_string()
}

#[test]
fn the_shares_at_a_price_are_counted_as_a_buy_would_find_them() {
    let asks = levels(&[("0.55", "7"), ("0.52", "20.5"), ("0.53", "4.5"), ("0.99", "100")]);
    let bids = levels(&[("0.40", "9"), ("0.47", "12.25"), ("0.48", "3"), ("0.46", "50")]);
    for limit in ["0.01", "0.46", "0.52", "0.53", "0.54", "0.55", "0.60", "0.99"] {
        for side in ["up", "down"] {
            let want: Decimal = offered(&bids, &asks, side, dec(limit)).iter().map(|l| l.1).sum();
            assert_eq!(depth_at(&bids, &asks, side, dec(limit)), want, "{side} at {limit}");
        }
    }
    // (Up at 53¢: the asks at 52¢ and 53¢. Down at 53¢: the bids for Up at 47¢ and over — Down for sale at 53¢ and under)
    assert_eq!(depth_at(&bids, &asks, "up", dec("0.53")), dec("25"));
    assert_eq!(depth_at(&bids, &asks, "down", dec("0.53")), dec("15.25"));
    assert_eq!(depth_at(&bids, &asks, "down", dec("0.54")), dec("65.25"));
    assert_eq!(depth_at(&[], &[], "up", dec("0.53")), Decimal::ZERO);
}

#[test]
fn a_whole_lot_s_coming_and_going_is_noted_however_often() {
    let mut o = StockOffers::default();
    // short of a lot of 25: watched from here, nothing whole yet
    o.note(1_000, 10.0, 25.0);
    assert_eq!((o.from, o.first, o.turned, o.turns, o.there, o.most), (1_000, 0, 0, 0, 10.0, 10.0));
    o.note(2_000, 24.99, 25.0);
    assert_eq!((o.from, o.turns, o.there, o.most), (1_000, 0, 24.99, 24.99));
    // whole
    o.note(3_000, 25.0, 25.0);
    assert_eq!((o.first, o.turned, o.turns), (3_000, 3_000, 1));
    // more of it, less of it — whole still: nothing came or went
    o.note(4_000, 80.0, 25.0);
    o.note(4_500, 26.0, 25.0);
    assert_eq!((o.first, o.turned, o.turns, o.there, o.most), (3_000, 3_000, 1, 26.0, 80.0));
    // gone
    o.note(5_000, 0.0, 25.0);
    assert_eq!((o.from, o.first, o.turned, o.turns, o.there, o.most), (1_000, 3_000, 5_000, 2, 0.0, 80.0));
    // forty more comings and goings: counted, the first and the last kept
    for k in 0..40 {
        o.note(6_000 + k, if k % 2 == 0 { 30.0 } else { 3.0 }, 25.0);
    }
    assert_eq!((o.from, o.first, o.turned, o.turns, o.there, o.most), (1_000, 3_000, 6_039, 42, 3.0, 80.0));
    // a book whole from its first sight
    let mut o = StockOffers::default();
    o.note(500, 25.0, 25.0);
    assert_eq!((o.from, o.first, o.turned, o.turns), (500, 500, 500, 1));
    // a whole lot: all its shares, a float's dust apart; none at all while no lot is set
    assert!(StockOffers::whole(25.0, 25.0) && StockOffers::whole(24.9999999, 25.0) && StockOffers::whole(1e9, 25.0));
    assert!(!StockOffers::whole(24.999, 25.0) && !StockOffers::whole(0.0, 25.0));
    assert!(!StockOffers::whole(100.0, 0.0) && !StockOffers::whole(0.0, 0.0));
}

/// A record's stock numbers holding ``speed`` alone.
fn holding(speed: Obj) -> Obj {
    let mut st = Obj::new();
    st.insert("speed".into(), Value::Object(speed));
    st
}

#[test]
fn where_the_whole_lot_was_is_read_off_the_record() {
    let start = 1_000_000;
    let fresh = || StockSpeed {
        d_ms: Some(9),
        s_ms: Some(12),
        s_at: start - 7_780,
        look: start - 6_640,
        seen: start - 6_639,
        ..Default::default()
    };
    // Up: 10 shares from 100 s before, a whole lot 60 s before, gone 7.2 s before — the signal set by then —, back 6.3 s before
    let mut s = fresh();
    for (before, shares) in [(100_000, 10.0), (60_000, 40.0), (7_200, 10.0), (6_639, 10.0)] {
        s.offers[0].note(start - before, shares, 25.0);
    }
    // (Down: its own — whole all along)
    s.offers[1].note(start - 90_000, 300.0, 25.0);
    s.after = start - 6_300;
    let up = s.json("up", start, 25, 53);
    assert_eq!(
        Value::Object(up.clone()),
        json!({"d_ms": 9, "s_ms": 12, "s_at": 7780, "look_at": 6640, "seen_at": 6639, "from": 100000, "first": 60000, "turned": 7200,
               "after": 6300, "lot": 25, "cents": 53, "there": 10.0, "most": 40.0, "turns": 2})
    );
    assert_eq!(stock_lot(&holding(up.clone())), Some((StockLot::Gone { at: 7_200, late: true }, Some(6_300))));
    // the other side's, by the signal's side
    let down = s.json("down", start, 25, 53);
    assert_eq!((down.i("from"), down.i("first"), down.i("turned"), down.i("turns"), down.f("most")), (90_000, 90_000, 90_000, 1, 300.0));
    // (a whole lot there at the look: what came after it says nothing)
    assert_eq!(stock_lot(&holding(down)), Some((StockLot::There { came: 90_000 }, None)));
    // gone 9 s before, the signal set 7.78 s before: not set by then — and none after
    let mut s = fresh();
    for (before, shares) in [(60_000, 40.0), (9_000, 0.0), (6_639, 0.0)] {
        s.offers[0].note(start - before, shares, 25.0);
    }
    assert_eq!(stock_lot(&holding(s.json("up", start, 25, 53))), Some((StockLot::Gone { at: 9_000, late: false }, None)));
    // gone the very millisecond the signal was set: not after it
    let mut s = fresh();
    for (before, shares) in [(60_000, 40.0), (7_780, 0.0), (6_639, 0.0)] {
        s.offers[0].note(start - before, shares, 25.0);
    }
    assert_eq!(stock_lot(&holding(s.json("up", start, 25, 53))), Some((StockLot::Gone { at: 7_780, late: false }, None)));
    // never a whole lot: 12.5 shares at the most
    let mut s = fresh();
    for (before, shares) in [(230_000, 8.0), (30_000, 12.5), (6_639, 4.0)] {
        s.offers[0].note(start - before, shares, 25.0);
    }
    let never = s.json("up", start, 25, 53);
    assert!(!never.has("first") && !never.has("turned") && !never.has("after"), "{never:?}");
    assert_eq!(stock_lot(&holding(never)), Some((StockLot::Never { from: 230_000, most: 12.5 }, None)));
    // no look that had its book in hand, a book never watched, a record of before the speed record: nothing said
    let mut s = fresh();
    s.seen = 0;
    s.offers[0].note(start - 60_000, 40.0, 25.0);
    assert_eq!(stock_lot(&holding(s.json("up", start, 25, 53))), None);
    assert_eq!(stock_lot(&holding(fresh().json("up", start, 25, 53))), None);
    assert_eq!(stock_lot(&Obj::new()), None);
    // nothing timed, nothing watched: nothing written
    assert!(StockSpeed::default().json("up", start, 25, 53).is_empty());
}

#[test]
fn a_stock_signal_s_record_says_how_fast_its_steps_were_once_its_window_is_let_go() {
    run(async {
        let t0 = start();
        let r = avgo("paper", &[]).await;
        // its book from 100 s before the start: 30 shares at 53¢ — a whole lot of 25 from its first sight
        assert!(r.stream.held(STOCK_MID).is_none());
        offer(&r, 100_000, "30");
        at(&r, 57_000).await;
        at(&r, 7_800).await;
        offer(&r, 7_000, "31");
        at(&r, 6_640).await;
        assert_eq!(crate::rules::filled(&r.me.borrow().record(&avgo_slug(t0), Some("paper")).cloned().unwrap()), 25.0);
        // while its window is followed: nothing of it on the record, nor in the status
        assert!(!stock_of(&r, "paper").has("speed"));
        assert_eq!((line(&r, "· 速度"), line(&r, "· 整笔卖单在哪"), line(&r, "· 下单")), (String::new(), String::new(), String::new()));
        // (the batch's log says how long Binance took for it, the status with it)
        let row = r.me.borrow().stock_log.back().unwrap().arr("rows")[0].as_object().cloned().unwrap();
        assert!(matches!(row.i("d_ms"), 0..=200) && matches!(row.i("ms"), 0..=200) && row.has("d_ms") && row.has("ms"), "{row:?}");
        let batch = line(&r, "· 上一批");
        assert!(batch.contains("信号 AVGO 买涨（D +9.9、S +11.9 基点）｜读币安 K 线中位 "), "{batch}");
        assert!(batch.contains(" ms）、开场前 8 秒那次中位 ") && batch.ends_with(" ms）"), "{batch}");
        // (bought: a book after its look is not looked at)
        offer(&r, 6_300, "0");
        // let go at its last moment
        let_go(&r).await;
        let speed = speed_of(&r, "paper");
        assert!(matches!(speed.of("d_ms"), Some(ms) if (0.0..=200.0).contains(&ms)), "{speed:?}");
        assert!(matches!(speed.of("s_ms"), Some(ms) if (0.0..=200.0).contains(&ms)), "{speed:?}");
        assert!(!speed.has("book_ms"), "its book was in hand: {speed:?}");
        assert_eq!(
            timed(&speed),
            json!({"s_at": 7800, "look_at": 6640, "seen_at": 6640, "from": 100000, "first": 100000, "turned": 100000, "lot": 25,
                   "cents": 53, "there": 31.0, "most": 31.0, "turns": 1})
        );
        assert_eq!(stock_lot(&stock_of(&r, "paper")), Some((StockLot::There { came: 100_000 }, None)));
        // the status
        let said = line(&r, "· 速度");
        assert!(said.starts_with("· 速度（近 7 天 1 场信号有记录）：读币安 K 线中位 "), "{said}");
        assert!(
            said.ends_with(
                " ms）｜信号中位在开场前 7.80 秒定好｜看盘口 1 场：中位在开场前 6.64 秒，最晚的一场 6.64 秒（现在设的是 6.64 秒）｜盘口：看的时候已经在手里的 1 场"
            ),
            "{said}"
        );
        assert_eq!(
            line(&r, "· 整笔卖单在哪"),
            "· 整笔卖单在哪（近 7 天看过盘口的 1 场）：看的时候有 1 场（这些整笔中位在开场前 100 秒就挂上了）"
        );
        assert_eq!(line(&r, "· 下单"), "", "no real order");
        // (the look's moment as set now: said beside the looks made)
        set_to(&r, &[("RULE_GOLD", "off"), ("RULE_OIL", "off"), ("RULE_STOCK", "paper"), ("RULE_STOCK_AT_MS", "7400")]);
        assert!(line(&r, "· 速度").contains("最晚的一场 6.64 秒（现在设的是 7.40 秒）"), "{}", line(&r, "· 速度"));
    });
}

#[test]
fn a_whole_lot_gone_before_the_look_is_told_from_one_that_never_was() {
    run(async {
        // on offer from 60 s before — a lot to the share —, gone 7.2 s before — the signal set 7.8 s before —: the look finds
        // 10 shares
        let r = avgo("on", &[]).await;
        offer(&r, 90_000, "10");
        offer(&r, 60_000, "25");
        at(&r, 57_000).await;
        at(&r, 7_800).await;
        offer(&r, 7_200, "10");
        at(&r, 6_640).await;
        assert!(r.created().is_empty());
        assert!(stock_of(&r, "on").s("why").contains("只有 10 份，不够 25 份整笔"), "{:?}", stock_of(&r, "on"));
        // after its look a whole lot again, 6.3 s before (one look: not bought), more of it later — the first of them counts
        offer(&r, 6_300, "25");
        offer(&r, 6_100, "50");
        assert!(r.created().is_empty() && !r.me.borrow().track.is_empty());
        // let go by its own look once its last moment is past: a book pushed then
        offer(&r, 5_990, "60");
        assert!(r.me.borrow().track.is_empty(), "{:?}", r.me.borrow().track.keys().collect::<Vec<_>>());
        let speed = speed_of(&r, "on");
        assert_eq!(
            timed(&speed),
            json!({"s_at": 7800, "look_at": 6640, "seen_at": 6640, "from": 90000, "first": 60000, "turned": 7200, "after": 6300,
                   "lot": 25, "cents": 53, "there": 10.0, "most": 25.0, "turns": 2})
        );
        assert_eq!(stock_lot(&stock_of(&r, "on")), Some((StockLot::Gone { at: 7_200, late: true }, Some(6_300))));
        assert_eq!(
            line(&r, "· 整笔卖单在哪"),
            "· 整笔卖单在哪（近 7 天看过盘口的 1 场）：之前有、看之前没了 1 场（中位在开场前 7.20 秒没的；其中信号定好之后才没的 1 场，\
             定好之前就没了的 0 场）；没整笔的里面，看完之后才挂出来的 1 场"
        );
        assert_eq!(line(&r, "· 下单"), "", "no order went out");

        // gone 9 s before, ahead of the signal: no look of this rule's could have found it
        let r = avgo("on", &[]).await;
        offer(&r, 60_000, "40");
        at(&r, 57_000).await;
        offer(&r, 9_000, "0");
        at(&r, 7_800).await;
        at(&r, 6_640).await;
        assert!(stock_of(&r, "on").s("why").contains("盘口没有 ≤53¢ 的涨"), "{:?}", stock_of(&r, "on"));
        let_go(&r).await;
        assert_eq!(stock_lot(&stock_of(&r, "on")), Some((StockLot::Gone { at: 9_000, late: false }, None)));
        assert_eq!(
            line(&r, "· 整笔卖单在哪"),
            "· 整笔卖单在哪（近 7 天看过盘口的 1 场）：之前有、看之前没了 1 场（中位在开场前 9.00 秒没的；其中信号定好之后才没的 0 场，\
             定好之前就没了的 1 场）"
        );

        // never a whole lot: 12 shares at the most, the book watched from 2 minutes before
        let r = avgo("on", &[]).await;
        offer(&r, 120_000, "8");
        offer(&r, 30_000, "12");
        at(&r, 57_000).await;
        at(&r, 7_800).await;
        offer(&r, 7_000, "11.123456");
        at(&r, 6_640).await;
        // (more after its look, short of a lot still: nothing came)
        offer(&r, 6_300, "13");
        let_go(&r).await;
        // (the shares as the book has them, to the last digit)
        let speed = speed_of(&r, "on");
        assert_eq!((speed.f("there"), speed.f("most"), speed.has("after")), (11.123456, 12.0, false), "{speed:?}");
        assert_eq!(stock_lot(&stock_of(&r, "on")), Some((StockLot::Never { from: 120_000, most: 12.0 }, None)));
        assert_eq!(
            line(&r, "· 整笔卖单在哪"),
            "· 整笔卖单在哪（近 7 天看过盘口的 1 场）：从头到尾没有过 1 场（中位从开场前 120 秒看起，最多的时候中位 12 份）"
        );
    });
}

#[test]
fn a_down_signal_s_record_is_of_the_down_shares_on_offer() {
    run(async {
        // Binance the other way (D −10, S −12): Down — for sale where Up is bid: a bid of 48¢ is Down at 52¢
        let r = avgo_on("paper", &[], 99.9, 99.88).await;
        r.clock.set(start() - 80_000);
        r.push(STOCK_MID, next_book(&[("0.52", "5")], &[("0.48", "30"), ("0.40", "500")]));
        at(&r, 57_000).await;
        at(&r, 7_800).await;
        assert_eq!(stock_win(&r).borrow().chosen, "down");
        // 6.9 s before: the bid at 48¢ down to 7 shares — no whole lot of Down at 53¢ or under; Up's asks grow, which is not its side
        r.clock.set(start() - 6_900);
        r.push(STOCK_MID, next_book(&[("0.52", "90")], &[("0.48", "7"), ("0.40", "500")]));
        at(&r, 6_640).await;
        assert!(stock_of(&r, "paper").s("why").contains("只有 7 份，不够 25 份整笔"), "{:?}", stock_of(&r, "paper"));
        // after its look: more of Up — not its side —, then a whole lot of Down again
        r.clock.set(start() - 6_300);
        r.push(STOCK_MID, next_book(&[("0.52", "95")], &[("0.48", "7"), ("0.40", "500")]));
        assert_eq!(stock_win(&r).borrow().speed.after, 0);
        r.clock.set(start() - 6_200);
        r.push(STOCK_MID, next_book(&[("0.52", "95")], &[("0.47", "26"), ("0.40", "500")]));
        let_go(&r).await;
        assert_eq!(
            timed(&speed_of(&r, "paper")),
            json!({"s_at": 7800, "look_at": 6640, "seen_at": 6640, "from": 80000, "first": 80000, "turned": 6900, "after": 6200,
                   "lot": 25, "cents": 53, "there": 7.0, "most": 30.0, "turns": 2})
        );
        assert_eq!(stock_lot(&stock_of(&r, "paper")), Some((StockLot::Gone { at: 6_900, late: true }, Some(6_200))));
    });
}

#[test]
fn a_signal_never_looked_at_keeps_its_timings_and_says_nothing_of_the_lots() {
    run(async {
        // a Down signal RULE_STOCK_SIDES leaves out: recorded, no look
        let r = avgo_on("on", &[("RULE_STOCK_SIDES", "up")], 99.9, 99.88).await;
        r.clock.set(start() - 80_000);
        r.push(STOCK_MID, next_book(&[], &[("0.48", "30")]));
        at(&r, 57_000).await;
        at(&r, 7_800).await;
        at(&r, 6_640).await;
        offer(&r, 6_300, "40");
        let_go(&r).await;
        let st = stock_of(&r, "on");
        assert!(st.s("why").contains("RULE_STOCK_SIDES 不买这边") && !st.t("looked"), "{st:?}");
        // (its side's shares all the same: Down's)
        assert_eq!(
            timed(&speed_of(&r, "on")),
            json!({"s_at": 7800, "from": 80000, "first": 80000, "turned": 6300, "lot": 25, "cents": 53, "there": 0.0, "most": 30.0,
                   "turns": 2})
        );
        assert_eq!(stock_lot(&st), None);
        let said = line(&r, "· 速度");
        assert!(said.starts_with("· 速度（近 7 天 1 场信号有记录）：读币安 K 线中位 "), "{said}");
        assert!(said.ends_with(" ms）｜信号中位在开场前 7.80 秒定好"), "no look, no book: {said}");
        assert_eq!(line(&r, "· 整笔卖单在哪"), "");

        // a window let go ahead of its look — the settings follow its stock no more —: what it had by then
        let r = avgo("on", &[]).await;
        offer(&r, 60_000, "40");
        at(&r, 57_000).await;
        at(&r, 7_800).await;
        r.clock.set(start() - 7_500);
        set_to(&r, &[("RULE_GOLD", "off"), ("RULE_OIL", "off"), ("RULE_STOCK", "on"), ("RULE_STOCK_SYMBOLS", "MU")]);
        flow::turn(&r.me).await;
        assert!(!r.me.borrow().track.contains_key(&avgo_slug(start())));
        let st = stock_of(&r, "on");
        assert!(st.s("why").contains("看盘口前设置改了"), "{st:?}");
        assert_eq!(
            timed(&speed_of(&r, "on")),
            json!({"s_at": 7800, "from": 60000, "first": 60000, "turned": 60000, "lot": 25, "cents": 53, "there": 40.0, "most": 40.0,
                   "turns": 1})
        );

        // a window without a signal (D under its threshold, nothing asked for 8 s before): no record, nothing kept; its batch's
        // log says how long the minutes took
        let r = avgo_on("on", &[], 100.0, 100.0).await;
        offer(&r, 60_000, "40");
        at(&r, 57_000).await;
        at(&r, 7_800).await;
        let w = stock_win(&r);
        let_go(&r).await;
        assert!(r.me.borrow().record(&avgo_slug(start()), None).is_none());
        assert!(!w.borrow().stock.as_ref().unwrap().has("speed"));
        let row = r.me.borrow().stock_log.back().unwrap().arr("rows")[0].as_object().cloned().unwrap();
        assert!(row.has("d_ms") && !row.has("ms"), "{row:?}");
        let batch = line(&r, "· 上一批");
        assert!(batch.contains("都没到门槛｜读币安 K 线中位 ") && batch.ends_with(" ms）") && !batch.contains("开场前 8 秒那次"), "{batch}");
        assert_eq!(line(&r, "· 速度"), "");
    });
}

#[test]
fn a_look_that_reads_its_book_itself_says_how_long_that_took() {
    run(async {
        // no book in hand at its moment (what the read that keeps a connection ready brought, an empty one, gone again): the
        // look reads it, 50 ms on its way (100 ms off the rig's clock)
        let r = avgo("paper", &[]).await;
        at(&r, 57_000).await;
        at(&r, 7_800).await;
        r.stream.books.borrow_mut().remove(STOCK_MID);
        assert!(r.stream.held(STOCK_MID).is_none());
        r.api.books.borrow_mut().insert(STOCK_MID.into(), book(&[("0.52", "40")], &[]));
        r.api.slow.borrow_mut().push(("/markets/77031/orderbook", 0.05));
        r.api.book_ms.set(100);
        at(&r, 6_640).await;
        assert_eq!(crate::rules::filled(&r.me.borrow().record(&avgo_slug(start()), Some("paper")).cloned().unwrap()), 25.0);
        let_go(&r).await;
        let speed = speed_of(&r, "paper");
        assert!(matches!(speed.of("book_ms"), Some(ms) if (45.0..=900.0).contains(&ms)), "{speed:?}");
        // (its book watched from 57 s before — an empty one, what that read brought —: the whole lot's first sight is the look's
        // own read)
        assert_eq!(
            timed(&speed),
            json!({"s_at": 7800, "look_at": 6640, "seen_at": 6540, "from": 57000, "first": 6540, "turned": 6540, "lot": 25, "cents": 53,
                   "there": 40.0, "most": 40.0, "turns": 1})
        );
        assert_eq!(stock_lot(&stock_of(&r, "paper")), Some((StockLot::There { came: 6_540 }, None)));
        let said = line(&r, "· 速度");
        assert!(said.contains("（现在设的是 6.64 秒）｜盘口：当场去读的 1 场（中位 ") && said.ends_with(" ms）"), "{said}");
        assert!(!said.contains("已经在手里的"), "{said}");

        // the look's own read brings 10 shares — its book's first with any —: no whole lot, there or ever
        let r = avgo("on", &[]).await;
        at(&r, 57_000).await;
        at(&r, 7_800).await;
        r.stream.books.borrow_mut().remove(STOCK_MID);
        r.api.books.borrow_mut().insert(STOCK_MID.into(), book(&[("0.53", "10")], &[]));
        at(&r, 6_640).await;
        assert!(r.created().is_empty());
        let_go(&r).await;
        assert_eq!(stock_lot(&stock_of(&r, "on")), Some((StockLot::Never { from: 57_000, most: 10.0 }, None)));

        // every read failing to its last moment: a look made, no book — said so, and nothing of the lots
        let r = avgo("on", &[]).await;
        at(&r, 57_000).await;
        at(&r, 7_800).await;
        r.stream.books.borrow_mut().remove(STOCK_MID);
        r.api.fail.borrow_mut().insert("book");
        r.api.book_ms.set(100);
        at(&r, 6_640).await;
        assert!(stock_of(&r, "on").s("why").starts_with("盘口没读到（"), "{:?}", stock_of(&r, "on"));
        let_go(&r).await;
        assert_eq!(
            timed(&speed_of(&r, "on")),
            json!({"s_at": 7800, "look_at": 6640, "from": 57000, "lot": 25, "cents": 53, "there": 0.0, "most": 0.0, "turns": 0})
        );
        assert_eq!(stock_lot(&stock_of(&r, "on")), None);
        // (how long its reads took kept all the same)
        assert!(speed_of(&r, "on").has("book_ms"), "{:?}", speed_of(&r, "on"));
        assert!(line(&r, "· 速度").ends_with("（现在设的是 6.64 秒）｜盘口：没读到的 1 场"), "{}", line(&r, "· 速度"));
        assert_eq!(line(&r, "· 整笔卖单在哪"), "");

        // every read failing, the window let go while the last of them is out: how long they took on the record written
        // then, all the same
        let r = avgo("on", &[]).await;
        at(&r, 57_000).await;
        at(&r, 7_800).await;
        r.stream.books.borrow_mut().remove(STOCK_MID);
        r.api.fail.borrow_mut().insert("book");
        r.api.slow.borrow_mut().push(("/markets/77031/orderbook", 0.05));
        let leaves = async {
            crate::sync::sleep(0.02).await;
            let_go(&r).await;
            assert!(r.me.borrow().track.is_empty());
            let speed = speed_of(&r, "on");
            assert!(speed.i("look_at") == 6_640 && !speed.has("book_ms"), "its read still out: {speed:?}");
        };
        futures_util::future::join(at(&r, 6_640), leaves).await;
        let (st, speed) = (stock_of(&r, "on"), speed_of(&r, "on"));
        assert!(st.s("why").starts_with("盘口没读到（"), "{st:?}");
        assert!(speed.i("book_ms") >= 45 && !speed.has("seen_at"), "{speed:?}");
        assert!(line(&r, "· 速度").ends_with("（现在设的是 6.64 秒）｜盘口：没读到的 1 场"), "{}", line(&r, "· 速度"));

        // the settings changed under its signal — Up bought no more —: its look turned away before its book, nothing read
        let r = avgo("on", &[]).await;
        offer(&r, 60_000, "40");
        at(&r, 57_000).await;
        at(&r, 7_800).await;
        r.clock.set(start() - 7_000);
        let now = [("RULE_STOCK", "on"), ("RULE_STOCK_SYMBOLS", "AVGO"), ("RULE_STOCK_JUDGE", "ds"), ("RULE_STOCK_SIDES", "down")];
        set_to(&r, &[&[("RULE_GOLD", "off"), ("RULE_OIL", "off")][..], &now[..]].concat());
        at(&r, 6_640).await;
        assert!(stock_of(&r, "on").s("why").ends_with("这一场不买") && r.created().is_empty(), "{:?}", stock_of(&r, "on"));
        let_go(&r).await;
        let speed = speed_of(&r, "on");
        assert_eq!(
            timed(&speed),
            json!({"s_at": 7800, "look_at": 6640, "from": 60000, "first": 60000, "turned": 60000, "lot": 25, "cents": 53,
                   "there": 40.0, "most": 40.0, "turns": 1})
        );
        assert!(!speed.has("book_ms") && stock_lot(&stock_of(&r, "on")).is_none(), "{speed:?}");
        assert!(line(&r, "· 速度").ends_with("（现在设的是 6.64 秒）｜盘口：设置改了没读的 1 场"), "{}", line(&r, "· 速度"));
    });
}

#[test]
fn a_window_let_go_while_its_look_reads_its_book_has_that_look_on_its_record_too() {
    run(async {
        let (t0, slug) = (start(), avgo_slug(start()));
        let r = avgo("on", &[]).await;
        offer(&r, 60_000, "10");
        at(&r, 57_000).await;
        at(&r, 7_800).await;
        // its look begun, its read of the book out; the window let go meanwhile: the record as far as it goes
        let w = stock_win(&r);
        w.borrow_mut().speed.look = t0 - 6_640;
        r.me.borrow_mut().stock_out(&slug, &w);
        assert_eq!(
            timed(&speed_of(&r, "on")),
            json!({"s_at": 7800, "look_at": 6640, "from": 60000, "lot": 25, "cents": 53, "there": 10.0, "most": 10.0, "turns": 0})
        );
        // the read back 540 ms later with 40 shares: its moment, its read and its book on the record all the same
        r.me.borrow_mut().stock_found(&slug, &mut w.borrow_mut(), Some(dec("0.53")), dec("40"), t0 - 6_100, Some(540));
        assert_eq!(
            Value::Object(speed_of(&r, "on")).get("book_ms").cloned().zip(Some(timed(&speed_of(&r, "on")))),
            Some((
                json!(540),
                json!({"s_at": 7800, "look_at": 6640, "seen_at": 6100, "from": 60000, "first": 6100, "turned": 6100, "lot": 25,
                       "cents": 53, "there": 40.0, "most": 40.0, "turns": 1})
            ))
        );
        assert_eq!((stock_of(&r, "on").f("ask"), stock_of(&r, "on").f("depth")), (53.0, 40.0));

        // a window still followed: its look's numbers wait for its letting go (nothing of them on the record before)
        let r = avgo("on", &[]).await;
        offer(&r, 60_000, "10");
        at(&r, 57_000).await;
        at(&r, 7_800).await;
        at(&r, 6_640).await;
        let w = stock_win(&r);
        assert!(!stock_of(&r, "on").has("speed") && stock_of(&r, "on").f("depth") == 10.0);
        assert_eq!((w.borrow().speed.look, w.borrow().speed.seen, w.borrow().speed.after), (t0 - 6_640, t0 - 6_640, 0));
        // a look made again (the settings changed under the first): what comes after it is counted from it
        offer(&r, 6_500, "40");
        assert_eq!(w.borrow().speed.after, t0 - 6_500);
        r.me.borrow_mut().stock_found(&slug, &mut w.borrow_mut(), Some(dec("0.53")), dec("10"), t0 - 6_400, None);
        assert_eq!((w.borrow().speed.seen, w.borrow().speed.after), (t0 - 6_400, 0));
        offer(&r, 6_300, "45");
        offer(&r, 6_200, "50");
        assert_eq!(w.borrow().speed.after, t0 - 6_300, "the first whole lot after the look, not the latest");
        // (a window of another rule, or one without a signal: nothing to write)
        let other = r.me.borrow_mut().new_win("gold_shut", t0);
        r.me.borrow_mut().stock_out(&slug_of(t0), &other);
        assert!(other.borrow().stock.is_none());

        // a Down signal's look: its own book is of the Down shares
        let r = avgo_on("on", &[], 99.9, 99.88).await;
        r.clock.set(t0 - 60_000);
        r.push(STOCK_MID, next_book(&[("0.53", "80")], &[("0.47", "10")]));
        at(&r, 57_000).await;
        at(&r, 7_800).await;
        let w = stock_win(&r);
        w.borrow_mut().speed.look = t0 - 6_640;
        r.me.borrow_mut().stock_out(&slug, &w);
        r.me.borrow_mut().stock_found(&slug, &mut w.borrow_mut(), Some(dec("0.53")), dec("40"), t0 - 6_100, Some(540));
        let speed = speed_of(&r, "on");
        assert_eq!((speed.f("there"), speed.f("most"), speed.i("first"), speed.i("turns")), (40.0, 40.0, 6_100, 1), "{speed:?}");
        assert_eq!(w.borrow().speed.offers[0].there, 80.0, "Up's own, as its last book left it");

        // a signal nothing was timed for (set by hand: no read, no book): no speed record at all
        let r = avgo("on", &[]).await;
        let w = stock_win(&r);
        {
            let mut b = w.borrow_mut();
            b.chosen = "up";
            b.stock = json!({"side": "up", "why": ""}).as_object().cloned();
        }
        r.me.borrow_mut().stock_record(&slug, &w.borrow());
        r.me.borrow_mut().stock_out(&slug, &w);
        assert!(stock_of(&r, "on").has("side") && !stock_of(&r, "on").has("speed"), "{:?}", stock_of(&r, "on"));
    });
}

/// stock_feed()'s Binance with an Up signal, its answers held back: ``wait`` seconds for the minutes (the read of 57 s before
/// the start) when ``minutes``, else for the last trade (the read of 8 s before it); the other read is answered at once.
fn slow_feed(start: i64, minutes: bool, wait: f64) -> Rc<crate::index::IndexFeed> {
    let (feed, _) = stock_feed(start, 100.1, 100.12);
    let quick = feed.getter.borrow().clone().expect("stock_feed()'s getter");
    let slow: crate::index::Getter = Rc::new(move |path: String, params: Vec<(String, String)>| {
        let held = if (path == "aggTrades") != minutes { wait } else { 0.0 };
        let answer = quick(path, params);
        Box::pin(async move {
            crate::sync::sleep(held).await;
            answer.await
        })
    });
    *feed.getter.borrow_mut() = Some(slow);
    feed
}

#[test]
fn how_long_binance_took_is_measured_read_by_read() {
    run(async {
        // (each read slow in its turn, the other answered at once: a time under the wrong name, or one in the other's place,
        // falls short. Lower bounds alone — a loaded machine only adds)
        let t0 = start();
        for minutes in [true, false] {
            let r = stock_rig(t0, slow_feed(t0, minutes, 0.12), &[("RULE_STOCK", "paper")]).await;
            offer(&r, 60_000, "40");
            at(&r, 57_000).await;
            at(&r, 7_800).await;
            assert_eq!(stock_win(&r).borrow().chosen, "up", "{}", stock_word(&r));
            let speed = stock_win(&r).borrow().speed.clone();
            let (d, s) = (speed.d_ms.expect("the minutes' read timed"), speed.s_ms.expect("the last trade's read timed"));
            assert!(if minutes { d >= 115 } else { s >= 115 }, "minutes slow: {minutes} — {speed:?}");
            // the batch's row says the same, and its status line sums them
            let row = r.me.borrow().stock_log.back().unwrap().arr("rows")[0].as_object().cloned().unwrap();
            assert_eq!((row.i("d_ms"), row.i("ms")), (d, s), "{row:?}");
            let batch = line(&r, "· 上一批");
            assert!(batch.ends_with(&format!("｜读币安 K 线中位 {d} ms（最慢 {d} ms）、开场前 8 秒那次中位 {s} ms（最慢 {s} ms）")), "{batch}");
            // … and its record, once its window is let go
            at(&r, 6_640).await;
            let_go(&r).await;
            let kept = speed_of(&r, "paper");
            assert_eq!((kept.i("d_ms"), kept.i("s_ms")), (d, s));
        }
    });
}

/// The record of a US stock signal ``days`` back and ``n`` windows on, made from ``like``: ``speed`` its speed record, ``orders``
/// its orders — each (sent, its look begun, answered: ms before the start, 0: not at all; shares filled).
fn made(like: &Obj, days: i64, n: i64, speed: Value, orders: &[(i64, i64, i64, f64)]) -> (String, Obj) {
    let begins = start() - days * crate::util::DAY_MS - n * 900_000;
    let mut rec = like.clone();
    rec.insert("start_ms".into(), json!(begins));
    rec.insert("slug".into(), json!(avgo_slug(begins)));
    let mut st = like.obj("stock").cloned().unwrap_or_default();
    st.shift_remove("speed");
    if !speed.is_null() {
        st.insert("speed".into(), speed);
    }
    rec.insert("stock".into(), Value::Object(st));
    let rows: Vec<Value> = orders
        .iter()
        .map(|(sent, look, answered, filled)| {
            let mut order = json!({"filled": filled, "price": 0.53, "shares": 25.0});
            for (k, before) in [("sent_wall", sent), ("look_wall", look), ("answered_wall", answered)] {
                if *before != 0 {
                    order[k] = json!(begins - before);
                }
            }
            order
        })
        .collect();
    rec.insert("orders".into(), Value::Array(rows));
    (rid(&avgo_slug(begins), &like.s("mode")), rec)
}

#[test]
fn the_status_sums_the_week_s_speed_records() {
    run(async {
        // one signal's record as the taker makes it, real orders on
        let r = avgo("on", &[]).await;
        at(&r, 57_000).await;
        at(&r, 7_800).await;
        let_go(&r).await;
        let like = r.me.borrow_mut().recs.shift_remove(&rid(&avgo_slug(start()), "on")).unwrap();
        assert!(r.me.borrow().recs.is_empty());
        let lot = |more: Value| -> Value {
            let mut speed = json!({"d_ms": 9, "s_ms": 11, "s_at": 7780, "look_at": 6640, "seen_at": 6640, "lot": 25, "cents": 53});
            speed.as_object_mut().unwrap().extend(more.as_object().cloned().unwrap());
            speed
        };
        let recs = vec![
            // a whole lot at the look, there since 30 s and 9.98 s before (not since its first coming); one bought by a real
            // order, one not filled
            made(&like, 0, 1, lot(json!({"from": 230000, "first": 100000, "turned": 30000, "there": 40.0, "most": 40.0, "turns": 3})),
                 &[(6_630, 6_632, 6_577, 25.0)]),
            made(&like, 1, 2, lot(json!({"from": 200000, "first": 90000, "turned": 9980, "there": 26.0, "most": 80.0, "turns": 3,
                                         "d_ms": 30, "s_ms": 64, "s_at": 7750, "look_at": 6610, "seen_at": 6598, "book_ms": 12})),
                 &[(6_600, 6_603, 6_540, 0.0)]),
            // never one: 12.5 and 4 shares at the most, watched from 30 s and 10 s before; an order of theirs that never left,
            // one out with no answer
            made(&like, 2, 3, lot(json!({"from": 30000, "there": 3.0, "most": 12.5, "turns": 0, "d_ms": 8, "s_ms": 10, "s_at": 7790})),
                 &[(0, 6_640, 0, 0.0)]),
            made(&like, 2, 4, lot(json!({"from": 10000, "there": 0.0, "most": 4.0, "turns": 0, "after": 6200})),
                 &[(6_620, 0, 0, 0.0)]),
            // gone before the look: 7.2 s and 6.9 s before (the signal set by then), 9 s before (not yet)
            made(&like, 3, 5, lot(json!({"from": 230000, "first": 60000, "turned": 7200, "there": 10.0, "most": 40.0, "turns": 2,
                                         "after": 6300})), &[]),
            made(&like, 3, 6, lot(json!({"from": 230000, "first": 60000, "turned": 6900, "there": 0.0, "most": 40.0, "turns": 4})), &[]),
            made(&like, 6, 7, lot(json!({"from": 230000, "first": 60000, "turned": 9000, "there": 24.0, "most": 40.0, "turns": 2})),
                 &[(6_628, 6_629, 6_579, 25.0)]),
            // a look whose reads of the book failed (their time is no read's), one the settings turned away; a signal never
            // looked at; a record of before the speed record; one 8 days old
            made(&like, 4, 8, json!({"d_ms": 9, "s_ms": 11, "s_at": 7780, "look_at": 6639, "book_ms": 640}), &[]),
            made(&like, 4, 12, json!({"d_ms": 9, "s_ms": 11, "s_at": 7780, "look_at": 6640}), &[]),
            made(&like, 4, 9, json!({"d_ms": 9, "s_ms": 11, "s_at": 7780, "from": 230000, "lot": 25, "cents": 53, "there": 0.0,
                                     "most": 0.0, "turns": 0}), &[]),
            made(&like, 5, 10, Value::Null, &[(6_000, 6_001, 5_000, 25.0)]),
            made(&like, 8, 11, lot(json!({"from": 1000, "first": 1000, "turned": 1000, "there": 99.0, "most": 99.0, "turns": 1,
                                          "d_ms": 5000, "s_ms": 5000})), &[(1, 2, 0, 25.0)]),
        ];
        let keys: Vec<String> = recs.iter().map(|(key, _)| key.clone()).collect();
        for (key, rec) in recs {
            r.me.borrow_mut().recs.insert(key, rec);
        }
        assert_eq!(
            line(&r, "· 速度"),
            "· 速度（近 7 天 10 场信号有记录）：读币安 K 线中位 9 ms（最慢 30 ms）、开场前 8 秒那次中位 11 ms（最慢 64 ms）｜信号中位在开场前 7.78 秒定好｜\
             看盘口 9 场：中位在开场前 6.64 秒，最晚的一场 6.61 秒（现在设的是 6.64 秒）｜盘口：看的时候已经在手里的 6 场，当场去读的 1 场\
             （中位 12 ms、最慢 12 ms），没读到的 1 场，设置改了没读的 1 场"
        );
        assert_eq!(
            line(&r, "· 整笔卖单在哪"),
            "· 整笔卖单在哪（近 7 天看过盘口的 7 场）：看的时候有 2 场（这些整笔中位在开场前 19.99 秒就挂上了）；从头到尾没有过 2 场\
             （中位从开场前 20 秒看起，最多的时候中位 8.2 份）；之前有、看之前没了 3 场（中位在开场前 7.20 秒没的；其中信号定好之后才没的 2 场，\
             定好之前就没了的 1 场）；没整笔的里面，看完之后才挂出来的 2 场"
        );
        // the real orders of the week, with or without a speed record: when they left, how long after their look began, the
        // round trips, those that bought
        assert_eq!(
            line(&r, "· 下单"),
            "· 下单（近 7 天真实 5 张）：中位在开场前 6.62 秒发出，从看盘口到发出中位 1.5 ms，往返中位 56.5 ms、最慢 1000 ms，成交 3 张"
        );
        // recorded only — an order that never left for Predict —: no such line
        for key in &keys {
            let mut t = r.me.borrow_mut();
            let rec = t.recs.get_mut(key).unwrap();
            rec.insert("mode".into(), json!("paper"));
            for order in rec.get_mut("orders").and_then(Value::as_array_mut).into_iter().flatten() {
                order.as_object_mut().unwrap().shift_remove("sent_wall");
                order["paper"] = json!(true);
            }
        }
        assert_eq!(line(&r, "· 下单"), "");
        assert!(line(&r, "· 速度").starts_with("· 速度（近 7 天 10 场信号有记录）"));
    });
}

#[test]
fn the_speed_record_is_written_to_the_store_with_its_record() {
    run(async {
        // (the folder left behind, as the other stores of the tests are: their writers end in their own time)
        let (t0, (_dir, path)) = (start(), store_at("stock-speed"));
        let pairs =
            [("RULE_GOLD", "off"), ("RULE_OIL", "off"), ("RULE_STOCK_SYMBOLS", "AVGO"), ("RULE_STOCK_JUDGE", "ds"), ("RULE_STOCK", "on")];
        let feed = stock_feed(t0, 100.1, 100.12).0;
        let r = rig_full(t0 - 3 * 60_000, Store::open(&path).unwrap(), FakePredict::new(), &pairs, Some(feed));
        {
            let mut t = r.me.borrow_mut();
            let now = t.now();
            t.plan(now);
            t.planned_ms = now;
        }
        r.api.list(STOCK_MID, &avgo_slug(t0), "OPEN");
        flow::turn(&r.me).await;
        offer(&r, 60_000, "10");
        at(&r, 57_000).await;
        at(&r, 7_800).await;
        at(&r, 6_640).await;
        // its record written as its look left it; let go: written again, the speed record on it
        assert!(r.me.borrow().store.flush(10.0));
        let saves = r.me.borrow().store.waiting().1;
        let_go(&r).await;
        assert_eq!(r.me.borrow().store.waiting().1, saves + 1);
        assert!(r.me.borrow().store.flush(10.0));
        let speed = speed_of(&r, "on");
        assert_eq!((speed.i("look_at"), speed.i("seen_at"), speed.f("there")), (6_640, 6_640, 10.0));
        let mut store = Store::open(&path).unwrap();
        let key = format!("{}{}", crate::rules::PREFIX, rid(&avgo_slug(t0), "on"));
        let kept = store.take_prefix(&key).into_iter().next().map(|(_, rec)| rec["stock"]["speed"].clone());
        assert_eq!(kept, Some(Value::Object(speed)));
    });
}

/// How long a US stock window's looks take, a book of 40 levels a side in hand: those that buy nothing — before its signal,
/// and after it ahead of its moment (each notes what the book holds: Taker::stock_watch) — and the one look that takes its
/// book (recorded only: nothing signed). `cargo test --release bench_the_stock_looks -- --ignored --nocapture`.
#[test]
#[ignore]
fn bench_the_stock_looks() {
    fn refs(levels: &[(String, String)]) -> Vec<(&str, &str)> {
        levels.iter().map(|(p, q)| (p.as_str(), q.as_str())).collect()
    }
    run(async {
        let (t0, slug) = (start(), avgo_slug(start()));
        let asks: Vec<(String, String)> = (0..40).map(|i| (format!("0.{}", 53 + i), "30".to_string())).collect();
        let bids: Vec<(String, String)> = (0..40).map(|i| (format!("0.{}", 52 - i), "30".to_string())).collect();
        let made = || async {
            let r = stock_rig(t0, stock_feed(t0, 100.1, 100.12).0, &[("RULE_STOCK", "paper")]).await;
            r.clock.set(t0 - 57_000);
            stock_steps(&r).await;
            r.clock.set(t0 - 30_000);
            r.push(STOCK_MID, next_book(&refs(&asks), &refs(&bids)));
            r
        };
        let r = made().await;
        let w = stock_win(&r);
        let n = 20_000;
        let mut said = vec![];
        for (what, before) in [("before its signal", 30_000), ("its signal set, ahead of its moment", 7_500)] {
            if before == 7_500 {
                r.clock.set(t0 - 7_800);
                stock_steps(&r).await;
            }
            r.clock.set(t0 - before);
            w.borrow_mut().word.clear();
            let began = std::time::Instant::now();
            for _ in 0..n {
                w.borrow_mut().look_ms = 0; // (due again: Taker::due)
                let _ = std::hint::black_box(crate::taker::look::look(&r.me, &slug, &w).await);
            }
            let took = began.elapsed().as_secs_f64() / n as f64 * 1e9;
            assert!(!w.borrow().word.is_empty(), "the looks came to the stock rule's part");
            said.push(format!("{what}: {took:.0} ns"));
        }
        assert_eq!(w.borrow().chosen, "up");
        // the one look: a window of its own each time
        let mut took = vec![];
        for _ in 0..300 {
            let r = made().await;
            r.clock.set(t0 - 7_800);
            stock_steps(&r).await;
            r.clock.set(t0 - 6_640);
            let w = stock_win(&r);
            w.borrow_mut().look_ms = 0;
            let began = std::time::Instant::now();
            let _ = std::hint::black_box(crate::taker::look::look(&r.me, &slug, &w).await);
            took.push(began.elapsed().as_secs_f64() * 1e6);
            assert!(w.borrow().stock.as_ref().is_some_and(|st| st.t("looked")), "the one look made");
        }
        took.sort_by(f64::total_cmp);
        eprintln!("{}; the one look: median {:.1} µs, fastest {:.1} µs (300 windows)", said.join("; "), took[150], took[0]);
    });
}

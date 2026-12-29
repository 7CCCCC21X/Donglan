//! Predict's word of the pre-sent orders coming late (12-24 02:00: 1.5 s where 0.3 s is the usual): they leave evenly through
//! the wait; the race's line and the status say how long the word took; an order held back for it says so.
use super::*;

/// The turns of the pre-sent orders' clock from now for ``ms``, one every 10 ms — the wallet's events due at each handed over
/// first —: when each order left, ms from the first turn.
async fn left_at(r: &Rig, ms: i64) -> Vec<i64> {
    let (from, mut out) = (r.clock.get(), vec![]);
    let mut sent = r.created().len();
    loop {
        r.api.trip();
        presend_turn(r).await;
        let now = r.created().len();
        out.extend(std::iter::repeat_n(r.clock.get() - from, now - sent));
        sent = now;
        if r.clock.get() - from >= ms {
            return out;
        }
        r.advance(10);
    }
}

/// Predict's word of a pre-sent order that meets nothing comes ``ms`` after it is taken (the stand-in holds it its speed bump,
/// its event 9 ms on).
fn word_after(r: &Rig, ms: i64) {
    r.api.bump_ms.set(ms - 9);
}

/// Three orders of 50 at once (the rule's 50 shares and 100 more), one due every 50 ms.
const THREE: [(&str, &str); 3] = [("RULE_PRESEND_SHARES", "50"), ("RULE_PRESEND_PART", "3"), ("RULE_PRESEND_OVER_SHARES", "100")];

fn told(r: &Rig) -> Value {
    part(r, "presend_told")
}

/// One of the window's real record's counts of its pre-sent orders' waits (null without it).
fn part(r: &Rig, name: &str) -> Value {
    r.me.borrow().record(&slug_of(start()), Some("on")).and_then(|rec| rec.get(name).cloned()).unwrap_or(Value::Null)
}

fn race(r: &Rig) -> String {
    let t = r.me.borrow();
    let rows = crate::rules::races(&t.recs, "on", 0);
    rows.first().map(crate::rules::race_text).unwrap_or_default()
}

#[test]
fn with_predict_s_word_on_time_the_pre_sent_orders_go_at_the_interval_set_as_ever() {
    run(async {
        // the word 259 ms after each: three leave 50 ms apart, the next as each of them is told — no pace but the one set
        let r = presend_rig(2_000, &THREE).await;
        assert_eq!(left_at(&r, 640).await, [0, 50, 100, 260, 310, 360, 520, 570, 620], "{}", r.word());
        assert!(!r.word().contains("匀开发"), "{}", r.word());
        assert_eq!(told(&r), json!([6, 259, 259]));
        // (where each wait went, by the stand-in's stamps: the order taken 1 ms after it left, decided 250 ms on — its
        // speed bump —, the word 8 ms on its way; the rest of the 259 beside those 250: the 9 ms of the two ways)
        assert_eq!((part(&r, "presend_parts"), part(&r, "presend_bump")), (json!([6, 251, 8]), json!([6, 250, 9])));
        let text = race(&r);
        let said = "没碰到卖单（Predict 撤了，没花钱），撤单消息中位 259 ms［各段中位：发出→Predict 出结果 251 ms（收下→出结果 250 ms）、出结果→送到 8 ms］｜";
        assert!(text.contains(said), "{text}");
        assert!(!text.contains("⚠️"), "{text}");
        let t = r.me.borrow();
        assert_eq!(t.presend_slow_text(t.now()), "");
        assert!(!t.status().contains("撤单消息来得慢"));
    });
}

#[test]
fn pre_sent_orders_leave_evenly_once_predict_s_word_of_them_comes_late() {
    run(async {
        // 1.5 s a word, three at once: the first three leave as ever (nothing says yet that the word is late) — and from the
        // first word on one every 500 ms, not three within 100 ms and none for the 1 400 ms after them
        let r = presend_rig(2_000, &THREE).await;
        word_after(&r, 1_500);
        let left = left_at(&r, 4_000).await;
        assert_eq!(left, [0, 50, 100, 1_500, 2_000, 2_500, 3_000, 3_500, 4_000], "{}", r.word());
        assert!(r.word().contains("｜撤单消息慢（发出后 1500 ms 才收到），预发单匀开发：约每 500 ms 一张"), "{}", r.word());
        assert!(!r.word().contains("Predict 的撤单消息慢"), "not named as Predict's alone: {}", r.word());
        assert_eq!(r.me.borrow().record(&slug_of(start()), Some("on")).map(held), Some(150.0), "three on their way, never more");
        // the record: how many were told, the median and the longest wait — on the race's line, and in the status for a day
        assert_eq!(told(&r), json!([6, 1_500, 1_500]));
        // (and where each wait went, by the stand-in's own stamps: it took each order 1 ms after it left, decided 1 491 ms
        // later, and its word was 8 ms on the way — the 9 ms of the two ways the rest of each wait)
        assert_eq!((part(&r, "presend_parts"), part(&r, "presend_bump")), (json!([6, 1_492, 8]), json!([6, 1_491, 9])));
        let split = "［各段中位：发出→Predict 出结果 1492 ms（收下→出结果 1491 ms）、出结果→送到 8 ms］";
        let text = race(&r);
        assert!(
            text.contains(&format!(
                "，撤单消息中位 1500 ms、最长 1500 ms{split} ⚠️ 慢（从发出到收到，平时约 280 ms）：消息到之前每张预发单都占着份数和额度，发得稀"
            )),
            "{text}"
        );
        {
            let t = r.me.borrow();
            let now = t.now();
            let slow = t.presend_slow_text(now);
            let head = format!("预发单：撤单消息来得慢（从发出到收到，平时约 280 ms）——11-19 06:00 黄金休市 4 档 中位 1500 ms{split}。");
            assert!(slow.starts_with(&head), "{slow}");
            // (from the order's leaving to the word's coming — the way there and back is in it: which part it was the
            // breakdown says, and the line how to read it — naming nobody before the numbers do)
            let how = "方括号里是这段等待拆开的各段（按 Predict 消息上的时间戳）：“收下→出结果”正常和减速带差不多长，\
                       长出很多是 Predict 自己出结果慢；“出结果→送到”长是消息送过来慢；两边的钟对不上时不分去和回，\
                       只写其余多少在路上";
            assert!(slow.ends_with(&format!("不再连发几张再干等。{how}")) && !slow.contains("Predict 的撤单消息"), "{slow}");
            assert!(!slow.contains("往返"), "{slow}");
            assert!(t.status().contains(&format!("⚠️ {slow}")), "{}", t.status());
            // (a day past the window's start: no longer today's news)
            assert_eq!(t.presend_slow_text(start() + crate::util::DAY_MS), slow);
            assert_eq!(t.presend_slow_text(start() + crate::util::DAY_MS + 1), "");
        }
        // (a night of them: the three latest named, the rest counted; one only recorded, or told on time, is none of them)
        {
            let mut t = r.me.borrow_mut();
            for (i, (mode, middle)) in [("on", 900), ("on", 2_000), ("on", 559), ("paper", 3_000), ("on", 560)].into_iter().enumerate() {
                let at = start() + (i as i64 + 1) * 900_000;
                let slug = slug_of(at);
                let rec = crate::obj! {"slug" => slug.clone(), "mode" => mode, "rule" => "gold_shut", "start_ms" => at,
                "presend_told" => json!([9, middle, 4_000])};
                t.recs.insert(crate::rules::rid(&slug, mode), rec);
            }
            let slow = t.presend_slow_text(t.now());
            assert!(
                slow.contains("——11-19 07:15 黄金休市 4 档 中位 560 ms、11-19 06:30 黄金休市 4 档 中位 2000 ms、11-19 06:15 黄金休市 4 档 中位 900 ms 等 4 场。"),
                "{slow}"
            );
            // (none of the three named is broken down — records from before the stamps were kept —: where else to look,
            // as ever, and nothing of brackets that are not there)
            assert!(slow.ends_with("不再连发几张再干等。那一场回放里“往返”正常就是 Predict 慢，往返也慢就是网络慢"), "{slow}");
            assert!(!slow.contains("方括号") && !slow.contains('［'), "{slow}");
            // one of them broken down: said with it, and how to read it
            let at = start() + 2 * 900_000;
            let key = crate::rules::rid(&slug_of(at), "on");
            t.recs.get_mut(&key).unwrap().insert("presend_bump".into(), json!([9, 1_840]));
            let slow = t.presend_slow_text(t.now());
            assert!(slow.contains("、11-19 06:30 黄金休市 4 档 中位 2000 ms［各段中位：Predict 收下→出结果 1840 ms］、11-19 06:15 "), "{slow}");
            assert!(slow.ends_with("两边的钟对不上时不分去和回，只写其余多少在路上") && slow.contains("方括号里是这段等待拆开的各段"), "{slow}");
            // (… with the rest of the wait beside Predict's own time, where the record has it: the two ways together)
            t.recs.get_mut(&key).unwrap().insert("presend_bump".into(), json!([9, 1_840, 160]));
            let slow = t.presend_slow_text(t.now());
            let said = "中位 2000 ms［各段中位：Predict 收下→出结果 1840 ms、其余 160 ms 在去和回的路上］、11-19 06:15 ";
            assert!(slow.contains(said), "{slow}");
        }
        // the word back to its usual 259 ms: the orders told late are still waited for at that pace, and once the last of them
        // is told the interval set is kept again — three within 100 ms as each comes free
        word_after(&r, 259);
        let left = left_at(&r, 3_000).await;
        let late = left.iter().rposition(|at| *at <= 1_500).unwrap();
        let after: Vec<i64> = left[late + 1..].windows(2).map(|pair| pair[1] - pair[0]).collect();
        assert!(after.len() >= 12 && after.iter().filter(|gap| **gap == 50).count() >= after.len() / 2, "{left:?}");
        assert!(!r.word().contains("匀开发"), "{}", r.word());
    });
}

#[test]
fn the_pace_is_shared_out_over_the_orders_the_money_lets_out_and_a_stale_word_sets_none() {
    run(async {
        // $60 a day: two orders of 50 at 58¢ ($29 each) on their way, not the three the ceiling allows — 1.5 s shared by two
        let mut pairs = THREE.to_vec();
        pairs.push(("RULE_MAX_DAY_USD", "60"));
        let r = presend_rig(2_000, &pairs).await;
        word_after(&r, 1_500);
        assert_eq!(left_at(&r, 3_750).await, [0, 50, 1_500, 2_250, 3_000, 3_750], "{}", r.word());
        assert!(r.word().contains("预发单匀开发：约每 750 ms 一张"), "{}", r.word());
        // (one order out, the word of it 1.5 s away, and a word of ``took`` ms heard ``ago`` ms before: when the next ones leave)
        async fn after_a_word_of(pairs: &[(&str, &str)], took: i64, ago: i64, ms: i64) -> (Vec<i64>, String) {
            let r = presend_rig(2_000, pairs).await;
            word_after(&r, 1_500);
            presend_turn(&r).await;
            let window = r.me.borrow().track.get(&slug_of(start())).cloned().unwrap();
            window.borrow_mut().presend_told = Some((took, r.clock.get() - ago));
            (left_at(&r, ms).await, r.word())
        }
        async fn after_a_word(took: i64, ago: i64, ms: i64) -> Vec<i64> {
            after_a_word_of(&THREE, took, ago, ms).await.0
        }
        // a late word heard a moment ago: its wait shared by the three that may be out — one every 500 ms
        assert_eq!(after_a_word(1_500, 0, 1_100).await, [500, 1_000]);
        // one heard more than twice its wait ago says nothing of now: the interval set (as with no word at all)
        assert_eq!(after_a_word(1_500, 3_001, 600).await, [50, 100]);
        // (within twice its wait when the next is due, and no longer 600 ms on: the one after at the interval set from there)
        assert_eq!(after_a_word(1_500, 2_400, 1_100).await, [500, 610]);
        // (twice its wait to the ms: still heeded at the turn the next was due by the interval set, and no longer a turn on)
        assert_eq!(after_a_word(1_500, 2_950, 100).await, [60, 100]);
        assert_eq!(after_a_word(1_500, 2_951, 100).await, [50, 100]);
        // slow is twice the usual 280 ms and more: a word just short of it sets no pace, one of 560 ms does (a third of it each)
        assert_eq!(taker::PRESEND_SLOW_MS, 560);
        assert_eq!(after_a_word(559, 0, 400).await, [50, 100]);
        assert_eq!(after_a_word(560, 0, 400).await, [190, 380]);
        // never closer than the interval set: twenty of 5 shares may be out, a word of 600 ms shared by them is 30 ms an
        // order — they leave 50 ms apart, as set, and nothing is said of a pace
        let twenty = [("RULE_PRESEND_SHARES", "5"), ("RULE_PRESEND_PART", "20"), ("RULE_PRESEND_OVER_SHARES", "50")];
        let (left, word) = after_a_word_of(&twenty, 600, 0, 200).await;
        assert_eq!(left, [50, 100, 150, 200], "{word}");
        assert!(!word.contains("匀开发"), "{word}");
    });
}

#[test]
fn two_windows_sharing_the_money_both_keep_an_even_pace_through_a_late_word() {
    run(async {
        // $24 a day, 10 shares at 58¢ ($5.80) an order: four on their way over the two windows, three the most a window's
        let pairs = [("RULE_MAX_DAY_USD", "24"), ("RULE_PRESEND_SHARES", "10"), ("RULE_PRESEND_PART", "3"), ("RULE_PRESEND_OVER_SHARES", "20")];
        let (r, gold, oil) = presend_two(2_000, &pairs).await;
        word_after(&r, 1_500);
        let times = both_left_at(&r, [&gold, &oil], 6_000).await;
        // two each: one every 750 ms from the first word on — not two within 50 ms and none for the 1 450 ms after them
        let even = vec![0, 50, 1_500, 2_250, 3_000, 3_750, 4_500, 5_250, 6_000];
        assert_eq!(times, [even.clone(), even], "{} / {}", r.word(), r.me.borrow().track.get(&oil).unwrap().borrow().word);
        // never more than the four the money allows on their way; and past the first word neither window is left without one
        // leaving for longer than the wait shared by its two (750 ms) and a turn or two
        let flying = |slug: &str| r.me.borrow().record(slug, Some("on")).map(|rec| crate::rules::orders(rec).count()).unwrap_or(0);
        assert!(flying(&gold) + flying(&oil) <= 4, "{times:?}");
        for own in &times {
            let late: Vec<i64> = own.iter().copied().filter(|at| *at >= 1_500).collect();
            let longest = late.windows(2).map(|pair| pair[1] - pair[0]).max().unwrap_or(i64::MAX);
            assert!(late.len() >= 6 && longest <= 780, "{times:?}");
        }
        let all = times.iter().flatten().filter(|at| (1_500..4_500).contains(*at)).count();
        assert_eq!(all, 8, "four at a time, each told 1.5 s on: eight in 3 s — {times:?}");
    });
}

/// The two windows' pre-sent orders through ``ms`` of turns: when each one's left, ms from the first turn.
async fn both_left_at(r: &Rig, slugs: [&str; 2], ms: i64) -> Vec<Vec<i64>> {
    let from = r.clock.get();
    let sent = |slug: &str| r.me.borrow().record(slug, Some("on")).map(|rec| rec.i("presend_sent")).unwrap_or(0);
    let (mut times, mut seen): (Vec<Vec<i64>>, [i64; 2]) = (vec![vec![], vec![]], [0, 0]);
    while r.clock.get() - from <= ms {
        r.api.trip();
        presend_turn(r).await;
        for (i, slug) in slugs.into_iter().enumerate() {
            let now = sent(slug);
            times[i].extend(std::iter::repeat_n(r.clock.get() - from, (now - seen[i]) as usize));
            seen[i] = now;
        }
        r.advance(10);
    }
    times
}

#[test]
fn two_windows_with_money_enough_each_keep_the_pace_of_one_alone() {
    run(async {
        // three of 10 shares a window, and money for all six: the other window's pre-sending takes nothing from a window's
        // pace — one every 500 ms each, as a window alone (not one of them counted out of money it never lacked)
        let pairs = [("RULE_PRESEND_SHARES", "10"), ("RULE_PRESEND_PART", "3"), ("RULE_PRESEND_OVER_SHARES", "20")];
        let (r, gold, oil) = presend_two(2_000, &pairs).await;
        word_after(&r, 1_500);
        let times = both_left_at(&r, [&gold, &oil], 4_000).await;
        let alone = vec![0, 50, 100, 1_500, 2_000, 2_500, 3_000, 3_500, 4_000];
        assert_eq!(times, [alone.clone(), alone], "{}", r.word());
        // (and with the word on time: as ever)
        let (r, gold, oil) = presend_two(2_000, &pairs).await;
        let times = both_left_at(&r, [&gold, &oil], 640).await;
        let ever = vec![0, 50, 100, 260, 310, 360, 520, 570, 620];
        assert_eq!(times, [ever.clone(), ever], "{}", r.word());
    });
}

#[test]
fn the_loss_line_s_last_money_shared_by_two_windows_is_paced_by_what_each_has_of_it() {
    run(async {
        // the night of 12-24 02:00 in small: the day's loss line leaves money for three orders ($5.80 each at 58¢, $18 to
        // lose) between the gold window and the oil one, Predict's word 1.5 s — the first has two of them, one every 750 ms;
        // the second its one, as each comes back (one a wait is all one slot gives: no pace makes it more)
        let pairs = [("RULE_MAX_DAILY_LOSS_USD", "18"), ("RULE_PRESEND_SHARES", "10"), ("RULE_PRESEND_PART", "5"), ("RULE_PRESEND_OVER_SHARES", "40")];
        let (r, gold, oil) = presend_two(2_000, &pairs).await;
        word_after(&r, 1_500);
        let times = both_left_at(&r, [&gold, &oil], 4_500).await;
        assert_eq!(times, [vec![0, 50, 1_500, 2_250, 3_000, 3_750, 4_500], vec![0, 1_500, 3_000, 4_500]], "{}", r.word());
        // (the same night with the word on time: as ever — two and one as each comes back)
        let (r, gold, oil) = presend_two(2_000, &pairs).await;
        let times = both_left_at(&r, [&gold, &oil], 600).await;
        assert_eq!(times, [vec![0, 50, 260, 310, 520, 570], vec![0, 260, 520]], "{}", r.word());
    });
}

#[test]
fn an_order_held_back_for_a_pre_sent_order_s_fate_says_so_and_is_no_measure_of_the_taker() {
    run(async {
        let (r, dir) = recording_rig("spread-held", &[]);
        r.found().await;
        {
            let t = r.me.borrow();
            t.track.get(&slug_of(start())).unwrap().borrow_mut().open_ms = t.now();
        }
        let r = with_feed(presend_quiet(r).await);
        // two pre-sent orders of 10 on their way (the rule's 50 shares: 30 free) when the offer shows: the window's own order
        // takes the 30 at once — it waited for nothing
        presend_turn(&r).await;
        r.advance(50);
        presend_turn(&r).await;
        r.push(MID, book(&[("0.55", "100")], &[]));
        r.sends().await;
        let orders = || -> Vec<Obj> {
            let t = r.me.borrow();
            let rec = t.record(&slug_of(start()), Some("on")).expect("a record");
            crate::rules::orders(rec).filter(|o| !o.t("presend")).cloned().collect()
        };
        let own = orders();
        assert_eq!((own.len(), own[0].f("shares"), own[0].has("freed_wall")), (1, 30.0, false), "{own:?}");
        // Predict's word of the two, 40 ms of the wall's clock on: their 20 shares free, bought at once off the offer still in
        // sight — an order that left on that word, its book long in hand
        crate::sync::sleep(0.04).await;
        r.advance(300);
        r.api.trip();
        presend_turn(&r).await;
        r.sends().await;
        let own = orders();
        assert_eq!((own.len(), own[1].f("shares")), (2, 20.0), "{own:?}");
        // (the wall's clock: the 40 ms slept and no more is asked of it — a busy machine takes what it takes)
        let (seen, freed, looked) = (own[1].i("seen_wall"), own[1].i("freed_wall"), own[1].i("look_wall"));
        assert!(freed - seen >= 35 && looked >= freed, "{seen} {freed} {looked}");
        assert_eq!(own[1].i("seen_wall"), own[0].i("seen_wall"), "the same book");
        // the race's line: the first as ever, the second by what it waited for
        let text = race(&r);
        let (first, second) = text.split_once("｜第 2 张").expect(&text);
        assert!(first.contains("［到达→开始处理 ") && !first.contains("等预发单的结果"), "{text}");
        let held = freed - seen;
        assert!(second.contains(&format!("［等预发单的结果 {held} ms、消息到→开始处理 {} ms、处理→签好 ", looked - freed)), "{text}");
        assert!(!second.contains("、到达→开始处理") && !second.contains("不是盘口一到就下的"), "{text}");
        // the speed over the orders: the one that left on its book's coming alone
        let speed = crate::rules::speed_stats(&r.me.borrow().recs, 0).expect("orders");
        assert_eq!((speed.i("orders"), speed.i("timed")), (2, 1), "{speed:?}");
        let first = |from: &str, to: &str| (own[0].i(to) - own[0].i(from)) as f64;
        assert_eq!((speed.f("own"), speed.f("wake")), (first("seen_wall", "sent_wall"), first("seen_wall", "look_wall")), "{speed:?}");
        // the recording, and its replay
        assert!(r.me.borrow().recorder.as_ref().unwrap().flush(5.0));
        let lines = crate::replay::read(&dir.join("books").join(format!("{}.jsonl", slug_of(start()))));
        let kept: Vec<&Value> = lines.iter().filter(|l| l["e"] == "order" && l["presend"].is_null()).collect();
        assert_eq!((kept.len(), kept[0]["freed_wall"].is_null(), kept[1]["freed_wall"].as_i64()), (2, true, Some(freed)), "{kept:?}");
        let text = crate::replay::timeline(&lines, &crate::replay::Opts { all: true, ..Default::default() });
        let sent = own[1].i("sent_wall");
        assert!(text.contains(&format!("发单：20 份 ≤58¢（看到盘口后 {} ms，其中等预发单的结果 {held} ms", sent - seen)), "{text}");
        assert!(text.contains("发单：30 份 ≤58¢（看到盘口后 ") && text.matches("其中等预发单的结果").count() == 1, "{text}");
    });
}

#[test]
fn the_race_s_line_says_how_long_predict_s_word_of_the_pre_sent_orders_took() {
    use crate::rules::{race_text, races};
    let rec = |told: Value| -> crate::rules::Recs {
        let mut rec = json!({"slug": slug_of(start()), "mode": "on", "rule": "gold_shut", "name": "黄金 15分涨跌 06:00–06:15",
                             "start_ms": start(), "cents": 58, "side": "up", "presend_sent": 39, "presend_gone": 39, "orders": []});
        if !told.is_null() {
            rec["presend_told"] = told;
        }
        [(crate::rules::rid(&slug_of(start()), "on"), rec.as_object().cloned().unwrap())].into_iter().collect()
    };
    let line = |told: Value| race_text(&races(&rec(told), "on", 0)[0]);
    // a record from before the word was timed: as ever
    let plain = "盘口上没出现过≤58¢ 的卖单（没人挂，或没露面就被别人吃光了）；预发 39 张，39 张没碰到卖单（Predict 撤了，没花钱）";
    assert!(line(Value::Null).ends_with(plain), "{}", line(Value::Null));
    assert!(line(json!([39, 296, 341])).ends_with(&format!("{plain}，撤单消息中位 296 ms")));
    assert!(line(json!([39, 559, 2_000])).ends_with("，撤单消息中位 559 ms"));
    let slow = line(json!([39, 560, 1_702]));
    assert!(
        slow.ends_with(&format!(
            "{plain}，撤单消息中位 560 ms、最长 1702 ms ⚠️ 慢（从发出到收到，平时约 280 ms）：消息到之前每张预发单都占着份数和额度，发得稀"
        )),
        "{slow}"
    );
    // (what is no such count says nothing)
    for odd in [json!([]), json!([0, 0, 0]), json!([3, 600]), json!("x"), json!({"n": 3})] {
        assert!(line(odd.clone()).ends_with(plain), "{odd}");
    }
    let row = &races(&rec(json!([39, 1_529, 1_702])), "on", 0)[0];
    assert_eq!((row["presend_told"].clone(), row["presend_slow"].clone()), (json!([39, 1_529, 1_702]), json!(true)));
    assert!(races(&rec(json!([39, 296, 341])), "on", 0)[0].get("presend_slow").is_none());
    assert!(row.get("presend_split").is_none(), "a record from before the stamps were kept: no breakdown, none named");
    // where the wait went, by Predict's own stamps (the record's presend_parts and presend_bump): after the wait itself, in
    // the line's own brackets — each part's own median, said so
    let with = |told: Value, parts: Value, bump: Value| -> crate::rules::Recs {
        let mut recs = rec(told);
        let one = recs.values_mut().next().unwrap();
        for (name, v) in [("presend_parts", parts), ("presend_bump", bump)] {
            if !v.is_null() {
                one.insert(name.into(), v);
            }
        }
        recs
    };
    let split = |told: Value, parts: Value, bump: Value| race_text(&races(&with(told, parts, bump), "on", 0)[0]);
    let both = "发出→Predict 出结果 176 ms（收下→出结果 152 ms）、出结果→送到 251 ms";
    let said = split(json!([42, 427, 1_098]), json!([42, 176, 251]), json!([42, 152]));
    assert!(said.ends_with(&format!("{plain}，撤单消息中位 427 ms［各段中位：{both}］")), "{said}");
    let said = split(json!([42, 427, 1_098]), json!([42, 176, 251]), Value::Null);
    assert!(said.ends_with("，撤单消息中位 427 ms［各段中位：发出→Predict 出结果 176 ms、出结果→送到 251 ms］"), "{said}");
    let said = split(json!([42, 427, 1_098]), Value::Null, json!([40, 152]));
    assert!(said.ends_with("，撤单消息中位 427 ms［各段中位：Predict 收下→出结果 152 ms］"), "{said}");
    // (the clocks apart, the wait itself not broken down: Predict's own time and the rest of the wait — the record's third
    // figure, the two ways together —; not said beside the two parts, which say it themselves)
    let said = split(json!([42, 427, 1_098]), Value::Null, json!([40, 152, 275]));
    assert!(said.ends_with("，撤单消息中位 427 ms［各段中位：Predict 收下→出结果 152 ms、其余 275 ms 在去和回的路上］"), "{said}");
    let said = split(json!([42, 427, 1_098]), Value::Null, json!([40, 152, 0]));
    assert!(said.ends_with("［各段中位：Predict 收下→出结果 152 ms、其余 0 ms 在去和回的路上］"), "{said}");
    let said = split(json!([42, 427, 1_098]), json!([42, 176, 251]), json!([42, 152, 275]));
    assert!(said.ends_with(&format!("{plain}，撤单消息中位 427 ms［各段中位：{both}］")), "{said}");
    // (a rest below nothing is none: Predict's own time alone)
    let said = split(json!([42, 427, 1_098]), Value::Null, json!([40, 152, -1]));
    assert!(said.ends_with("，撤单消息中位 427 ms［各段中位：Predict 收下→出结果 152 ms］"), "{said}");
    // (slow: the breakdown before the warning — the numbers first, then what they did)
    let said = split(json!([39, 560, 1_702]), json!([39, 176, 384]), json!([39, 152]));
    assert!(
        said.ends_with(&format!(
            "{plain}，撤单消息中位 560 ms、最长 1702 ms［各段中位：发出→Predict 出结果 176 ms（收下→出结果 152 ms）、出结果→送到 384 ms］ ⚠️ \
             慢（从发出到收到，平时约 280 ms）：消息到之前每张预发单都占着份数和额度，发得稀"
        )),
        "{said}"
    );
    // (the row: the words themselves, for the page to put in the same brackets under the same head)
    let row = &races(&with(json!([42, 427, 1_098]), json!([42, 176, 251]), json!([42, 152])), "on", 0)[0];
    assert_eq!(row["presend_split"], json!(both));
    let page = format!(r#"" ms"+(x.presend_split?"［{}"+x.presend_split+"］":"")+(x.presend_slow?"#, crate::rules::EACH_MIDDLE);
    assert!(crate::server::PAGE.contains(&page), "the page says it as the line does: {page}");
    // (counts that are none, of none, or below nothing: no breakdown — and none without the wait itself)
    for (parts, bump) in [
        (json!([0, 176, 251]), json!([0, 152])),
        (json!([42, 176]), json!([42])),
        (json!([42, 176, 251, 9]), json!([42, 152, 9, 9])),
        (json!([42, 176, 251, 9]), json!([0, 152, 9])),
        (json!([42, 176, 251, 9]), json!([42, -152, 9])),
        (json!([42, -1, 251]), json!([42, -152])),
        (json!([42, 176, -1]), json!("x")),
        (json!({"n": 42}), json!(152)),
    ] {
        let said = split(json!([42, 427, 1_098]), parts.clone(), bump.clone());
        assert!(said.ends_with(&format!("{plain}，撤单消息中位 427 ms")), "{parts} {bump}: {said}");
        assert!(races(&with(json!([42, 427, 1_098]), parts, bump), "on", 0)[0].get("presend_split").is_none());
    }
    let said = split(Value::Null, json!([42, 176, 251]), json!([42, 152]));
    assert!(said.ends_with(plain), "{said}");
    // an order's wait for a fate: from its book's coming to the fate, and its look timed from the fate — a fate stamped
    // before the book came (no such order is written; a record from elsewhere) is no wait: timed from the book as ever
    let timed = |freed: Value| -> (Value, Value) {
        let mut order = json!({"hash": "0x1", "state": "final", "final": "CANCELLED", "shares": 10.0, "limit": 0.58, "filled": 0.0,
                               "at": start() - 18_000_000, "book_ts": 990, "seen_wall": 1_000, "look_wall": 1_030, "signed_wall": 1_031,
                               "sent_wall": 1_033, "answered_wall": 1_080, "fresh": true, "first": true});
        if !freed.is_null() {
            order["freed_wall"] = freed;
        }
        let mut recs = rec(Value::Null);
        recs.values_mut().next().unwrap().insert("orders".into(), json!([order]));
        let row = races(&recs, "on", 0).remove(0);
        let o = row.arr("orders")[0].clone();
        (o.get("held").cloned().unwrap_or(Value::Null), o["wake"].clone())
    };
    assert_eq!(timed(Value::Null), (Value::Null, json!(30)));
    assert_eq!(timed(json!(1_026)), (json!(26), json!(4)));
    assert_eq!(timed(json!(1_000)), (json!(0), json!(30)));
    assert_eq!(timed(json!(999)), (Value::Null, json!(30)));
}

#[test]
fn the_median_of_the_words_is_kept_as_they_come_and_a_wait_no_clock_gives_is_left_out() {
    run(async {
        let r = presend_rig(2_000, &[("RULE_PRESEND_SHARES", "10"), ("RULE_PRESEND_PART", "5"), ("RULE_PRESEND_OVER_SHARES", "0")]).await;
        for _ in 0..5 {
            presend_turn(&r).await;
            r.advance(50);
        }
        let hashes: Vec<(String, i64)> = (0..5).map(|i| (r.order(i).s("hash"), r.order(i).i("sent_wall"))).collect();
        let gone = |hash: &str| json!({"type": "orderNotAccepted", "orderHash": hash, "reason": "noMarketMatch"});
        let now = r.clock.get();
        let hear = |i: usize, after: i64| r.me.borrow_mut().presend_fate(&gone(&hashes[i].0), hashes[i].1 + after, now);
        // (from each one's own leaving, by the wall's clock: the replay's measure)
        hear(0, 300);
        assert_eq!(told(&r), json!([1, 300, 300]));
        hear(1, 900);
        assert_eq!(told(&r), json!([2, 600, 900]));
        hear(2, 200);
        assert_eq!(told(&r), json!([3, 300, 900]));
        // one told before it left, and one a minute and more on: no measure of Predict — dropped as ever, counted in no median
        hear(3, -5);
        hear(4, taker::PRESEND_TOLD_MOST_MS + 1);
        assert_eq!((told(&r), rec_i(&r, "presend_gone")), (json!([3, 300, 900]), 5));
        let window = r.me.borrow().track.get(&slug_of(start())).cloned().unwrap();
        assert_eq!(window.borrow().presend_told, Some((200, now)), "the last one heard: the pace's");
        assert_eq!(window.borrow().presend_tolds, vec![200, 300, 900]);
        // one Predict would not take for another reason: its window's pre-sending ends — not one that met nothing, not counted
        presend_turn(&r).await;
        // (the five told are off the record: the one just sent is its only order)
        assert_eq!(r.created().len(), 6);
        let (hash, left) = (r.order(0).s("hash"), r.order(0).i("sent_wall"));
        let refused = json!({"type": "orderNotAccepted", "orderHash": hash, "reason": "insufficientCollateral"});
        r.me.borrow_mut().presend_fate(&refused, left + 2_000, r.clock.get());
        assert_eq!((told(&r), rec_i(&r, "presend_gone")), (json!([3, 300, 900]), 6));
        assert_eq!(window.borrow().presend_told, Some((200, now)));
        assert!(presend_over(&r), "{}", r.word());
    });
}

#[test]
fn a_wait_is_broken_down_only_by_stamps_that_fit_it() {
    use crate::rules::{rest_of, split_text, word_parts};
    // an order that left at 1 000, its word come at 1 420: taken at 1 025 and decided at 1 176 by Predict's stamps
    assert_eq!(word_parts(1_000, 1_420, Some(1_025), Some(1_176)), (Some((176, 244)), Some(151)));
    // (no stamp of its taking: the wait's two parts all the same; none of its deciding: nothing to break it by)
    assert_eq!(word_parts(1_000, 1_420, None, Some(1_176)), (Some((176, 244)), None));
    assert_eq!(word_parts(1_000, 1_420, Some(1_025), None), (None, None));
    assert_eq!(word_parts(1_000, 1_420, None, None), (None, None));
    // (a part of no time at all is one: the stamp at either end)
    assert_eq!(word_parts(1_000, 1_420, Some(1_000), Some(1_000)), (Some((0, 420)), Some(0)));
    assert_eq!(word_parts(1_000, 1_420, Some(1_420), Some(1_420)), (Some((420, 0)), Some(0)));
    // decided, by its stamp, before the order left or after the word came — two clocks that do not go together —: no
    // wait is broken by it; Predict's own two stamps tell its own time all the same
    assert_eq!(word_parts(1_000, 1_420, Some(1_300), Some(1_421)), (None, Some(121)));
    assert_eq!(word_parts(1_000, 1_420, Some(900), Some(999)), (None, Some(99)));
    assert_eq!(word_parts(1_000, 1_420, None, Some(999)), (None, None));
    // (taken, by the stamps, after it was decided — or a minute and more before —: no time of Predict's)
    assert_eq!(word_parts(1_000, 1_420, Some(1_177), Some(1_176)), (Some((176, 244)), None));
    let most = taker::PRESEND_TOLD_MOST_MS;
    assert_eq!(word_parts(1_000, 1_420, Some(1_176 - most - 1), Some(1_176)), (None, None));
    assert_eq!(word_parts(1_000, 1_420, Some(1_176 - most), Some(1_176)), (None, Some(most)));
    // taken, by its stamp, before the order left — Predict's clock behind this side's by more than the order's way there,
    // though its deciding still falls within the wait —: the parts would say what no order did (its way to Predict and
    // the speed bump together shorter than the speed bump); no wait broken, Predict's own time all the same
    assert_eq!(word_parts(1_000, 1_420, Some(999), Some(1_249)), (None, Some(250)));
    assert_eq!(word_parts(1_000, 1_420, Some(1_000), Some(1_250)), (Some((250, 170)), Some(250)));
    // (a wait longer than any is one: no measure, as the wait itself is none)
    assert_eq!(word_parts(1_000, 1_000 + most, None, Some(1_176)), (Some((176, most - 176)), None));
    assert_eq!(word_parts(1_000, 1_001 + most, Some(1_025), Some(1_176)), (None, Some(151)));
    // (the word come before the order left: nothing)
    assert_eq!(word_parts(1_420, 1_000, None, Some(1_176)), (None, None));
    // in words: the two parts that make up the wait, Predict's own inside the first — or by itself
    assert_eq!(split_text(Some((176.0, 244.0)), Some(151.0), None, None), "发出→Predict 出结果 176 ms（收下→出结果 151 ms）、出结果→送到 244 ms");
    assert_eq!(split_text(Some((176.0, 244.0)), None, None, None), "发出→Predict 出结果 176 ms、出结果→送到 244 ms");
    assert_eq!(split_text(None, Some(151.0), None, None), "Predict 收下→出结果 151 ms");
    assert_eq!(split_text(None, None, None, None), "");
    // (a median of two: said to the half)
    assert_eq!(
        split_text(Some((176.5, 0.0)), Some(150.5), None, None),
        "发出→Predict 出结果 176.5 ms（收下→出结果 150.5 ms）、出结果→送到 0 ms"
    );
    // the market's speed bump, where it states one, beside Predict's own time: what that time is at the least — said
    // only where that time is
    assert_eq!(
        split_text(Some((276.0, 151.0)), Some(251.0), None, Some(250)),
        "发出→Predict 出结果 276 ms（收下→出结果 251 ms，减速带 250 ms）、出结果→送到 151 ms"
    );
    assert_eq!(split_text(None, Some(251.0), None, Some(250)), "Predict 收下→出结果 251 ms（减速带 250 ms）");
    assert_eq!(split_text(Some((276.0, 151.0)), None, None, Some(250)), "发出→Predict 出结果 276 ms、出结果→送到 151 ms");
    assert_eq!(split_text(None, None, None, Some(250)), "");
    for none in [0, -250] {
        assert_eq!(split_text(None, Some(251.0), None, Some(none)), "Predict 收下→出结果 251 ms");
    }
    // the rest of a wait beside Predict's own time on the order — its way there and the word's way back together, which
    // no difference of the two clocks touches —: said where the wait itself is not broken down (the clocks apart)
    assert_eq!((rest_of(427, Some(251)), rest_of(427, Some(427)), rest_of(427, Some(0))), (Some(176), Some(0), Some(427)));
    // (none without that time; nor with one longer than the wait itself, nor of a wait that is no measure)
    assert_eq!((rest_of(427, None), rest_of(427, Some(428)), rest_of(most + 252, Some(251))), (None, None, None));
    assert_eq!(rest_of(most + 251, Some(251)), Some(most));
    assert_eq!(
        split_text(None, Some(251.0), Some(176.0), Some(250)),
        "Predict 收下→出结果 251 ms（减速带 250 ms）、其余 176 ms 在去和回的路上"
    );
    assert_eq!(split_text(None, Some(251.0), Some(176.5), None), "Predict 收下→出结果 251 ms、其余 176.5 ms 在去和回的路上");
    assert_eq!(split_text(None, Some(251.0), Some(0.0), Some(250)), "Predict 收下→出结果 251 ms（减速带 250 ms）、其余 0 ms 在去和回的路上");
    // (not beside the two parts, which say it themselves; nor without Predict's own time)
    assert_eq!(
        split_text(Some((276.0, 151.0)), Some(251.0), Some(176.0), Some(250)),
        "发出→Predict 出结果 276 ms（收下→出结果 251 ms，减速带 250 ms）、出结果→送到 151 ms"
    );
    assert_eq!(split_text(Some((276.0, 151.0)), None, Some(176.0), Some(250)), "发出→Predict 出结果 276 ms、出结果→送到 151 ms");
    assert_eq!(split_text(None, None, Some(176.0), Some(250)), "");
    // (the market's own: its speedBump.delayMs — none where it states none, or states it off)
    let bump = |v: Value| crate::predict::speed_bump(json!({"id": "1", "speedBump": v}).as_object().unwrap());
    assert_eq!(bump(json!({"delayMs": 250, "isRemovalLocked": true})), Some(250));
    assert_eq!(bump(json!({"delayMs": "150", "enabled": true})), Some(150));
    for none in [json!({"delayMs": 250, "enabled": false}), json!({"delayMs": 0}), json!({"delayMs": -5}), json!({"delayMs": true}),
                 json!({"delayMs": null}), json!({}), json!(250), json!(null)] {
        assert_eq!(bump(none.clone()), None, "{none}");
    }
    assert_eq!(crate::predict::speed_bump(json!({"id": "1"}).as_object().unwrap()), None);
}

#[test]
fn where_each_wait_went_is_kept_by_predict_s_own_stamps_and_nothing_goes_by_them() {
    run(async {
        let set = [("RULE_PRESEND_SHARES", "5"), ("RULE_PRESEND_PART", "10"), ("RULE_PRESEND_OVER_SHARES", "0")];
        let r = presend_rig(2_000, &set).await;
        *r.api.feed.borrow_mut() = None; // (the stand-in tells nothing of its own: the events here are handed over by hand)
        for _ in 0..10 {
            presend_turn(&r).await;
            r.advance(50);
        }
        assert_eq!(r.created().len(), 10, "{}", r.word());
        let left: Vec<(String, i64)> = (0..10).map(|i| (r.order(i).s("hash"), r.order(i).i("sent_wall"))).collect();
        let now = r.clock.get();
        let event = |kind: &str, i: usize, stamp: Option<i64>| {
            let mut data = json!({"type": kind, "orderHash": left[i].0, "reason": "noMarketMatch"});
            if let Some(after) = stamp {
                data["timestamp"] = json!(left[i].1 + after);
            }
            data
        };
        let hear = |data: Value, i: usize, after: i64| r.me.borrow_mut().presend_fate(&data, left[i].1 + after, now);
        let kept = || (told(&r), part(&r, "presend_parts"), part(&r, "presend_bump"));
        let taken = || -> Vec<i64> {
            let t = r.me.borrow();
            let mut all: Vec<i64> = t.presend_taken.values().copied().collect();
            all.sort();
            all
        };
        // taken 20 ms after it left and decided 150 ms on, by Predict's stamps; the word here 300 ms after it left
        hear(event("orderAccepted", 0, Some(20)), 0, 45);
        assert_eq!(taken(), [left[0].1 + 20]);
        assert_eq!(kept(), (Value::Null, Value::Null, Value::Null), "its taking alone is no word of its fate");
        hear(event("orderNotAccepted", 0, Some(170)), 0, 300);
        // (Predict's own 150 ms, and the rest of the 300: the 150 of the order's way there and the word's way back)
        assert_eq!(kept(), (json!([1, 300, 300]), json!([1, 170, 130]), json!([1, 150, 150])));
        assert!(taken().is_empty(), "forgotten with the order");
        // no event of its taking: the wait's two parts all the same, each list's own median (of two: their mean, a half
        // rounded up — 300 and 901: 601; 170 and 401: 286)
        hear(event("orderNotAccepted", 1, Some(401)), 1, 901);
        assert_eq!(kept(), (json!([2, 601, 901]), json!([2, 286, 315]), json!([1, 150, 150])));
        // a fate that states no time: the wait counted as ever, nothing broken down — and its taking forgotten too
        hear(event("orderAccepted", 2, Some(30)), 2, 50);
        hear(event("orderNotAccepted", 2, None), 2, 200);
        assert_eq!((kept(), taken()), ((json!([3, 300, 901]), json!([2, 286, 315]), json!([1, 150, 150])), vec![]));
        // Predict's clock 100 ms ahead of this side's: taken 20 ms after it left and decided 251 ms on, the word here 350 ms
        // after it left — decided, by its stamp, after the word came. No part of the wait; Predict's own time all the same
        // (150 and 251: 201), and the rest of that wait beside it (99, with the first one's 150: 125)
        hear(event("orderAccepted", 3, Some(120)), 3, 140);
        hear(event("orderNotAccepted", 3, Some(371)), 3, 350);
        assert_eq!(kept(), (json!([4, 325, 901]), json!([2, 286, 315]), json!([2, 201, 125])));
        // … and 30 ms behind: taken, by its stamp, 10 ms before it left — its deciding still within the wait (240 of 300),
        // which would make its way to Predict and the 250 ms there 240 together. No part of the wait either; Predict's
        // own 250 and the rest's 50 as ever
        hear(event("orderAccepted", 4, Some(-10)), 4, 15);
        hear(event("orderNotAccepted", 4, Some(240)), 4, 300);
        assert_eq!(kept(), (json!([5, 300, 901]), json!([2, 286, 315]), json!([3, 250, 99])));
        // taken, by the stamps, after it was decided: no time of Predict's (nor a rest beside it) — the wait's parts as ever
        hear(event("orderAccepted", 5, Some(300)), 5, 310);
        hear(event("orderNotAccepted", 5, Some(200)), 5, 400);
        assert_eq!(kept(), (json!([6, 325, 901]), json!([3, 200, 200]), json!([3, 250, 99])));
        // an event of its taking that states no time (or none that is one) is none kept
        for stamp in [json!(null), json!(0), json!(""), json!(-7)] {
            let mut data = event("orderAccepted", 6, None);
            data["timestamp"] = stamp;
            hear(data, 6, 30);
        }
        assert!(taken().is_empty());
        hear(event("orderNotAccepted", 6, Some(180)), 6, 280);
        assert_eq!(kept(), (json!([7, 300, 901]), json!([4, 190, 165]), json!([3, 250, 99])));
        // (the pace goes by the wait alone, as ever: the last one heard)
        let window = r.me.borrow().track.get(&slug_of(start())).cloned().unwrap();
        assert_eq!(window.borrow().presend_told, Some((280, now)));
        assert_eq!(window.borrow().presend_tolds, vec![200, 280, 300, 300, 350, 400, 901]);
        assert_eq!(
            (window.borrow().presend_decided.clone(), window.borrow().presend_way.clone()),
            (vec![170, 180, 200, 401], vec![100, 130, 200, 500])
        );
        let (own, rest) = (window.borrow().presend_bump.clone(), window.borrow().presend_rest.clone());
        assert_eq!((own, rest), (vec![150, 250, 251], vec![50, 99, 150]));
        // another order's taking is none of these; one of these let go by a read (no word of it came) takes its taking along
        r.me.borrow_mut().presend_fate(&json!({"type": "orderAccepted", "orderHash": "0xother", "timestamp": now}), now, now);
        assert!(taken().is_empty());
        hear(event("orderAccepted", 7, Some(20)), 7, 40);
        assert_eq!(taken().len(), 1);
        let key = crate::rules::rid(&slug_of(start()), "on");
        r.me.borrow_mut().drop_presend(&key, &left[7].0);
        assert!(taken().is_empty());
        // one matched: its taking forgotten — and no word that it met nothing: counted in none of the medians
        hear(event("orderAccepted", 8, Some(20)), 8, 40);
        let mut plan = event("orderMarketMatchPlan", 8, Some(170));
        plan["plannedFill"] = json!("5000000000000000000");
        hear(plan, 8, 300);
        assert!(taken().is_empty());
        assert_eq!(kept(), (json!([7, 300, 901]), json!([4, 190, 165]), json!([3, 250, 99])));
        assert!(presend_over(&r), "{}", r.word());
        // (one whose order is off its record with no word: swept with it at the next turn)
        hear(event("orderAccepted", 9, Some(20)), 9, 40);
        {
            let mut t = r.me.borrow_mut();
            let rec = t.recs.get_mut(&key).unwrap();
            let Some(Value::Array(list)) = rec.get_mut("orders") else { panic!("orders") };
            list.retain(|o| o["hash"] != json!(left[9].0));
        }
        assert_eq!((taken().len(), r.me.borrow().presend_live.contains_key(&left[9].0)), (1, true));
        presend_turn(&r).await;
        assert_eq!((taken().len(), r.me.borrow().presend_live.contains_key(&left[9].0)), (0, false));
    });
}

#[test]
fn predict_s_own_time_is_counted_with_or_without_a_rest_of_the_wait_beside_it() {
    run(async {
        let set = [("RULE_PRESEND_SHARES", "5"), ("RULE_PRESEND_PART", "10"), ("RULE_PRESEND_OVER_SHARES", "0")];
        let r = presend_rig(2_000, &set).await;
        *r.api.feed.borrow_mut() = None; // (the stand-in tells nothing of its own: the events here are handed over by hand)
        for _ in 0..3 {
            presend_turn(&r).await;
            r.advance(50);
        }
        let left: Vec<(String, i64)> = (0..3).map(|i| (r.order(i).s("hash"), r.order(i).i("sent_wall"))).collect();
        let now = r.clock.get();
        let hear = |kind: &str, i: usize, stamp: i64, after: i64| {
            let data = json!({"type": kind, "orderHash": left[i].0, "reason": "noMarketMatch", "timestamp": left[i].1 + stamp});
            r.me.borrow_mut().presend_fate(&data, left[i].1 + after, now)
        };
        let kept = || (told(&r), part(&r, "presend_parts"), part(&r, "presend_bump"));
        // by Predict's stamps 251 ms from its taking to its deciding — of an order whose word came 250 ms after it left (the
        // two clocks not running alike): Predict's own time kept, and no rest of the wait beside it — two figures, no third
        hear("orderAccepted", 0, 10, 40);
        hear("orderNotAccepted", 0, 261, 250);
        assert_eq!(kept(), (json!([1, 250, 250]), Value::Null, json!([1, 251])));
        assert!(race(&r).contains("，撤单消息中位 250 ms［各段中位：Predict 收下→出结果 251 ms］"), "{}", race(&r));
        // the next with a rest (150 of its 300): the count is of Predict's own times — two, 150 and 251: 201 —, the rests'
        // median their own (of the one there is)
        hear("orderAccepted", 1, 20, 45);
        hear("orderNotAccepted", 1, 170, 300);
        assert_eq!(kept(), (json!([2, 275, 300]), json!([1, 170, 130]), json!([2, 201, 150])));
        // one taken, by its stamp, the millisecond it left, and its word here the millisecond it was decided: a wait broken
        // down all the same (200 and nothing) — and a rest of nothing is one (0 and 150: 75)
        hear("orderAccepted", 2, 0, 30);
        hear("orderNotAccepted", 2, 200, 200);
        assert_eq!(kept(), (json!([3, 250, 300]), json!([2, 185, 65]), json!([3, 200, 75])));
        let window = r.me.borrow().track.get(&slug_of(start())).cloned().unwrap();
        assert_eq!((window.borrow().presend_bump.clone(), window.borrow().presend_rest.clone()), (vec![150, 200, 251], vec![0, 150]));
    });
}

/// The rule's 50 shares all on five pre-sent orders, an offer in sight that nothing is left for: the rig, and their hashes.
async fn all_out() -> (Rig, Vec<String>) {
    let r = presend_rig(2_000, &[]).await;
    for _ in 0..5 {
        presend_turn(&r).await;
        r.advance(50);
    }
    r.push(MID, book(&[("0.55", "100")], &[]));
    r.sends().await;
    let hashes = (0..5).map(|i| r.order(i).s("hash")).collect();
    (r, hashes)
}

/// The window's own orders (not the pre-sent ones) on its real record.
fn own_orders(r: &Rig) -> Vec<Obj> {
    let t = r.me.borrow();
    let rec = t.record(&slug_of(start()), Some("on")).expect("a record");
    crate::rules::orders(rec).filter(|o| !o.t("presend")).cloned().collect()
}

#[test]
fn only_the_look_a_fate_set_off_says_its_order_waited_for_it() {
    run(async {
        let (held, own) = (all_out, own_orders);
        let key = crate::rules::rid(&slug_of(start()), "on");
        // one of them dropped — 10 shares free — and, before the look that sets off, a new book: its order left on that
        // book's coming, and says nothing of a wait
        let (r, hashes) = held().await;
        assert_eq!(own(&r).len(), 0, "{}", r.word());
        r.me.borrow_mut().drop_presend(&key, &hashes[0]);
        crate::sync::sleep(0.005).await;
        r.push(MID, book(&[("0.55", "90")], &[]));
        r.sends().await;
        let orders = own(&r);
        assert_eq!((orders.len(), orders[0].f("shares"), orders[0].has("freed_wall")), (1, 10.0, false), "{orders:?}");
        // the same with no new book: the look the dropping set off — its order waited for it
        let (r, hashes) = held().await;
        r.me.borrow_mut().drop_presend(&key, &hashes[0]);
        presend_turn(&r).await;
        r.sends().await;
        let orders = own(&r);
        assert_eq!((orders.len(), orders[0].f("shares"), orders[0].has("freed_wall")), (1, 10.0, true), "{orders:?}");
        // a fate long before the look (2 s and more: no look of its setting off) says nothing of that look's order
        let (r, hashes) = held().await;
        let window = r.me.borrow().track.get(&slug_of(start())).cloned().unwrap();
        window.borrow_mut().freed = crate::util::now_ms();
        crate::sync::sleep(2.02).await;
        r.me.borrow_mut().drop_presend(&key, &hashes[0]);
        presend_turn(&r).await;
        r.sends().await;
        let orders = own(&r);
        assert_eq!((orders.len(), orders[0].f("shares"), orders[0].has("freed_wall")), (1, 10.0, false), "{orders:?}");
    });
}

#[test]
fn an_order_s_wait_for_a_fate_ends_when_the_word_came_not_when_the_taker_took_it_up() {
    run(async {
        let gone = |hash: &str| json!({"type": "orderNotAccepted", "orderHash": hash, "reason": "noMarketMatch"});
        // Predict's word that one of the five met nothing comes, and the taker takes it up 20 ms later (its events are
        // looked at every 10 ms, and it may be busy): the order that then leaves waited for the word until the word came —
        // what lies between that and its look is the taker's own time, and is told as such
        let (r, hashes) = all_out().await;
        let arrived = crate::util::now_ms();
        crate::sync::sleep(0.02).await;
        let now = r.clock.get();
        r.me.borrow_mut().presend_fate(&gone(&hashes[0]), arrived, now);
        presend_turn(&r).await;
        r.sends().await;
        let own = own_orders(&r);
        assert_eq!((own.len(), own[0].f("shares")), (1, 10.0), "{own:?}");
        let (seen, freed, looked) = (own[0].i("seen_wall"), own[0].i("freed_wall"), own[0].i("look_wall"));
        assert_eq!(freed, arrived, "the moment the word came, to the ms");
        assert!(seen <= arrived && looked - freed >= 15, "{seen} {freed} {looked}");
        let text = race(&r);
        assert!(text.contains(&format!("［等预发单的结果 {} ms、消息到→开始处理 {} ms、", arrived - seen, looked - arrived)), "{text}");
        // a word whose arrival is no moment of the wall's clock — ahead of it, or further back than a look goes by (the
        // stand-in's events are stamped on the taker's own clock) —: the moment the taker took it up, as before
        for off in [5_000, -taker::FREED_FRESH_MS, -86_400_000] {
            let (r, hashes) = all_out().await;
            let before = crate::util::now_ms();
            let now = r.clock.get();
            r.me.borrow_mut().presend_fate(&gone(&hashes[0]), before + off, now);
            let after = crate::util::now_ms();
            presend_turn(&r).await;
            r.sends().await;
            let own = own_orders(&r);
            assert_eq!(own.len(), 1, "{off}");
            let freed = own[0].i("freed_wall");
            assert!((before..=after).contains(&freed), "{off}: {before} {freed} {after}");
        }
        // a fate the taker finds out itself (a read, a refusal — no word's arrival to go by): the moment it did
        let (r, hashes) = all_out().await;
        let before = crate::util::now_ms();
        r.me.borrow_mut().drop_presend(&crate::rules::rid(&slug_of(start()), "on"), &hashes[0]);
        let after = crate::util::now_ms();
        let window = r.me.borrow().track.get(&slug_of(start())).cloned().unwrap();
        assert!((before..=after).contains(&window.borrow().freed));
    });
}

#[test]
fn a_fate_s_mark_goes_with_the_look_it_asked_for_when_that_look_is_not_run() {
    run(async {
        // the window's own order got no connection a moment ago: it looks again in 2 s (CONNECT_RETRY_MS), not before. A
        // pre-sent order's fate frees 10 shares meanwhile — the look it asks for is not run, and its mark goes with it
        let (r, hashes) = all_out().await;
        let key = crate::rules::rid(&slug_of(start()), "on");
        let window = r.me.borrow().track.get(&slug_of(start())).cloned().unwrap();
        window.borrow_mut().look_ms = r.clock.get() + taker::CONNECT_RETRY_MS;
        r.me.borrow_mut().drop_presend(&key, &hashes[0]);
        assert!(window.borrow().freed != 0, "stamped: an offer is in sight");
        presend_turn(&r).await;
        r.sends().await;
        assert_eq!((own_orders(&r).len(), window.borrow().freed), (0, 0), "{}", r.word());
        // the retry's look, 2 s on by the taker's clock (a moment on by the wall's: the mark would not be too old for it) and
        // on the same book: its order waited for the retry, not for Predict's word — it says nothing of a fate
        r.advance(taker::CONNECT_RETRY_MS);
        r.stream.nudge(&[MID.to_string()]);
        r.sends().await;
        let own = own_orders(&r);
        assert_eq!((own.len(), own[0].f("shares"), own[0].has("freed_wall")), (1, 10.0, false), "{own:?}");
        assert!(!race(&r).contains("等预发单的结果"), "{}", race(&r));
        // (the looks not run with the taker off: their marks go too — Binance's and the fate's alike)
        let (r, _) = all_out().await;
        let window = r.me.borrow().track.get(&slug_of(start())).cloned().unwrap();
        {
            let mut b = window.borrow_mut();
            (b.freed, b.indexed) = (crate::util::now_ms(), crate::util::now_ms());
        }
        r.me.borrow_mut().settings.mode = "off".into();
        flow::turn(&r.me).await;
        assert_eq!((window.borrow().freed, window.borrow().indexed), (0, 0));
    });
}

#[test]
fn the_thirty_days_line_leaves_out_an_order_that_waited_for_a_pre_sent_order_s_fate() {
    use crate::rules::{race_summary, races};
    // two orders on the offer's first book, shown at 990: one left 43 ms on; the other, its shares on pre-sent orders, was
    // held back until Predict's word of one came 1 026 ms after its book and left 1 050 ms after the showing
    let order = |hash: &str, sent: i64, freed: Value| {
        let mut o = json!({"hash": hash, "state": "final", "final": "CANCELLED", "shares": 10.0, "limit": 0.58, "filled": 0.0,
                           "at": start() - 18_000_000, "book_ts": 990, "seen_wall": 1_000, "look_wall": sent - 3, "signed_wall": sent - 2,
                           "sent_wall": sent, "answered_wall": sent + 47, "fresh": true});
        if !freed.is_null() {
            o["freed_wall"] = freed;
        }
        o
    };
    let rows = |orders: Value| {
        let rec = json!({"slug": slug_of(start()), "mode": "on", "rule": "gold_shut", "name": "黄金 15分涨跌 06:00–06:15",
                         "start_ms": start(), "cents": 58, "side": "up", "orders": orders,
                         "seen": {"offer_ms": start() - 18_000_000, "offer_ts": 990, "offer_max": 100.0, "cents": 58}});
        let recs: crate::rules::Recs = [(crate::rules::rid(&slug_of(start()), "on"), rec.as_object().cloned().unwrap())].into_iter().collect();
        races(&recs, "on", 0)
    };
    let both = rows(json!([order("0x1", 1_033, Value::Null), order("0x2", 2_040, json!(2_026))]));
    let ords = both[0].arr("orders");
    assert_eq!((ords[0]["after"].clone(), ords[0]["first"].clone(), ords[0].get("held")), (json!(43), json!(true), None));
    assert_eq!((ords[1]["after"].clone(), ords[1]["first"].clone(), ords[1].get("held")), (json!(1_050), json!(true), Some(&json!(1_026))));
    // the line over the races: how quick we were by the one that left on its book's coming — the other left on that word
    let summary = race_summary(&both);
    assert!(summary.ends_with("我们的单在出现后 中位 43 ms 发出（最快 43），再加半个往返才到"), "{summary}");
    // (a race with only such an order says nothing of our speed; one whose stamp is older than its book waited for nothing)
    let alone = race_summary(&rows(json!([order("0x2", 2_040, json!(2_026))])));
    assert!(!alone.contains("我们的单"), "{alone}");
    let older = race_summary(&rows(json!([order("0x2", 2_040, json!(999))])));
    assert!(older.ends_with("我们的单在出现后 中位 1050 ms 发出（最快 1050），再加半个往返才到"), "{older}");
}

/// Two orders of 10 at 58¢ are $11.60; three, $17.40: the day's cap that lets three out at once, five the most a window's.
const MONEY_FOR_THREE: [(&str, &str); 4] =
    [("RULE_MAX_DAY_USD", "18"), ("RULE_PRESEND_SHARES", "10"), ("RULE_PRESEND_PART", "5"), ("RULE_PRESEND_OVER_SHARES", "40")];

#[test]
fn a_window_that_sends_nothing_takes_none_of_the_money_s_pace_from_the_one_that_does() {
    run(async {
        // a window alone, the money for three of its orders at once, Predict's word 1.5 s: one every 500 ms
        let r = presend_rig(2_000, &MONEY_FOR_THREE).await;
        word_after(&r, 1_500);
        let alone = left_at(&r, 4_000).await;
        assert_eq!(alone, [0, 50, 100, 1_500, 2_000, 2_500, 3_000, 3_500, 4_000], "{}", r.word());
        // the same money with another window in its pre-send seconds whose rule is only recorded (RULE_PAPER_RULES: no
        // pre-sent order ever goes out for it): the first keeps the pace of one alone — none of the money is the other's
        let mut pairs = MONEY_FOR_THREE.to_vec();
        pairs.push(("RULE_PAPER_RULES", "oil_open"));
        let (r, gold, oil) = presend_two(2_000, &pairs).await;
        word_after(&r, 1_500);
        let times = both_left_at(&r, [&gold, &oil], 4_000).await;
        let word = r.me.borrow().track.get(&oil).unwrap().borrow().word.clone();
        assert_eq!(times, [alone.clone(), vec![]], "{} / {word}", r.word());
        assert!(word.contains("这条规则只记录（RULE_PAPER_RULES）：不发预发单"), "{word}");
        // (both real: the money shared — the second window has one of the three, the first two — as before)
        let (r, gold, oil) = presend_two(2_000, &MONEY_FOR_THREE).await;
        word_after(&r, 1_500);
        let times = both_left_at(&r, [&gold, &oil], 4_500).await;
        assert_eq!(times, [vec![0, 50, 1_500, 2_250, 3_000, 3_750, 4_500], vec![0, 1_500, 3_000, 4_500]], "{}", r.word());
    });
}

#[test]
fn the_windows_the_money_is_shared_between_are_those_pre_sent_orders_go_out_for() {
    run(async {
        let (r, gold, oil) = presend_two(2_000, &MONEY_FOR_THREE).await;
        let windows: Vec<(String, taker::W, bool)> = {
            let t = r.me.borrow();
            [&gold, &oil].into_iter().map(|slug| (slug.clone(), t.track.get(slug).cloned().unwrap(), false)).collect()
        };
        let sharers = || r.me.borrow().presend_sharers(&windows);
        assert_eq!(sharers(), 2);
        // a rule only recorded: none goes out for its window
        r.me.borrow_mut().settings.paper_rules = vec!["oil_open".into()];
        assert_eq!(sharers(), 1);
        r.me.borrow_mut().settings.paper_rules.clear();
        assert_eq!(sharers(), 2);
        // a rule switched off since its window was followed (its price 0): none either
        let price = |cents: i64| {
            let mut t = r.me.borrow_mut();
            t.settings.cents.iter_mut().find(|(key, _)| key == "oil_open").expect("the rule's price").1 = cents;
        };
        price(0);
        assert_eq!(sharers(), 1);
        price(58);
        assert_eq!(sharers(), 2);
        // a window with all its shares out on pre-sent orders is one that sends: they come back and leave again
        let key = crate::rules::rid(&gold, "on");
        let out: Vec<Value> = (0..5)
            .map(|i| json!({"hash": format!("0xp{i}"), "state": "open", "shares": 10.0, "limit": 0.58, "filled": 0.0, "presend": true}))
            .collect();
        let rec = |orders: Value| -> Obj {
            crate::obj! {"slug" => gold.clone(), "mode" => "on", "rule" => "gold_open", "side" => "down", "start_ms" => start() + 3_600_000,
            "orders" => orders}
        };
        r.me.borrow_mut().recs.insert(key.clone(), rec(json!(out)));
        assert_eq!(sharers(), 2);
        // one that has bought its 50 shares: nothing more goes out for it — the money is the other's
        let bought = json!([{"hash": "0xown", "state": "final", "final": "FILLED", "shares": 50.0, "limit": 0.58, "filled": 50.0, "avg": 0.55}]);
        r.me.borrow_mut().recs.insert(key, rec(bought));
        assert_eq!(sharers(), 1);
    });
}

#[test]
fn an_order_whose_word_never_comes_is_not_one_the_pace_is_shared_with() {
    run(async {
        // three at once, 1.5 s a word — and the word of the second is lost (its event never comes: the taker reads the order
        // by its hash 10 s after it left). Until then it holds its 50 shares, and two come and go
        let mut pairs = THREE.to_vec();
        pairs.push(("RULE_PRESEND_UNTIL_S", "25")); // (pre-sending past that read: the window's dense seconds to 25 s)
        let r = presend_rig(2_000, &pairs).await;
        word_after(&r, 1_500);
        let from = r.clock.get();
        assert_eq!(left_at(&r, 100).await, [0, 50, 100]);
        let lost = r.order(1).s("hash");
        r.api.coming.borrow_mut().retain(|(_, data)| !(data["type"] == "orderNotAccepted" && data["orderHash"] == json!(lost)));
        r.advance(10);
        let later: Vec<i64> = left_at(&r, 6_640).await.into_iter().map(|at| at + 110).collect();
        // the first word shares its wait by three, as it must (nothing says yet that one is lost); once the lost one has been
        // out twice the wait a word takes, the wait is shared by the two that come back: one every 750 ms — not 500 ms and
        // 1 000 ms by turns, a pace for three kept by two
        assert_eq!(later, [1_500, 2_000, 3_000, 3_750, 4_500, 5_250, 6_000, 6_750], "{}", r.word());
        assert!(r.word().contains("预发单匀开发：约每 750 ms 一张"), "{}", r.word());
        // it held its shares all the while: never more than the three out, and it is one of them still
        assert_eq!(r.me.borrow().record(&slug_of(start()), Some("on")).map(held), Some(150.0));
        assert!(rec_orders(&r).len() == 3 && (0..3).any(|i| r.order(i).s("hash") == lost), "{:?}", rec_orders(&r));
        // read by its hash 10 s after it left — cancelled, nothing bought —: dropped, its shares free, and the wait is shared
        // by three again
        r.clock.set(from + 50 + taker::PRESEND_READ_MS);
        orders::follow(&r.me).await;
        assert!((0..rec_orders(&r).len()).all(|i| r.order(i).s("hash") != lost), "{:?}", rec_orders(&r));
        assert_eq!(left_at(&r, 3_000).await, [0, 500, 1_000, 1_500, 2_000, 2_500, 3_000], "{}", r.word());
        assert!(r.word().contains("预发单匀开发：约每 500 ms 一张"), "{}", r.word());
    });
}

/// What a turn of the pre-sent orders' clock costs while three are on their way and the next waits — with 90 days of windows
/// on record and both of the day's caps set —: as ever (Predict's word on time), with a late word and the next not yet due
/// by its pace, and with a late word and the next due but without room:
/// `cargo test --release bench_the_pre_send_turn -- --ignored --nocapture`.
#[test]
#[ignore]
fn bench_the_pre_send_turn() {
    run(async {
        for (name, told, late) in [("word on time           ", None, 60), ("late word, not yet due ", Some(1_500), 60), ("late word, due, no room", Some(1_500), 600)] {
            let mut pairs = THREE.to_vec();
            pairs.extend([("RULE_MAX_DAY_USD", "5000"), ("RULE_MAX_DAILY_LOSS_USD", "50000")]);
            let r = presend_rig(2_000, &pairs).await;
            history(&r, 90 * 24, 3_600_000);
            word_after(&r, 60_000);
            assert_eq!(left_at(&r, 100).await, [0, 50, 100]);
            r.advance(late);
            let window = r.me.borrow().track.get(&slug_of(start())).cloned().unwrap();
            window.borrow_mut().presend_told = told.map(|took| (took, r.clock.get()));
            let n = 20_000;
            let began = std::time::Instant::now();
            for _ in 0..n {
                taker::presend::presend_tick(&r.me);
            }
            let took = began.elapsed().as_secs_f64() / n as f64 * 1e6;
            assert_eq!(r.created().len(), 3, "none more left");
            eprintln!("{name}: {took:.2} µs a turn ({} records) — {}", r.me.borrow().recs.len(), r.word());
        }
    });
}

/// What Predict's words of twenty pre-sent orders cost to take in — each one's taking, then that it met nothing —, a word:
/// `cargo test --release bench_the_words_taken_in -- --ignored --nocapture`.
#[test]
#[ignore]
fn bench_the_words_taken_in() {
    run(async {
        let (mut spent, mut words) = (0.0, 0);
        for _ in 0..300 {
            let set = [("RULE_PRESEND_SHARES", "10"), ("RULE_PRESEND_PART", "20"), ("RULE_PRESEND_OVER_SHARES", "150")];
            let r = presend_rig(2_000, &set).await;
            word_after(&r, 60_000); // (the stand-in's own words: none in time — those timed here are handed over by hand)
            for _ in 0..20 {
                presend_turn(&r).await;
                r.advance(50);
            }
            assert_eq!(r.created().len(), 20, "{}", r.word());
            let left: Vec<(String, i64)> = (0..20).map(|i| (r.order(i).s("hash"), r.order(i).i("sent_wall"))).collect();
            let now = r.clock.get();
            let began = std::time::Instant::now();
            for (hash, sent) in &left {
                let taken = json!({"type": "orderAccepted", "orderHash": hash, "timestamp": sent + 25});
                let gone = json!({"type": "orderNotAccepted", "orderHash": hash, "reason": "noMarketMatch", "timestamp": sent + 176});
                let mut t = r.me.borrow_mut();
                t.presend_fate(&taken, sent + 60, now);
                t.presend_fate(&gone, sent + 420, now);
            }
            spent += began.elapsed().as_secs_f64();
            words += 2 * left.len();
            assert_eq!(rec_i(&r, "presend_gone"), 20);
        }
        eprintln!("{:.2} µs a word ({words} words)", spent / words as f64 * 1e6);
    });
}

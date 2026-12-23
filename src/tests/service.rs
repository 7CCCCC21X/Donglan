//! What the service says of itself and what it will not do: markets on a protocol it does not know, wins nobody claimed, CME's
//! holidays and the notifications changed while it runs, a settings file that cannot be read, the status's first lines.
use super::*;
use crate::util::{DAY_MS, Date, bj};

const NIGHT: [(&str, &str); 2] = [("RULE_LEAD_MINUTES", "300"), ("RULE_GOLD_LIVE_JUDGE", "premium")];

/// A command as the bot runs it.
async fn say(r: &Rig, cmd: &str, args: &str) -> String {
    control::command(&r.me, cmd, args).await
}

/// The taker's plan made now, and one turn.
async fn turn(r: &Rig) {
    {
        let mut t = r.me.borrow_mut();
        let now = t.now();
        t.plan(now);
        t.planned_ms = now;
    }
    flow::turn(&r.me).await;
}

// -- a protocol of Predict's unknown here (its second one: tests/second.rs) --

#[test]
fn a_market_on_another_protocol_is_never_bought_and_told_long_before() {
    run(async {
        let day = [
            ("RULE_LEAD_MINUTES", "300"),
            ("RULE_PRESEND_MS", "50"),
            ("RULE_PRESEND_SHARES", "50"),
            ("RULE_GOLD_SHUT_1745_CENTS", "0"),
        ];
        let r = rig(start() - 7 * 3_600_000, &day);
        let tg = listening(&r);
        r.api.list(MID, &slug_of(start()), "OPEN");
        r.api.protocols.borrow_mut().insert(slug_of(start()), "PREDICT_V3".into());
        turn(&r).await;
        let w = r.me.borrow().track.get(&slug_of(start())).cloned().unwrap();
        assert_eq!(w.borrow().word, taker::UNKNOWN_PROTOCOL);
        assert!(w.borrow().unknown_protocol && w.borrow().market.is_none());
        // not a market of ours: its book not watched, nothing signed for it beforehand
        assert!(!r.stream.wanted.borrow().contains(MID) && !r.me.borrow().by_market.contains_key(MID));
        // an alarm after five minutes, hours before its makers' moment — once
        let told = |r: &Rig| r.me.borrow_mut().watch_troubles(r.clock.get());
        told(&r);
        assert_eq!(taken(&tg), vec![]);
        for _ in 0..40 {
            r.advance(10_000);
            told(&r);
        }
        let said = taken(&tg);
        assert_eq!(said.len(), 1, "{said:?}");
        let want = "🚨 规则吃单：Predict 把这些规则的市场放到了一种新协议上，这个版本不认识，到时一张都买不到：黄金休市 4 档（1 场，最早 11-19 06:00）";
        assert!(said[0].1 && said[0].0.starts_with(want), "{said:?}");
        let check = control::self_check(&r.me).await;
        assert!(check.contains("❌ Predict 把这些规则的市场放到了一种新协议上"), "{check}");
        assert!(check.contains("结论：❌"), "{check}");
        // its makers' moment: offers on its book, and nothing goes out — no pre-sent order either
        r.clock.set(start() - 5 * 3_600_000 + 2_000);
        r.push(MID, book(&[("0.40", "500")], &[]));
        taker::presend::presend_tick(&r.me);
        flow::turn(&r.me).await;
        r.sends().await;
        assert!(r.created().is_empty(), "{:?}", r.created());
        assert!(r.me.borrow().record(&slug_of(start()), Some("on")).is_none());
        // listed on ours after all: found within ten minutes, and bought
        r.api.protocols.borrow_mut().insert(slug_of(start()), "LEGACY".into());
        r.clock.set(start() - 4 * 3_600_000);
        turn(&r).await;
        assert!(w.borrow().market.is_some(), "{}", w.borrow().word);
        assert_eq!(r.me.borrow().moved_text(), None);
        r.push(MID, next_book(&[("0.50", "20")], &[]));
        r.sends().await;
        assert_eq!(r.created().len(), 1, "{}", r.word());
    });
}

#[test]
fn a_category_that_names_no_protocol_or_ours_trades_as_ever() {
    run(async {
        for protocol in [None, Some("LEGACY"), Some("legacy")] {
            let r = rig(start() - 3_600_000, &[]);
            if let Some(p) = protocol {
                r.api.protocols.borrow_mut().insert(slug_of(start()), p.into());
            }
            r.found().await;
            r.push(MID, book(&[("0.55", "100")], &[]));
            r.sends().await;
            assert_eq!(r.created().len(), 1, "{protocol:?}: {}", r.word());
        }
    });
}

#[test]
fn the_operator_s_tests_send_nothing_to_a_protocol_unknown_here() {
    run(async {
        let r = rig(start() - 3 * 3_600_000, &[]);
        let now = r.clock.get();
        let btc = format!("btc-updown-15m-{}", (now - now % 900_000) / 1000);
        r.api.list("9001", &btc, "OPEN");
        r.api.protocols.borrow_mut().insert(btc.clone(), "PREDICT_V3".into());
        let said = control::order_test(&r.me).await;
        assert!(said.contains(&format!("{btc}：{}", taker::UNKNOWN_PROTOCOL)), "{said}");
        let said = taker::trial::trial(&r.me, "").await;
        assert_eq!(said, format!("❌ 小单实测没做：BTC 15 分钟{}", taker::UNKNOWN_PROTOCOL));
        assert!(r.created().is_empty());
    });
}

// -- wins nobody claimed --

/// A resolved position as Predict lists it: ``shares`` won in a market resolved ``ago`` ms before ``now``.
fn won(shares: f64, now: i64, ago: i64, pays: f64) -> Value {
    json!({"id": "1", "amount": ((shares * 1e6) as u128 * 1_000_000_000_000).to_string(), "valueUsd": "0",
           "market": {"id": "5", "resolvedAt": iso(now - ago)}, "outcome": {"name": "Up", "payoutPerShare": pays}})
}

fn account(r: &Rig) -> String {
    r.me.borrow().wallet.as_ref().unwrap().maker.clone()
}

/// 09:00 Beijing: nothing to buy near, the hour of the daily chores.
fn morning() -> i64 {
    start() + 3 * 3_600_000
}

#[test]
fn wins_left_unclaimed_for_a_day_are_told_once_a_day() {
    run(async {
        let r = rig(morning(), &[]);
        let tg = listening(&r);
        let now = r.clock.get();
        // two won days ago (on two pages), one this morning — not a day old —, one lost
        let rows = vec![
            won(300.0, now, 3 * DAY_MS, 1.0),
            won(70.0, now, 2 * DAY_MS, 0.5),
            won(500.0, now, 3_600_000, 1.0),
            won(40.0, now, 2 * DAY_MS, 0.0),
        ];
        r.api.positions.borrow_mut().insert(account(&r), rows);
        r.api.positions_page.set(1);
        taker::watch::mind_claims(&r.me);
        settle_tasks().await;
        let said = taken(&tg);
        assert_eq!(said.len(), 1, "{said:?}");
        assert!(said[0].1 && said[0].0.starts_with("💰 规则吃单：有 2 场赢了的单结算一天多还没领取，约 $335.00："), "{said:?}");
        assert!(r.me.borrow().account_line().contains("｜没领取的赢单约 $335.00"), "{}", r.me.borrow().account_line());
        let reads = || r.api.calls.borrow().iter().filter(|c| c.contains("/positions/")).count();
        assert_eq!(reads(), 4);
        // read once a day; a restart later the same day tells nothing again
        r.advance(2 * 3_600_000);
        taker::watch::mind_claims(&r.me);
        settle_tasks().await;
        assert_eq!((reads(), taken(&tg)), (4, vec![]));
        r.me.borrow_mut().claims = None;
        taker::watch::mind_claims(&r.me);
        settle_tasks().await;
        assert_eq!((reads(), taken(&tg)), (8, vec![]));
        // the next day, still there: told again; claimed: nothing
        r.advance(DAY_MS);
        taker::watch::mind_claims(&r.me);
        settle_tasks().await;
        assert_eq!(taken(&tg).len(), 1);
        r.api.positions.borrow_mut().clear();
        r.advance(DAY_MS);
        taker::watch::mind_claims(&r.me);
        settle_tasks().await;
        assert_eq!(taken(&tg), vec![]);
        assert!(!r.me.borrow().account_line().contains("没领取"), "{}", r.me.borrow().account_line());
    });
}

#[test]
fn unclaimed_wins_are_read_at_a_quiet_hour_alone_and_again_after_a_failure() {
    run(async {
        let reads = |r: &Rig| r.api.calls.borrow().iter().filter(|c| c.contains("/positions/")).count();
        let mind = async |r: &Rig| {
            taker::watch::mind_claims(&r.me);
            settle_tasks().await;
        };
        // before 08:00 Beijing; paper records nothing to claim
        let r = rig(start() + 3_600_000, &[]);
        mind(&r).await;
        let paper = rig(morning(), &[("RULE_TAKER", "paper")]);
        mind(&paper).await;
        assert_eq!((reads(&r), reads(&paper)), (0, 0));
        // within twenty minutes of a window's seconds
        let r = rig(start() + 11 * 3_600_000 + 50 * 60_000, &[("RULE_GOLD_0500_CENTS", "52")]);
        r.me.borrow_mut().plan(r.clock.get());
        assert!(r.me.borrow().busy_in(r.clock.get()).is_some_and(|left| left < taker::watch::BACKUP_QUIET_MS), "a window near");
        mind(&r).await;
        assert_eq!(reads(&r), 0);
        // a read that fails: an hour later again, silently; less than a dollar: not told
        let r = rig(morning(), &[]);
        let tg = listening(&r);
        r.api.positions.borrow_mut().insert(account(&r), vec![won(0.9, morning(), 2 * DAY_MS, 1.0)]);
        r.api.fail.borrow_mut().insert("positions");
        mind(&r).await;
        r.advance(taker::watch::BACKUP_AGAIN_MS - 1_000);
        mind(&r).await;
        assert_eq!((reads(&r), r.me.borrow().claims.is_none()), (1, true));
        r.api.fail.borrow_mut().clear();
        r.advance(1_000);
        mind(&r).await;
        assert_eq!((reads(&r), r.me.borrow().claims.is_some(), taken(&tg)), (2, true, vec![]));
        assert!(!r.me.borrow().account_line().contains("没领取"));
    });
}

// -- CME's holidays, changed while it runs --

#[test]
fn a_holiday_added_from_the_bot_is_in_force_at_once_and_one_taken_out_is_asked_first() {
    run(async {
        // two days before a Wednesday no list has for a holiday
        let dir = std::env::temp_dir().join(format!("ruletaker-cme-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&dir);
        let path = dir.join("t.sqlite3").to_string_lossy().to_string();
        let r = rig_with(start() - 5 * 3_600_000, Store::open(&path).unwrap(), FakePredict::new(), &NIGHT);
        turn(&r).await;
        // (that evening's: the break's four and the first after the reopen)
        let shut = |r: &Rig| {
            let t = r.me.borrow();
            let evening = start()..start() + 2 * 3_600_000;
            t.track.values().filter(|w| evening.contains(&w.borrow().start) && w.borrow().rule.starts_with("gold_")).count()
        };
        assert_eq!(shut(&r), 5);
        let last = r.me.borrow().cal_last;
        assert_eq!(last, Some(Date::ymd(2027, 12, 24)));
        // that Wednesday closed early: its evening's windows let go in the very command, and said
        let tg = listening(&r);
        let said = say(&r, "/set", "CME_EARLY_DAYS 2026-11-18,2028-01-17").await;
        assert!(said.contains("✅") && said.contains("2026-11-18"), "{said}");
        assert_eq!((shut(&r), r.me.borrow().cal_last), (0, Some(Date::ymd(2028, 1, 17))));
        let told = taken(&tg);
        assert!(told.iter().any(|(text, _)| text.starts_with("📅 规则吃单：11-19 06:00–07:00（黄金休市 4 档")), "{told:?}");
        // what the built-in list has is still in it
        assert!(crate::clock::calendar().cme_closed.contains(&Date::ymd(2026, 12, 25)));
        // kept over a restart
        assert!(r.me.borrow().store.flush(10.0));
        let again = rig_with(start() - 5 * 3_600_000, Store::open(&path).unwrap(), FakePredict::new(), &NIGHT);
        turn(&again).await;
        assert_eq!((shut(&again), again.me.borrow().cal_last), (0, Some(Date::ymd(2028, 1, 17))));
        // back to what is built in: the evening trades again — on a button that is asked, here typed
        let loosens = again.me.borrow().button_loosens("CME_EARLY_DAYS", Some("off"));
        assert!(loosens.join("；").contains("不再当 CME") && loosens.join("；").contains("2026-11-18"), "{loosens:?}");
        say(&again, "/set", "CME_EARLY_DAYS off").await;
        assert_eq!((shut(&again), again.me.borrow().cal_last), (5, last));
        // the settings file's own: in force from the start, whatever else is saved over the file
        let given = [NIGHT[0], NIGHT[1], ("CME_EARLY_DAYS", "2026-11-18")];
        let own = rig(start() - 5 * 3_600_000, &given);
        turn(&own).await;
        assert_eq!(shut(&own), 0);
        say(&own, "/set", "RULE_GOLD_SHARES 20").await;
        assert_eq!(crate::console::current(&own.me.borrow().settings, 0.0)["RULE_GOLD_SHARES"], "20");
        assert_eq!(shut(&own), 0);
        turn(&again).await; // (the calendar is the process's own: this one's again)
        say(&again, "/set", "CME_EARLY_DAYS off").await;
        // a day that is none refused, and nothing of it kept
        let said = say(&again, "/set", "CME_CLOSED_DAYS 2026-13-01").await;
        assert!(said.contains("❌") && said.contains("CME_CLOSED_DAYS"), "{said}");
        assert_eq!(again.me.borrow().settings.cme_closed.given, "");
        let _ = std::fs::remove_dir_all(dir);
    });
}

#[test]
fn the_card_names_the_built_in_calendar_s_own_last_day() {
    let days = |text| crate::clock::CmeDays::parse("X", "", text).unwrap().days;
    let last = *days(crate::clock::DEFAULT_CME_EARLY).iter().chain(days(crate::clock::DEFAULT_CME_CLOSED).iter()).max().unwrap();
    let source = include_str!("../console.rs");
    assert!(source.contains(&format!("内置的排到 {last}")), "the card's words name another day than {last}");
}

// -- the notifications --

#[test]
fn notifications_switched_off_from_the_bot_leave_the_alarms_on() {
    run(async {
        let r = rig(start() - 3 * 3_600_000, &[]);
        let tg = listening(&r);
        let both = |r: &Rig| {
            let t = r.me.borrow();
            t.notify("成交了");
            t.notify_others("改了设置");
            t.alarm("要处理");
        };
        both(&r);
        assert_eq!(taken(&tg).iter().filter(|(text, _)| text == "成交了" || text == "要处理").count(), 2);
        say(&r, "/set", "RULE_NOTIFY off").await;
        taken(&tg);
        both(&r);
        assert_eq!(taken(&tg), vec![("要处理".to_string(), true)]);
        say(&r, "/set", "RULE_NOTIFY on").await;
        taken(&tg);
        r.me.borrow().notify("成交了");
        assert_eq!(taken(&tg), vec![("成交了".to_string(), false)]);
    });
}

// -- the settings file --

#[test]
fn a_settings_file_that_cannot_be_read_stops_the_start_and_never_reads_as_empty() {
    let dir = std::env::temp_dir().join(format!("ruletaker-env-{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&dir);
    std::fs::create_dir_all(&dir).unwrap();
    let at = |name: &str| dir.join(name).to_string_lossy().to_string();
    std::fs::write(dir.join("good.env"), "\u{feff}RULE_TAKER=on\nRULE_GOLD_SHARES=70\n").unwrap();
    // (bytes that are no text: unreadable whoever runs the test, root too)
    std::fs::write(dir.join("bad.env"), [b'R', b'=', 0xff, 0xfe, b'\n']).unwrap();
    let own = |pairs: &[(&str, &str)]| pairs.iter().map(|(k, v)| (k.to_string(), v.to_string())).collect::<Env>();
    // named: read, the environment's own values over it; not there or no text, an error
    let env = crate::load_env(own(&[("RULE_GOLD_SHARES", "90")]), Some(&at("good.env")), &[]).unwrap();
    assert_eq!((env["RULE_TAKER"].as_str(), env["RULE_GOLD_SHARES"].as_str()), ("on", "90"));
    for name in ["none.env", "bad.env"] {
        let e = crate::load_env(own(&[("RULE_TAKER", "on")]), Some(&at(name)), &[]).unwrap_err();
        assert!(e.contains("读不到设置文件") && e.contains(name), "{e}");
    }
    // the usual places: the first that is there; none is fine; one that is there and cannot be read is not passed over …
    let (none, bad, good) = (at("none.env"), at("bad.env"), at("good.env"));
    assert_eq!(crate::load_env(own(&[]), None, &[&none, &good]).unwrap()["RULE_TAKER"], "on");
    assert!(crate::load_env(own(&[]), None, &[&none]).unwrap().is_empty());
    let e = crate::load_env(own(&[]), None, &[&bad, &good]).unwrap_err();
    assert!(e.contains("bad.env") && e.contains("--env"), "{e}");
    // … unless the environment has the settings itself (a container's)
    let env = crate::load_env(own(&[("RULE_TAKER", "paper")]), None, &[&bad, &good]).unwrap();
    assert_eq!((env["RULE_TAKER"].as_str(), env.contains_key("RULE_GOLD_SHARES")), ("paper", false));
    // the command that compares the file with what is in force says it cannot, and passes nothing off as the file's
    let (code, text) = crate::settings_command(Some(&bad), &own(&[]), &[]);
    assert!(code == 1 && text.starts_with("⚠️ ") && text.contains("读不到设置文件"), "{code} {text}");
    let _ = std::fs::remove_dir_all(dir);
}

// -- what the status says of the pace and the network --

/// The pre-sent orders' pace in the status: for the next moment — one past midnight has its own day's whole loss line and cap,
/// whatever today left —, and said by what holds it: the balance, the line, the cap, or the window's own ceiling.
#[test]
fn the_pre_sent_orders_pace_is_said_for_the_next_moment_and_by_what_holds_it() {
    run(async {
        let base = [
            ("RULE_LEAD_MINUTES", "300"),
            ("RULE_GOLD_SHARES", "150"),
            ("RULE_PRESEND_MS", "40"),
            ("RULE_PRESEND_PART", "10"),
            ("RULE_PRESEND_SHARES", "50"),
        ];
        // the first moment is 11-19 01:00: hours before midnight, or on its day
        let (evening, night) = (start() - 9 * 3_600_000 - 20 * 60_000, start() - 5 * 3_600_000 - 10 * 60_000);
        let said = async |at: i64, more: &[(&'static str, &'static str)], usdt: u128, lost: f64| {
            let mut pairs = base.to_vec();
            pairs.extend_from_slice(more);
            let r = rig(at, &pairs);
            turn(&r).await;
            let mut t = r.me.borrow_mut();
            // (the balance read since that order was filled: what it took is off it)
            (t.usdt, t.balance_asked_ms) = (Some(usdt * crate::wallet::WEI), at);
            let rec = json!({"slug": "a", "rule": "gold_shut", "mode": "on", "start_ms": start() - DAY_MS, "end_ms": start() - DAY_MS + 900_000,
                "pnl": -lost, "settled_day": day_of(at), "orders": [{"hash": "0x1", "state": "final", "shares": 400.0, "filled": 400.0,
                "limit": 0.58, "at": at - 40 * 60_000, "id": "z"}]});
            t.recs.insert("a:on".into(), rec.as_object().cloned().unwrap());
            t.presend_pace_text()
        };
        let line = [("RULE_MAX_DAILY_LOSS_USD", "400")];
        // $168.63 left of today's line: no matter to tomorrow's moment (six at once, 46 ms) …
        assert_eq!(said(evening, &line, 5_000, 231.37).await, "");
        // … and on the moment's own day five at once
        assert_eq!(
            said(night, &line, 5_000, 231.37).await,
            "预发单：按停机线剩下的钱，同一时间只能有 5 张在路上，实际约每 56 ms 一张（设的是 40 ms）。想发得密，把每张份数（RULE_PRESEND_SHARES）改小"
        );
        assert_eq!(said(night, &line, 5_000, 0.0).await, "");
        // (at 12:50 the next one is today's, 13:15 for the 18:15 window — those past midnight come after it)
        assert!(said(start() - 17 * 3_600_000 - 10 * 60_000, &line, 5_000, 231.37).await.starts_with("预发单：按停机线剩下的钱，"));
        // the day's cap, spent today alone; the balance, on either day
        let cap = [("RULE_MAX_DAY_USD", "400")];
        assert_eq!(said(evening, &cap, 5_000, 0.0).await, "");
        assert!(said(night, &cap, 5_000, 0.0).await.starts_with("预发单：按每天上限剩下的钱，同一时间只能有 5 张在路上"));
        for at in [evening, night] {
            assert!(said(at, &[], 120, 0.0).await.starts_with("预发单：按余额，同一时间只能有 4 张在路上"));
            assert_eq!(said(at, &[], 10, 0.0).await, "预发单：余额不够发一张，把每张份数（RULE_PRESEND_SHARES）改小");
        }
        // the ceiling itself, money enough
        let tight = [("RULE_PRESEND_OVER_SHARES", "0")];
        assert!(said(night, &tight, 5_000, 0.0).await.starts_with("预发单：按每场份数和超买上限，同一时间只能有 3 张在路上"));
    });
}

/// "This region is far from Predict" goes by the fastest read: a large list takes long wherever it is asked for.
#[test]
fn the_network_line_judges_the_region_by_the_fastest_read() {
    let r = rig(start() - 3_600_000, &[]);
    let line = |reads: &[f64]| {
        *r.me.borrow().api.trips.borrow_mut() = reads.iter().map(|ms| ("GET".to_string(), *ms)).collect();
        r.me.borrow().net_line()
    };
    let far = "这个区域离 Predict 的服务器不近";
    let near = line(&[13.0, 91.0, 120.0]);
    assert!(near.contains("读一次 中位 91 ms（最快 13）") && !near.contains(far), "{near}");
    assert!(line(&[70.0, 91.0, 120.0]).contains(far));
    assert!(!line(&[]).contains(far));
}

// -- the status's first lines --

#[test]
fn the_status_begins_with_whether_it_buys_the_day_s_money_and_what_is_wrong() {
    run(async {
        let pairs = [("RULE_LEAD_MINUTES", "300"), ("RULE_MAX_DAILY_LOSS_USD", "400"), ("RULE_GOLD_1645_CENTS", "52")];
        let r = rig(start() - 6 * 3_600_000, &pairs);
        turn(&r).await;
        let lines = |r: &Rig| r.me.borrow().status().lines().map(String::from).collect::<Vec<_>>();
        let said = lines(&r);
        assert_eq!(said[0], "✅ 真实吃单，现在没有拦着的｜下一次出手 11-19 00:45：黄金休市前一档（05:45 开场）");
        assert_eq!(said[1], "今天：已结算 +$0.00，花了 $0.00｜停机线 −$400.00，没结算的全算亏还差 $400.00");
        assert_eq!(said[2], "✅ 登录、推送、行情、余额、时钟都正常");
        assert!(said[3].is_empty() && said[4].starts_with("规则吃单 "), "{said:?}");
        // past that moment: the next window's; a loss settled today, an order out
        r.clock.set(start() - 5 * 3_600_000 - 10 * 60_000);
        let day = day_of(r.clock.get());
        let lost = json!({"slug": "a", "rule": "gold_shut", "mode": "on", "start_ms": start() - DAY_MS, "end_ms": start() - DAY_MS + 900_000,
            "pnl": -100.0, "settled_day": day, "orders": []});
        let out = json!({"slug": "b", "rule": "gold_shut", "mode": "on", "start_ms": start(), "end_ms": start() + 900_000,
            "orders": [{"hash": "0x1", "state": "open", "shares": 100.0, "limit": 0.5, "at": r.clock.get(), "id": "z"}]});
        {
            let mut t = r.me.borrow_mut();
            for (key, rec) in [("a:on", lost), ("b:on", out)] {
                t.recs.insert(key.into(), rec.as_object().cloned().unwrap());
            }
            t.note("读盘口失败");
        }
        let said = lines(&r);
        assert!(said[0].ends_with("｜下一次出手 11-19 01:00：黄金休市 4 档（06:00 开场）"), "{}", said[0]);
        assert_eq!(said[1], "今天：已结算 −$100.00，花了 $50.00，没结算的 $50.00｜停机线 −$400.00，没结算的全算亏还差 $250.00");
        assert_eq!(said[2], "✅ 登录、推送、行情、余额、时钟都正常｜最近问题（11-19 00:50）：读盘口失败");
        assert_eq!(said.iter().filter(|l| l.contains("读盘口失败")).count(), 1);
        // an update that ended in a race: the new program is in place, this process still the old one
        let dir = std::env::temp_dir().join(format!("rt-exe-{}-{}", std::process::id(), crate::util::now_ms()));
        std::fs::create_dir_all(&dir).unwrap();
        let link = dir.join("exe");
        for (to, waits) in [("/opt/ruletaker/bin/ruletaker", false), ("/opt/ruletaker/bin/ruletaker (deleted)", true)] {
            let _ = std::fs::remove_file(&link);
            std::os::unix::fs::symlink(to, &link).unwrap();
            r.me.borrow_mut().exe = link.clone();
            assert_eq!(lines(&r)[2].contains("新版本已装好、还没换上"), waits, "{to}: {}", lines(&r)[2]);
        }
        std::fs::remove_dir_all(&dir).unwrap();
        assert!(!lines(&r)[2].contains("还没换上"));
        // the pushes gone, then the sign-in: what stops every order comes first, and is said once
        r.me.borrow_mut().by_market.insert(MID.into(), slug_of(start()));
        r.stream.fake_alive.set(Some(false));
        assert!(lines(&r)[2].starts_with("⚠️ Predict 推送连不上"), "{:?}", lines(&r)[2]);
        r.me.borrow_mut().ready_error = "HTTP 401: 登录过期".into();
        let said = lines(&r);
        assert!(said[0].starts_with("⏸ 现在不下单：真实交易未就绪：HTTP 401"), "{}", said[0]);
        assert!(!said[2].contains("登录或账户核对没过") && said[2].starts_with("⚠️ Predict 推送连不上"), "{}", said[2]);
        // no loss line set, recording only, off
        let r = rig(start() - 6 * 3_600_000, &[]);
        assert!(lines(&r)[1].ends_with("｜没设日亏损停机线"), "{:?}", lines(&r));
        let r = rig(start() - 6 * 3_600_000, &[("RULE_TAKER", "paper")]);
        let said = lines(&r);
        assert!(said[0].starts_with("🧪 只记录，不下真单") && said[1].starts_with("今天（只记录）：已结算 +$0.00"), "{said:?}");
        let r = rig(start() - 6 * 3_600_000, &[("RULE_TAKER", "off")]);
        let said = lines(&r);
        assert!(said[0] == "⏹ 关着，一张单都不下" && said[1].is_empty(), "{said:?}");
    });
}

#[test]
fn what_is_bought_next_is_each_rule_s_own_moment() {
    run(async {
        let next = async |ahead: i64, pairs: &[(&str, &str)]| {
            let r = rig(start() - ahead, pairs);
            turn(&r).await;
            r.me.borrow().next_buy(r.clock.get())
        };
        let only = |key: &'static str, cents: &'static str| -> Vec<(&'static str, &'static str)> {
            let mut all: Vec<(&'static str, &'static str)> = [
                "RULE_GOLD_SHUT_CENTS",
                "RULE_GOLD_SHUT_LIVE_CENTS",
                "RULE_GOLD_OPEN_CENTS",
                "RULE_GOLD_OPEN_LIVE_CENTS",
                "RULE_GOLD_1645_CENTS",
                "RULE_GOLD_0500_CENTS",
                "RULE_GOLD_0515_CENTS",
                "RULE_OIL_SHUT_CENTS",
                "RULE_OIL_SHUT_LIVE_CENTS",
                "RULE_OIL_OPEN_CENTS",
                "RULE_OIL_0045_CENTS",
                "RULE_GOLD_HEDGE_CENTS",
                "RULE_GOLD_HEDGE_LIVE_CENTS",
            ]
            .iter()
            .map(|k| (*k, "0"))
            .collect();
            all.push((key, cents));
            all.push(("RULE_LEAD_MINUTES", "300"));
            all
        };
        let hour = 3_600_000;
        assert_eq!(next(6 * hour, &only("RULE_GOLD_SHUT_CENTS", "55")).await, Some((start() - 5 * hour, "黄金休市 4 档", start())));
        // … in its course alone; without a makers' moment, the start
        assert_eq!(next(6 * hour, &only("RULE_GOLD_SHUT_LIVE_CENTS", "80")).await, Some((start() + 3_000, "黄金休市 4 档", start())));
        let mut plain = only("RULE_GOLD_SHUT_CENTS", "55");
        plain.push(("RULE_LEAD_MINUTES", "0"));
        assert_eq!(next(6 * hour, &plain).await, Some((start(), "黄金休市 4 档", start())));
        // oil's break rule in the seconds before the start, by its setting; none at all
        let mut oil = only("RULE_OIL_SHUT_CENTS", "58");
        oil.push(("RULE_OIL_SHUT_FROM_S", "300"));
        assert_eq!(next(6 * hour, &oil).await, Some((start() - 300_000, "原油休市 4 档", start())));
        assert_eq!(next(6 * hour, &only("RULE_GOLD_SHUT_CENTS", "0")).await, None);
    });
}

/// For the deployment's commands (rt.sh, vm-setup.sh): how long until a restart would come in the way, and when it would not.
#[test]
fn a_restart_is_told_how_long_it_is_quiet_and_from_when() {
    run(async {
        let minute = 60_000;
        // (the break's four windows alone: their makers at 01:00, 01:15, 01:30, 01:45 — busy from 00:59 to 02:00 —, their
        // starts from 06:00 on, looked at from 05:45)
        let pairs = [
            ("RULE_GOLD_SHUT_CENTS", "55"),
            ("RULE_GOLD_OPEN_CENTS", "0"),
            ("RULE_GOLD_0500_CENTS", "0"),
            ("RULE_GOLD_0515_CENTS", "0"),
            ("RULE_OIL_SHUT_CENTS", "0"),
            ("RULE_OIL_OPEN_CENTS", "0"),
            ("RULE_OIL_0045_CENTS", "0"),
            ("RULE_GOLD_HEDGE_CENTS", "0"),
            ("RULE_LEAD_MINUTES", "300"),
            ("RULE_FAST_HOURS", "off"),
        ];
        let at = |ahead: i64| start() - 300 * minute - ahead * minute;
        let r = rig(at(60), &pairs);
        turn(&r).await;
        let told = |now: i64| {
            r.clock.set(now);
            let t = r.me.borrow();
            let s = t.summary();
            (t.busy_in(now).map(|ms| ms / 1000), s["busy_in_s"].clone(), s["quiet_at"].clone(), t.quiet_from(now, taker::text::RESTART_QUIET_MS))
        };
        // an hour before: quiet now, 59 minutes of it
        assert_eq!(told(at(60)), (Some(3540), json!(3540), json!(bj(at(60), true)), Some(at(60))));
        assert_eq!(told(at(21)).3, Some(at(21)), "20 minutes to the warm-up: enough");
        // a quarter of an hour before: not enough for an update; from 02:00 on
        let after = start() - 240 * minute;
        assert_eq!(told(at(15)), (Some(840), json!(840), json!(bj(after, true)), Some(after)));
        assert_eq!(told(at(1)).0, Some(0));
        // in the middle of it, and between two of the makers' moments: still from 02:00 on
        assert_eq!(told(at(-20) + 7_000), (Some(0), json!(0), json!(bj(after, true)), Some(after)));
        assert_eq!(told(after).3, Some(after));
        // the next: the first window's start (looked at from 15 minutes before)
        assert_eq!(told(after).0, Some(3 * 3600 + 45 * 60));
        assert_eq!(r.me.borrow().summary()["next_buy"], json!(null), "every makers' moment is behind");
        r.clock.set(at(60));
        assert_eq!(r.me.borrow().summary()["next_buy"], format!("{} 黄金休市 4 档", bj(at(0), true)));
        // looked at each second now, whatever the hours say; switched off: nothing in the way
        r.me.borrow_mut().fast = true;
        assert_eq!(told(at(60)).1, json!(0));
        r.me.borrow_mut().settings.mode = "off".into();
        assert_eq!((told(at(-20)).1, told(at(-20)).3), (json!(null), Some(at(-20))));
    });
}

// -- the settings' own checks --

#[test]
fn an_unlimited_request_rate_is_said_by_the_self_check() {
    run(async {
        let r = rig(start() - 3 * 3_600_000, &[("PREDICT_RATE_PER_MIN", "0")]);
        let said = control::self_check(&r.me).await;
        assert!(said.contains("⚠️ 接口限速：没有限（PREDICT_RATE_PER_MIN=0）"), "{said}");
        let r = rig(start() - 3 * 3_600_000, &[("PREDICT_RATE_PER_MIN", "220")]);
        assert!(!control::self_check(&r.me).await.contains("接口限速：没有限"));
    });
}

// -- the rules' table --

#[test]
fn each_rule_s_market_is_the_one_its_name_says() {
    use crate::cards::{CL, STOCKS, XAU};
    use crate::rules::{RULES, STOCK_SYMBOLS};
    let mut stocks = vec![];
    for rule in &RULES {
        let card = rule.spec();
        match rule.market {
            "gold" => assert!(std::ptr::eq(card, &XAU), "{}", rule.key),
            "oil" => assert!(std::ptr::eq(card, &CL), "{}", rule.key),
            _ => {
                assert_eq!(rule.key, format!("stock_{}", card.stem));
                assert_eq!(rule.name, format!("美股 {}", card.coin));
                assert_eq!((card.symbol, card.key), (format!("{}USDT", card.coin).as_str(), format!("{}-15M", card.coin).as_str()));
                stocks.push(card.coin);
            }
        }
    }
    assert_eq!(stocks, STOCK_SYMBOLS);
    assert_eq!(STOCKS.iter().map(|c| c.coin).collect::<Vec<_>>(), STOCK_SYMBOLS);
}

/// What the keys' cooldown holds back is told as never sent — by its kind, whatever its words.
#[test]
fn an_order_held_back_by_the_cooldown_is_one_never_sent() {
    let held = RemoteError::held("换个说法", 7);
    assert!(held.unsent() && held.retry_after == 7 && held.status() == 0);
    assert!(!RemoteError::retry("HTTP 429: too many", 7).unsent());
}

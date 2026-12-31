//! The review of 12-31 (of 7297fe5): what it found, each with tests of its own. (The 3-second hold carried on by samples of
//! the same prices is with the hold's other tests, in review.rs.)
use super::*;

// -- a market's change mark is one a market, its windows may be two --

/// The break rule's 17:15 window, the one beside the hedge rule's on HEDGE_MID.
fn break_slug() -> String {
    slug_of(hstart())
}

fn break_word(r: &Rig) -> String {
    r.me.borrow().track.get(&break_slug()).map(|w| w.borrow().word.clone()).unwrap_or_default()
}

/// Until ``done`` says so, half a minute at the most: what a test waits for comes when it comes — a machine that is busy (the
/// one the update's own run of the tests is on) takes its time, and a wait of a set length would call that a failure.
async fn until(mut done: impl FnMut() -> bool) {
    let began = std::time::Instant::now();
    while !done() && began.elapsed().as_secs_f64() < 30.0 {
        crate::sync::sleep(0.005).await;
    }
}

/// A change of the book that comes while a window is on its way to its order (a sign-in to wait for) is looked at by the
/// market's other window at once — which took the market's mark with it: the first one's own look of it, the moment its order
/// is out, found nothing due and the new offer waited for the window's next second. The mark is passed on now.
#[test]
fn a_change_another_window_of_the_market_looked_at_is_the_one_under_way_s_to_see_as_well() {
    run(async {
        let (r, _feed) = hedge_rig(hstart() - 30_000, &[]).await;
        assert!(r.me.borrow().track.contains_key(&break_slug()) && r.me.borrow().track.contains_key(&hedge_key()));
        r.me.borrow().api.jwt.borrow_mut().clear();
        r.api.slow.borrow_mut().push(("/auth", 0.05));
        r.push(HEDGE_MID, next_book(&[("0.55", "8")], &[])); // (under SWEEP_SHARES: the order is for what is there)
        assert!(r.created().is_empty(), "the order waits for its sign-in");
        assert!(r.me.borrow().track[&break_slug()].borrow().busy, "{}", break_word(&r));
        // more at the price while it waits: the hedge rule's window looks at it — and takes the market's mark
        r.push(HEDGE_MID, next_book(&[("0.55", "8"), ("0.56", "9")], &[]));
        assert!(!r.me.borrow().stream.changed.borrow().contains(HEDGE_MID), "the other window took the mark");
        until(|| r.created().len() >= 2).await;
        crate::sync::sleep(0.05).await; // (and nothing more comes of it)
        r.sends().await;
        let bought: Vec<u128> = (0..r.created().len()).map(|i| r.taker_amount(i)).collect();
        assert_eq!(bought, [8 * crate::wallet::WEI, 9 * crate::wallet::WEI], "{}", break_word(&r));
        // (each look took the word of the change with it: nothing is left that would make another look due)
        let t = r.me.borrow();
        assert!(!t.track[&break_slug()].borrow().changed && !t.track[&hedge_key()].borrow().changed);
        assert!(!t.stream.changed.borrow().contains(HEDGE_MID));
    });
}

/// take_mark(): the mark is taken once, and each other window of that market is told — the one that takes it (borrowed by
/// its look) and the windows of other markets are not; one that is under way looks again when it ends.
#[test]
fn a_mark_taken_is_passed_on_to_the_market_s_other_windows_alone() {
    run(async {
        let (r, _feed) = hedge_rig(hstart() - 30_000, &[]).await;
        let (main, hedge) = {
            let t = r.me.borrow();
            (t.track[&break_slug()].clone(), t.track[&hedge_key()].clone())
        };
        let flags = || (main.borrow().changed, main.borrow().again, hedge.borrow().changed, hedge.borrow().again);
        assert_eq!(flags(), (false, false, false, false));
        let t = r.me.borrow();
        // no mark: nothing taken, no one told
        assert!(!t.take_mark(HEDGE_MID));
        assert_eq!(flags(), (false, false, false, false));
        // the hedge rule's window takes it: the break rule's is told — under way, it looks again
        t.stream.changed.borrow_mut().insert(HEDGE_MID.to_string());
        main.borrow_mut().busy = true;
        {
            let _looking = hedge.borrow_mut();
            assert!(t.take_mark(HEDGE_MID));
        }
        assert_eq!(flags(), (true, true, false, false));
        assert!(!t.take_mark(HEDGE_MID), "taken once");
        // another market's mark: neither window's
        main.borrow_mut().changed = false;
        t.stream.changed.borrow_mut().insert("another".to_string());
        assert!(t.take_mark("another"));
        assert_eq!(flags(), (false, true, false, false));
        // and the window told is due whatever the market's mark says — once: its look takes the word with it
        main.borrow_mut().busy = false;
        main.borrow_mut().changed = true;
        main.borrow_mut().look_ms = t.now();
        assert!(t.due(&mut main.borrow_mut(), t.now()));
        main.borrow_mut().changed = false;
        assert!(!t.due(&mut main.borrow_mut(), t.now()));
        // held back (a pause after a refusal): the mark it may not look at is the other window's all the same
        t.stream.changed.borrow_mut().insert(HEDGE_MID.to_string());
        main.borrow_mut().look_ms = t.now() + 5_000;
        main.borrow_mut().changed = true;
        assert!(!t.due(&mut main.borrow_mut(), t.now()));
        assert_eq!((main.borrow().changed, hedge.borrow().changed), (false, true));
        assert!(!t.stream.changed.borrow().contains(HEDGE_MID));
    });
}

// -- what the status and the pages say --

/// 黄金休市跌后买跌's course was told as the premium's ("按币安价差…") once gold's other rules were judged by it: it never
/// is — the quarter before fell and the index is no higher than the start, as live_guard has it.
#[test]
fn the_hedge_rule_s_course_is_told_as_its_own_whatever_judges_gold_s_other_rules() {
    run(async {
        let pairs = [("RULE_GOLD_HEDGE_LIVE_CENTS", "55"), ("RULE_GOLD_SHUT_LIVE_CENTS", "80"), ("RULE_GOLD_LIVE_JUDGE", "premium")];
        let (r, _feed) = hedge_rig(hstart() - 30_000, &pairs).await;
        let status = r.me.borrow().status();
        let line_of =
            |name: &str| status.lines().find(|l| l.starts_with(name)).unwrap_or_else(|| panic!("{name}: {status}")).to_string();
        let hedge = line_of("· 黄金休市跌后买跌");
        assert!(hedge.contains("｜盘中 ≤55¢（开场后 60 秒内，上一个 15 分钟收跌、指数没比起点高才买）"), "{hedge}");
        assert!(!hedge.contains("按币安价差"), "{hedge}");
        // the break's own rule is the premium's all the same
        assert!(line_of("· 黄金休市 4 档").contains("｜盘中 ≤80¢（按币安价差：已走的加上价差还会拉的"), "{status}");
    });
}

/// The oil rule's windows one by one: the ones of the mode the rule itself runs in. Recorded only beside real orders
/// (RULE_PAPER_RULES), its records are under "paper" — the status looked for the service's "on" and showed none of them.
#[test]
fn the_oil_rule_s_windows_are_reviewed_in_the_mode_the_rule_itself_runs_in() {
    run(async {
        let window = |mode: &str, start_ms: i64| {
            let rec = json!({"slug": format!("cl-{start_ms}"), "rule": "oil_shut", "mode": mode, "side": "", "follow": true,
                "start_ms": start_ms, "end_ms": start_ms + 900_000, "orders": [], "result": "down",
                "lean": {"marks": [{"before": 15_000, "at": -15_000, "premium": 2.0, "side": "", "toward": "up", "edge": 1.0}]}});
            (crate::rules::rid(&format!("cl-{start_ms}"), mode), rec.as_object().cloned().unwrap())
        };
        let title = |r: &Rig| {
            let status = r.me.borrow().status();
            status.lines().find(|l| l.starts_with("原油按价差逐场")).map(str::to_string).unwrap_or_default()
        };
        // recorded only, the service on real orders: its "paper" windows — and they are said to be recorded only
        let (day, at) = (86_400_000, start() - 400_000); // (the windows of the day before, looked at as today's is followed)
        let (r, _feed) = follow_rig(at, &[("RULE_PAPER_RULES", "oil_shut")]).await;
        let windows =
            [window("paper", start() - day), window("paper", start() - day - 900_000), window("on", start() - day - 1_800_000)];
        for (key, rec) in windows {
            r.me.borrow_mut().recs.insert(key, rec);
        }
        assert_eq!(title(&r), "原油按价差逐场（只记录，没真买）（最近 2 场，北京时间；溢价 = 标记价比指数高多少，基点）：");
        // on real orders itself: the real ones, told as ever
        let (r, _feed) = follow_rig(at, &[]).await;
        for (key, rec) in [window("paper", start() - day), window("on", start() - day - 900_000)] {
            r.me.borrow_mut().recs.insert(key, rec);
        }
        assert_eq!(title(&r), "原油按价差逐场（最近 1 场，北京时间；溢价 = 标记价比指数高多少，基点）：");
        // the whole service recording only: its windows, the mode said once at the top of the status as ever
        let (r, _feed) = follow_rig(at, &[("RULE_TAKER", "paper")]).await;
        for (key, rec) in [window("paper", start() - day), window("on", start() - day - 900_000)] {
            r.me.borrow_mut().recs.insert(key, rec);
        }
        assert_eq!(title(&r), "原油按价差逐场（最近 1 场，北京时间；溢价 = 标记价比指数高多少，基点）：");
    });
}

/// A sum of nothing is a negative zero in Rust: the review's rows of a rule that bought nothing went out as "-0.0", and the
/// page showed "-0" shares and "$-0.00".
#[test]
fn no_number_goes_out_as_a_negative_zero() {
    let nothing: f64 = std::iter::empty::<f64>().sum();
    assert!(nothing.is_sign_negative(), "what the fix is for");
    assert_eq!(crate::util::jf(nothing).to_string(), "0.0");
    assert_eq!(crate::util::jf(crate::util::round_to(-0.00001, 4)).to_string(), "0.0");
    assert_eq!(crate::util::jf(-0.25).to_string(), "-0.25");
    assert_eq!(crate::util::jf(0.25).to_string(), "0.25");
    assert_eq!(crate::util::jf(f64::NAN), Value::Null);
    // the review of no records: each rule that may buy has its row, with nothing in it
    let settings = crate::config::RuleSettings::parse(&env_of(&[("RULE_TAKER", "on")]), None).unwrap();
    let got = crate::review::review(&crate::rules::Recs::new(), &settings, start(), 30);
    let rows = got["rules"].as_array().unwrap();
    assert!(!rows.is_empty());
    for row in rows {
        for field in ["shares", "cost", "pnl"] {
            assert_eq!(row[field].to_string(), "0.0", "{field} of {}", row["name"]);
        }
    }
    for mode in ["on", "paper"] {
        for field in ["shares", "cost", "pnl"] {
            assert_eq!(got["totals"][mode][field].to_string(), "0.0", "{mode} {field}");
        }
    }
}

/// The page's own words (no browser runs in these tests: the lines are pinned, and tried in a real one when they change).
#[test]
fn the_page_says_an_empty_setting_and_a_zero_as_they_are() {
    let page = crate::server::PAGE;
    for part in [
        // a setting left empty: "（空）", not its unit alone ("$", "份")
        r#"if(v==="")return"（空）";if(v==="0"&&f.zero)"#,
        // no "-0", no "$-0.00"
        r#"const unz=s=>/[1-9]/.test(s)?s:s.replace("-","");"#,
        r#"const usd=x=>x==null?"—":"$"+unz("#,
        r#"const num=x=>x==null?"—":unz("#,
        // a rule that buys either side is neither's colour
        r#"class:r.side==="up"?"ok":r.side==="down"?"bad":null"#,
        // a control's answer stays on the page
        r#"const box=$("report");box.classList.remove("hide");box.textContent=m"#,
        // a narrow phone, a long value
        ".fields{display:grid;grid-template-columns:repeat(auto-fill,minmax(min(320px,100%),1fr));gap:10px}",
        r#"class:f.kind==="number"?null:"wide""#,
        // a service that only records: the day's "spent" is what the recorded orders would have cost, and said so
        r#""已结算盈亏"+(s.mode==="paper"?"（真买的）｜只记录的成本 ":"｜已花 ")+usd(t.spent)+(s.mode==="paper"?"（没真花）":"")"#,
    ] {
        assert!(page.contains(part), "{part}");
    }
}

// -- the orders' records --

/// A fill Predict's record of an order names after the window settled (its match events would correct the P&L once they
/// state it — and until they do, or should they never, it stood as settled, those shares in no result): worked out again
/// with them at once, and told.
#[test]
fn a_fill_named_after_the_window_settled_is_in_its_result_at_once() {
    run(async {
        let r = rig(start() - 3_600_000, &[]);
        let (fake, tg) = notices(&r);
        r.found().await;
        r.push(MID, book(&[("0.55", "10")], &[]));
        r.sends().await;
        let (key, hash) = (slug_of(start()), r.order(0).s("hash"));
        {
            let mut t = r.me.borrow_mut();
            let o = t.order_mut(&key, &hash).unwrap();
            o.insert("filled".into(), json!(4.0));
            o.insert("avg".into(), json!(0.55));
            o.insert("avg_stated".into(), json!(true));
            o.insert("fee".into(), json!(0.0));
            o.insert("told".into(), json!(4.0));
            let rec = t.recs.get_mut(&key).unwrap();
            rec.insert("result".into(), json!("up"));
            rec.insert("pnl".into(), json!(1.8)); // (4 shares at 55¢, paid 1 each)
        }
        // not a settled record's: nothing but the fill
        let row = |shares: u128| {
            crate::obj! {"status" => "OPEN", "amount" => (10 * WEI).to_string(), "amountFilled" => (shares * WEI).to_string()}
        };
        orders::take_fills(&mut r.me.borrow_mut(), &key, &hash, &row(4));
        assert_eq!(r.me.borrow().recs.get(&key).unwrap().f("pnl"), 1.8);
        // six more named now: ten shares in the result, the new ones at the order's limit until their price is read
        orders::take_fills(&mut r.me.borrow_mut(), &key, &hash, &row(10));
        let rec = r.me.borrow().recs.get(&key).cloned().unwrap();
        let (held, paid) = (crate::rules::net(&rec), crate::rules::cost(&rec));
        assert_eq!(r.order(0).f("filled"), 10.0);
        assert!((rec.f("pnl") - (held - paid)).abs() < 1e-6 && rec.f("pnl") > 4.0, "{} of {held} - {paid}", rec.f("pnl"));
        let said = told(&fake, &tg, "记账更正").await;
        assert_eq!(said.len(), 1, "{said:?}");
        assert!(said[0].contains("结算之后 Predict 又记了 6 份成交，这一场的盈亏 +$1.80 → "), "{said:?}");
    });
}

/// A pre-sent order Predict's own record shows open ten seconds after it went out rests on the book (what a MARKET order
/// should never do): from then on a rest as any other — its withdrawal asked again a second on when the first ask failed
/// (not ten), and asked while every key cools.
#[test]
fn a_pre_sent_order_known_to_rest_is_withdrawn_as_any_rest_is() {
    run(async {
        let r = presend_rig(2_000, &[]).await;
        *r.api.feed.borrow_mut() = None;
        r.api.market_rests.set(true);
        presend_turn(&r).await;
        let (at, hash) = (r.order(0).i("at"), r.order(0).s("hash"));
        assert!(!r.order(0).t("rests"));
        // read open after its ten seconds — and the ask to withdraw it fails
        r.api.fail.borrow_mut().insert("remove");
        r.clock.set(at + taker::PRESEND_READ_MS);
        orders::follow(&r.me).await;
        let o = r.order(0);
        assert!(o.t("rests") && o.state() == "open" && r.api.removed.borrow().is_empty(), "{o:?}");
        assert_eq!(o.i("next_ms") - r.clock.get(), taker::FOLLOW_EVERY_MS, "asked again a second on, as a rest is");
        // every key cooling: asked all the same — and taken off
        r.api.fail.borrow_mut().remove("remove");
        r.me.borrow().api.cool_key(0);
        assert!(r.me.borrow().cooling() > 0.0);
        r.advance(taker::FOLLOW_EVERY_MS);
        orders::follow(&r.me).await;
        assert_eq!((r.order(0).state(), r.api.removed.borrow().len()), ("cancelling", 1), "{:?}", r.order(0));
        assert_eq!(r.order(0).s("hash"), hash);
        // one within its ten seconds is Predict's own to end, as ever: not asked while the keys cool
        let r = presend_rig(2_000, &[]).await;
        *r.api.feed.borrow_mut() = None;
        r.api.market_rests.set(true);
        presend_turn(&r).await;
        r.me.borrow().api.cool_key(0);
        r.advance(1_000);
        let hash = r.order(0).s("hash");
        r.me.borrow_mut().order_mut(&slug_of(start()), &hash).unwrap().insert("next_ms".into(), json!(0));
        orders::follow(&r.me).await;
        assert!(r.api.removed.borrow().is_empty() && !r.order(0).t("rests"));
    });
}

/// A book read by REST for a market let go while the read was out was held for good (a push of it is turned away; nothing
/// forgets a market no connection is subscribed to).
#[test]
fn a_rest_read_of_a_market_let_go_is_not_held() {
    let s = BookStream::new("", 1);
    s.fake_alive.set(Some(true));
    let asks = || crate::predict::predict_levels(&json!([[0.55, 10]]), false);
    assert!(!s.merge("7", vec![], asks(), crate::util::mono(), 0));
    assert!(s.held("7").is_none() && s.changed.borrow().is_empty());
    s.want(&["7".to_string()].into_iter().collect());
    s.merge("7", vec![], asks(), crate::util::mono(), 0);
    assert!(s.held("7").is_some() && s.changed.borrow().contains("7"));
}

/// The rate-limit headers were kept to 40 characters a value: Predict's two policies are 34 — a third one named, the answer's
/// own policy was cut off and a second's budget read as the minute's (which holds every pre-sent order under its reserve).
#[test]
fn a_long_rate_limit_policy_is_read_whole() {
    let header = |k: &str, v: &str| (k.to_string(), v.to_string());
    let policy = r#""rpd";q=1000000;w=86400, "rpm";q=2000;w=60, "rps";q=160;w=1"#;
    assert!(policy.len() > 40);
    let second = [header("RateLimit-Limit", "160"), header("RateLimit-Remaining", "159"), header("RateLimit-Policy", policy),
                  header("Content-Type", "application/json")];
    let kept = crate::http::limits_of(&second).join("; ");
    assert_eq!(kept, format!("ratelimit-limit: 160; ratelimit-remaining: 159; ratelimit-policy: {policy}"));
    assert_eq!(crate::http::budget_of(&kept), None, "the second's budget is not the minute's");
    let minute = [header("ratelimit-limit", "2000"), header("ratelimit-remaining", "1873"), header("ratelimit-policy", policy)];
    assert_eq!(crate::http::budget_of(&crate::http::limits_of(&minute).join("; ")), Some((2000, 1873)));
    // (kept within bounds all the same)
    let long = [header("ratelimit-policy", &"x".repeat(1_000))];
    assert_eq!(crate::http::limits_of(&long)[0].len(), "ratelimit-policy: ".len() + crate::http::LIMIT_CHARS);
}

/// An order answered with its fields at the top (no "data" around them — as a cancel's and an order's read are taken
/// already) was "an answer with nothing to read": the order an unknown one, looked for by its hash seconds later.
#[test]
fn an_order_s_answer_with_its_fields_at_the_top_is_read() {
    run(async {
        let r = rig(start() - 3_600_000, &[]);
        r.found().await;
        r.api.fail.borrow_mut().insert("bare_order");
        r.push(MID, book(&[("0.55", "100")], &[]));
        r.sends().await;
        let o = r.order(0);
        assert!(o.state() == "open" && o.s("id").starts_with("id") && !o.t("error"), "{:?}", (o.state(), o.s("id"), o.s("error")));
        // one that names no order — no "data", no id at the top — is what it was: nothing to read, its order looked for by
        // its hash
        let r = rig(start() - 3_600_000, &[]);
        r.found().await;
        r.api.fail.borrow_mut().insert("void_order");
        r.push(MID, book(&[("0.55", "100")], &[]));
        r.sends().await;
        let o = r.order(0);
        assert_eq!(o.state(), "unknown");
        assert!(o.s("error").contains("下单应答没有可读的内容（订单可能已被接受，按哈希核对）"), "{}", o.s("error"));
    });
}

/// The wallet's events: a session over without a word of why (it panicked) left its feed "ok" — every pre-sent order's fate
/// waited for on a line nobody reads — or "still opening" for good. It is no feed: said, and opened again.
#[test]
fn a_wallet_feed_whose_session_ended_without_a_word_is_opened_again() {
    run(async {
        for left in ["ok", ""] {
            let dead = crate::stream::WalletFeed::over(left).await;
            assert!(dead.ended() && !dead.ok());
            assert_eq!(dead.why(), "连接意外结束了");
            let r = presend_rig(2_000, &[]).await;
            let fresh = r.stream.fake_feed.borrow().clone().unwrap();
            {
                let mut t = r.me.borrow_mut();
                t.presend_feed = Some(dead.clone());
                t.presend_feed_ms = t.now() - taker::PRESEND_FEED_RETRY_MS;
                assert_eq!(t.presend_why(), format!("钱包事件推送连接意外结束了，{} 秒后重连", taker::PRESEND_FEED_RETRY_MS / 1000));
            }
            presend_turn(&r).await;
            let now = r.me.borrow().presend_feed.clone().unwrap();
            assert!(Rc::ptr_eq(&now, &fresh) && now.ok(), "opened again ({left:?})");
        }
        // one that ended saying why is told as it says; one still at work is what its state says
        let said = crate::stream::WalletFeed::over("订阅被拒绝：x").await;
        assert!(!said.ended() && said.why() == "订阅被拒绝：x");
        let live = crate::stream::WalletFeed::detached("ok");
        assert!(live.ok() && !live.ended() && live.why() == "ok");
    });
}

/// A journal with lines that do not read is kept beside as it was, then begun anew — also when that copy could not be made:
/// the lines an order may be among were gone with it. Now the journal itself stays (and is not emptied while it runs).
#[test]
fn a_damaged_journal_that_cannot_be_kept_beside_is_not_emptied() {
    run(async {
        let (dir, path) = store_at("journal-unkept");
        let r = rig_with(start() - 3_600_000, Store::open(&path).unwrap(), FakePredict::new(), &[]);
        let (fake, tg) = notices(&r);
        let file = r.me.borrow().journal_path();
        let text = "not json at all\n";
        std::fs::write(&file, text).unwrap();
        // (where the copy would go: taken by a folder)
        let (day, h, m, s, _) = crate::util::wall(r.clock.get(), crate::util::BEIJING_MS);
        std::fs::create_dir_all(format!("{file}.bad-{day}-{h:02}{m:02}{s:02}")).unwrap();
        assert_eq!(r.me.borrow_mut().recover(), None);
        assert_eq!(std::fs::read_to_string(&file).unwrap(), text, "the journal as it was");
        let said = told(&fake, &tg, "订单日志").await;
        assert!(said.len() == 1 && said[0].contains("另存一份也没成") && said[0].contains("日志原样留着不清空"), "{said:?}");
        // nor emptied while the service runs, however quiet it gets
        r.advance(taker::journal::JOURNAL_QUIET_MS * 3);
        r.me.borrow_mut().empty_journal();
        assert_eq!(std::fs::read_to_string(&file).unwrap(), text);
        let _ = std::fs::remove_dir_all(dir);
    });
}

// -- US stock windows, the oil rule's review marks --

/// stock_feed()'s Binance with an Up signal, its last trade (the read of 8 s before the start) held back till the event is set.
fn held_feed(t0: i64) -> (Rc<crate::index::IndexFeed>, Rc<crate::sync::Event>) {
    let (feed, _) = stock_feed(t0, 100.1, 100.12);
    let (quick, let_go) = (feed.getter.borrow().clone().unwrap(), Rc::new(crate::sync::Event::new()));
    let held = let_go.clone();
    let getter: crate::index::Getter = Rc::new(move |path: String, params: Vec<(String, String)>| {
        let slow = path == "aggTrades";
        let (answer, held) = (quick(path, params), held.clone());
        Box::pin(async move {
            if slow {
                held.wait().await;
            }
            answer.await
        })
    });
    *feed.getter.borrow_mut() = Some(getter);
    (feed, let_go)
}

/// The AVGO window's signal as its record of ``mode`` keeps it (None: no such record).
fn stock_kept(r: &Rig, t0: i64, mode: &str) -> Option<Obj> {
    r.me.borrow().record(&avgo_slug(t0), Some(mode)).map(|rec| rec.obj("stock").cloned().unwrap_or_default())
}

/// A read of Binance slower than the window's last moment: its signal's record was made when it came back — with no speed
/// record, the window let go before (the very windows the speed record is kept for: the slow ones).
#[test]
fn a_stock_signal_read_after_its_window_was_let_go_keeps_its_speed_record() {
    run(async {
        let t0 = start();
        let (feed, let_go) = held_feed(t0);
        let r = stock_rig(t0, feed, &[("RULE_STOCK", "on")]).await;
        r.clock.set(t0 - 60_000);
        r.push(STOCK_MID, next_book(&[("0.53", "40"), ("0.54", "100")], &[]));
        r.clock.set(t0 - 57_000);
        stock_steps(&r).await;
        r.clock.set(t0 - 7_800);
        taker::stock::stock_tick(&r.me);
        crate::sync::sleep(0.02).await;
        // the window let go at its last moment, its read of 8 s before the start still out
        r.clock.set(t0 - 5_900);
        flow::turn(&r.me).await;
        assert!(!r.me.borrow().track.contains_key(&avgo_slug(t0)) && stock_kept(&r, t0, "on").is_none());
        r.clock.set(t0 - 5_000);
        let_go.set();
        crate::sync::sleep(0.05).await;
        let st = stock_kept(&r, t0, "on").expect("the signal's record");
        let speed = st.obj("speed").cloned().unwrap_or_default();
        assert_eq!((st.s("side").as_str(), speed.i("s_at"), speed.i("lot")), ("up", 5_000, 25), "{st:?}");
        assert!(r.created().is_empty());
    });
}

/// The rule switched off while its read of Binance is out: no record of a signal no settings ask for.
#[test]
fn a_stock_signal_read_after_the_rule_was_switched_off_leaves_no_record() {
    run(async {
        for from in ["paper", "on"] {
            let t0 = start();
            let (feed, let_go) = held_feed(t0);
            let r = stock_rig(t0, feed, &[("RULE_STOCK", from)]).await;
            r.clock.set(t0 - 57_000);
            stock_steps(&r).await;
            r.clock.set(t0 - 7_800);
            taker::stock::stock_tick(&r.me);
            crate::sync::sleep(0.02).await;
            r.clock.set(t0 - 7_700);
            let stock_off = [("RULE_STOCK", "off"), ("RULE_STOCK_SYMBOLS", "AVGO"), ("RULE_STOCK_JUDGE", "ds")];
            let off = [("RULE_GOLD", "off"), ("RULE_OIL", "off"), stock_off[0], stock_off[1], stock_off[2]];
            super::review::set_to(&r, &off);
            flow::turn(&r.me).await;
            r.clock.set(t0 - 7_600);
            let_go.set();
            crate::sync::sleep(0.05).await;
            assert!(stock_kept(&r, t0, "on").is_none() && stock_kept(&r, t0, "paper").is_none(), "{from}");
            assert!(r.created().is_empty());
        }
    });
}

/// A US stock window's one look that finds under one share on offer: on real orders it was left with the signal's own word
/// and counted with no book short of its shares — as the record-only mode counts the very same book. Both say it now.
#[test]
fn a_stock_window_with_a_crumb_on_offer_is_counted_as_a_book_short_of_its_shares() {
    run(async {
        for mode in ["on", "paper"] {
            let t0 = start();
            let r = stock_rig(t0, stock_feed(t0, 100.1, 100.12).0, &[("RULE_STOCK", mode)]).await;
            r.clock.set(t0 - 60_000);
            r.push(STOCK_MID, next_book(&[("0.53", "0.4"), ("0.54", "100")], &[]));
            for before in [57_000, 7_800, 6_640] {
                r.clock.set(t0 - before);
                stock_steps(&r).await;
            }
            let why = "盘口 ≤53¢ 的涨只有 0.4 份，不够 25 份整笔，这一场不买";
            assert_eq!(stock_word(&r), why, "{mode}");
            let st = stock_kept(&r, t0, mode).expect("the signal's record");
            assert_eq!((st.t("looked"), st.t("short"), st.s("why").as_str(), st.f("depth")), (true, true, why, 0.4), "{mode}: {st:?}");
            let status = r.me.borrow().status();
            let today = status.lines().find(|l| l.starts_with("· 今天")).unwrap_or_default();
            assert!(today.contains("买到 0 场，盘口不够整笔 1 场"), "{mode}: {today}");
            assert!(r.created().is_empty());
        }
    });
}

/// A US stock window's order refused because its market moved: the market is found again at once — and its one look was
/// spent, "looked at once already", nothing bought. The look is its again.
#[test]
fn a_stock_window_whose_order_went_nowhere_looks_again_with_its_market_found() {
    run(async {
        let t0 = start();
        let r = stock_rig(t0, stock_feed(t0, 100.1, 100.12).0, &[("RULE_STOCK", "on")]).await;
        r.clock.set(t0 - 60_000);
        r.push(STOCK_MID, next_book(&[("0.53", "40"), ("0.54", "100")], &[]));
        for before in [57_000, 7_800] {
            r.clock.set(t0 - before);
            stock_steps(&r).await;
        }
        *r.api.create_error.borrow_mut() = Some(refusal("create_order_market_token_not_found"));
        // (the order answered as the network answers one: after its look has ended — no look is under way to see that
        // another is asked for)
        r.api.slow.borrow_mut().push(("/orders", 0.03));
        r.clock.set(t0 - 6_640);
        stock_steps(&r).await;
        // (no turn of the main loop from here on, no tick of the stocks': the look is the window's own, asked for by the
        // refusal itself — the next turn may come a second on, past the window's last moment)
        until(|| r.created().len() >= 2).await;
        for _ in 0..2 {
            settle_tasks().await; // (and no third comes of it)
            r.sends().await;
        }
        assert_eq!((r.created().len(), stock_word(&r).as_str()), (2, "已下单：涨 ≤53¢ × 25 份"));
        assert!(stock_win(&r).borrow().market.is_some());
    });
}

/// The oil rule's review mark of 15 s before the start is due at the very moment a window that buys nothing in its course is
/// let go: a book pushed at that moment let it go first, and the mark was never taken ("前 15 秒 没记到").
#[test]
fn the_oil_window_s_last_review_mark_is_taken_as_it_is_let_go() {
    run(async {
        for push_first in [true, false] {
            let (r, feed) = follow_rig(start() - 20_000, &[]).await;
            binance(&r, &feed, "60.000", "60.018");
            r.clock.set(start() - 15_000);
            if push_first {
                r.push(OIL_MID, next_book(&[("0.62", "100")], &[]));
            }
            r.clock.set(start() - 14_500);
            binance(&r, &feed, "60.000", "60.018");
            flow::turn(&r.me).await;
            let rec = oil_rec(&r, "on");
            let marks: Vec<i64> =
                rec.obj("lean").map(|l| l.arr("marks").iter().map(|m| m["before"].as_i64().unwrap_or(0)).collect()).unwrap_or(vec![]);
            assert_eq!(marks, [15_000], "a book push first: {push_first}");
        }
    });
}

// -- the bot, the page, the settings --

/// One of the bot's two loops ended by a fault of the program (nothing else ends one): the notices were gone for as long as the
/// service ran, with nothing said. The loop is begun again, the fault counted, told once and shown by the self-check.
#[test]
fn a_fault_in_the_bot_s_sending_does_not_end_its_messages() {
    run(async {
        let first = Cell::new(true);
        let fake = FakeTelegram::new(move |method| {
            if method == "sendMessage" && first.replace(false) {
                panic!("(the test's own fault, while a message is sent)");
            }
            Ok(br#"{"ok":true,"result":true}"#.to_vec())
        });
        let tg = Rc::new(crate::telegram::Telegram::new("111:notices", &[], 42, false, true, "", fake.clone()));
        tg.restart_s.set(0.01);
        let task = tokio::task::spawn_local(tg.clone().run());
        let texts = || -> Vec<String> {
            let calls = fake.calls.borrow();
            calls.iter().filter(|(m, _)| m == "sendMessage").map(|(_, b)| b["text"].as_str().unwrap_or("").to_string()).collect()
        };
        tg.send("第一条");
        until(|| tg.faults.get() > 0).await;
        tg.send("第二条");
        until(|| texts().iter().any(|t| t == "第二条")).await;
        let texts = texts();
        assert_eq!(tg.faults.get(), 1);
        assert!(texts.iter().any(|t| t.contains("Telegram 发消息的循环出错中断了") && t.contains("已自动重新开始")), "{texts:?}");
        assert!(texts.iter().any(|t| t == "第二条"), "the messages after the fault go out: {texts:?}");
        assert!(tg.health().1.contains("收发消息的循环出过 1 次程序错误"), "{}", tg.health().1);
        tg.stop();
        let _ = task.await;
    });
}

/// A loop that faults whatever it is given is not begun again every few seconds for good: twice as long after each fault that
/// came upon the one before.
#[test]
fn a_loop_of_the_bot_s_that_faults_every_time_is_begun_again_ever_less_often() {
    run(async {
        let faulty = Rc::new(Cell::new(true));
        let on = faulty.clone();
        let fake = FakeTelegram::new(move |method| {
            if method == "sendMessage" && on.get() {
                panic!("(the test's own fault, at every message)");
            }
            Ok(br#"{"ok":true,"result":true}"#.to_vec())
        });
        let tg = Rc::new(crate::telegram::Telegram::new("111:notices", &[], 42, false, true, "", fake.clone()));
        tg.restart_s.set(0.02);
        for n in 0..40 {
            tg.send(&format!("第 {n} 条"));
        }
        let began = std::time::Instant::now();
        let task = tokio::task::spawn_local(tg.clone().run());
        // (begun again 0.02, 0.04, 0.08, 0.16 s after each fault: the fifth no sooner than 0.3 s on — a busy machine makes it
        // later, never sooner; every 0.02 s it would have been there after 0.08 s)
        until(|| tg.faults.get() >= 5).await;
        let took = began.elapsed().as_secs_f64();
        assert!(tg.faults.get() >= 5 && took >= 0.29, "{} faults in {took} s", tg.faults.get());
        // (and told once, not at every fault: what waits — the word of it behind the messages — goes out as the bot stops)
        faulty.set(false);
        tg.stop();
        let _ = task.await;
        let told = {
            let calls = fake.calls.borrow();
            calls.iter().filter(|(m, b)| m == "sendMessage" && b["text"].as_str().unwrap_or("").contains("循环出错中断了")).count()
        };
        assert_eq!(told, 1);
    });
}

/// … and the loop that takes the commands: one that ended left the bot answering nothing until the service was restarted.
#[test]
fn a_fault_in_the_bot_s_polling_does_not_end_its_commands() {
    use std::collections::VecDeque;
    struct Faulty {
        polls: Cell<usize>,
        answers: RefCell<VecDeque<Value>>,
        sent: RefCell<Vec<(String, Value)>>,
    }
    impl Transport for Faulty {
        fn request(&self, req: Req) -> LocalBoxFuture<'_, Res<Vec<u8>>> {
            Box::pin(async move {
                let method = req.url.rsplit('/').next().unwrap_or("").to_string();
                let body: Value = serde_json::from_slice(req.payload.as_deref().map(Vec::as_slice).unwrap_or(b"{}")).unwrap();
                if method != "getUpdates" {
                    self.sent.borrow_mut().push((method, body));
                    return Ok(br#"{"ok":true,"result":{"username":"b"}}"#.to_vec());
                }
                self.polls.set(self.polls.get() + 1);
                if self.polls.get() == 1 {
                    panic!("(the test's own fault, while the commands are taken)");
                }
                let next = self.answers.borrow_mut().pop_front();
                match next {
                    Some(updates) => Ok(serde_json::to_vec(&json!({"ok": true, "result": updates})).unwrap()),
                    None => std::future::pending().await,
                }
            })
        }
    }
    run(async {
        let update = json!({"update_id": 5, "message": {"text": "/status", "chat": {"id": 42}, "from": {"id": 42}}});
        let answers = RefCell::new(VecDeque::from([json!([update])]));
        let fake = Rc::new(Faulty { polls: Cell::new(0), answers, sent: RefCell::new(vec![]) });
        let tg = Rc::new(crate::telegram::Telegram::new("111:notices", &[], 42, true, true, "222:c", fake.clone()));
        tg.restart_s.set(0.01);
        let ran = Rc::new(RefCell::new(vec![]));
        let kept = ran.clone();
        *tg.handler.borrow_mut() = Some(Rc::new(move |c: String, a: String| {
            kept.borrow_mut().push(format!("{c} {a}"));
            Box::pin(async { "好了".to_string() })
        }));
        let task = tokio::task::spawn_local(tg.clone().run());
        let told = || {
            let sent = fake.sent.borrow();
            let word = "Telegram 收命令的循环出错中断了";
            sent.iter().filter(|(m, b)| m == "sendMessage" && b["text"].as_str().unwrap_or("").contains(word)).count()
        };
        until(|| !ran.borrow().is_empty() && told() > 0).await;
        crate::sync::sleep(0.05).await; // (and nothing more comes of it)
        assert_eq!(tg.faults.get(), 1);
        assert_eq!(*ran.borrow(), vec!["/status ".to_string()], "the command that came after the fault is run");
        assert_eq!(told(), 1);
        // (and the self-check's line of the bot is no longer a fine one)
        let (fine, line) = tg.health();
        assert!(!fine && line.contains("在收命令") && line.contains("收发消息的循环出过 1 次程序错误"), "{line}");
        tg.stop();
        let _ = task.await;
    });
}

/// The main loop ended by a fault of the program went out as "🛑 规则吃单服务停止", exit code 0 — as if someone had stopped it.
#[test]
fn a_main_loop_ended_by_a_fault_is_not_told_as_a_stop() {
    run(async {
        let fine = tokio::task::spawn_local(async {}).await;
        assert_eq!(crate::ending(&fine), (0, "🛑 规则吃单服务停止".to_string()));
        let fault = tokio::task::spawn_local(async {
            if crate::util::now_ms() > 0 {
                panic!("(the test's own fault, in the place of the main loop)");
            }
        })
        .await;
        let (code, word) = crate::ending(&fault);
        assert_eq!(code, 1);
        assert!(word.starts_with("🚨 规则吃单主循环出错退出了（程序错误），不是有人停的。") && word.contains("自动重启"), "{word}");
        assert!(word.contains("bash deploy/gcp/rt.sh logs"), "{word}");
    });
}

/// The order test: a market whose book is not quoted for Up is not used (the test order's price would be set against the other
/// side's book — a look and the small-order trial refuse such a market too); and two windows of one market are one market to
/// try, not two of the four tries.
#[test]
fn the_order_test_takes_no_market_quoted_for_down_and_tries_each_market_once() {
    run(async {
        // (the quarter's BTC market, the one the test falls back on: listed with Down first)
        let r = rig(start() - 3_600_000, &[]);
        r.api.list(MID, &format!("btc-updown-15m-{}", (r.clock.get() - r.clock.get() % 900_000) / 1000), "OPEN");
        r.api.books.borrow_mut().insert(MID.into(), json!({"bids": [["0.40", "10"]], "asks": [["0.60", "10"]]}));
        let down_first =
            json!([{"name": "Down", "indexSet": 1, "onChainId": TOKEN_DOWN}, {"name": "Up", "indexSet": 2, "onChainId": TOKEN_UP}]);
        r.api.markets.borrow_mut().get_mut(MID).unwrap().insert("outcomes".into(), down_first);
        let text = control::order_test(&r.me).await;
        assert!(text.starts_with("❌ 没找到能做挂单测试的市场"), "{text}");
        assert!(text.contains("这个市场把“跌”列在第一个结果，盘口方向未确认，不拿它测"), "{text}");
        assert!(r.created().is_empty());
        // the break's rule and the one that buys Down after a Down window follow one market
        let (r, _feed) = hedge_rig(hstart() - 600_000, &[]).await;
        assert_eq!(r.me.borrow().track.values().filter(|w| w.borrow().market.is_some()).count(), 2);
        r.api.markets.borrow_mut().get_mut(HEDGE_MID).unwrap().insert("tradingStatus".into(), json!("CLOSED"));
        let text = control::order_test(&r.me).await;
        assert_eq!(text.matches("撮合没开启").count(), 1, "{text}");
    });
}

/// The self-check's line of Binance's index is of the rules the feed keeps its connection for — the gold rule that buys Down
/// after a Down window among them, which had no line: a feed down, and the self-check all green.
#[test]
fn the_self_check_s_index_line_is_of_the_rules_the_feed_is_kept_for() {
    run(async {
        let check = async |pairs: &[(&str, &str)]| {
            let r = rig(start() - 3 * 3_600_000, pairs);
            flow::turn(&r.me).await;
            let (wanted, rules) = (r.me.borrow().index_wanted(), r.me.borrow().index_rules().len());
            (wanted, rules, control::self_check(&r.me).await)
        };
        let (wanted, rules, said) = check(&[("RULE_GOLD_HEDGE_CENTS", "55")]).await;
        assert!(wanted && rules == 1, "{rules}");
        assert!(said.contains("❌ 币安指数没连上：") && said.contains("黄金休市跌后买跌都不会买"), "{said}");
        // recorded only: a warning, the rule named
        let (_, _, said) = check(&[("RULE_GOLD_HEDGE_CENTS", "55"), ("RULE_PAPER_RULES", "gold_hedge")]).await;
        assert!(said.contains("⚠️ 币安指数没连上：只记录的规则（黄金休市跌后买跌）记不下来"), "{said}");
        // the service off: no rule needs the index, and no line of it
        let (wanted, rules, said) = check(&[("RULE_TAKER", "off"), ("RULE_GOLD_HEDGE_CENTS", "55")]).await;
        assert!(!wanted && rules == 0 && !said.contains("币安指数"), "{said}");
        // no rule by the index at all: no line either
        let (wanted, _, said) = check(&[]).await;
        assert!(!wanted && !said.contains("币安指数"), "{said}");
    });
}

/// The settings' list: a long value (a list of accounts) made each button as long as the value; and a card Telegram would not
/// change (a message too old, or deleted) left the tap looking as if it did nothing, with no word of it anywhere.
#[test]
fn a_long_value_is_cut_short_on_the_settings_buttons_and_a_card_not_changed_is_sent_anew() {
    run(async {
        let answer = Rc::new(RefCell::new(String::new()));
        let said = answer.clone();
        let fake = FakeTelegram::new(move |method| {
            let refusal = said.borrow().clone();
            if method == "editMessageText" && !refusal.is_empty() {
                return Ok(serde_json::to_vec(&json!({"ok": false, "description": refusal})).unwrap());
            }
            Ok(br#"{"ok":true,"result":true}"#.to_vec())
        });
        let tg = Rc::new(crate::telegram::Telegram::new("", &[], 42, true, true, "222:commands", fake.clone()));
        let peers = format!("Alpha=0x{},Beta=0x{},Gamma=0x{}", "1".repeat(40), "2".repeat(40), "3".repeat(40));
        let r = rig(start() - 3_600_000, &[("RULE_PEERS", &peers)]);
        let me = r.me.clone();
        *tg.settings_view.borrow_mut() = Some(Rc::new(move || me.borrow().settings_view()));
        let (_, markup) = tg.settings_card();
        let rows = markup["inline_keyboard"].as_array().unwrap();
        let button = rows.iter().find(|row| row[0]["callback_data"] == "f:RULE_PEERS").expect("the accounts' button");
        let text = button[0]["text"].as_str().unwrap();
        assert!(text.ends_with("：Alpha=0x1111111111111111…"), "{text}");
        let longest = rows.iter().map(|row| row[0]["text"].as_str().unwrap_or("").chars().count()).max().unwrap();
        assert!(longest < 70, "{longest}");
        // (the field's own card has the value whole)
        assert!(tg.field_card("RULE_PEERS").unwrap().0.contains(&format!("0x{}", "3".repeat(40))));
        let tap = |data: &str| {
            json!({"update_id": 1, "callback_query": {"id": "q1", "data": data, "from": {"id": 42},
                   "message": {"message_id": 78, "chat": {"id": 42}}}})
        };
        let sent = |fake: &FakeTelegram| fake.methods().iter().filter(|m| *m == "sendMessage").count();
        // the card as it is already: nothing to do, nothing sent
        *answer.borrow_mut() = "Bad Request: message is not modified: specified new message content is the same".into();
        tg.on_update(&tap("f:RULE_PEERS"));
        settle_tasks().await;
        tg.drain(1.0).await;
        assert_eq!(sent(&fake), 0);
        // a message Telegram will not change: the card comes as a message of its own
        *answer.borrow_mut() = "Bad Request: message can't be edited".into();
        tg.on_update(&tap("f:RULE_PEERS"));
        settle_tasks().await;
        tg.drain(1.0).await;
        assert_eq!(sent(&fake), 1);
        let card = fake.last("sendMessage");
        assert!(card["text"].as_str().unwrap().contains("对比") && card["reply_markup"].to_string().contains("← 设置"), "{card}");
    });
}

/// The review page's rows of the rules that bought nothing yet: a service that only records had a "real orders" row of each
/// (and one that is off, too), all zeros.
#[test]
fn the_review_has_no_real_orders_row_of_a_rule_that_only_records() {
    use crate::config::RuleSettings;
    let now = start() + 86_400_000;
    let rows = |pairs: &[(&str, &str)]| -> Vec<(String, String)> {
        let settings = RuleSettings::parse(&env_of(pairs), None).unwrap();
        let got = crate::review::review(&crate::rules::Recs::new(), &settings, now, 30);
        let row = |x: &Value| (x["rule"].as_str().unwrap().to_string(), x["mode"].as_str().unwrap().to_string());
        got["rules"].as_array().unwrap().iter().map(row).collect()
    };
    let has = |rows: &[(String, String)], rule: &str, mode: &str| rows.iter().any(|(r, m)| r == rule && m == mode);
    // real orders: each rule that may buy has its row, in the mode it buys in
    let on = rows(&[("RULE_TAKER", "on"), ("RULE_PAPER_RULES", "gold_0515")]);
    assert!(has(&on, "gold_shut", "on") && has(&on, "gold_0515", "paper") && !has(&on, "gold_0515", "on"), "{on:?}");
    // the service records only: every row a recorded one
    let paper = rows(&[("RULE_TAKER", "paper")]);
    assert!(has(&paper, "gold_shut", "paper") && paper.iter().all(|(_, mode)| mode == "paper"), "{paper:?}");
    // off: nothing may buy, no row of nothing
    assert_eq!(rows(&[("RULE_TAKER", "off")]), vec![]);
}

/// The US stocks' settings: a list of separators alone was "no stock" (the rule on, buying nothing, saying nothing); "all"
/// beside other hours was those hours alone.
#[test]
fn the_stock_settings_take_no_list_without_a_stock_and_read_all_among_other_hours() {
    use crate::config::RuleSettings;
    let parse = |pairs: &[(&str, &str)]| RuleSettings::parse(&env_of(pairs), None);
    for none in [",", " , ，", "，，"] {
        let said = parse(&[("RULE_STOCK", "paper"), ("RULE_STOCK_SYMBOLS", none)]).err().unwrap_or_default();
        assert!(said.starts_with("RULE_STOCK_SYMBOLS 里一个股票代码也没有") && said.contains("RULE_STOCK=off"), "{none:?}: {said}");
    }
    // (empty and "all" are every stock, as before; a list is its stocks)
    for all in ["", "all", " ALL "] {
        assert_eq!(parse(&[("RULE_STOCK_SYMBOLS", all)]).unwrap().stock.symbols.len(), crate::rules::STOCK_SYMBOLS.len(), "{all:?}");
    }
    assert_eq!(parse(&[("RULE_STOCK_SYMBOLS", "avgo, NVDA,")]).unwrap().stock.symbols, ["AVGO", "NVDA"]);
    for all in ["all", "all,pre", "pre all", "night,all,post"] {
        assert_eq!(parse(&[("RULE_STOCK_HOURS", all)]).unwrap().stock.hours, [true; 4], "{all}");
    }
    assert_eq!(parse(&[("RULE_STOCK_HOURS", "pre")]).unwrap().stock.hours.iter().filter(|on| **on).count(), 1);
    assert!(parse(&[("RULE_STOCK_HOURS", ",")]).is_err());
}

/// The page's switch of the mode: one not changed (above the deploy's RULE_TAKER, no mode at all) was answered as done.
#[test]
fn the_page_is_told_a_mode_not_changed_as_not_done() {
    run(async {
        let r = rig(start() - 3_600_000, &[("RULE_TAKER", "paper")]);
        let (q, mut h) = (HashMap::new(), HashMap::new());
        h.insert("x-rt".to_string(), "1".to_string());
        let post = async |body: &str| -> Value {
            let said = crate::server::route(&r.me, "", "POST", "/api/control", &q, &h, body.as_bytes()).await;
            serde_json::from_str(&said.body).unwrap()
        };
        let said = post(r#"{"action":"mode","arg":"on"}"#).await;
        assert_eq!(said["ok"], false, "{said}");
        assert!(said["message"].as_str().unwrap().contains("这里最多调到 paper"), "{said}");
        assert_eq!(r.me.borrow().settings.mode, "paper");
        let said = post(r#"{"action":"mode","arg":"fast"}"#).await;
        assert_eq!(said["ok"], false, "{said}");
        // one it may be changed to, and the one it is in already: done
        let said = post(r#"{"action":"mode","arg":"off"}"#).await;
        assert_eq!((said["ok"].clone(), r.me.borrow().settings.mode.as_str()), (json!(true), "off"), "{said}");
        let said = post(r#"{"action":"mode","arg":" OFF "}"#).await;
        assert_eq!(said["ok"], true, "{said}");
        // (the other actions as they were)
        let said = post(r#"{"action":"pause"}"#).await;
        assert_eq!(said["ok"], true, "{said}");
    });
}

/// ADMIN_USER_ID misspelt in the settings file: the bot answers nobody — and the file's check said nothing of the name (it
/// looked at RULE_…, TELEGRAM_… and the like, not at ADMIN_…).
#[test]
fn a_misspelt_admin_setting_in_the_file_is_named() {
    let dir = std::env::temp_dir().join(format!("ruletaker-audit-admin-{}", std::process::id()));
    std::fs::create_dir_all(&dir).unwrap();
    let file = dir.join("ruletaker.env");
    let db = dir.join("state.sqlite3").to_string_lossy().to_string();
    std::fs::write(&file, "RULE_TAKER=paper\nADMIN_USERID=42\nTELEGRAM_COMMANDS=on\nADMINISTRATOR=1\n").unwrap();
    let file = file.to_string_lossy().to_string();
    let env = env_of(&[("STATE_DB", &db)]);
    let (code, text) = crate::settings_command(Some(&file), &env, &[]);
    assert_eq!((code, text.as_str()), (0, "⚠️ 没有 ADMIN_USERID 这个设置（是不是 ADMIN_USER_ID？）：写了也不起作用\n"));
    let _ = std::fs::remove_dir_all(dir);
}

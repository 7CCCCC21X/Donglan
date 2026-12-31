//! 黄金休市开场溢价 (RULE_GOLD_START): gold's break windows bought Up in the first minute after their start, once Binance's
//! premium was high enough as they started — recorded only by default.
use super::review::{sample, set_to};
use super::*;
use crate::config::RuleSettings;
use crate::index::IndexFeed;
use crate::rules::{OPENING_SUFFIX, rule_of};

const ALONE: [(&str, &str); 7] = [
    ("RULE_OIL", "off"),
    ("RULE_GOLD_SHUT_CENTS", "0"),
    ("RULE_GOLD_OPEN_CENTS", "0"),
    ("RULE_GOLD_0500_CENTS", "0"),
    ("RULE_GOLD_0515_CENTS", "0"),
    ("RULE_GOLD_START", "on"),
    ("RULE_INDEX_HOLD_S", "0"),
];

fn pairs_with<'a>(more: &[(&'a str, &'a str)]) -> Vec<(&'a str, &'a str)> {
    let mut all: Vec<(&'a str, &'a str)> = ALONE.to_vec();
    all.extend_from_slice(more);
    all
}

fn gold_feed() -> Rc<IndexFeed> {
    Rc::new(IndexFeed::new(&["XAUUSDT"], "https://fapi.binance.test", "wss://fstream.binance.test/market"))
}

/// The 17:00 New York window's market found, ``ahead`` ms before its start; the rule on (its price, premium and shares the
/// defaults, 50 shares), the others off — but for ``more``.
async fn opening_rig(ahead: i64, more: &[(&str, &str)]) -> (Rig, Rc<IndexFeed>) {
    opening_rig_in(Store::memory(), ahead, more).await
}

async fn opening_rig_in(store: Store, ahead: i64, more: &[(&str, &str)]) -> (Rig, Rc<IndexFeed>) {
    let feed = gold_feed();
    let r = rig_full(start() - ahead, store, FakePredict::new(), &pairs_with(more), Some(feed.clone()));
    {
        let mut t = r.me.borrow_mut();
        let now = t.now();
        t.plan(now);
        t.planned_ms = now;
    }
    r.api.list(MID, &slug_of(start()), "OPEN");
    flow::turn(&r.me).await;
    assert!(r.me.borrow().track.get(&key()).unwrap().borrow().market.is_some(), "{}", word(&r));
    (r, feed)
}

fn key() -> String {
    format!("{}{OPENING_SUFFIX}", slug_of(start()))
}

fn word(r: &Rig) -> String {
    r.me.borrow().track.get(&key()).map(|w| w.borrow().word.clone()).unwrap_or_default()
}

fn rec(r: &Rig, mode: &str) -> Obj {
    r.me.borrow().record(&key(), Some(mode)).cloned().unwrap_or_else(|| panic!("no record: {}", word(r)))
}

/// Binance's pair stamped ``at`` ms from the start, here 40 ms later: the mark price ``bps`` over an index a cent up or down on
/// the second before.
fn premium(r: &Rig, feed: &IndexFeed, at: i64, bps: f64) {
    r.clock.set(start() + at + 40);
    let index = 4000.0 + (at.div_euclid(1000).rem_euclid(2)) as f64 * 0.01;
    let mark = index * (1.0 + bps / 1e4);
    sample(feed, "XAUUSDT", &format!("{index:.2}"), &format!("{mark:.4}"), start() + at);
}

fn sent(r: &Rig, n: usize) {
    assert_eq!(r.created().len(), n, "{}", word(r));
}

#[test]
fn its_windows_are_the_break_s_four_each_followed_under_a_key_of_its_own() {
    use crate::rules::{market_slug, rule_for_key, track_key, windows};
    let rule = rule_of("gold_start").unwrap();
    let day = windows(rule, start() - 1, start() + 86_400_000 - 1);
    let quarter = 15 * 60_000;
    assert_eq!(day, (0..4).map(|k| start() + k * quarter).collect::<Vec<_>>());
    for at in day {
        let key = track_key(rule, at);
        assert_eq!((market_slug(&key), key.strip_suffix("~start")), (slug_of(at).as_str(), Some(slug_of(at).as_str())));
        assert_eq!(rule_for_key(&key).map(|r| r.key), Some("gold_start"));
        // the others on the market keep their keys
        assert_eq!(rule_for_key(&slug_of(at)).map(|r| r.key), Some("gold_shut"));
        let down = format!("{}~down", slug_of(at));
        assert_eq!((market_slug(&down), rule_for_key(&down).map(|r| r.key)), (slug_of(at).as_str(), (at != start()).then_some("gold_hedge")));
    }
    assert!(rule_for_key(&format!("{}~start", slug_of(start() + 4 * quarter))).is_none(), "no opening window at 18:00");
    assert!(rule_for_key(&format!("{}~other", slug_of(start()))).is_none());
    assert_eq!((rule.side, rule.in_play(), rule.suffix()), ("up", true, "~start"));
}

#[test]
fn its_settings_are_checked_kept_and_asked_about_before_they_loosen() {
    let of = |pairs: &[(&str, &str)]| {
        let env: Env = pairs.iter().map(|(k, v)| (k.to_string(), v.to_string())).collect();
        RuleSettings::parse(&env, None)
    };
    // without a word of it in the settings: recorded only, 7 basis points, 75¢, the market's shares
    let bare = of(&[("RULE_TAKER", "on"), ("RULE_GOLD_SHARES", "150")]).unwrap();
    let o = &bare.opening;
    assert_eq!((o.mode.as_str(), o.bps, o.cents, o.shares), ("paper", 7.0, 75, 0));
    let rule = rule_of("gold_start").unwrap();
    assert!(bare.paper_rule("gold_start") && !bare.paper_rule("gold_shut") && !bare.one_mode());
    assert_eq!((bare.price("gold_start"), bare.live_price("gold_start"), bare.shares_for(rule)), (0, 75, 150));
    let own = of(&[("RULE_GOLD_START", "ON"), ("RULE_GOLD_START_CENTS", "72"), ("RULE_GOLD_START_BPS", "8.5"), ("RULE_GOLD_START_SHARES", "60"), ("RULE_GOLD_SHARES", "150")]).unwrap();
    assert!(!own.paper_rule("gold_start") && own.one_mode());
    assert_eq!((own.live_price("gold_start"), own.opening.bps, own.shares_for(rule)), (72, 8.5, 60));
    assert_eq!(own.shares_for(rule_of("gold_shut").unwrap()), 150);
    assert_eq!(of(&[("RULE_GOLD_START", "off")]).unwrap().live_price("gold_start"), 0);
    // (switched on, but named among the rules recorded only: recorded only)
    let named = of(&[("RULE_TAKER", "on"), ("RULE_GOLD_START", "on"), ("RULE_PAPER_RULES", "gold_start")]).unwrap();
    assert!(named.paper_rule("gold_start") && !named.one_mode() && named.live_price("gold_start") == 75);
    for (name, bad) in [
        ("RULE_GOLD_START", "yes"),
        ("RULE_GOLD_START_CENTS", "0"),
        ("RULE_GOLD_START_CENTS", "96"),
        ("RULE_GOLD_START_CENTS", "70.5"),
        ("RULE_GOLD_START_BPS", "0"),
        ("RULE_GOLD_START_BPS", "101"),
        ("RULE_GOLD_START_SHARES", "-1"),
    ] {
        assert!(of(&[(name, bad)]).unwrap_err().contains(name), "{name}={bad}");
    }
    // as the bot and the control page keep it: written out and read back the same
    let shown = crate::console::current(&own, 0.0);
    let four = ["RULE_GOLD_START", "RULE_GOLD_START_CENTS", "RULE_GOLD_START_BPS", "RULE_GOLD_START_SHARES"];
    assert_eq!(four.map(|k| shown[k].as_str()), ["on", "72", "8.5", "60"]);
    let saved: crate::console::Saved = four.iter().map(|k| (k.to_string(), shown[*k].clone())).collect();
    assert_eq!(crate::console::build(&Env::new(), &saved, "on").unwrap().0.opening, own.opening);
    let fields: Vec<&str> = crate::console::groups().iter().flat_map(|(_, fs)| fs).map(|f| f.key).collect();
    assert!(four.iter().all(|k| fields.contains(k)));
    // what spends more is asked about first; recorded only, nothing is
    let asks = |before: &[(&str, &str)], after: &[(&str, &str)]| {
        let parsed = |more: &[(&str, &str)]| {
            let mut all = vec![("RULE_TAKER", "on"), ("RULE_GOLD_START", "on"), ("RULE_GOLD_START_SHARES", "60")];
            all.extend_from_slice(more);
            of(&all).unwrap()
        };
        crate::console::loosened((&parsed(before), 0.0), (&parsed(after), 0.0)).join("\n")
    };
    let paper = ("RULE_GOLD_START", "paper");
    assert!(asks(&[paper], &[]).contains("黄金休市开场溢价"), "{}", asks(&[paper], &[]));
    assert!(asks(&[("RULE_GOLD_START", "off")], &[]).contains("黄金休市开场溢价"));
    assert_eq!(asks(&[], &[("RULE_GOLD_START_CENTS", "80")]), "黄金休市开场溢价：最高 75¢ → 80¢");
    assert_eq!(asks(&[], &[("RULE_GOLD_START_BPS", "6")]), "黄金休市开场溢价的门槛降低：7 → 6 基点");
    assert!(asks(&[], &[("RULE_GOLD_START_SHARES", "90")]).starts_with("黄金休市开场溢价"), "{}", asks(&[], &[("RULE_GOLD_START_SHARES", "90")]));
    for (before, after) in [
        (vec![], vec![paper]),
        (vec![], vec![("RULE_GOLD_START_CENTS", "70")]),
        (vec![], vec![("RULE_GOLD_START_BPS", "9")]),
        (vec![], vec![("RULE_GOLD_START_SHARES", "50")]),
        (vec![paper], vec![paper, ("RULE_GOLD_START_CENTS", "90"), ("RULE_GOLD_START_BPS", "1"), ("RULE_GOLD_START_SHARES", "900")]),
    ] {
        assert_eq!(asks(&before, &after), "", "{before:?} {after:?}");
    }
}

/// Its first seconds are the race's — from the start on, recorded only or not —, no start line is read for its window — it is
/// judged by none —, and no makers' moment hours before is its own.
#[test]
fn its_first_seconds_are_the_race_s_and_no_start_line_is_read_for_it() {
    run(async {
        for mode in ["on", "paper"] {
            let (r, feed) = opening_rig(20_000, &[("RULE_GOLD_START", mode), ("RULE_LEAD_MINUTES", "300")]).await;
            let quiet = |at: i64| r.me.borrow().quiet_ms(start() + at);
            assert_eq!([quiet(-1_001), quiet(-1_000), quiet(0), quiet(11_999), quiet(12_000)], [0, 13_000, 12_000, 1, 0], "{mode}");
            for s in -1..=2 {
                premium(&r, &feed, s * 1000, 8.0);
            }
            flow::course_reads(&r.me, start() + 2_040);
            let w = r.me.borrow().track.get(&key()).cloned().unwrap();
            assert!(w.borrow().candle_task.is_none() && w.borrow().strike_task.is_none(), "{mode}");
            assert_eq!(r.me.borrow().moment(&w.borrow()), 0, "{mode}");
        }
    });
}

/// 7.2 basis points as the window starts: Up bought once it has started, 75¢ the most, the window's shares — nothing before.
#[test]
fn a_premium_over_the_line_at_the_start_buys_up_after_it() {
    run(async {
        let (r, feed) = opening_rig(20_000, &[]).await;
        r.push(MID, next_book(&[("0.70", "20"), ("0.75", "40"), ("0.80", "500")], &[("0.68", "50")]));
        assert!(word(&r).contains("开场那一刻看币安溢价，≥7 基点就在开场后 60 秒内买"), "{}", word(&r));
        for s in (1..=5).rev() {
            premium(&r, &feed, -s * 1000, 7.2);
        }
        assert_eq!(word(&r), "溢价够了，等开场");
        assert!(r.me.borrow().record(&key(), None).is_none(), "nothing noted before the start");
        sent(&r, 0);
        premium(&r, &feed, 0, 7.2);
        sent(&r, 1);
        let created = r.created();
        let body = &created[0]["data"];
        assert_eq!((&body["strategy"], &body["order"]["tokenId"]), (&json!("LIMIT"), &json!(TOKEN_UP)));
        assert_eq!(body["pricePerShare"], (75 * 10u128.pow(16)).to_string());
        assert_eq!(r.taker_amount(0), 50 * WEI);
        r.sends().await;
        let got = rec(&r, "on");
        assert_eq!((got.s("rule"), got.s("side"), got.s("slug")), ("gold_start".into(), "up".into(), key()));
        let o = crate::rules::orders(&got).next().unwrap();
        assert!(o.t("live") && o.f("limit") == 0.75 && o.state() == "open", "{o:?}");
        let said = got.obj("opening").unwrap();
        assert!((said.f("premium") - 7.2).abs() < 0.01 && said.i("at") == 40, "{said:?}");
        assert_eq!((said.f("best"), said.f("depth"), said.i("offer")), (0.70, 60.0, 40));
        // its order stands to the window's end, not to the start behind it
        assert!(o.i("expires") > start() / 1000 + 60, "{o:?}");
        // the market's own key has no record: the two are apart
        assert!(r.me.borrow().record(&slug_of(start()), None).is_none());
    });
}

/// Under the line as the window starts: not bought, however high it goes after — and reviewed all the same.
#[test]
fn a_premium_short_of_the_line_at_the_start_buys_nothing_in_that_window() {
    run(async {
        let (r, feed) = opening_rig(20_000, &[]).await;
        r.push(MID, next_book(&[("0.60", "100")], &[]));
        for s in (1..=5).rev() {
            premium(&r, &feed, -s * 1000, 9.0); // (high enough all the while before)
        }
        premium(&r, &feed, 0, 6.8);
        assert_eq!(word(&r), "开场时溢价 +6.8 基点，不到 7 基点，这一场不买");
        for s in 1..=20 {
            premium(&r, &feed, s * 1000, 12.0);
            r.push(MID, next_book(&[("0.60", &(100 + s).to_string())], &[]));
        }
        sent(&r, 0);
        assert_eq!(word(&r), "开场时溢价 +6.8 基点，不到 7 基点，这一场不买");
        let got = rec(&r, "on");
        assert!(crate::rules::orders(&got).next().is_none() && !got.obj("opening").unwrap().contains_key("best"));
        // settled: which way it went is told on its record, nothing bought
        assert!(orders::review_due(&got));
        r.api.markets.borrow_mut().insert(MID.into(), settled(MID, ["Up", "Down"], 2));
        r.clock.set(start() + 15 * 60_000 + taker::SETTLE_AFTER_MS + 1_000);
        orders::settle(&r.me).await;
        let got = rec(&r, "on");
        assert_eq!((got.s("result"), got.none("pnl")), ("down".into(), true));
        assert!(!orders::review_due(&got));
    });
}

/// RULE_INDEX_HOLD_S: the three seconds may have run before the start — then the window's first sample buys —; begun later, or
/// broken since, they run first. The premium at the start stays what it was.
#[test]
fn its_three_seconds_may_run_before_the_start() {
    run(async {
        let hold = [("RULE_INDEX_HOLD_S", "3")];
        let offers = |k: i64| next_book(&[("0.70", &(100 + k).to_string())], &[]);
        // from 4 s before on
        let (r, feed) = opening_rig(20_000, &hold).await;
        r.push(MID, offers(0));
        for s in -4..0 {
            premium(&r, &feed, s * 1000, 8.0);
        }
        sent(&r, 0);
        premium(&r, &feed, 0, 8.0);
        sent(&r, 1);
        // over the line from the second before the start on: two seconds after it
        let (r, feed) = opening_rig(20_000, &hold).await;
        r.push(MID, offers(0));
        for (s, bps, left) in [(-3, 6.0, ""), (-2, 6.0, ""), (-1, 8.0, ""), (0, 8.0, "2.0"), (1, 8.0, "1.0")] {
            premium(&r, &feed, s * 1000, bps);
            r.push(MID, offers(s + 10));
            sent(&r, 0);
            if !left.is_empty() {
                assert_eq!(word(&r), format!("溢价够了，要连续 3 秒都是这样才买（还差 {left} 秒）"));
            }
        }
        premium(&r, &feed, 2_000, 8.0);
        sent(&r, 1);
        // Binance silent from the start on: its last sample is a second of them, however long the book is looked at
        let (r, feed) = opening_rig(20_000, &hold).await;
        for s in -2..=0 {
            premium(&r, &feed, s * 1000, 8.0); // (the feed's very first is no change of it: not looked at)
        }
        for k in 1..=48 {
            r.clock.set(start() + k * 100);
            r.push(MID, offers(k));
            sent(&r, 0);
            assert_eq!(word(&r), "溢价够了，要连续 3 秒都是这样才买（还差 2.0 秒）");
        }
        // held, nothing on the book at its price; a dip: the run begins again, the start's own premium as it was
        let (r, feed) = opening_rig(20_000, &hold).await;
        r.push(MID, next_book(&[("0.90", "100")], &[]));
        for s in -4..=1 {
            premium(&r, &feed, s * 1000, 8.0);
        }
        assert!(word(&r).contains("盘口没有 ≤75¢ 的涨（最低 90¢）"), "{}", word(&r));
        premium(&r, &feed, 2_000, 6.5);
        assert_eq!(word(&r), "溢价现在 +6.5 基点，不到 7 基点，不买");
        r.push(MID, offers(0));
        for s in 3..6 {
            premium(&r, &feed, s * 1000, 8.0);
            sent(&r, 0);
        }
        premium(&r, &feed, 6_000, 8.0);
        sent(&r, 1);
        r.sends().await;
        let got = rec(&r, "on");
        assert!((got.obj("opening").unwrap().f("premium") - 8.0).abs() < 0.01, "{got:?}");
    });
}

/// 75¢ at the most, and only in the first minute; what its book had is on its record.
#[test]
fn it_buys_no_dearer_than_its_price_and_only_in_the_first_minute() {
    run(async {
        let (r, feed) = opening_rig(5_000, &[]).await;
        for s in -3..=0 {
            premium(&r, &feed, s * 1000, 9.0);
        }
        r.push(MID, next_book(&[("0.76", "300")], &[("0.70", "20")]));
        assert_eq!(word(&r), "盘中：盘口没有 ≤75¢ 的涨（最低 76¢）");
        // 59 s in: an offer at its price is bought …
        let late = |r: &Rig, feed: &IndexFeed, s: i64| {
            premium(r, feed, (s - 1) * 1000, 9.0);
            premium(r, feed, s * 1000, 9.0);
        };
        late(&r, &feed, 58);
        r.clock.set(start() + 60_001);
        r.push(MID, next_book(&[("0.70", "300")], &[]));
        sent(&r, 0); // … past the minute none, and the window is let go
        flow::turn(&r.me).await;
        assert!(!r.me.borrow().track.contains_key(&key()));
        let said = rec(&r, "on").obj("opening").cloned().unwrap();
        assert_eq!((said.f("best"), said.f("depth"), said.contains_key("offer")), (0.76, 0.0, false));
        let (r, feed) = opening_rig(5_000, &[]).await;
        for s in -3..=0 {
            premium(&r, &feed, s * 1000, 9.0);
        }
        late(&r, &feed, 59);
        r.push(MID, next_book(&[("0.75", "8")], &[]));
        sent(&r, 1);
        assert_eq!(r.taker_amount(0), 8 * WEI); // (few shares there: those; twenty or more, all the window still wants)
        // a price of its own
        let (r, feed) = opening_rig(5_000, &[("RULE_GOLD_START_CENTS", "80"), ("RULE_GOLD_START_SHARES", "20")]).await;
        for s in -3..=0 {
            premium(&r, &feed, s * 1000, 9.0);
        }
        r.push(MID, next_book(&[("0.76", "300")], &[]));
        sent(&r, 1);
        assert_eq!((r.taker_amount(0), &r.created()[0]["data"]["pricePerShare"]), (20 * WEI, &json!((80 * 10u128.pow(16)).to_string())));
    });
}

/// As it comes, with RULE_TAKER on: what it would buy recorded at the book's prices, told once — no order, no request —, and its
/// book looked at to the end of its minute.
#[test]
fn it_records_only_until_it_is_switched_on() {
    run(async {
        let (r, feed) = opening_rig(20_000, &[("RULE_GOLD_START", "paper"), ("RULE_GOLD_SHARES", "150")]).await;
        let tg = listening(&r);
        let calls = r.api.calls.borrow().len();
        for s in -3..=0 {
            premium(&r, &feed, s * 1000, 8.4);
        }
        r.push(MID, next_book(&[("0.71", "30"), ("0.75", "10")], &[]));
        assert_eq!(word(&r), "盘中 只记录：涨 72.0¢ × 40 份");
        // more on the book later in the minute: seen, not recorded as bought again
        for (s, there) in [(4, "90"), (9, "120"), (15, "60")] {
            premium(&r, &feed, s * 1000 - 1000, 8.4);
            premium(&r, &feed, s * 1000, 8.4);
            r.push(MID, next_book(&[("0.69", there)], &[]));
        }
        assert!(word(&r).starts_with("只记录：这一场盘中已记过"), "{}", word(&r));
        crate::sync::sleep(0.05).await;
        sent(&r, 0);
        let asked = r.api.calls.borrow().iter().skip(calls).cloned().collect::<Vec<_>>();
        assert!(asked.iter().all(|c| c.starts_with("GET ") || c == "POST /auth"), "{asked:?}");
        let t = r.me.borrow();
        assert!(t.record(&key(), Some("on")).is_none());
        let paper = t.record(&key(), None).expect("its record").clone();
        assert_eq!((paper.s("mode"), crate::rules::filled(&paper), crate::rules::orders(&paper).count()), ("paper".into(), 40.0, 1));
        let said = paper.obj("opening").unwrap();
        assert_eq!((said.f("best"), said.f("depth"), said.i("offer") < 1_000), (0.69, 120.0, true), "{said:?}");
        // no money of the day's: nothing spent, nothing at risk
        assert_eq!((t.spent_today(t.now(), "on"), t.open_risk(None)), (0.0, 0.0));
        let told: Vec<String> = taken(&tg).into_iter().map(|(text, _)| text).filter(|text| text.contains("只记录，没下单")).collect();
        assert_eq!(told.len(), 1, "{told:?}");
        assert!(told[0].contains("买涨 均价 72.0¢ × 40 份（黄金休市开场溢价盘中 ≤75¢；开场时溢价 +8.4 基点）"), "{told:?}");
        let status = t.status();
        assert!(status.contains("· 黄金休市开场溢价 买涨 ≤75¢（只记录）：开场那一刻币安溢价（标记价比指数高多少）≥7 基点，才在开场后 60 秒内买"), "{status}");
        assert!(status.contains("｜近 30 天看了 1 场，1 场开场时溢价 ≥7 基点（还没出结果）；其中 1 场盘口有 ≤75¢ 的（一次最多平均 120 份、"), "{status}");
        assert!(!status.contains("设了盘中价格的规则开场后接着买"), "{status}");
    });
}

/// What it was decided on still holds as its order leaves: the premium now, the start's by the line in force, the first minute.
#[test]
fn its_order_is_checked_again_as_it_leaves() {
    run(async {
        let (r, feed) = opening_rig(20_000, &[]).await;
        for s in -3..=0 {
            premium(&r, &feed, s * 1000, 8.0);
        }
        r.push(MID, next_book(&[("0.70", "100")], &[]));
        r.sends().await;
        let hash = crate::rules::orders(&rec(&r, "on")).next().unwrap().s("hash");
        r.me.borrow_mut().sending.insert(hash.clone(), key());
        let why = |r: &Rig| r.me.borrow().before_send(&hash);
        assert_eq!(why(&r), "");
        premium(&r, &feed, 1_000, 6.9);
        assert_eq!(why(&r), "盘中：溢价现在 +6.9 基点，不到 7 基点，不买");
        premium(&r, &feed, 2_000, 8.0);
        assert_eq!(why(&r), "");
        set_to(&r, &pairs_with(&[("RULE_GOLD_START_BPS", "9")]));
        assert_eq!(why(&r), "盘中：开场时溢价 +8.0 基点，不到 9 基点，这一场不买");
        set_to(&r, &pairs_with(&[]));
        assert_eq!(why(&r), "");
        r.clock.set(start() + 60_001);
        assert_eq!(why(&r), "盘中：开场 60 秒后不再买");
    });
}

/// The premium at the start is a sample's of the start: one from before is waited past, none for ten seconds is none.
#[test]
fn with_no_sample_at_the_start_the_window_is_left_alone() {
    run(async {
        let (r, feed) = opening_rig(20_000, &[]).await;
        r.push(MID, next_book(&[("0.70", "100")], &[]));
        for s in [-6, -5, -4] {
            premium(&r, &feed, s * 1000, 12.0);
        }
        // the start: the last sample 4 s old — not the start's
        r.clock.set(start() + 100);
        flow::turn(&r.me).await;
        assert_eq!(word(&r), "开场那一刻的溢价还没读到");
        sent(&r, 0);
        // the next comes 3 s after it, the pushes back: that one is
        premium(&r, &feed, 3_000, 7.5);
        assert!((rec(&r, "on").obj("opening").unwrap().f("premium") - 7.5).abs() < 0.01);
        r.push(MID, next_book(&[("0.70", "101")], &[]));
        sent(&r, 1);
        // none in ten seconds: the window is not judged on what comes later
        let (r, feed) = opening_rig(20_000, &[]).await;
        r.push(MID, next_book(&[("0.70", "100")], &[]));
        for s in [-6, -5, -4] {
            premium(&r, &feed, s * 1000, 12.0);
        }
        r.clock.set(start() + 10_100);
        flow::turn(&r.me).await;
        for s in 11..20 {
            premium(&r, &feed, s * 1000, 12.0);
            r.push(MID, next_book(&[("0.70", &(100 + s).to_string())], &[]));
        }
        sent(&r, 0);
        assert!(word(&r).starts_with("开场那一刻的溢价没读到（") && word(&r).ends_with("，这一场不买"), "{}", word(&r));
        let got = rec(&r, "on");
        assert!(!got.obj("opening").unwrap().contains_key("premium") && !orders::review_due(&got), "{got:?}");
    });
}

/// Paused, or with no money left: nothing is looked at, the start's premium is noted all the same — the window is reviewed.
#[test]
fn a_window_held_back_is_reviewed_all_the_same() {
    run(async {
        let (r, feed) = opening_rig(20_000, &[]).await;
        r.me.borrow_mut().paused = "手动".into();
        r.push(MID, next_book(&[("0.70", "100")], &[]));
        for s in -3..=0 {
            premium(&r, &feed, s * 1000, 8.0);
        }
        flow::turn(&r.me).await;
        sent(&r, 0);
        let got = rec(&r, "on");
        assert!((got.obj("opening").unwrap().f("premium") - 8.0).abs() < 0.01 && orders::review_due(&got), "{got:?}");
        // switched off: nothing of it any more
        let (r, feed) = opening_rig(20_000, &[]).await;
        set_to(&r, &pairs_with(&[("RULE_GOLD_START", "off")]));
        for s in -3..=0 {
            premium(&r, &feed, s * 1000, 8.0);
        }
        flow::turn(&r.me).await;
        assert!(r.me.borrow().record(&key(), None).is_none());
        // switched from recording to buying in the middle of a window's minute: the start's premium is the one read then
        let (r, feed) = opening_rig(20_000, &[("RULE_GOLD_START", "paper")]).await;
        for s in -3..=0 {
            premium(&r, &feed, s * 1000, 8.0);
        }
        for s in 1..=12 {
            premium(&r, &feed, s * 1000, 9.5);
        }
        set_to(&r, &pairs_with(&[]));
        premium(&r, &feed, 13_000, 9.5);
        r.push(MID, next_book(&[("0.70", "100")], &[]));
        sent(&r, 1);
        assert!((rec(&r, "on").obj("opening").unwrap().f("premium") - 8.0).abs() < 0.01);
    });
}

/// A restart in the window's minute: the record tells the start's premium and what was bought — it goes on from there.
#[test]
fn a_restart_in_its_minute_goes_on_from_the_record() {
    run(async {
        let (dir, path) = store_at("opening-restart");
        let (r, feed) = opening_rig_in(Store::open(&path).unwrap(), 20_000, &[]).await;
        for s in -3..=0 {
            premium(&r, &feed, s * 1000, 8.0);
        }
        r.push(MID, next_book(&[("0.70", "30")], &[]));
        r.sends().await;
        r.api.fill_on_create.set(30.0);
        sent(&r, 1);
        let before = rec(&r, "on");
        assert!(r.me.borrow().store.flush(10.0));
        drop(r);
        let feed = gold_feed();
        let r = rig_full(start() + 20_000, Store::open(&path).unwrap(), FakePredict::new(), &pairs_with(&[]), Some(feed.clone()));
        {
            let mut t = r.me.borrow_mut();
            let now = t.now();
            t.plan(now);
            t.planned_ms = now;
        }
        r.api.list(MID, &slug_of(start()), "OPEN");
        flow::turn(&r.me).await;
        for s in 21..24 {
            premium(&r, &feed, s * 1000, 8.0);
        }
        let got = rec(&r, "on");
        assert_eq!(got.obj("opening").unwrap().f("premium"), before.obj("opening").unwrap().f("premium"));
        assert_eq!(crate::rules::orders(&got).count(), 1);
        assert!(!word(&r).contains("没读到"), "{}", word(&r));
        drop(r);
        let _ = std::fs::remove_dir_all(dir);
    });
}

/// The market's windows apart: the break rule's Up bought before the start is no part of this one's shares, two orders of the
/// same outcome are never one and the same, and this one's Up never meets the hedge's Down on the book.
#[test]
fn it_shares_its_market_with_the_other_rules_of_the_break() {
    run(async {
        // 50 shares bought before the start by 黄金休市 4 档 …
        let (r, feed) = opening_rig(3_600_000, &[("RULE_GOLD_SHUT_CENTS", "58")]).await;
        assert!(r.me.borrow().track.get(&slug_of(start())).unwrap().borrow().market.is_some());
        assert_eq!(r.me.borrow().by_market.get(MID).map(String::as_str), Some(slug_of(start()).as_str()));
        r.api.fill_on_create.set(50.0);
        r.push(MID, next_book(&[("0.55", "100")], &[]));
        sent(&r, 1);
        r.sends().await;
        r.advance(taker::FILL_READ_MS);
        orders::follow(&r.me).await;
        for s in -3..=0 {
            premium(&r, &feed, s * 1000, 8.0);
        }
        // … and 50 of its own after it
        r.push(MID, next_book(&[("0.72", "100")], &[]));
        sent(&r, 2);
        assert_eq!((r.taker_amount(0), r.taker_amount(1)), (50 * WEI, 50 * WEI));
        r.sends().await;
        // the same order asked of both windows: two salts, two hashes
        let base = r.me.borrow_mut().new_win("gold_shut", start());
        let t = r.me.borrow();
        assert_eq!((crate::rules::orders(&t.recs[&slug_of(start())]).count(), crate::rules::orders(&t.recs[&key()]).count()), (1, 1));
        let own = t.track.get(&key()).unwrap().borrow();
        base.borrow_mut().market = own.market.clone();
        let asked = |w: &taker::Win| t.order_for(w, w.rule(), dec("10"), dec("0.7"), true, 0).unwrap().0;
        let (a, b) = (asked(&own), asked(&base.borrow()));
        assert_eq!((&a.token_id, a.maker_amount, a.taker_amount, a.expiration), (&b.token_id, b.maker_amount, b.taker_amount, b.expiration));
        assert_ne!(a.salt, b.salt);
    });
    run(async {
        let slug = slug_of(start());
        let r = rig(start(), &[]);
        let (up, down, opening) = (slug.clone(), format!("{slug}~down"), format!("{slug}~start"));
        // (the one named has an order that may rest, the other two one that is over)
        let resting = |key: &str, presend: bool| {
            for one in [&up, &down, &opening] {
                let state = if one == key { "open" } else { "final" };
                let order = json!({"hash": "0x9", "id": "id9", "state": state, "shares": 10.0, "filled": 0.0, "limit": 0.5, "at": start(), "presend": presend});
                let rec = json!({"slug": one, "mode": "on", "rule": "gold_shut", "start_ms": start(), "orders": [order]});
                r.me.borrow_mut().recs.insert(one.to_string(), rec.as_object().unwrap().clone());
            }
        };
        let meets = |key: &str| r.me.borrow().other_side_out(key);
        resting(&down, false);
        assert_eq!((meets(&up), meets(&opening), meets(&down)), (true, true, false));
        resting(&opening, false);
        assert_eq!((meets(&up), meets(&opening), meets(&down)), (false, false, true));
        resting(&up, false);
        assert_eq!((meets(&up), meets(&opening), meets(&down)), (false, false, true));
        resting(&up, true); // (a pre-sent one never rests)
        assert!(!meets(&down));
    });
}

/// Its windows in the review: what was over the line, how those ended, what the book had — by the settings in force now.
#[test]
fn its_windows_are_told_in_the_status_and_the_review() {
    use crate::rules::{Recs, opening_stats, opening_text};
    let (now, day) = (start() + 86_400_000, 86_400_000);
    let mut recs = Recs::new();
    let mut add = |k: i64, premium: Option<f64>, result: &str, book: Option<(f64, f64, i64)>, bought: Option<(f64, f64, f64)>| {
        let at = start() - k * day;
        let mut opening = json!({"at": 40});
        if let Some(p) = premium {
            opening["premium"] = json!(p);
        }
        if let Some((best, depth, offer)) = book {
            opening["best"] = json!(best);
            if depth > 0.0 {
                (opening["depth"], opening["offer"]) = (json!(depth), json!(offer));
            }
        }
        let orders = match bought {
            Some((filled, avg, _)) => json!([{"paper": true, "state": "final", "shares": filled, "filled": filled, "limit": 0.75, "avg": avg, "at": at + 900, "live": true}]),
            None => json!([]),
        };
        let rec = json!({"slug": format!("{}~start", slug_of(at)), "rule": "gold_start", "mode": "paper", "side": "up", "name": "黄金 06:00", "start_ms": at,
                         "end_ms": at + 900_000, "opening": opening, "result": result, "orders": orders, "pnl": bought.map(|b| b.2)});
        recs.insert(format!("paper:{}~start", slug_of(at)), rec.as_object().unwrap().clone());
    };
    add(1, Some(8.0), "up", Some((0.70, 100.0, 1_000)), Some((40.0, 0.70, 11.5)));
    add(2, Some(9.0), "up", Some((0.74, 50.0, 3_000)), Some((40.0, 0.74, 10.0)));
    add(3, Some(7.0), "down", Some((0.80, 0.0, 0)), None);
    add(4, Some(11.0), "", None, None);
    add(5, Some(2.0), "up", None, None);
    add(6, Some(-3.0), "down", None, None);
    add(7, None, "", None, None); // (not read at its start: no part of it)
    add(40, Some(8.0), "up", Some((0.60, 100.0, 1_000)), None); // (out of the thirty days)
    let rule = rule_of("gold_start").unwrap();
    let stats = |bps: f64, cents: i64| opening_stats(&recs, rule, "paper", now - 30 * day, bps, cents);
    assert_eq!(
        opening_text(&stats(7.0, 75), "涨", 7.0, 75),
        "看了 6 场，4 场开场时溢价 ≥7 基点（已出结果 3 场，涨 2 场（67%））；其中 2 场盘口有 ≤75¢ 的（一次最多平均 75 份、首次看到在开场后 2.0 秒（中位）），\
         最低卖价中位 74¢，买到 2 场；溢价不够的已出结果 2 场，涨 1 场（50%）"
    );
    // by a line and a price set since
    assert!(opening_text(&stats(8.5, 80), "涨", 8.5, 80).starts_with("看了 6 场，2 场开场时溢价 ≥8.5 基点（已出结果 1 场，涨 1 场（100%））；其中 1 场盘口有 ≤80¢ 的"));
    assert_eq!(opening_text(&stats(20.0, 75), "涨", 20.0, 75), "看了 6 场，0 场开场时溢价 ≥20 基点；溢价不够的已出结果 5 场，涨 3 场（60%）");
    assert_eq!(opening_text(&opening_stats(&recs, rule, "on", 0, 7.0, 75), "涨", 7.0, 75), "");
    // the review's row: recorded only, and what it came to
    let s = RuleSettings::parse(&[("RULE_TAKER".to_string(), "on".to_string())].into(), None).unwrap();
    let row = |s: &RuleSettings| -> Vec<Value> {
        let got = crate::review::review(&recs, s, now, 30);
        got["rules"].as_array().unwrap().iter().filter(|r| r["rule"] == "gold_start").cloned().collect()
    };
    let rows = row(&s);
    assert_eq!(rows.len(), 1, "{rows:?}");
    assert_eq!((&rows[0]["mode"], &rows[0]["windows"], &rows[0]["live_cents"], &rows[0]["cents"]), (&json!("paper"), &json!(2), &json!(75), &json!(0)));
    assert_eq!(rows[0]["pnl"], json!(21.5));
    let csv = crate::review::records_csv(&recs);
    assert_eq!(csv.matches("黄金休市开场溢价").count(), 2, "{csv}");
}

/// Not connected to Binance: no trouble of the real orders' when only rules that record need it.
#[test]
fn the_self_check_tells_a_missing_index_by_who_needs_it() {
    run(async {
        let check = async |pairs: &[(&str, &str)]| {
            let r = rig(start() - 3 * 3_600_000, pairs);
            flow::turn(&r.me).await;
            control::self_check(&r.me).await
        };
        let said = check(&[("RULE_GOLD_START", "paper")]).await;
        assert!(said.contains("⚠️ 币安指数没连上：只记录的规则（黄金休市开场溢价）记不下来，真买的不受影响"), "{said}");
        assert!(said.contains("结论：✅ 可以真实吃单"), "{said}");
        let said = check(&[("RULE_GOLD_START", "on")]).await;
        assert!(said.contains("❌ 币安指数没连上：盘中吃单、原油休市按价差、黄金休市开场溢价、黄金休市跌后买跌都不会买"), "{said}");
        assert!(said.contains("结论：❌"), "{said}");
        // everything recorded only: it is what the service is for
        let said = check(&[("RULE_TAKER", "paper"), ("RULE_GOLD_START", "paper")]).await;
        assert!(said.contains("❌ 币安指数没连上"), "{said}");
    });
}

/// What is bought next is a real order's before one that is only recorded.
#[test]
fn a_rule_that_records_only_is_not_what_is_bought_next() {
    run(async {
        let next = async |pairs: &[(&str, &str)]| {
            let mut all = ALONE.to_vec();
            all.extend_from_slice(pairs);
            let r = rig(start() - 1_800_000, &all);
            flow::turn(&r.me).await;
            let t = r.me.borrow();
            (t.next_buy(t.now()), t.verdict(t.now())[0].clone(), t.summary()["next_buy"].clone())
        };
        let (at, line, short) = next(&[]).await;
        assert_eq!(at, Some((start(), "黄金休市开场溢价", start())));
        assert!(line.ends_with("｜下一场 11-19 06:00：黄金休市开场溢价"), "{line}");
        assert_eq!(short, "11-19 06:00 黄金休市开场溢价");
        let paper = ("RULE_GOLD_START", "paper");
        let (at, line, short) = next(&[paper]).await;
        assert_eq!(at, Some((start(), "黄金休市开场溢价", start())));
        assert!(line.ends_with("｜下一场 11-19 06:00：黄金休市开场溢价（只记录）"), "{line}");
        assert_eq!(short, "11-19 06:00 黄金休市开场溢价（只记录）");
        // the reopening's real one an hour later comes first
        let (at, line, _) = next(&[paper, ("RULE_GOLD_OPEN_CENTS", "53")]).await;
        assert_eq!(at.map(|a| (a.1, a.2)), Some(("黄金开盘第一档", start() + 3_600_000)));
        assert!(line.contains("黄金开盘第一档") && !line.contains("只记录"), "{line}");
    });
}

/// /peers: what this account bought on a market under the rules followed there apart is its own too.
#[test]
fn what_it_bought_is_this_account_s_own_beside_the_others() {
    const A: &str = "0x00000000000000000000000000000000000000a1";
    run(async {
        let six = crate::clock::et_wall_ms(crate::util::Date::ymd(2026, 12, 3), 17, 0);
        let quarter = 15 * 60_000;
        let r = rig(six + 3 * 3_600_000, &[("RULE_PEERS", &format!("Early={A}")), ("RULE_GOLD_START", "on")]);
        let slug = |n: i64| format!("xau-updown-15m-{}", (six + n * quarter) / 1000);
        let mine = |n: i64, suffix: &str, mode: &str, bought: Option<(f64, f64, i64)>, pnl: Option<f64>| {
            let orders = bought.map(|(s, avg, at)| json!({"id": "1", "state": "final", "filled": s, "avg": avg, "limit": 0.75, "at": six + n * quarter + at}));
            let (side, key) = (if suffix == "~down" { "down" } else { "up" }, format!("{}{suffix}", slug(n)));
            let rec = json!({"slug": key, "start_ms": six + n * quarter, "mode": mode, "rule": "gold_shut", "side": side, "result": "up",
                             "orders": orders.into_iter().collect::<Vec<_>>(), "pnl": pnl, "seen": {"cents": 58, "offer_max": 40.0, "best": 0.55}});
            let key = if mode == "on" { key } else { format!("paper:{key}") };
            r.me.borrow_mut().recs.insert(key, rec.as_object().unwrap().clone());
        };
        // 06:00: both bought; 06:15: the opening's alone, for real; 06:30: recorded only
        mine(0, "", "on", Some((100.0, 0.50, -18_000_000)), Some(49.0));
        mine(0, "~start", "on", Some((50.0, 0.72, 3_000)), Some(13.5));
        mine(1, "", "on", None, None);
        mine(1, "~start", "on", Some((40.0, 0.70, 12_000)), Some(11.5));
        mine(2, "~start", "paper", Some((60.0, 0.74, 5_000)), Some(15.0));
        let up = |s: f64, c: f64| ("Bid", "Up", s, c);
        *r.api.account_events.borrow_mut() =
            [(A.to_string(), vec![account_event(A, &slug(1), six + quarter + 9_000, up(100.0, 71.0), false, Some("Up"))])].into_iter().collect();
        let text = control::command(&r.me, "/peers", "").await;
        for part in [
            // ($50 + $36 + $28, one window of two rules)
            "· 我们：2 场，赢 2 输 0，花 $114.00，盈亏 +$74.00，",
            "\n· 我们：买涨 100 份 50.0¢，01:00:00.000（开场前 300.0 分钟） → +$49.00\n· 我们（黄金休市开场溢价）：买涨 50 份 72.0¢，06:00:03.000（开场后 3 秒） → +$13.50\n",
            "\n· 我们：没买到（≤58¢ 的卖单最多 40 份，被别人先吃了）\n· 我们（黄金休市开场溢价）：买涨 40 份 70.0¢，06:15:12.000（开场后 12 秒） → +$11.50\n· Early：买涨 100 份 71.0¢",
            "\n· 我们（黄金休市开场溢价）：买涨 60 份 74.0¢，06:30:05.000（开场后 5 秒）（只记录） → +$15.00",
        ] {
            assert!(text.contains(part), "{part}\n---\n{text}");
        }
    });
}

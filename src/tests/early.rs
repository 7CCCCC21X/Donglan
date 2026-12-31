//! 原油休市 4 档's windows' own seconds before their start (2026-12-31: another account bought two of the four windows a quarter
//! of an hour before their start, the makers' whole offer gone by the time the rule's 310 seconds began — while Binance's
//! premium read that early is right less often, and not the same of each window): RULE_OIL_SHUT_1700_FROM_S … _1745_FROM_S, a
//! window without its own on RULE_OIL_SHUT_FROM_S as before.
use super::*;
use crate::config::{Env, FOLLOW_FROM_KEYS, Follow, RuleSettings};
use crate::console::loosened;
use crate::rules::follow_from_text;

const QUARTER: i64 = 900_000;
/// The four break windows' markets (New York 17:00 … 17:45; the first is OIL_MID).
const MIDS: [&str; 4] = [OIL_MID, "77013", "77023", "77033"];

fn slug_at(slot: usize) -> String {
    format!("cl-updown-15m-{}", (start() + slot as i64 * QUARTER) / 1000)
}

fn follow_of(pairs: &[(&str, &str)]) -> Follow {
    RuleSettings::parse(&env_of(pairs), None).unwrap().follow
}

/// The oil break rule alone (follow_rig's settings and ``pairs``) at ``clock_ms``, the break window ``slot``'s market listed
/// and found.
async fn break_rig(clock_ms: i64, slot: usize, pairs: &[(&str, &str)]) -> (Rig, Rc<crate::index::IndexFeed>) {
    let feed =
        Rc::new(crate::index::IndexFeed::new(&["CLUSDT"], "https://fapi.binance.test", "wss://fstream.binance.test/market"));
    let mut all = vec![("RULE_GOLD", "off"), ("RULE_OIL_SHUT_CENTS", "60"), ("RULE_OIL_OPEN_CENTS", "0")];
    all.extend_from_slice(pairs);
    let r = rig_full(clock_ms, Store::memory(), FakePredict::new(), &all, Some(feed.clone()));
    {
        let mut t = r.me.borrow_mut();
        let now = t.now();
        t.plan(now);
        t.planned_ms = now;
    }
    r.api.list(MIDS[slot], &slug_at(slot), "OPEN");
    flow::turn(&r.me).await;
    {
        let t = r.me.borrow();
        let w = t.track.get(&slug_at(slot)).expect("the window is followed").borrow();
        assert!(w.market.is_some(), "{}", w.word);
    }
    (r, feed)
}

fn word_at(r: &Rig, slot: usize) -> String {
    r.me.borrow().track.get(&slug_at(slot)).map(|w| w.borrow().word.clone()).unwrap_or_default()
}

#[test]
fn each_break_window_may_have_its_own_seconds() {
    // none set: every window on RULE_OIL_SHUT_FROM_S, as before
    let f = RuleSettings::parse(&Env::new(), None).unwrap().follow;
    assert_eq!((f.from_s, f.from_each, f.from_all()), (300.0, [None; 4], [300.0; 4]));
    // two of their own, one written blank (unset): the others on the common one
    let f = follow_of(&[
        ("RULE_OIL_SHUT_FROM_S", "310"),
        ("RULE_OIL_SHUT_1700_FROM_S", "930"),
        ("RULE_OIL_SHUT_1715_FROM_S", " "),
        ("RULE_OIL_SHUT_1745_FROM_S", " 480 "),
    ]);
    assert_eq!(f.from_each, [Some(930.0), None, None, Some(480.0)]);
    assert_eq!(f.from_all(), [930.0, 310.0, 310.0, 480.0]);
    for (slot, want) in [930.0, 310.0, 310.0, 480.0].into_iter().enumerate() {
        assert_eq!(f.from_at(start() + slot as i64 * QUARTER), want, "window {slot}");
    }
    // (a window that is none of the four — the quarter before the break, the one after it —: the common one)
    assert_eq!((f.from_at(start() - QUARTER), f.from_at(start() + 4 * QUARTER)), (310.0, 310.0));
    // (New York's 17:00 in summer is another hour of the day: 2026-07-15 21:00 UTC)
    let summer = crate::util::Date::ymd(2026, 7, 15).0 * crate::util::DAY_MS + 21 * 3_600_000;
    assert_eq!((f.from_at(summer), f.from_at(summer + 3 * QUARTER), f.from_at(summer + 3_600_000)), (930.0, 480.0, 310.0));
    // each name its own window
    for (slot, name) in FOLLOW_FROM_KEYS.into_iter().enumerate() {
        let f = follow_of(&[(name, "600")]);
        let mut want = [300.0; 4];
        want[slot] = 600.0;
        assert_eq!(f.from_all(), want, "{name}");
    }
    // the same bounds as the common one's, the ends themselves taken; said with the window's own name
    let f = follow_of(&[("RULE_OIL_SHUT_1700_FROM_S", "20"), ("RULE_OIL_SHUT_1745_FROM_S", "3600")]);
    assert_eq!(f.from_all(), [20.0, 300.0, 300.0, 3600.0]);
    for (k, v, want) in [
        ("RULE_OIL_SHUT_1700_FROM_S", "19.9", "RULE_OIL_SHUT_1700_FROM_S 应在 20～3600 之间，现在是 19.9"),
        ("RULE_OIL_SHUT_1715_FROM_S", "0", "RULE_OIL_SHUT_1715_FROM_S 应在 20～3600 之间，现在是 0"),
        ("RULE_OIL_SHUT_1730_FROM_S", "abc", "RULE_OIL_SHUT_1730_FROM_S 应为数字，现在是“abc”"),
        ("RULE_OIL_SHUT_1745_FROM_S", "3601", "RULE_OIL_SHUT_1745_FROM_S 应在 20～3600 之间，现在是 3601"),
    ] {
        assert_eq!(RuleSettings::parse(&env_of(&[(k, v)]), None).unwrap_err(), want);
    }
}

#[test]
fn a_window_with_its_own_seconds_begins_at_them() {
    run(async {
        // the 17:00 window from 930 s before its start, the common 300: 1000 s before, nothing bought however good the premium
        let own = [("RULE_OIL_SHUT_1700_FROM_S", "930")];
        let (r, feed) = break_rig(start() - 1_000_000, 0, &own).await;
        binance(&r, &feed, "60.000", "60.060");
        r.push(OIL_MID, next_book(&[("0.55", "100")], &[]));
        assert!(r.created().is_empty());
        assert!(word_at(&r, 0).contains("开场前 930 秒起才按币安价差看"), "{}", word_at(&r, 0));
        {
            let t = r.me.borrow();
            let w = t.track.get(&slug_at(0)).unwrap().borrow();
            assert_eq!(t.follow_from(&w), start() - 930_000);
            assert!(!t.follow_ahead(&w, start() - 930_001));
            assert!(t.follow_ahead(&w, start() - 930_000));
            assert!(!t.follow_ahead(&w, start() - taker::STOP_MS));
            // the three windows after it, followed as well: none its own — the common 300 s before each
            for slot in 1..4 {
                let w = t.track.get(&slug_at(slot)).expect("followed").borrow();
                assert_eq!(t.follow_from(&w), w.start - 300_000, "window {slot}");
                assert!(!t.follow_ahead(&w, w.start - 300_001) && t.follow_ahead(&w, w.start - 300_000), "window {slot}");
            }
        }
        // Binance's index read beside its pushes from a minute before the window's own seconds — not before
        r.clock.set(start() - 930_000 - taker::WARM_MS - 1);
        assert!(!r.me.borrow().index_needed());
        r.clock.set(start() - 930_000 - taker::WARM_MS);
        assert!(r.me.borrow().index_needed());
        // 900 s before: bought, as it would 300 s before with the common seconds
        r.clock.set(start() - 900_000);
        binance(&r, &feed, "60.001", "60.061");
        r.push(OIL_MID, next_book(&[("0.55", "100")], &[]));
        let created = r.created();
        assert_eq!(created.len(), 1, "{}", word_at(&r, 0));
        assert_eq!(created[0]["data"]["order"]["tokenId"], TOKEN_UP);
        r.sends().await;
        let rows = crate::rules::races(&r.me.borrow().recs, "on", 0);
        let text = crate::rules::race_text(&rows[0]);
        assert!(text.contains("开场前 899.90 秒发出（溢价 +10.0 基点、预期领先 11.0 基点）"), "{text}");
        // the status: each window's seconds once they differ, by Beijing's time (winter: 06:00 … 06:45)
        let status = r.me.borrow().status();
        let want = "· 原油休市 4 档 按币安 CLUSDT 价差买涨或跌 ≤60¢（开场前 06:00 930 秒、06:15 300 秒、06:30 300 秒、06:45 300 秒起）";
        assert!(status.contains(want), "{status}");
        // (when it next acts: this window's own moment)
        let (r, _feed) = break_rig(start() - 1_000_000, 0, &own).await;
        let status = r.me.borrow().status();
        assert!(status.contains(&format!("下一次出手 {}", crate::util::bj(start() - 930_000, true))), "{status}");
        // (in summer the same windows are an hour earlier by Beijing's clock: told so)
        let summer = crate::util::Date::ymd(2026, 7, 15).0 * crate::util::DAY_MS + 12 * 3_600_000;
        let r = rig(summer, &[("RULE_GOLD", "off"), ("RULE_OIL_SHUT_CENTS", "60"), ("RULE_OIL_SHUT_1700_FROM_S", "930")]);
        let status = r.me.borrow().status();
        assert!(status.contains("≤60¢（开场前 05:00 930 秒、05:15 300 秒、05:30 300 秒、05:45 300 秒起）"), "{status}");
    });
}

#[test]
fn a_window_s_own_seconds_may_be_later_than_the_others() {
    run(async {
        // the common 930, the 17:45 window's own 480: 600 s before its start nothing yet — the common seconds are not its own
        let pairs = [("RULE_OIL_SHUT_FROM_S", "930"), ("RULE_OIL_SHUT_1745_FROM_S", "480")];
        let last = start() + 3 * QUARTER;
        let (r, feed) = break_rig(last - 600_000, 3, &pairs).await;
        binance(&r, &feed, "60.000", "60.060");
        r.push(MIDS[3], next_book(&[("0.55", "100")], &[]));
        assert!(r.created().is_empty());
        assert!(word_at(&r, 3).contains("开场前 480 秒起才按币安价差看"), "{}", word_at(&r, 3));
        {
            let t = r.me.borrow();
            let w = t.track.get(&slug_at(3)).unwrap().borrow();
            assert_eq!(t.follow_from(&w), last - 480_000);
        }
        r.clock.set(last - 470_000);
        binance(&r, &feed, "60.001", "60.061");
        r.push(MIDS[3], next_book(&[("0.55", "100")], &[]));
        assert_eq!(r.created().len(), 1, "{}", word_at(&r, 3));
        // the same moment with nothing of its own: the common 930 s — bought 600 s before
        let (r, feed) = break_rig(last - 600_000, 3, &[("RULE_OIL_SHUT_FROM_S", "930")]).await;
        binance(&r, &feed, "60.000", "60.060");
        r.push(MIDS[3], next_book(&[("0.55", "100")], &[]));
        assert_eq!(r.created().len(), 1, "{}", word_at(&r, 3));
    });
}

#[test]
fn the_seconds_are_told_once_for_all_or_window_by_window() {
    let winter = start() - 3_600_000;
    let summer = crate::util::Date::ymd(2026, 7, 15).0 * crate::util::DAY_MS + 12 * 3_600_000;
    // all alike — none its own, or each its own and the same —: one number
    assert_eq!(follow_from_text(&follow_of(&[]), winter), "开场前 300 秒起");
    assert_eq!(follow_from_text(&follow_of(&[("RULE_OIL_SHUT_FROM_S", "310")]), winter), "开场前 310 秒起");
    let same: Vec<(&str, &str)> = FOLLOW_FROM_KEYS.iter().map(|k| (*k, "600")).collect();
    assert_eq!(follow_from_text(&follow_of(&same), winter), "开场前 600 秒起");
    // (one written as the common one is: nothing to tell apart)
    assert_eq!(follow_from_text(&follow_of(&[("RULE_OIL_SHUT_1730_FROM_S", "300")]), winter), "开场前 300 秒起");
    // one or more of their own: each window by Beijing's time of the season
    let f = follow_of(&[("RULE_OIL_SHUT_FROM_S", "930"), ("RULE_OIL_SHUT_1745_FROM_S", "480")]);
    assert_eq!(follow_from_text(&f, winter), "开场前 06:00 930 秒、06:15 930 秒、06:30 930 秒、06:45 480 秒起");
    assert_eq!(follow_from_text(&f, summer), "开场前 05:00 930 秒、05:15 930 秒、05:30 930 秒、05:45 480 秒起");
    let f = follow_of(&[("RULE_OIL_SHUT_1715_FROM_S", "892.5")]);
    assert_eq!(follow_from_text(&f, winter), "开场前 06:00 300 秒、06:15 892.5 秒、06:30 300 秒、06:45 300 秒起");
    // (gold's own prices by window are told with the same times)
    assert_eq!(
        (0..4).map(|slot| crate::rules::shut_label(slot, winter)).collect::<Vec<_>>(),
        ["06:00", "06:15", "06:30", "06:45"]
    );
    assert_eq!(
        (0..4).map(|slot| crate::rules::shut_label(slot, summer)).collect::<Vec<_>>(),
        ["05:00", "05:15", "05:30", "05:45"]
    );
}

#[test]
fn the_windows_seconds_are_set_and_taken_back_from_the_bot() {
    run(async {
        // fields of the oil group, after the common one's, each in its window's order
        let fields: Vec<&str> = crate::console::groups()
            .into_iter()
            .find(|(name, _)| *name == "原油")
            .unwrap()
            .1
            .iter()
            .map(|f| f.key)
            .collect();
        let at = fields.iter().position(|k| *k == "RULE_OIL_SHUT_FROM_S").expect("the common one's field");
        assert_eq!(fields[at + 1..at + 5], FOLLOW_FROM_KEYS);
        for (n, key) in FOLLOW_FROM_KEYS.into_iter().enumerate() {
            let fd = crate::console::field(key).unwrap();
            let ny = ["17:00", "17:15", "17:30", "17:45"][n];
            assert_eq!(fd.label, format!("休市 4 档·第 {} 场（纽约 {ny}）：提前多少秒开始", n + 1));
            assert_eq!((fd.kind, fd.unit), ("number", "秒"));
            assert!(crate::console::known(key) && crate::config::rule_name(key));
        }
        // as the settings file would write them: empty for none of its own
        let s = RuleSettings::parse(&Env::new(), None).unwrap();
        let now = crate::console::current(&s, 0.0);
        for key in FOLLOW_FROM_KEYS {
            assert_eq!(now.get(key).map(String::as_str), Some(""), "{key}");
        }
        let saved: crate::console::Saved = [("RULE_OIL_SHUT_1700_FROM_S", "930"), ("RULE_OIL_SHUT_1745_FROM_S", "480.5")]
            .iter()
            .map(|(k, v)| (k.to_string(), v.to_string()))
            .collect();
        let (s, _) = crate::console::build(&Env::new(), &saved, "paper").unwrap();
        assert_eq!(s.follow.from_each, [Some(930.0), None, None, Some(480.5)]);
        let now = crate::console::current(&s, 0.0);
        let got: Vec<&str> = FOLLOW_FROM_KEYS.iter().map(|k| now[*k].as_str()).collect();
        assert_eq!(got, ["930", "", "", "480.5"]);
        assert_eq!(now["RULE_OIL_SHUT_FROM_S"], "300");
        // the bot's /set and /reset: in force at once, the receipt with the window's name
        let r = rig(start() - 3_600_000, &[("RULE_OIL_SHUT_CENTS", "58")]);
        let said = control::command(&r.me, "/set", "RULE_OIL_SHUT_1700_FROM_S 930").await;
        assert_eq!(said, "✅ 已保存：休市 4 档·第 1 场（纽约 17:00）：提前多少秒开始＝930（原来 （空））");
        assert_eq!(r.me.borrow().settings.follow.from_all(), [930.0, 300.0, 300.0, 300.0]);
        let said = control::command(&r.me, "/set", "RULE_OIL_SHUT_1700_FROM_S 5").await;
        assert!(said.contains("RULE_OIL_SHUT_1700_FROM_S 应在 20～3600 之间，现在是 5"), "{said}");
        assert_eq!(r.me.borrow().settings.follow.from_each[0], Some(930.0));
        // (the common one changed: the window with its own keeps it)
        assert!(control::command(&r.me, "/set", "RULE_OIL_SHUT_FROM_S 310").await.contains("✅"));
        assert_eq!(r.me.borrow().settings.follow.from_all(), [930.0, 310.0, 310.0, 310.0]);
        assert!(control::command(&r.me, "/reset", "RULE_OIL_SHUT_1700_FROM_S").await.contains("✅"));
        assert_eq!(r.me.borrow().settings.follow.from_each, [None; 4]);
        assert_eq!(r.me.borrow().settings.follow.from_all(), [310.0; 4]);
    });
}

#[test]
fn a_window_begun_earlier_is_asked_for_and_one_begun_later_is_not() {
    let on = [("RULE_OIL_SHUT_CENTS", "58"), ("RULE_OIL_OPEN_CENTS", "0"), ("RULE_OIL_0045_CENTS", "0")];
    let settings = |more: &[(&str, &str)]| {
        let pairs: Vec<(&str, &str)> = on.iter().chain(more).copied().collect();
        crate::console::build(&env_of(&pairs), &Default::default(), "on").unwrap()
    };
    let looser = |before: &[(&str, &str)], after: &[(&str, &str)]| {
        let ((b, b_cap), (a, a_cap)) = (settings(before), settings(after));
        loosened((&b, b_cap), (&a, a_cap)).join("|")
    };
    let (first, last) = ("RULE_OIL_SHUT_1700_FROM_S", "RULE_OIL_SHUT_1745_FROM_S");
    // one window earlier than it was: that window said, by its number
    assert_eq!(looser(&[], &[(first, "930")]), "原油休市 4 档第 1 场提早开始买：开场前 300 → 930 秒");
    assert_eq!(looser(&[(last, "480")], &[(last, "600")]), "原油休市 4 档第 4 场提早开始买：开场前 480 → 600 秒");
    // later, or the same written another way: nothing asked
    assert_eq!(looser(&[(first, "930")], &[]), "");
    assert_eq!(looser(&[(first, "930")], &[(first, "480")]), "");
    assert_eq!(looser(&[], &[(first, "300")]), "");
    // two earlier and one later at once: the two
    assert_eq!(
        looser(&[(last, "600")], &[(first, "930"), ("RULE_OIL_SHUT_1715_FROM_S", "900"), (last, "480")]),
        "原油休市 4 档第 1 场提早开始买：开场前 300 → 930 秒|原油休市 4 档第 2 场提早开始买：开场前 300 → 900 秒"
    );
    // the common one earlier: one line while all four move alike — a window with its own that stays is not among them
    let common = "RULE_OIL_SHUT_FROM_S";
    assert_eq!(looser(&[(common, "300")], &[(common, "930")]), "原油休市 4 档提早开始买：开场前 300 → 930 秒");
    assert_eq!(
        looser(&[(common, "300"), (last, "480")], &[(common, "930"), (last, "480")]),
        "原油休市 4 档第 1 场提早开始买：开场前 300 → 930 秒|原油休市 4 档第 2 场提早开始买：开场前 300 → 930 秒|\
         原油休市 4 档第 3 场提早开始买：开场前 300 → 930 秒"
    );
    // (the common one earlier while every window has its own: nothing begins earlier)
    let each: Vec<(&str, &str)> = FOLLOW_FROM_KEYS.iter().map(|k| (*k, "300")).collect();
    let mut after = each.clone();
    after.push((common, "930"));
    assert_eq!(looser(&each, &after), "");
    // (the rule not bought at all — its price 0, nothing in its course —: nothing to ask)
    let off = |more: &[(&str, &str)]| {
        let pairs: Vec<(&str, &str)> = [("RULE_OIL_SHUT_CENTS", "0")].iter().chain(more).copied().collect();
        crate::console::build(&env_of(&pairs), &Default::default(), "on").unwrap()
    };
    let ((b, b_cap), (a, a_cap)) = (off(&[]), off(&[(first, "930")]));
    assert!(loosened((&b, b_cap), (&a, a_cap)).is_empty());
}

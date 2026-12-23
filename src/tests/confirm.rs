//! What asks before it is done: real orders let go again, a setting that lets more be risked — on the bot and on the page —, and
//! what is told once.
use super::*;
use crate::config::RuleSettings;
use crate::console::loosened;

fn settings(pairs: &[(&str, &str)]) -> (RuleSettings, f64) {
    let env = env_of(pairs);
    crate::console::build(&env, &Default::default(), "on").unwrap()
}

/// What going from ``before`` to ``after`` (over the test's settings) is said to loosen.
fn looser(before: &[(&str, &str)], after: &[(&str, &str)]) -> Vec<String> {
    let ((b, b_cap), (a, a_cap)) = (settings(before), settings(after));
    loosened((&b, b_cap), (&a, a_cap))
}

#[test]
fn what_lets_more_be_risked_is_said_and_what_tightens_is_not() {
    let shut = |c| ("RULE_GOLD_SHUT_CENTS", c);
    // (before, after, what is said of it — "" for nothing)
    type Case<'a> = (&'a [(&'a str, &'a str)], &'a [(&'a str, &'a str)], &'a str);
    let cases: &[Case] = &[
        (&[("RULE_MAX_DAY_USD", "100")], &[("RULE_MAX_DAY_USD", "200")], "每天最多花：$100 → $200"),
        (&[("RULE_MAX_DAY_USD", "100")], &[("RULE_MAX_DAY_USD", "0")], "每天最多花：$100 → 不限"),
        (&[("RULE_MAX_DAY_USD", "0")], &[("RULE_MAX_DAY_USD", "100")], ""),
        (&[("RULE_MAX_DAILY_LOSS_USD", "50")], &[("RULE_MAX_DAILY_LOSS_USD", "0")], "今日亏损停机线：$50 → 不限"),
        (&[("RULE_MAX_DAILY_LOSS_USD", "50")], &[("RULE_MAX_DAILY_LOSS_USD", "30")], ""),
        (&[shut("55")], &[shut("58")], "黄金休市 4 档：最高 55¢ → 58¢"),
        (&[shut("58")], &[shut("55")], ""),
        (&[shut("0")], &[shut("55")], "黄金休市 4 档：开始真买，最高 55¢"),
        // (one of its four windows alone)
        (
            &[shut("58"), ("RULE_GOLD_SHUT_1745_CENTS", "0")],
            &[shut("58")],
            "黄金休市 4 档第 4 场：开始真买，最高 58¢",
        ),
        (&[shut("58")], &[shut("58"), ("RULE_GOLD_SHUT_1745_CENTS", "0")], ""),
        // (a rule recorded only, put on real orders — and the other way)
        (&[("RULE_PAPER_RULES", "gold_shut")], &[], "黄金休市 4 档：开始真买，最高 58¢"),
        (&[], &[("RULE_PAPER_RULES", "gold_shut")], ""),
        (&[("RULE_PAPER_RULES", "gold_shut"), shut("50")], &[("RULE_PAPER_RULES", "gold_shut"), shut("60")], ""),
        (&[("RULE_GOLD_SHUT_LIVE_CENTS", "0")], &[("RULE_GOLD_SHUT_LIVE_CENTS", "80")], "黄金休市 4 档盘中：开始真买，最高 80¢"),
        (&[("RULE_GOLD_SHARES", "100")], &[("RULE_GOLD_SHARES", "150")], "黄金一场最多可能买到：100 → 150 份"),
        (&[("RULE_GOLD_SHARES", "150")], &[("RULE_GOLD_SHARES", "100")], ""),
        // (the pre-sent orders' overbuying is counted: the same shares a window, more on their way)
        (
            &[("RULE_GOLD_SHARES", "150"), ("RULE_PRESEND_MS", "50"), ("RULE_PRESEND_SHARES", "50"), ("RULE_PRESEND_OVER_SHARES", "100")],
            &[("RULE_GOLD_SHARES", "150"), ("RULE_PRESEND_MS", "50"), ("RULE_PRESEND_SHARES", "100"), ("RULE_PRESEND_OVER_SHARES", "300")],
            "黄金一场最多可能买到：250 → 450 份|原油一场最多可能买到：150 → 250 份",
        ),
        (
            &[("RULE_PRESEND_MS", "0"), ("RULE_LEAD_MINUTES", "300")],
            &[("RULE_PRESEND_MS", "50"), ("RULE_LEAD_MINUTES", "300")],
            "打开预发单（卖单出现之前就发市价买单）",
        ),
        (
            &[("RULE_PRESEND_MS", "50"), ("RULE_LEAD_MINUTES", "300")],
            &[("RULE_PRESEND_MS", "0"), ("RULE_LEAD_MINUTES", "300")],
            "",
        ),
        // (no makers' moment, no pre-sent orders: given one, they begin)
        (
            &[("RULE_PRESEND_MS", "50"), ("RULE_LEAD_MINUTES", "0")],
            &[("RULE_PRESEND_MS", "50"), ("RULE_LEAD_MINUTES", "300")],
            "打开预发单（卖单出现之前就发市价买单）",
        ),
        (&[("RULE_LEAD_MINUTES", "0")], &[("RULE_LEAD_MINUTES", "0"), ("RULE_PRESEND_MS", "50")], ""),
        (&[("RULE_LEAD_MINUTES", "0")], &[("RULE_LEAD_MINUTES", "300")], ""),
        (
            &[("RULE_PRESEND_MS", "50"), ("RULE_LEAD_MINUTES", "300")],
            &[("RULE_PRESEND_MS", "50"), ("RULE_LEAD_MINUTES", "0")],
            "",
        ),
        (&[("RULE_INDEX_HOLD_S", "3")], &[("RULE_INDEX_HOLD_S", "0")], "信号要保持的时间缩短：3 → 0 秒"),
        (&[("RULE_STOCK", "paper")], &[("RULE_STOCK", "on")], "美股规则开始真买：最高 53¢，每场 25 份"),
        (&[("RULE_STOCK", "off")], &[("RULE_STOCK", "paper")], ""),
        (
            &[("RULE_STOCK", "on"), ("RULE_STOCK_SYMBOLS", "AVGO")],
            &[("RULE_STOCK", "on"), ("RULE_STOCK_SYMBOLS", "AVGO,TSM")],
            "美股多做（真买）：TSM",
        ),
        // (one symbol's rule recorded only, put on real orders — and the other way; one not bought at all is nothing)
        (
            &[("RULE_STOCK", "on"), ("RULE_PAPER_RULES", "stock_nvda,stock_tsm")],
            &[("RULE_STOCK", "on"), ("RULE_PAPER_RULES", "stock_tsm")],
            "美股多做（真买）：NVDA",
        ),
        (&[("RULE_STOCK", "on")], &[("RULE_STOCK", "on"), ("RULE_PAPER_RULES", "stock_nvda")], ""),
        (
            &[("RULE_STOCK", "on"), ("RULE_PAPER_RULES", "stock_nvda"), ("RULE_STOCK_SYMBOLS", "AVGO")],
            &[("RULE_STOCK", "on"), ("RULE_STOCK_SYMBOLS", "AVGO")],
            "",
        ),
        (&[("RULE_PAPER_RULES", "stock_nvda")], &[], ""),
        (
            &[("RULE_STOCK", "on"), ("RULE_PAPER_RULES", "stock_tsm"), ("RULE_STOCK_SYMBOLS", "AVGO")],
            &[("RULE_STOCK", "on"), ("RULE_PAPER_RULES", "stock_tsm"), ("RULE_STOCK_SYMBOLS", "AVGO,TSM")],
            "",
        ),
        (&[("RULE_STOCK", "on")], &[("RULE_STOCK", "on"), ("RULE_STOCK_CENTS", "55")], "美股：最高 53¢ → 55¢"),
        (&[("RULE_STOCK", "on")], &[("RULE_STOCK", "on"), ("RULE_STOCK_SHARES", "50")], "美股每场：25 → 50 份"),
        (
            &[("RULE_STOCK", "on"), ("RULE_STOCK_JUDGE", "ds")],
            &[("RULE_STOCK", "on"), ("RULE_STOCK_JUDGE", "ds"), ("RULE_STOCK_D_BPS", "5")],
            "美股 D 的门槛降低：7.5 → 5 基点",
        ),
        (
            &[("RULE_STOCK", "on"), ("RULE_STOCK_MOST_USD", "40")],
            &[("RULE_STOCK", "on"), ("RULE_STOCK_MOST_USD", "80")],
            "美股同一时刻合计：$40 → $80",
        ),
        (&[("RULE_STOCK", "on"), ("RULE_STOCK_MOST_USD", "40")], &[("RULE_STOCK", "on")], "美股同一时刻合计：$40 → 不限"),
        (&[("RULE_STOCK", "on")], &[("RULE_STOCK", "on"), ("RULE_STOCK_MOST_USD", "40")], ""),
        (
            &[("RULE_STOCK", "on"), ("RULE_STOCK_SIDES", "up")],
            &[("RULE_STOCK", "on"), ("RULE_STOCK_SIDES", "both")],
            "美股买的方向改了",
        ),
        // (nothing of the kind: when it looks, who is compared)
        (&[("RULE_FAST_HOURS", "off")], &[("RULE_FAST_HOURS", "01:00-07:00")], ""),
    ];
    for (before, after, said) in cases {
        assert_eq!(looser(before, after).join("|"), *said, "{before:?} → {after:?}");
    }
    // oil's follow rule: its thresholds, how early it begins
    let on = [("RULE_OIL_SHUT_CENTS", "58"), ("RULE_OIL_OPEN_CENTS", "0"), ("RULE_OIL_0045_CENTS", "0")];
    let with = |more: &[(&'static str, &'static str)]| -> Vec<(&'static str, &'static str)> { on.iter().chain(more).copied().collect() };
    for (before, after, said) in [
        (("RULE_OIL_SHUT_BPS", "5"), ("RULE_OIL_SHUT_BPS", "3"), "原油休市 4 档开场前的门槛降低：5 → 3 基点"),
        (("RULE_OIL_SHUT_BPS", "3"), ("RULE_OIL_SHUT_BPS", "5"), ""),
        (("RULE_OIL_SHUT_LIVE_BPS", "3"), ("RULE_OIL_SHUT_LIVE_BPS", "2"), "原油休市 4 档盘中的门槛降低：3 → 2 基点"),
        (("RULE_OIL_SHUT_FROM_S", "120"), ("RULE_OIL_SHUT_FROM_S", "300"), "原油休市 4 档提早开始买：开场前 120 → 300 秒"),
        (("RULE_OIL_SHUT_FROM_S", "300"), ("RULE_OIL_SHUT_FROM_S", "120"), ""),
        (
            ("RULE_OIL_SHUT_MID_BPS", "-1"),
            ("RULE_OIL_SHUT_MID_BPS", "0"),
            "原油休市 4 档的中性点改了（会改变选涨还是选跌）：-1 → 0 基点",
        ),
        (("RULE_OIL_SHARES", "50"), ("RULE_OIL_SHARES", "100"), "原油一场最多可能买到：50 → 100 份"),
    ] {
        let got = looser(&with(&[before]), &with(&[after]));
        assert_eq!(got.join("|"), said, "{before:?} → {after:?}");
    }
    // gold's in-play judge: back to the one that buys more, or a lower threshold of the other
    let live = |more: &[(&'static str, &'static str)]| -> Vec<(&'static str, &'static str)> {
        [("RULE_GOLD_SHUT_LIVE_CENTS", "80")].iter().chain(more).copied().collect()
    };
    let premium = |bps: &'static str| live(&[("RULE_GOLD_LIVE_JUDGE", "premium"), ("RULE_GOLD_LIVE_BPS", bps)]);
    assert!(looser(&premium("3"), &live(&[]))[0].contains("指数领先"));
    assert!(looser(&live(&[]), &premium("3")).is_empty());
    assert_eq!(looser(&premium("3"), &premium("2")), vec!["黄金盘中的门槛降低：3 → 2 基点"]);
    // several at once: each said
    let many = looser(&[("RULE_GOLD_SHARES", "100"), shut("55")], &[("RULE_GOLD_SHARES", "200"), shut("60")]);
    assert_eq!(many.len(), 2, "{many:?}");
}

/// A bot whose commands go to rig ``r``, as main() wires it.
fn bot(r: &Rig, chats: &[(i64, i64)]) -> (Rc<crate::telegram::Telegram>, Rc<FakeTelegram>) {
    let fake = FakeTelegram::new(|_| Ok(br#"{"ok":true,"result":true}"#.to_vec()));
    let tg = Rc::new(crate::telegram::Telegram::new("111:notify", chats, 42, true, true, "222:commands", fake.clone()));
    let me = r.me.clone();
    *tg.handler.borrow_mut() = Some(Rc::new(move |c: String, a: String| {
        let me = me.clone();
        Box::pin(async move { control::command(&me, &c, &a).await })
    }));
    let me = r.me.clone();
    *tg.menu_head.borrow_mut() = Some(Rc::new(move || me.borrow().menu_head()));
    let me = r.me.clone();
    *tg.settings_view.borrow_mut() = Some(Rc::new(move || me.borrow().settings_view()));
    let me = r.me.clone();
    *tg.loosens.borrow_mut() = Some(Rc::new(move |key: &str, value: Option<&str>| me.borrow().button_loosens(key, value)));
    r.me.borrow_mut().telegram = Some(tg.clone());
    (tg, fake)
}

fn tap(data: &str) -> Value {
    json!({"update_id": 1, "callback_query": {"id": "q1", "data": data, "from": {"id": 42},
           "message": {"message_id": 78, "chat": {"id": 42}}}})
}

fn typed(text: &str) -> Value {
    json!({"update_id": 1, "message": {"text": text, "chat": {"id": 42}, "from": {"id": 42}}})
}

/// The first button's data of a card (its yes).
fn yes_of(card: &Value) -> String {
    card["reply_markup"]["inline_keyboard"][0][0]["callback_data"].as_str().unwrap_or("").to_string()
}

#[test]
fn a_typed_command_that_lets_real_orders_go_asks_first() {
    run(async {
        let r = rig(start() - 3_600_000, &[]);
        let (tg, fake) = bot(&r, &[]);
        // the pause is typed and done; the resume only shows the card, whatever is written after it
        tg.on_update(&typed("/pause"));
        settle_tasks().await;
        assert!(!r.me.borrow().paused.is_empty());
        for text in ["/resume", "/RESUME now"] {
            tg.on_update(&typed(text));
            settle_tasks().await;
            tg.drain(1.0).await;
            let card = fake.last("sendMessage");
            assert!(card["text"].as_str().unwrap().contains("确定要恢复开新单吗"), "{card}");
            assert!(!r.me.borrow().paused.is_empty(), "{text}");
        }
        tg.on_update(&tap(&yes_of(&fake.last("sendMessage"))));
        settle_tasks().await;
        assert!(r.me.borrow().paused.is_empty());
        // the mode down is done at once, up to real orders asked
        tg.on_update(&typed("/mode paper"));
        settle_tasks().await;
        assert_eq!(r.me.borrow().settings.mode, "paper");
        tg.on_update(&typed("/mode  ON "));
        settle_tasks().await;
        tg.drain(1.0).await;
        assert_eq!(r.me.borrow().settings.mode, "paper");
        let card = fake.last("sendMessage");
        assert!(card["text"].as_str().unwrap().contains("确定要切到真实吃单吗"), "{card}");
        tg.on_update(&tap(&yes_of(&card)));
        settle_tasks().await;
        assert_eq!(r.me.borrow().settings.mode, "on");
        // the tests that send real orders: the card alone, nothing sent
        for (text, what) in [("/test", "确定要做一次挂单测试吗"), ("/trial", "确定要做小单实测吗"), ("/trial BUY", "一次真实买入")] {
            tg.on_update(&typed(text));
            settle_tasks().await;
            tg.drain(1.0).await;
            let card = fake.last("sendMessage");
            assert!(card["text"].as_str().unwrap().contains(what), "{text}: {card}");
            assert!(yes_of(&card).starts_with("y:"), "{card}");
        }
        assert!(r.created().is_empty() && !r.me.borrow().testing);
        // (the last trial's result again, and what only reads: run at once)
        tg.on_update(&typed("/trial last"));
        tg.on_update(&typed("/settings@"));
        settle_tasks().await;
        tg.drain(1.0).await;
        assert!(!fake.last("sendMessage")["text"].as_str().unwrap().contains("确定要"));
    });
}

#[test]
fn a_button_that_loosens_a_setting_asks_first_and_one_that_tightens_does_not() {
    run(async {
        let r = rig(start() - 3_600_000, &[("RULE_MAX_DAY_USD", "300"), ("RULE_GOLD_SHARES", "100")]);
        let (tg, fake) = bot(&r, &[]);
        // tighter: in force at the tap
        tg.on_update(&tap("s:RULE_GOLD_SHARES:50"));
        settle_tasks().await;
        assert_eq!(r.me.borrow().settings.shares_of("gold"), 50);
        // looser: asked, with what it loosens; nothing changed yet
        tg.on_update(&tap("s:RULE_GOLD_SHARES:200"));
        settle_tasks().await;
        let card = fake.last("editMessageText");
        assert!(card["text"].as_str().unwrap().contains("黄金一场最多可能买到：50 → 200 份"), "{card}");
        assert_eq!(r.me.borrow().settings.shares_of("gold"), 50);
        let cancel = card["reply_markup"]["inline_keyboard"][0][1]["callback_data"].as_str().unwrap().to_string();
        assert_eq!(cancel, "f:RULE_GOLD_SHARES", "back to the field");
        let yes = yes_of(&card);
        tg.on_update(&tap(&yes));
        settle_tasks().await;
        assert_eq!(r.me.borrow().settings.shares_of("gold"), 200);
        // the same yes again: not run twice (put back by hand meanwhile, it stays so)
        assert!(control::command(&r.me, "/set", "RULE_GOLD_SHARES 20").await.contains("✅"));
        tg.on_update(&tap(&yes));
        settle_tasks().await;
        assert_eq!(r.me.borrow().settings.shares_of("gold"), 20);
        // a yes past its minute: the field's card again, nothing changed
        let old = crate::util::now_ms() / 1000 - crate::telegram::CONFIRM_S - 5;
        tg.on_update(&tap(&format!("y:{old}:s:RULE_GOLD_SHARES:500")));
        settle_tasks().await;
        assert_eq!(r.me.borrow().settings.shares_of("gold"), 20);
        assert_eq!(fake.last("answerCallbackQuery")["text"], "确认已过期，请重新点一次");
        assert!(fake.last("editMessageText")["text"].as_str().unwrap().contains("每场最多买多少份"));
        // a made-up yes: a value no button offers, another field, another command
        let now = crate::util::now_ms() / 1000;
        for made_up in ["s:RULE_GOLD_SHARES:99999", "s:PREDICT_PRIVATE_KEY:0x00", "r:RULE_MAX_DAY_USD", "/withdraw", "x:RULE_GOLD_SHARES:500"] {
            tg.on_update(&tap(&format!("y:{now}:{made_up}")));
            settle_tasks().await;
        }
        assert_eq!((r.me.borrow().settings.shares_of("gold"), r.me.borrow().settings.max_day_usd), (20, 300.0));
        // back to the settings file's value: asked when that is the looser one
        tg.on_update(&tap("r:RULE_GOLD_SHARES"));
        settle_tasks().await;
        let card = fake.last("editMessageText");
        assert!(card["text"].as_str().unwrap().contains("20 → 100 份"), "{card}");
        assert_eq!(r.me.borrow().settings.shares_of("gold"), 20);
        tg.on_update(&tap(&yes_of(&card)));
        settle_tasks().await;
        assert_eq!(r.me.borrow().settings.shares_of("gold"), 100);
        // every button of every field fits Telegram's 64 bytes, its yes too
        let view = r.me.borrow().settings_view();
        let mut seen = 0;
        for f in view.as_array().unwrap().iter().flat_map(|g| g["fields"].as_array().unwrap()) {
            for p in f["presets"].as_array().unwrap() {
                let value = p.get(0).and_then(Value::as_str).or(p.as_str()).unwrap();
                let data = format!("y:{now}:s:{}:{value}", f["key"].as_str().unwrap());
                assert!(data.len() <= 64, "{data}");
                seen += 1;
            }
        }
        assert!(seen > 100, "{seen}");
    });
}

#[test]
fn the_page_saves_what_loosens_only_when_sure() {
    run(async {
        let r = rig(start() - 3_600_000, &[("RULE_GOLD_SHUT_CENTS", "55")]);
        let q = HashMap::new();
        let mut h = HashMap::new();
        h.insert("x-rt".to_string(), "1".to_string());
        let post = async |body: &str| -> Value {
            let reply = crate::server::route(&r.me, "", "POST", "/api/settings", &q, &h, body.as_bytes()).await;
            assert_eq!(reply.status, 200, "{}", reply.body);
            serde_json::from_str(&reply.body).unwrap()
        };
        let price = || r.me.borrow().settings.price("gold_shut");
        let epoch = r.me.borrow().settings_epoch;
        let said = post(r#"{"values":{"RULE_GOLD_SHUT_CENTS":"60"}}"#).await;
        assert_eq!(said["ok"], false);
        assert_eq!(said["confirm"], json!(["黄金休市 4 档：最高 55¢ → 60¢"]));
        assert_eq!(price(), 55);
        // ("sure" only as true: a string of it is none)
        let said = post(r#"{"values":{"RULE_GOLD_SHUT_CENTS":"60"},"sure":"true"}"#).await;
        assert!(said["confirm"].is_array() && price() == 55, "{said}");
        assert_eq!(r.me.borrow().settings_epoch, epoch, "nothing changed");
        let said = post(r#"{"values":{"RULE_GOLD_SHUT_CENTS":"60"},"sure":true}"#).await;
        assert!(said["ok"] == true && said.get("confirm").is_none() && price() == 60, "{said}");
        assert!(r.me.borrow().settings_epoch > epoch, "the page reads the settings again");
        // (a restart too, its settings another file's by then: no number of the run before comes again)
        tokio::time::sleep(std::time::Duration::from_millis(5)).await;
        let next = rig(start() - 3_600_000, &[]);
        assert!(next.me.borrow().settings_epoch > r.me.borrow().settings_epoch);
        // tighter: at once; a value refused says why, never a question
        assert_eq!(post(r#"{"values":{"RULE_GOLD_SHUT_CENTS":"50"}}"#).await["ok"], true);
        assert_eq!(price(), 50);
        let said = post(r#"{"values":{"RULE_GOLD_SHUT_CENTS":"99"}}"#).await;
        assert!(said["ok"] == false && said.get("confirm").is_none(), "{said}");
        // back to the file's 55¢: looser than the 50¢ in force
        let said = post(r#"{"reset":"all"}"#).await;
        assert!(said["confirm"].is_array() && price() == 50, "{said}");
        assert_eq!(post(r#"{"reset":["RULE_GOLD_SHUT_CENTS"],"sure":true}"#).await["ok"], true);
        assert_eq!(price(), 55);
        // the settings read apart from the state, with the counter it carries
        let reply = crate::server::route(&r.me, "", "GET", "/api/settings", &q, &h, b"").await;
        let got: Value = serde_json::from_str(&reply.body).unwrap();
        assert_eq!(got["epoch"], r.me.borrow().state()["settings_epoch"]);
        assert_eq!(got["groups"].as_array().unwrap().len(), 5);
        // the page itself: resuming from a pause asks as well, and what the service asks is put to the operator
        for part in ["恢复开新单？", "if(r.confirm)", "sure:true"] {
            assert!(crate::server::PAGE.contains(part), "{part}");
        }
    });
}

#[test]
fn a_change_through_the_bot_is_told_once_and_a_page_s_to_every_chat() {
    run(async {
        let r = rig(start() - 3_600_000, &[]);
        let (tg, fake) = bot(&r, &[(42, 0), (-100, 7)]);
        let told = |fake: &FakeTelegram| -> Vec<(i64, String)> {
            let calls = fake.calls.borrow();
            let sent = calls.iter().filter(|(m, _)| m == "sendMessage");
            sent.map(|(_, b)| (b["chat_id"].as_i64().unwrap(), b["text"].as_str().unwrap().to_string())).collect()
        };
        tg.on_update(&typed("/set RULE_GOLD_SHARES 20"));
        settle_tasks().await;
        tg.drain(2.0).await;
        let sent = told(&fake);
        assert_eq!(sent.iter().filter(|(chat, _)| *chat == 42).count(), 1, "the bot's reply alone: {sent:?}");
        assert!(sent.iter().any(|(chat, text)| *chat == -100 && text.contains("设置已改（机器人）")), "{sent:?}");
        fake.calls.borrow_mut().clear();
        tg.on_update(&typed("/reset RULE_GOLD_SHARES"));
        settle_tasks().await;
        tg.drain(2.0).await;
        let sent = told(&fake);
        assert_eq!(sent.iter().filter(|(chat, _)| *chat == 42).count(), 1, "the bot's reply alone: {sent:?}");
        assert!(sent.iter().any(|(chat, text)| *chat == -100 && text.contains("恢复成设置文件的值（机器人）")), "{sent:?}");
        fake.calls.borrow_mut().clear();
        let mut values = serde_json::Map::new();
        values.insert("RULE_GOLD_SHARES".into(), json!("10"));
        assert!(matches!(control::save_settings(&r.me, &values, control::By::Page).await, control::SaveResult::Done(_)));
        tg.drain(2.0).await;
        let sent = told(&fake);
        assert_eq!(sent.len(), 2, "{sent:?}");
        assert!(sent.iter().all(|(_, text)| text.contains("设置已改（控制台）")), "{sent:?}");
    });
}

#[test]
fn the_day_s_loss_stop_is_told_once_however_many_windows_settle_after_it() {
    run(async {
        let r = rig(start() - 3_600_000, &[("RULE_MAX_DAILY_LOSS_USD", "10")]);
        r.found().await;
        let (tg, _fake) = bot(&r, &[(42, 0)]);
        let alarms = || tg.queue.borrow().iter().filter(|m| m.text.contains("停机线：今天不再开新单")).count();
        let lose = |key: &str, pnl: f64| {
            let mut t = r.me.borrow_mut();
            let day = t.now();
            let rec = json!({"slug": key, "mode": "on", "rule": "gold_shut", "side": "up", "pnl": pnl, "orders": [],
                             "settled_day": day_of(day), "start_ms": day});
            t.recs.insert(key.into(), rec.as_object().cloned().unwrap());
            t.check_loss_stop("");
        };
        lose("a", -6.0);
        assert_eq!(alarms(), 0);
        lose("b", -6.0);
        assert_eq!(alarms(), 1);
        for key in ["c", "d", "e"] {
            lose(key, -1.0);
        }
        flow::turn(&r.me).await;
        assert_eq!(alarms(), 1);
        // resumed, and lost another cap: told again
        control::control(&r.me, "resume", "").await;
        lose("f", -11.0);
        assert_eq!(alarms(), 2);
        // a line drawn under what is lost already, by a saved setting: told with it
        let r = rig(start() - 3_600_000, &[]);
        let (tg, _fake) = bot(&r, &[(42, 0)]);
        {
            let mut t = r.me.borrow_mut();
            let day = t.now();
            let rec = json!({"slug": "a", "mode": "on", "rule": "gold_shut", "side": "up", "pnl": -20.0, "orders": [],
                             "settled_day": day_of(day), "start_ms": day});
            t.recs.insert("a".into(), rec.as_object().cloned().unwrap());
        }
        assert!(control::command(&r.me, "/set", "RULE_MAX_DAILY_LOSS_USD 10").await.contains("✅"));
        assert!(tg.queue.borrow().iter().any(|m| m.text.contains("⛔ 改了设置后，规则吃单今日已结算 −$20.00")), "{:?}", tg.queue.borrow());
    });
}

#[test]
fn a_tap_made_while_the_service_took_nothing_in_is_not_run() {
    run(async {
        /// getUpdates' answers in turn, each with the ``timeout`` it was asked with; then none (the long poll waits).
        struct Polled {
            answers: RefCell<VecDeque<Value>>,
            waits: RefCell<Vec<i64>>,
            sent: RefCell<Vec<(String, Value)>>,
        }
        impl Transport for Polled {
            fn request(&self, req: Req) -> LocalBoxFuture<'_, Res<Vec<u8>>> {
                Box::pin(async move {
                    let method = req.url.rsplit('/').next().unwrap_or("").to_string();
                    let body: Value = serde_json::from_slice(req.payload.as_deref().map(Vec::as_slice).unwrap_or(b"{}")).unwrap();
                    if method != "getUpdates" {
                        self.sent.borrow_mut().push((method, body));
                        return Ok(br#"{"ok":true,"result":{"username":"b"}}"#.to_vec());
                    }
                    self.waits.borrow_mut().push(body["timeout"].as_i64().unwrap());
                    let next = self.answers.borrow_mut().pop_front();
                    match next {
                        Some(updates) => Ok(serde_json::to_vec(&json!({"ok": true, "result": updates})).unwrap()),
                        None => std::future::pending().await,
                    }
                })
            }
        }
        let press = |id: i64, data: &str, from: i64| {
            json!({"update_id": id, "callback_query": {"id": format!("q{id}"), "data": data, "from": {"id": from},
                   "message": {"message_id": 7, "chat": {"id": 42}}}})
        };
        // the first answer: a full batch of what waited while the service was down, then the rest of it — the menu's stops among
        // it, tapped again and again, a stranger's too —, then a tap made now
        let old: Vec<Value> = (1..=100).map(|id| press(id, "c:/check", 42)).collect();
        let rest = json!([
            press(101, "c:/pause", 42),
            press(102, "c:/mode paper", 42),
            press(103, "c:/mode off", 42),
            press(104, "c:/speed", 42),
            press(105, "c:/pause", 42),
            press(106, "c:/mode paper", 9)
        ]);
        let answers = VecDeque::from([Value::Array(old), rest, json!([press(107, "c:/status", 42)])]);
        let fake = Rc::new(Polled { answers: RefCell::new(answers), waits: RefCell::new(vec![]), sent: RefCell::new(vec![]) });
        let tg = Rc::new(crate::telegram::Telegram::new("", &[], 42, true, true, "222:c", fake.clone()));
        let ran = Rc::new(RefCell::new(vec![]));
        let kept = ran.clone();
        *tg.handler.borrow_mut() = Some(Rc::new(move |c: String, a: String| {
            kept.borrow_mut().push(format!("{c} {a}"));
            Box::pin(async { "好了".to_string() })
        }));
        let task = tokio::task::spawn_local(tg.clone().run());
        crate::sync::sleep(0.2).await;
        // the tap made while it listens, and of those before only what stops: the last of each
        assert_eq!(*ran.borrow(), vec!["/mode off".to_string(), "/pause ".into(), "/status ".into()]);
        assert_eq!(*fake.waits.borrow(), vec![0, 0, 25, 25], "what waited is fetched without a long poll");
        tg.drain(3.0).await;
        let sent = fake.sent.borrow();
        let told = sent.iter().filter(|(m, b)| m == "sendMessage" && b["text"].as_str().unwrap().contains("点的按钮没有执行")).count();
        assert_eq!(told, 2, "once a batch");
        let answered = |word: &str| {
            let said = |b: &Value| b["text"].as_str().unwrap_or("").contains(word);
            sent.iter().filter(|(m, b)| m == "answerCallbackQuery" && said(b)).count()
        };
        assert_eq!((answered("没有执行"), answered("")), (101, 106), "each of the admin's own, those not run as such");
        let stopped: Vec<&str> =
            sent.iter().filter(|(m, _)| m == "sendMessage").filter_map(|(_, b)| b["text"].as_str()).filter(|t| t.contains("现在照做")).collect();
        assert!(stopped.len() == 2 && stopped[0].contains("点的 /mode off 现在照做") && stopped[1].contains("点的 /pause 现在照做"), "{stopped:?}");
        drop(sent);
        tg.stop();
        let _ = task.await;
        // a command typed long before it came here (Telegram out of reach meanwhile): not run, told; one of seconds ago runs
        let r = rig(start() - 3_600_000, &[]);
        let (tg, fake) = bot(&r, &[]);
        tg.started_s.set(0);
        let now = crate::util::now_ms() / 1000;
        let at = |text: &str, date: i64| json!({"update_id": 1, "message": {"text": text, "date": date, "chat": {"id": 42}, "from": {"id": 42}}});
        let shares = |r: &Rig| r.me.borrow().settings.shares.iter().find(|(market, _)| market == "gold").unwrap().1;
        let before = shares(&r);
        tg.on_update(&at("/set RULE_GOLD_SHARES 7", now - 300));
        settle_tasks().await;
        tg.drain(1.0).await;
        let said = fake.last("sendMessage");
        assert!(said["text"].as_str().unwrap().contains("/set 是 5 分钟前 发的、现在才收到，没有执行"), "{said}");
        assert_eq!(shares(&r), before);
        tg.on_update(&at("/set RULE_GOLD_SHARES 7", now - 20));
        settle_tasks().await;
        assert_eq!(shares(&r), 7);
    });
}

#[test]
fn a_command_that_only_stops_is_run_however_late_it_comes() {
    run(async {
        // typed while Telegram could not be reached, or before this process began: stopped all the same, and told so
        for (text, started) in [("/pause", false), ("/mode off", false), ("/mode paper", false), ("/pause", true), ("/mode OFF ", true)] {
            let r = rig(start() - 3_600_000, &[]);
            let (tg, fake) = bot(&r, &[]);
            let now = crate::util::now_ms() / 1000;
            tg.started_s.set(if started { now } else { 0 });
            let of = |user: i64| json!({"update_id": 1, "message": {"text": text, "date": now - 300, "chat": {"id": user}, "from": {"id": user}}});
            let stopped = |r: &Rig| {
                let t = r.me.borrow();
                (!t.paused.is_empty(), t.settings.mode.clone())
            };
            // (nobody's but the admin's)
            tg.on_update(&of(9));
            settle_tasks().await;
            assert_eq!(stopped(&r), (false, "on".to_string()), "{text}");
            tg.drain(1.0).await;
            assert!(!started || fake.calls.borrow().is_empty(), "a stranger's word from before the start answered");
            tg.on_update(&of(42));
            settle_tasks().await;
            tg.drain(1.0).await;
            let want = match text {
                "/pause" => (true, "on".to_string()),
                "/mode paper" => (false, "paper".into()),
                _ => (false, "off".into()),
            };
            assert_eq!(stopped(&r), want, "{text}");
            let said: Vec<String> =
                fake.calls.borrow().iter().filter(|(m, _)| m == "sendMessage").map(|(_, b)| b["text"].as_str().unwrap().to_string()).collect();
            let command = text.split(' ').next().unwrap();
            assert!(said.iter().any(|t| t.contains(&format!("{command} 是 5 分钟前 发的、现在才收到：停下来的命令多晚都照做"))), "{said:?}");
        }
        // what starts, late: not even asked about
        for text in ["/resume", "/mode on", "/mode"] {
            let r = rig(start() - 3_600_000, &[]);
            let (tg, fake) = bot(&r, &[]);
            tg.started_s.set(0);
            r.me.borrow_mut().paused = "手动".into();
            let now = crate::util::now_ms() / 1000;
            tg.on_update(&json!({"update_id": 1, "message": {"text": text, "date": now - 300, "chat": {"id": 42}, "from": {"id": 42}}}));
            settle_tasks().await;
            tg.drain(1.0).await;
            let said = fake.last("sendMessage");
            assert!(said["text"].as_str().unwrap().contains("没有执行"), "{text}: {said}");
            assert_eq!(r.me.borrow().paused, "手动");
        }
    });
}

#[test]
fn the_withdraw_all_receipt_counts_the_pre_sent_orders_still_on_their_way() {
    run(async {
        let r = rig(start() - 3_600_000, &[]);
        r.found().await;
        assert_eq!(orders::withdraw_all(&r.me, "控制台撤单").await, "");
        let put = |presend: bool, ages: &[i64]| {
            let mut t = r.me.borrow_mut();
            let now = t.now();
            let rows: Vec<Value> = ages
                .iter()
                .enumerate()
                .map(|(k, age)| json!({"hash": format!("0x{k}"), "id": "", "state": "open", "presend": presend, "at": now - age, "shares": 10.0, "limit": 0.5}))
                .collect();
            let rec = json!({"slug": "w", "mode": "on", "rule": "gold_shut", "side": "up", "orders": rows, "start_ms": now});
            t.recs.insert("w".into(), rec.as_object().cloned().unwrap());
        };
        // two within PRESEND_READ_MS of going out: said, never asked to be withdrawn (Predict ends them itself)
        put(true, &[100, 900]);
        let line = orders::withdraw_all(&r.me, "控制台撤单").await;
        assert!(line.starts_with("2 张预发单刚发出、还在路上"), "{line}");
        assert!(r.api.removed.borrow().is_empty());
        // (an ordinary order is none of them)
        put(false, &[100]);
        assert!(!orders::withdraw_all(&r.me, "控制台撤单").await.contains("预发单"));
    });
}

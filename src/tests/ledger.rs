//! The orders' records and what is counted by them: the journal (read back, looked over once more, emptied), an order surely not
//! sent, fills Predict names late, the day's spending with the operator's own tests in it.
use super::*;
use crate::taker::journal;
use crate::util::{DAY_MS, Kind, g};

/// A rig on a store of its own at ``path``, pre-sending at ``after_ms`` past the soonest window's makers' moment, its wallet's
/// events subscribed; ``pairs`` over that.
async fn presend_at(path: &str, api: Rc<FakePredict>, after_ms: i64, pairs: &[(&str, &str)]) -> Rig {
    let mut all = vec![("RULE_LEAD_MINUTES", "300")];
    all.extend_from_slice(pairs);
    let r = rig_with(moment() + after_ms, Store::open(path).unwrap(), api, &all);
    r.found().await;
    {
        let t = r.me.borrow();
        let w = t.track.get(&slug_of(start())).unwrap();
        w.borrow_mut().open_ms = t.now();
    }
    presend_quiet(with_feed(r)).await
}

fn gone_event(hash: &str) -> Value {
    json!({"type": "orderNotAccepted", "orderHash": hash, "reason": "noMarketMatch"})
}

/// The let-go check's read, answered.
async fn let_go_checked(r: &Rig) {
    journal::check_let_go(&r.me);
    let task = r.me.borrow_mut().checking_let_go.take();
    if let Some(task) = task {
        task.await.unwrap();
    }
}

fn hashes_of(r: &Rig) -> Vec<String> {
    let t = r.me.borrow();
    t.record(&slug_of(start()), Some("on")).map(|rec| crate::rules::orders(rec).map(|o| o.s("hash")).collect()).unwrap_or_default()
}

// -- the journal --

#[test]
fn a_journal_with_lines_that_do_not_read_is_kept_aside_and_told() {
    run(async {
        let (dir, path) = store_at("journal-torn");
        let r = rig_with(start() - 3_600_000, Store::open(&path).unwrap(), FakePredict::new(), &[]);
        let (fake, tg) = notices(&r);
        let file = r.me.borrow().journal_path();
        let key = crate::rules::rid(&slug_of(start()), "on");
        let good = format!("0x{}", "ab".repeat(32));
        let line = json!({"key": key, "rec": {"slug": slug_of(start()), "mode": "on", "rule": "gold_shut", "start_ms": start()},
                          "order": {"hash": good, "shares": 10.0, "limit": 0.55, "state": "placing", "at": start() - 7_200_000}});
        // a whole line, one of garbage, and one cut short in the middle (the power gone)
        let text = format!("{line}\nnot json at all\n{}", &line.to_string()[..60]);
        std::fs::write(&file, &text).unwrap();
        assert_eq!(r.me.borrow_mut().recover(), None); // (as at a start)
        // the whole line's order is looked for; the file as it was is beside it, the journal itself begun anew
        assert_eq!(hashes_of(&r), vec![good]);
        assert_eq!(r.order(0).state(), "unknown");
        let beside: Vec<String> = std::fs::read_dir(&dir)
            .unwrap()
            .map(|e| e.unwrap().path().to_string_lossy().to_string())
            .filter(|p| p.contains(".rule-orders.bad-"))
            .collect();
        assert_eq!(beside.len(), 1, "{beside:?}");
        assert_eq!(std::fs::read_to_string(&beside[0]).unwrap(), text);
        assert_eq!(std::fs::read_to_string(&file).unwrap(), "");
        // told, the torn last line as such
        let said = told(&fake, &tg, "订单日志").await;
        assert_eq!(said.len(), 1, "{said:?}");
        assert!(said[0].contains("3 行里有 2 行读不出来（最后一行没写完，多半是断电）") && said[0].contains(&beside[0]), "{}", said[0]);
        // (one whose lines all read: nothing said)
        std::fs::write(&file, format!("{line}\n")).unwrap();
        assert_eq!(r.me.borrow_mut().recover(), None);
        assert_eq!(told(&fake, &tg, "订单日志").await.len(), 1);
        let _ = std::fs::remove_dir_all(dir);
    });
}

#[test]
fn a_pre_sent_order_let_go_is_looked_for_once_more_and_booked_when_it_bought_after_all() {
    run(async {
        let (dir, path) = store_at("let-go");
        let r = presend_at(&path, FakePredict::new(), 2_000, &[]).await;
        let (fake, tg) = notices(&r);
        presend_turn(&r).await;
        r.advance(50);
        presend_turn(&r).await;
        let (first, second) = (r.order(0).s("hash"), r.order(1).s("hash"));
        let shares = r.order(0).f("shares");
        for hash in [&first, &second] {
            r.me.borrow_mut().presend_event(&gone_event(hash), 0);
        }
        assert!(hashes_of(&r).is_empty());
        assert_eq!(rec_i(&r, "presend_gone"), 2);
        // … not looked for while they could still trade
        let expiry = r.me.borrow().let_go.values().next().unwrap().order.i("expires") * 1000;
        r.clock.set(expiry + journal::LET_GO_AFTER_MS - 1);
        let_go_checked(&r).await;
        assert_eq!((match_reads(&r), r.me.borrow().let_go.len()), (0, 2));
        // then both in one read: the second has a match of its own — it bought after all
        r.advance(1);
        *r.api.match_rows.borrow_mut() = Some(vec![match_event(&second, (shares * 1e18) as u128, 55 * WEI / 100, 200)]);
        let_go_checked(&r).await;
        assert_eq!((match_reads(&r), r.me.borrow().let_go.len()), (1, 0));
        assert_eq!((hashes_of(&r), rec_i(&r, "presend_gone")), (vec![second.clone()], 1));
        let o = r.order(0);
        assert_eq!((o.state(), o.t("presend"), held(r.me.borrow().record(&slug_of(start()), Some("on")).unwrap())), ("unknown", true, shares));
        let said = told(&fake, &tg, "先说没碰到卖单，后来又有它的成交").await;
        assert_eq!(said.len(), 1, "{said:?}");
        // read by its hash: its fills booked, as any order's
        {
            let mut orders = r.api.orders.borrow_mut();
            let row = orders.get_mut(&second).unwrap();
            row.insert("status".into(), json!("FILLED"));
            row.insert("amountFilled".into(), json!(row.s("amount")));
        }
        r.advance(taker::FILL_READ_MS);
        orders::follow(&r.me).await;
        assert_eq!((r.order(0).state(), r.order(0).f("filled")), ("final", shares));
        // (its record and the match events agree: nothing more to tell)
        assert!(told(&fake, &tg, "请到 Predict 网站核对这一场的持仓").await.is_empty());
        let _ = std::fs::remove_dir_all(dir);
    });
}

/// Predict's record of an order: cancelled, nothing filled.
fn says_nothing_filled(r: &Rig, hash: &str) {
    let mut orders = r.api.orders.borrow_mut();
    let row = orders.get_mut(hash).unwrap();
    row.insert("status".into(), json!("CANCELLED"));
    row.insert("amountFilled".into(), json!("0"));
}

#[test]
fn an_order_taken_back_is_read_to_its_end_and_never_let_go_again() {
    run(async {
        let (dir, path) = store_at("taken-back");
        let api = FakePredict::new();
        let r = presend_at(&path, api.clone(), 2_000, &[]).await;
        let (fake, tg) = notices(&r);
        presend_turn(&r).await;
        let (hash, shares) = (r.order(0).s("hash"), r.order(0).f("shares"));
        r.me.borrow_mut().presend_event(&gone_event(&hash), 0);
        r.clock.set(r.me.borrow().let_go[&hash].due_ms);
        // the match events have it, Predict's record of the order goes on saying that nothing of it was filled
        *r.api.match_rows.borrow_mut() = Some(vec![match_event(&hash, (shares * 1e18) as u128, 55 * WEI / 100, 200)]);
        says_nothing_filled(&r, &hash);
        for _ in 0..(taker::FILL_READ_MS + taker::LATE_FILL_MS) / 1_000 + 5 {
            let_go_checked(&r).await;
            orders::follow(&r.me).await;
            assert_eq!((hashes_of(&r), r.me.borrow().let_go.len()), (vec![hash.clone()], 0));
            r.advance(1_000);
        }
        assert_eq!((r.order(0).state(), r.order(0).f("filled"), match_reads(&r)), ("final", 0.0, 1));
        // told once that it was taken back, and once at its end that the two do not agree
        assert_eq!(told(&fake, &tg, "后来又有它的成交").await.len(), 1);
        let said = told(&fake, &tg, "请到 Predict 网站核对这一场的持仓").await;
        assert!(said.len() == 1 && said[0].contains(&format!("写着 {} 份，订单上只有 0 份", g(shares))), "{said:?}");
        // a restart leaves it there too, though the journal has the line of its having been let go
        assert!(r.me.borrow().store.flush(10.0));
        assert!(std::fs::read_to_string(r.me.borrow().journal_path()).unwrap().contains("\"gone\""));
        drop(r);
        let again = rig_with(moment() + 60_000, Store::open(&path).unwrap(), api, &[("RULE_LEAD_MINUTES", "300")]);
        assert_eq!((hashes_of(&again), again.me.borrow().let_go.len()), (vec![hash], 0));
        let _ = std::fs::remove_dir_all(dir);
    });
}

#[test]
fn a_let_go_order_s_match_told_late_takes_it_back_at_once() {
    run(async {
        let r = presend_rig(2_000, &[]).await;
        presend_turn(&r).await;
        let (hash, shares) = (r.order(0).s("hash"), r.order(0).f("shares"));
        let matched = json!({"type": "orderMarketMatchPlan", "orderHash": hash, "plannedFill": ((shares * 1e18) as u128).to_string()});
        r.me.borrow_mut().presend_event(&gone_event(&hash), 0);
        assert!(hashes_of(&r).is_empty());
        r.me.borrow_mut().presend_event(&matched, 0);
        assert_eq!((hashes_of(&r), r.me.borrow().let_go.len()), (vec![hash.clone()], 0));
        assert_eq!((r.order(0).state(), r.order(0).f("matched")), ("unknown", shares));
        assert!(r.order(0).none("exec_over"), "{:?}", r.order(0)); // (planned: nothing executed is told of yet)
        // matched: the window's pre-sending is over, as with any match — and Predict's record of it still behind, cancelled with
        // nothing filled, frees none of its shares
        assert!(r.me.borrow().track.get(&slug_of(start())).unwrap().borrow().presend_over);
        says_nothing_filled(&r, &hash);
        r.advance(taker::PRESEND_READ_MS);
        orders::follow(&r.me).await;
        assert_eq!((hashes_of(&r), r.order(0).state()), (vec![hash.clone()], "closing"));
        assert_eq!(held(r.me.borrow().record(&slug_of(start()), Some("on")).unwrap()), shares);
        // (a match of nothing, or of an order never this taker's: nothing taken back)
        r.me.borrow_mut().presend_event(&json!({"type": "orderMarketMatchPlan", "orderHash": "0xother", "plannedFill": "5"}), 0);
        assert_eq!(hashes_of(&r), vec![hash]);
        // one Predict never took (refused, not sent) is nothing to look for
        let r = presend_rig(2_000, &[]).await;
        *r.api.create_error.borrow_mut() = Some(RemoteError::new("HTTP 400: order is invalid"));
        presend_turn(&r).await;
        assert_eq!((r.created().len(), hashes_of(&r).len(), r.me.borrow().let_go.len()), (1, 0, 0));
    });
}

#[test]
fn the_let_go_check_waits_out_a_failed_read_and_gives_up_after_a_day() {
    run(async {
        let r = presend_rig(2_000, &[]).await;
        presend_turn(&r).await;
        let hash = r.order(0).s("hash");
        r.me.borrow_mut().presend_event(&gone_event(&hash), 0);
        let due = r.me.borrow().let_go.values().next().unwrap().due_ms;
        r.clock.set(due);
        r.api.match_mode.set("error");
        let_go_checked(&r).await;
        assert_eq!((match_reads(&r), r.me.borrow().let_go.len()), (1, 1));
        // again LET_GO_RETRY_MS on, not before
        r.advance(journal::LET_GO_RETRY_MS - 1);
        let_go_checked(&r).await;
        assert_eq!(match_reads(&r), 1);
        r.advance(1);
        let_go_checked(&r).await;
        assert_eq!((match_reads(&r), r.me.borrow().let_go.len()), (2, 1));
        // a day of failed reads: given up, and said
        r.clock.set(due + journal::LET_GO_GIVE_UP_MS);
        let_go_checked(&r).await;
        assert!(r.me.borrow().let_go.is_empty());
        let noted = r.me.borrow().error.clone();
        assert!(noted.starts_with("1 张没碰到卖单的预发单，一天里一直没能"), "{noted}");
    });
}

#[test]
fn the_let_go_check_keeps_off_the_race_and_a_read_cut_short_or_unread_ends_nothing() {
    run(async {
        let r = presend_rig(2_000, &[]).await;
        presend_turn(&r).await;
        let hash = r.order(0).s("hash");
        r.me.borrow_mut().presend_event(&gone_event(&hash), 0);
        let due = r.me.borrow().let_go[&hash].due_ms;
        // due, but in the race's seconds; or with every key cooling: not now
        r.me.borrow_mut().let_go[&hash].due_ms = r.clock.get();
        assert!(r.me.borrow().quiet_ms(r.clock.get()) > 0);
        let_go_checked(&r).await;
        assert_eq!(match_reads(&r), 0, "read in the race's seconds");
        r.me.borrow_mut().let_go[&hash].due_ms = due;
        r.clock.set(due);
        assert_eq!(r.me.borrow().quiet_ms(due), 0);
        let api = r.me.borrow().api.clone();
        api.cool_key(0); // (its only one)
        let_go_checked(&r).await;
        assert_eq!(match_reads(&r), 0, "read while the keys cool");
        api.warm();
        // more pages than are read, this order on none of them: once more a minute on, not at every turn
        let other = match_event("0xother", 5 * WEI, WEI / 2, 200);
        let page = |k: usize| json!({"success": true, "cursor": format!("c{k}"), "data": [other.clone()]});
        *r.api.match_pages.borrow_mut() = (0..crate::predict::MATCH_PAGES).map(page).collect();
        let_go_checked(&r).await;
        let_go_checked(&r).await;
        assert_eq!((match_reads(&r), r.me.borrow().let_go.len()), (crate::predict::MATCH_PAGES, 1));
        assert_eq!(r.me.borrow().let_go[&hash].due_ms, due + journal::LET_GO_RETRY_MS);
        // a match of its own whose size does not read: it bought something all the same
        r.api.match_pages.borrow_mut().clear();
        let mut odd = match_event(&hash, 5 * WEI, WEI / 2, 200);
        odd["taker"]["amount"] = json!("a lot");
        *r.api.match_rows.borrow_mut() = Some(vec![odd]);
        r.advance(journal::LET_GO_RETRY_MS);
        let_go_checked(&r).await;
        assert_eq!((hashes_of(&r), r.me.borrow().let_go.len()), (vec![hash], 0));
        assert_eq!(r.order(0).state(), "unknown");
    });
}

#[test]
fn a_restart_still_looks_for_the_let_go_orders_and_keeps_the_journal_until_then() {
    run(async {
        let (dir, path) = store_at("let-go-restart");
        let api = FakePredict::new();
        let r = presend_at(&path, api.clone(), 2_000, &[]).await;
        presend_turn(&r).await;
        let hash = r.order(0).s("hash");
        r.me.borrow_mut().presend_event(&gone_event(&hash), 0);
        let file = r.me.borrow().journal_path();
        assert!(r.me.borrow().store.flush(10.0));
        drop(r);
        let lines = std::fs::read_to_string(&file).unwrap();
        assert_eq!(lines.lines().count(), 2);
        let again = rig_with(moment() + 60_000, Store::open(&path).unwrap(), api, &[("RULE_LEAD_MINUTES", "300")]);
        assert_eq!(again.me.borrow().let_go.keys().cloned().collect::<Vec<_>>(), vec![hash.clone()]);
        assert_eq!(std::fs::read_to_string(&file).unwrap(), lines); // (a second restart finds it too)
        drop(again);
        // the power gone in the middle of a line: what is written after it begins on a line of its own
        for gone in [false, true] {
            let torn = format!("{lines}{{\"key\": \"rule:half");
            std::fs::write(&file, &torn).unwrap();
            let r = rig_with(moment() + 60_000, Store::open(&path).unwrap(), FakePredict::new(), &[("RULE_LEAD_MINUTES", "300")]);
            let mut order = r.me.borrow().let_go[&hash].order.clone();
            order.insert("hash".into(), json!("0xnext"));
            let key = crate::rules::rid(&slug_of(start()), "on");
            if gone {
                r.me.borrow_mut().journal_gone(&key, "0xnext");
            } else {
                assert!(r.me.borrow_mut().journal_write(&key, &order));
            }
            let now = std::fs::read_to_string(&file).unwrap();
            assert!(now.starts_with(&format!("{torn}\n")), "{now}");
            let last: Value = serde_json::from_str(now.lines().last().unwrap()).unwrap();
            assert_eq!(if gone { last.s("gone") } else { last["order"].s("hash") }, "0xnext");
        }
        std::fs::write(&file, &lines).unwrap();
        let again = rig_with(moment() + 60_000, Store::open(&path).unwrap(), FakePredict::new(), &[("RULE_LEAD_MINUTES", "300")]);
        // looked for: nothing of it — and the journal, quiet for ten minutes, emptied
        let due = again.me.borrow().let_go[&hash].due_ms;
        again.clock.set(due.max(again.clock.get()));
        assert!(again.me.borrow().store.flush(10.0));
        again.me.borrow_mut().empty_journal();
        assert_eq!(std::fs::read_to_string(&file).unwrap(), lines, "emptied with an order still to be looked for");
        let_go_checked(&again).await;
        assert!(again.me.borrow().let_go.is_empty() && hashes_of(&again).is_empty());
        assert!(again.me.borrow().store.flush(10.0));
        again.me.borrow_mut().empty_journal();
        assert_eq!(std::fs::read_to_string(&file).unwrap(), "");
        let _ = std::fs::remove_dir_all(dir);
    });
}

/// The database as a process leaves it that ends before the writes in hand: no window's record in it.
fn unwritten(path: &str) {
    let mut store = Store::open(path).unwrap();
    let keys: Vec<String> = store.take_prefix("rule:").into_iter().map(|(k, _)| k).collect();
    store.delete_keys(&keys);
    assert!(store.flush(10.0));
}

/// A run that pre-sent ``n`` orders 50 ms apart, let go of the first ``gone`` of them, and ended before the database had any of
/// it (``second``: the market on Predict's second protocol): the orders' hashes, the journal's file and what it holds.
async fn ended_unwritten(path: &str, api: &Rc<FakePredict>, n: usize, gone: usize, second: bool) -> (Vec<String>, String, String) {
    let r = rig_with(moment() + 2_000, Store::open(path).unwrap(), api.clone(), &[("RULE_LEAD_MINUTES", "300")]);
    if second {
        r.found_second().await;
    } else {
        r.found().await;
    }
    r.me.borrow().track.get(&slug_of(start())).unwrap().borrow_mut().open_ms = r.clock.get();
    let r = presend_quiet(with_feed(r)).await;
    for _ in 0..n {
        presend_turn(&r).await;
        r.advance(50);
    }
    let hashes = hashes_of(&r);
    assert_eq!(hashes.len(), n);
    for hash in &hashes[..gone] {
        r.me.borrow_mut().presend_event(&gone_event(hash), 0);
    }
    assert!(r.me.borrow().store.flush(10.0));
    let file = r.me.borrow().journal_path();
    drop(r);
    unwritten(path);
    let text = std::fs::read_to_string(&file).unwrap();
    assert_eq!(text.lines().count(), n + gone);
    (hashes, file, text)
}

fn started(path: &str, api: &Rc<FakePredict>, now: i64) -> Rig {
    rig_with(now, Store::open(path).unwrap(), api.clone(), &[("RULE_LEAD_MINUTES", "300")])
}

/// The review's fourth finding: pre-sent orders let go in the journal, the process ended before the database had their window's
/// record. A restart makes the record of the journal's line, goes on looking for them in the match events — on either protocol —
/// and keeps the journal until it has.
#[test]
fn a_restart_before_the_database_had_the_record_still_looks_for_its_let_go_orders() {
    run(async {
        for second in [false, true] {
            let (dir, path) = store_at("let-go-unwritten");
            let api = FakePredict::new();
            let (hashes, file, text) = ended_unwritten(&path, &api, 3, 2, second).await;
            let again = started(&path, &api, moment() + 60_000);
            let (fake, tg) = notices(&again);
            // the third's fate not known: looked for by its hash, as any; the two let go: listed for the match events
            assert_eq!(hashes_of(&again), vec![hashes[2].clone()]);
            assert_eq!(again.order(0).state(), "unknown");
            let listed = |r: &Rig| r.me.borrow().let_go.keys().cloned().collect::<Vec<_>>();
            assert_eq!(listed(&again), hashes[..2].to_vec(), "{second}");
            let rec = again.me.borrow().record(&slug_of(start()), Some("on")).cloned().unwrap();
            assert_eq!((rec.s("rule"), rec.s("mode"), rec.i("start_ms"), rec.i("presend_gone")), ("gold_shut".into(), "on".into(), start(), 2));
            assert_eq!(std::fs::read_to_string(&file).unwrap(), text);
            // stopped again right away, with the database written this time and without: the same
            assert!(again.me.borrow().store.flush(10.0));
            drop(again);
            for lost in [false, true] {
                if lost {
                    unwritten(&path);
                }
                let r = started(&path, &api, moment() + 61_000);
                assert_eq!((listed(&r), hashes_of(&r), rec_i(&r, "presend_gone")), (hashes[..2].to_vec(), vec![hashes[2].clone()], 2), "{second} {lost}");
                assert_eq!(std::fs::read_to_string(&file).unwrap(), text);
                assert!(r.me.borrow().store.flush(10.0));
            }
            // one of them had bought after all: back on the record, its shares held, and told
            let r = started(&path, &api, moment() + 62_000);
            let due = r.me.borrow().let_go.values().map(|go| go.due_ms).max().unwrap();
            r.clock.set(due);
            let (sent, shares) = (hashes[1].clone(), again_shares(&r, &hashes[1]));
            if second {
                r.api.orders.borrow_mut().get_mut(&sent).unwrap().insert("amountFilled".into(), json!(((shares * 1e18) as u128).to_string()));
                r.api.exec_price.set(55 * WEI / 100);
            } else {
                *r.api.match_rows.borrow_mut() = Some(vec![match_event(&sent, (shares * 1e18) as u128, 55 * WEI / 100, 200)]);
            }
            let (fake2, tg2) = notices(&r);
            let_go_checked(&r).await;
            assert!(r.me.borrow().let_go.is_empty());
            assert_eq!((hashes_of(&r), rec_i(&r, "presend_gone")), (vec![hashes[2].clone(), sent.clone()], 1));
            assert_eq!(told(&fake2, &tg2, "先说没碰到卖单，后来又有它的成交").await.len(), 1);
            assert!(told(&fake, &tg, "订单日志").await.is_empty());
            let _ = std::fs::remove_dir_all(dir);
        }
    });
}

/// The shares of a let-go order still to be looked for.
fn again_shares(r: &Rig, hash: &str) -> f64 {
    r.me.borrow().let_go[hash].order.f("shares")
}

/// … a window whose market moved to the second protocol while its orders went out: those of both let go, each looked for after
/// the restart in its own protocol's match events — the one that bought there back on the record, the other done with.
#[test]
fn a_restart_looks_for_the_let_go_orders_of_both_protocols_each_in_its_own() {
    run(async {
        for bought in [Protocol::Legacy, Protocol::Predict] {
            let (dir, path) = store_at("let-go-both");
            let api = FakePredict::new();
            let r = presend_at(&path, api.clone(), 2_000, &[]).await;
            presend_turn(&r).await;
            r.api.list_second(MID, &slug_of(start()), "OPEN");
            r.advance(50);
            presend_turn(&r).await; // (refused: the market is not there any more)
            r.advance(50);
            flow::turn(&r.me).await; // (found again, the next one out there)
            r.sends().await;
            let sent: Vec<(String, Protocol)> = {
                let t = r.me.borrow();
                let rec = t.record(&slug_of(start()), Some("on")).unwrap();
                crate::rules::orders(rec).filter(|o| o.state() != "rejected").map(|o| (o.s("hash"), crate::rules::order_protocol(o))).collect()
            };
            assert_eq!(sent.iter().map(|(_, p)| *p).collect::<Vec<_>>(), [Protocol::Legacy, Protocol::Predict]);
            for (hash, _) in &sent {
                r.me.borrow_mut().presend_event(&gone_event(hash), 0);
            }
            assert!(r.me.borrow().store.flush(10.0));
            drop(r);
            unwritten(&path);
            let r = started(&path, &api, moment() + 60_000);
            // (the refused one with them: the journal says of it, as of the others, no more than that it is done with)
            assert!(r.me.borrow().let_go.len() == 3 && sent.iter().all(|(h, _)| r.me.borrow().let_go.contains_key(h)));
            let due = r.me.borrow().let_go.values().map(|go| go.due_ms).max().unwrap();
            r.clock.set(due);
            let hash = &sent.iter().find(|(_, p)| *p == bought).unwrap().0;
            let filled = (again_shares(&r, hash) * 1e18) as u128;
            *r.api.match_rows.borrow_mut() = Some(if bought == Protocol::Legacy { vec![match_event(hash, filled, 55 * WEI / 100, 200)] } else { vec![] });
            if bought == Protocol::Predict {
                r.api.orders.borrow_mut().get_mut(hash).unwrap().insert("amountFilled".into(), json!(filled.to_string()));
                r.api.exec_price.set(55 * WEI / 100);
            }
            let asked = |what: &str| r.api.calls.borrow().iter().filter(|c| c.starts_with(what)).count();
            let before = (asked("GET /orders/matches"), asked("GET /v2/orders/matches"));
            let_go_checked(&r).await;
            assert_eq!((asked("GET /orders/matches") - before.0, asked("GET /v2/orders/matches") - before.1), (1, 1));
            assert!(r.me.borrow().let_go.is_empty() && hashes_of(&r).contains(hash), "{bought:?}: {:?}", hashes_of(&r));
            assert!(sent.iter().all(|(h, _)| h == hash || !hashes_of(&r).contains(h)), "{bought:?}: {:?}", hashes_of(&r));
            let _ = std::fs::remove_dir_all(dir);
        }
    });
}

/// … and with every one of them let go and none that bought: the record made has no order, and once they were looked for the
/// journal is emptied as ever.
#[test]
fn the_journal_of_a_record_the_database_never_had_is_emptied_once_its_orders_were_looked_for() {
    run(async {
        let (dir, path) = store_at("let-go-unwritten-end");
        let api = FakePredict::new();
        let (hashes, file, text) = ended_unwritten(&path, &api, 2, 2, false).await;
        let r = started(&path, &api, moment() + 60_000);
        assert!(hashes_of(&r).is_empty());
        assert_eq!((r.me.borrow().let_go.len(), rec_i(&r, "presend_gone")), (2, 2));
        let due = r.me.borrow().let_go[&hashes[1]].due_ms;
        r.clock.set(due);
        assert!(r.me.borrow().store.flush(10.0));
        // (made anew, it is in the database now)
        let kept = crate::store::peek(&path, &format!("{}{}", crate::rules::PREFIX, slug_of(start()))).unwrap().expect("the record made");
        assert_eq!((kept.s("rule"), kept.i("presend_gone")), ("gold_shut".to_string(), 2));
        r.me.borrow_mut().empty_journal();
        assert_eq!(std::fs::read_to_string(&file).unwrap(), text, "emptied with orders still to be looked for");
        *r.api.match_rows.borrow_mut() = Some(vec![]);
        let_go_checked(&r).await;
        assert!(r.me.borrow().let_go.is_empty() && hashes_of(&r).is_empty());
        assert!(r.me.borrow().store.flush(10.0));
        r.me.borrow_mut().empty_journal();
        assert_eq!(std::fs::read_to_string(&file).unwrap(), "");
        // (a day past the last moment one is looked for, the lines still there: nothing more is made of them)
        std::fs::write(&file, &text).unwrap();
        drop(r);
        unwritten(&path);
        let r = started(&path, &api, due + journal::LET_GO_GIVE_UP_MS);
        assert!(r.me.borrow().let_go.is_empty() && r.me.borrow().record(&slug_of(start()), Some("on")).is_none());
        let _ = std::fs::remove_dir_all(dir);
    });
}

/// The database takes no write at the restart either: the journal is kept, its orders followed from memory — and a line whose
/// record fits no window (its key another's, no start) is told, never dropped in silence.
#[test]
fn a_restart_keeps_the_journal_the_database_cannot_take_and_tells_a_line_it_cannot_place() {
    run(async {
        let (dir, path) = store_at("let-go-unplaced");
        let api = FakePredict::new();
        let (hashes, file, text) = ended_unwritten(&path, &api, 2, 1, false).await;
        // (a cut line at the end: the gone line of the second, the power gone in the middle of it — it is looked for by its hash)
        let torn = format!("{text}{{\"key\": \"rule:half");
        std::fs::write(&file, &torn).unwrap();
        {
            let r = started(&path, &api, moment() + 60_000);
            assert_eq!((r.me.borrow().let_go.len(), hashes_of(&r)), (1, vec![hashes[1].clone()]));
            assert_eq!(std::fs::read_to_string(&file).unwrap(), torn);
            let _ = r.me.borrow().store.flush(10.0);
        }
        unwritten(&path);
        std::fs::write(&file, &text).unwrap();
        let r = started(&path, &api, moment() + 60_000);
        let (fake, tg) = notices(&r);
        {
            let mut t = r.me.borrow_mut();
            t.recs = Default::default();
            t.let_go.clear();
        }
        // a database shut by another program: nothing written — the file as it was, all of it followed
        let lock = rusqlite::Connection::open(&path).unwrap();
        lock.execute_batch("BEGIN EXCLUSIVE").unwrap();
        r.me.borrow_mut().store.put("note:x", &json!(1));
        r.me.borrow().store.fail_for_test("disk full");
        assert_eq!(r.me.borrow_mut().recover(), None);
        assert_eq!((r.me.borrow().let_go.len(), hashes_of(&r)), (1, vec![hashes[1].clone()]));
        assert_eq!(std::fs::read_to_string(&file).unwrap(), text);
        drop(lock);
        // lines that are whole but of no window: told once, with how many, the file beside as it was
        let mut lines: Vec<Value> = text.lines().map(|l| serde_json::from_str(l).unwrap()).collect();
        lines[0]["key"] = json!("rule:other");
        lines[1]["rec"]["start_ms"] = json!(0);
        let odd: String = lines.iter().map(|l| format!("{l}\n")).collect();
        std::fs::write(&file, &odd).unwrap();
        {
            let mut t = r.me.borrow_mut();
            t.recs = Default::default();
            t.let_go.clear();
        }
        assert_eq!(r.me.borrow_mut().recover(), None);
        assert!(r.me.borrow().let_go.is_empty() && hashes_of(&r).is_empty());
        let said = told(&fake, &tg, "订单日志").await;
        assert!(said.len() == 1 && said[0].contains("有 2 张单对不上哪一场"), "{said:?}");
        let beside: Vec<String> = std::fs::read_dir(&dir)
            .unwrap()
            .map(|e| e.unwrap().path().to_string_lossy().to_string())
            .filter(|p| p.contains(".rule-orders.bad-") && std::fs::read_to_string(p).unwrap() == odd)
            .collect();
        assert!(beside.len() == 1 && said[0].contains(&beside[0]), "{beside:?} {said:?}");
        let _ = std::fs::remove_dir_all(dir);
    });
}

#[test]
fn the_journal_is_emptied_only_when_nothing_in_it_is_wanted() {
    run(async {
        let (dir, path) = store_at("journal-empty");
        let r = rig_with(start() - 3_600_000, Store::open(&path).unwrap(), FakePredict::new(), &[]);
        r.found().await;
        r.push(MID, book(&[("0.55", "100")], &[]));
        r.sends().await;
        let file = r.me.borrow().journal_path();
        let size = || std::fs::metadata(&file).unwrap().len();
        let full = size();
        assert!(full > 0 && r.me.borrow().journal.lines == 1);
        let left_alone = |r: &Rig, why: &str| {
            r.me.borrow_mut().empty_journal();
            assert_eq!(size(), full, "emptied {why}");
        };
        assert!(r.me.borrow().store.flush(10.0));
        // ten minutes after its last line, not before
        r.advance(journal::JOURNAL_QUIET_MS - 1);
        left_alone(&r, "at once");
        // a window's quarter of an hour less than ten minutes away
        let near = start() - taker::NEAR_MS;
        r.clock.set(near - journal::JOURNAL_QUIET_MS + 1);
        left_alone(&r, "just before a busy stretch");
        r.clock.set(near - journal::JOURNAL_QUIET_MS);
        // an order on its way
        r.me.borrow_mut().sending.insert("0xabc".into(), slug_of(start()));
        left_alone(&r, "with an order on its way");
        r.me.borrow_mut().sending.clear();
        // a database that takes no write: the journal may be all there is of the order
        let lock = rusqlite::Connection::open(&path).unwrap();
        lock.execute_batch("BEGIN EXCLUSIVE").unwrap();
        r.me.borrow_mut().store.put("note:x", &json!(1));
        left_alone(&r, "before the store had everything");
        drop(lock);
        assert!(r.me.borrow().store.flush(10.0));
        r.me.borrow_mut().empty_journal();
        assert_eq!((size(), r.me.borrow().journal.lines), (0, 0));
        // and it goes on as before: the next line is its first
        let (key, order) = (crate::rules::rid(&slug_of(start()), "on"), r.order(0));
        assert!(r.me.borrow_mut().journal_write(&key, &order));
        assert_eq!(std::fs::read_to_string(&file).unwrap().lines().count(), 1);
        let _ = std::fs::remove_dir_all(dir);
    });
}

#[test]
fn a_journal_that_could_not_be_read_is_never_emptied() {
    run(async {
        use std::os::unix::fs::PermissionsExt;
        let (dir, path) = store_at("journal-shut");
        let file = format!("{path}{}", journal::JOURNAL_SUFFIX);
        std::fs::create_dir_all(&dir).unwrap();
        std::fs::write(&file, "what an earlier run le").unwrap(); // (its last line cut short)
        std::fs::set_permissions(&file, std::fs::Permissions::from_mode(0o200)).unwrap();
        if std::fs::read(&file).is_err() {
            // (root reads everything: nothing to see for it; the service, its tests on the VM and GitHub's are no root)
            let r = rig_with(start() - 3_600_000, Store::open(&path).unwrap(), FakePredict::new(), &[]);
            assert!(r.me.borrow().paused.contains("日志原样留着"), "{}", r.me.borrow().paused);
            r.me.borrow_mut().paused.clear();
            r.found().await;
            r.push(MID, book(&[("0.55", "100")], &[]));
            r.sends().await;
            assert_eq!(r.me.borrow().journal.lines, 1, "{}", r.word());
            r.advance(journal::JOURNAL_QUIET_MS);
            assert!(r.me.borrow().store.flush(10.0));
            r.me.borrow_mut().empty_journal();
            std::fs::set_permissions(&file, std::fs::Permissions::from_mode(0o600)).unwrap();
            let kept = std::fs::read_to_string(&file).unwrap();
            assert!(kept.starts_with("what an earlier run le\n{") && kept.lines().count() == 2, "{kept}");
        }
        let _ = std::fs::remove_dir_all(dir);
    });
}

#[test]
fn a_journal_the_disk_does_not_take_is_told() {
    run(async {
        let r = rig(start() - 3_600_000, &[]);
        let said = |r: &Rig| r.me.borrow().troubles_now(r.clock.get()).iter().any(|(what, _)| *what == "订单日志");
        assert!(!said(&r));
        r.me.borrow().journal.synced.failed.store(true, std::sync::atomic::Ordering::SeqCst); // (its thread's word)
        assert!(said(&r));
        r.me.borrow_mut().settings.mode = "paper".into(); // (no real order: nothing to find again)
        assert!(!said(&r));
    });
}

// -- an order surely not sent --

#[test]
fn an_order_with_no_sign_in_to_be_had_never_left() {
    run(async {
        let r = rig(start() - 3_600_000, &[]);
        r.found().await;
        let api = r.me.borrow().api.clone();
        api.jwt.borrow_mut().clear();
        *r.api.auth_error.borrow_mut() = Some("HTTP 503: auth unavailable".into());
        let e = api.create_order(Protocol::Legacy, Rc::new(b"{\"data\":{\"order\":{}}}".to_vec()), None).await.err().unwrap();
        assert_eq!(e.kind, Kind::NotSent, "{e:?}");
        assert!(e.msg.starts_with("登录 Predict 没成（") && e.msg.ends_with("请求没有发出"), "{}", e.msg);
        assert!(matches!(look::sent_or_not(&e), look::Placed::NotSent) && r.created().is_empty());
        // a token Predict refuses, and no new one to be had: the order was refused, not lost
        *r.api.auth_error.borrow_mut() = None;
        api.ensure_auth().await.unwrap();
        *r.api.create_error.borrow_mut() = Some(RemoteError::new("HTTP 401: token expired"));
        *r.api.auth_error.borrow_mut() = Some("HTTP 503: auth unavailable".into());
        let e = api.create_order(Protocol::Legacy, Rc::new(b"{\"data\":{\"order\":{}}}".to_vec()), None).await.err().unwrap();
        assert_eq!(e.status(), 401, "{e:?}");
        assert!(e.msg.contains("（重新登录没成：HTTP 503"), "{}", e.msg);
        assert!(matches!(look::sent_or_not(&e), look::Placed::Refused));
    });
}

// -- the pre-sending over stays over --

#[test]
fn a_window_whose_pre_sending_is_over_stays_so_when_it_is_made_anew() {
    run(async {
        let (dir, path) = store_at("presend-over");
        let api = FakePredict::new();
        let r = presend_at(&path, api.clone(), 2_000, &[]).await;
        presend_turn(&r).await;
        let hash = r.order(0).s("hash");
        r.me.borrow_mut().presend_event(&gone_event(&hash), 0);
        assert_eq!(r.created().len(), 1);
        // an offer worth an order shows — ten shares of the window's fifty —: its own orders take it from here
        r.push(MID, book(&[("0.55", "10")], &[]));
        r.sends().await;
        let over = |r: &Rig| r.me.borrow().track.get(&slug_of(start())).unwrap().borrow().presend_over;
        assert!(over(&r));
        let sent = r.created().len();
        // the window made anew (its rule off and on again)
        {
            let mut t = r.me.borrow_mut();
            t.track.clear();
            let now = t.now();
            t.plan(now);
        }
        assert!(over(&r), "pre-sending again after the offer showed");
        assert!(r.me.borrow().store.flush(10.0));
        drop(r);
        // … and after a restart
        let again = presend_at(&path, api, 2_500, &[]).await;
        assert!(over(&again));
        presend_turn(&again).await;
        assert_eq!(again.created().len(), sent);
        let _ = std::fs::remove_dir_all(dir);
        let anew = |r: &Rig| {
            let mut t = r.me.borrow_mut();
            t.track.clear();
            let now = t.now();
            t.plan(now);
        };
        // a window that has not seen one: pre-sent for
        let r = presend_rig(2_000, &[]).await;
        presend_turn(&r).await;
        anew(&r);
        assert!(!over(&r));
        // over by one of its own that matched
        let r = presend_rig(2_000, &[]).await;
        presend_turn(&r).await;
        let hash = r.order(0).s("hash");
        let matched = json!({"type": "orderMarketMatchPlan", "orderHash": hash, "plannedFill": (5 * WEI).to_string()});
        r.me.borrow_mut().presend_event(&matched, 0);
        assert!(over(&r));
        anew(&r);
        assert!(over(&r), "pre-sending again after one of them bought");
        // over by an offer seen while its pre-sent orders on their way hold all of its shares
        let r = presend_rig(2_000, &[("RULE_PRESEND_SHARES", "50")]).await;
        presend_turn(&r).await;
        assert_eq!(held(r.me.borrow().record(&slug_of(start()), Some("on")).unwrap()), 50.0);
        r.push(MID, book(&[("0.55", "100")], &[]));
        assert!(over(&r) && r.created().len() == 1, "{}", r.word());
        anew(&r);
        assert!(over(&r), "pre-sending again after an offer showed");
    });
}

// -- fills Predict names late --

#[test]
fn an_order_done_with_is_read_once_more_when_its_match_events_name_more() {
    run(async {
        // done with at 30 of its 50 shares — a stale record: Predict's match events name 45
        let done = |r: &Rig| {
            let key = crate::rules::rid(&slug_of(start()), "on");
            let hash = r.order(0).s("hash");
            let mut t = r.me.borrow_mut();
            let o = t.order_mut(&key, &hash).unwrap();
            o.insert("state".into(), json!("final"));
            o.insert("left_ms".into(), json!(1));
            hash
        };
        let (r, fake, tg) = filled_rig(30.0, &[]).await;
        r.api.exec_price.set(55 * WEI / 100);
        let hash = done(&r);
        *r.api.match_rows.borrow_mut() = Some(vec![match_event(&hash, 45 * WEI, 55 * WEI / 100, 200)]);
        r.api.orders.borrow_mut().get_mut(&hash).unwrap().insert("amountFilled".into(), json!((45 * WEI).to_string()));
        orders::executions(&r.me).await;
        assert_eq!((r.order(0).state(), r.order(0).f("filled")), ("closing", 30.0));
        orders::follow(&r.me).await; // its record has caught up: the rest taken, nothing amiss
        assert_eq!((r.order(0).state(), r.order(0).f("filled"), r.order(0).t("exec_over")), ("final", 45.0, false));
        orders::executions(&r.me).await;
        assert_eq!((r.order(0).f("filled"), r.order(0).is_true("avg_stated")), (45.0, true));
        assert!(told(&fake, &tg, "先按订单上的记").await.is_empty());
        // … and when its record never comes to it: booked as the record has it, told once
        let (r, fake, tg) = filled_rig(30.0, &[]).await;
        r.api.exec_price.set(55 * WEI / 100);
        let hash = done(&r);
        *r.api.match_rows.borrow_mut() = Some(vec![match_event(&hash, 45 * WEI, 55 * WEI / 100, 200)]);
        orders::executions(&r.me).await;
        orders::follow(&r.me).await;
        let o = r.order(0);
        assert_eq!((o.state(), o.f("filled"), o.t("exec_over")), ("final", 30.0, false));
        let fee = 30.0 * 0.02 * 0.45 / 0.55; // (of the shares booked, not of all the events name)
        assert!((o.f("fee") - fee).abs() < 1e-9 && o.f("avg") == 0.55, "{o:?}");
        for _ in 0..3 {
            r.advance(60_000);
            orders::executions(&r.me).await;
            orders::follow(&r.me).await;
        }
        let said = told(&fake, &tg, "先按订单上的记").await;
        assert_eq!(said.len(), 1, "{said:?}");
        assert!(said[0].contains("成交记录写着 45 份，订单上只有 30 份"), "{}", said[0]);
    });
}

// -- the day's spending --

#[test]
fn the_operator_s_own_tests_count_in_the_day_s_spending() {
    run(async {
        let (dir, path) = store_at("tests-spent");
        let api = FakePredict::new();
        let r = rig_with(start() - 3_600_000, Store::open(&path).unwrap(), api.clone(), &[("RULE_MAX_DAY_USD", "30")]);
        r.found().await;
        r.api.books.borrow_mut().insert(MID.into(), json!({"bids": [["0.40", "10"]], "asks": [["0.60", "10"]]}));
        r.api.fill_on_create.set(50.0); // (the test's 50 shares at 2¢ bought as it lands)
        let text = control::order_test(&r.me).await;
        assert!(text.contains("成交"), "{text}");
        let spent = |r: &Rig| r.me.borrow().spent_today(r.clock.get(), "on");
        assert!((spent(&r) - 1.0).abs() < 1e-9, "{}", spent(&r));
        assert_eq!(r.me.borrow().spent_today(r.clock.get(), "paper"), 0.0); // (real money: not the paper records')
        assert_eq!(r.me.borrow().spent_today(r.clock.get() + DAY_MS, "on"), 0.0);
        // a trial's: the purchase at what it was executed at, a cent order that matched at its cent, one with no match read at
        // its cap
        let now = r.clock.get();
        let trial = json!({"at": now, "steps": [
            {"kind": "one", "orders": [{"filled": 100.0}]},
            {"kind": "burst", "orders": [{"filled": 0.0}, {"filled": 0.0}]},
            {"kind": "buy", "cap": 52, "orders": [{"filled": 1.93}], "exec": {"shares": 1.93, "value": 0.965, "fee_usdt": 0.0}},
        ]});
        r.me.borrow_mut().keep_test("trial:1", trial.as_object().unwrap());
        assert!((spent(&r) - 2.965).abs() < 1e-9, "{}", spent(&r));
        let unread = json!({"kind": "buy", "cap": 52, "orders": [{"filled": 2.0}], "exec": null});
        assert!((control::test_spent("trial:2", &json!({"at": now, "steps": [unread]})) - 1.04).abs() < 1e-9);
        // the rule's order has what is left of the $30: $27.035 at 58¢ → 46 shares
        r.api.fill_on_create.set(0.0);
        let sent = r.created().len();
        r.push(MID, book(&[("0.55", "100")], &[]));
        r.sends().await;
        assert_eq!((r.created().len(), r.taker_amount(sent)), (sent + 1, 46 * WEI), "{}", r.word());
        // and a test that would pass the cap is not made
        let text = control::order_test(&r.me).await;
        assert!(text.contains("❌ 挂单测试没做：今天已花 $29.64") && text.contains("每天上限 $30"), "{text}");
        assert_eq!(r.created().len(), sent + 1);
        // counted after a restart too
        assert!(r.me.borrow().store.flush(10.0));
        drop(r);
        let again = rig_with(now, Store::open(&path).unwrap(), api, &[]);
        assert!((again.me.borrow().tests.values().map(|(_, usd)| usd).sum::<f64>() - 2.965).abs() < 1e-9);
        let _ = std::fs::remove_dir_all(dir);
    });
}

#[test]
fn a_day_s_spending_is_the_mode_s_own_orders_of_that_day() {
    run(async {
        let r = rig(start(), &[]);
        let now = r.clock.get();
        {
            // (each order placed 100 s before its window: $5.50, but for the recorded one's $11)
            let mut t = r.me.borrow_mut();
            bought(&mut t, "today", "up", 1, now, "m1");
            bought(&mut t, "recorded", "up", 1, now, "m1");
            let paper = t.recs.get_mut("recorded").unwrap();
            paper.insert("mode".into(), json!("paper"));
            paper["orders"][0]["filled"] = json!(20.0);
            bought(&mut t, "yesterday-s", "up", 1, now, "m1");
            t.recs.get_mut("yesterday-s").unwrap()["orders"][0]["at"] = json!(now - DAY_MS);
        }
        let spent = |at: i64, mode: &str| r.me.borrow().spent_today(at, mode);
        assert_eq!((spent(now, "on"), spent(now, "paper")), (5.5, 11.0));
        assert_eq!((spent(now - DAY_MS, "on"), spent(now - DAY_MS, "paper"), spent(now + DAY_MS, "on")), (5.5, 0.0, 0.0));
    });
}

// -- whose order it is --

#[test]
fn a_hash_predict_names_otherwise_is_told_once() {
    run(async {
        let r = rig(start() - 3_600_000, &[]);
        let (fake, tg) = notices(&r);
        let ours = format!("0x{}", "ab".repeat(32));
        let check = |theirs: &str| r.me.borrow_mut().check_hash(&ours, theirs);
        check(""); // (an answer that names none)
        check(&ours.to_uppercase().replace("0X", "0x"));
        assert!(told(&fake, &tg, "哈希").await.is_empty());
        check("0xother");
        check("0xother");
        let said = told(&fake, &tg, "哈希").await;
        assert_eq!(said.len(), 1, "{said:?}");
        assert!(said[0].contains("请先 /pause"), "{}", said[0]);
    });
}

#[test]
fn the_self_check_says_which_open_orders_are_not_this_taker_s() {
    run(async {
        let r = rig(start() - 3_600_000, &[]);
        r.found().await;
        let text = control::self_check(&r.me).await;
        assert!(text.contains("✅ 挂单：Predict 上这个账户现在没有挂单"), "{text}");
        r.push(MID, book(&[("0.55", "100")], &[]));
        r.sends().await;
        let text = control::self_check(&r.me).await;
        assert!(text.contains("✅ 挂单：Predict 上这个账户有 1 张，都在这边的记录里"), "{text}");
        // (the operator's own tests' orders, still there: this taker's too)
        for (key, kept) in [
            ("test:1", json!({"at": r.clock.get(), "hash": "0xTEST"})),
            ("trial:1", json!({"at": r.clock.get(), "steps": [{"kind": "one", "orders": [{"hash": "0xTRIAL"}]}]})),
        ] {
            let hash = if key.starts_with("test") { "0xtest" } else { "0xtrial" };
            r.me.borrow_mut().store.put(key, &kept);
            let row = json!({"id": key, "status": "OPEN", "amount": "1", "amountFilled": "0", "order": {"hash": hash}});
            r.api.orders.borrow_mut().insert(hash.into(), row.as_object().cloned().unwrap());
        }
        let text = control::self_check(&r.me).await;
        assert!(text.contains("✅ 挂单：Predict 上这个账户有 3 张，都在这边的记录里"), "{text}");
        for hash in ["0xtest", "0xtrial"] {
            r.api.orders.borrow_mut().remove(hash);
        }
        let other = json!({"id": "id77", "status": "OPEN", "amount": "1", "amountFilled": "0", "order": {"hash": "0xsomeoneelse"}});
        r.api.orders.borrow_mut().insert("0xsomeoneelse".into(), other.as_object().cloned().unwrap());
        let text = control::self_check(&r.me).await;
        assert!(text.contains("⚠️ 挂单：Predict 上这个账户有 2 张，其中 1 张不在这边的记录里"), "{text}");
        assert!(text.contains("结论：✅ 可以真实吃单"), "{text}"); // (said, never a reason not to trade)
        r.api.fail.borrow_mut().insert("list");
        assert!(control::self_check(&r.me).await.contains("⚠️ 挂单：没读到（HTTP 503"));
    });
}

// -- a window replaced on an order's way --

#[test]
fn an_order_for_a_window_replaced_meanwhile_is_not_sent() {
    run(async {
        for replaced in [true, false] {
            let r = rig(start() - 3_600_000, &[]);
            r.found().await;
            r.me.borrow().api.jwt.borrow_mut().clear();
            r.api.slow.borrow_mut().push(("/auth", 0.05)); // (a sign-in to wait for, on the order's way)
            r.push(MID, book(&[("0.55", "100")], &[]));
            assert!(r.created().is_empty(), "the look waits for its sign-in");
            if replaced {
                // followed afresh meanwhile (its rule off and on again): the old window's look sends nothing
                let mut t = r.me.borrow_mut();
                t.track.clear();
                let now = t.now();
                t.plan(now);
            }
            crate::sync::sleep(0.3).await;
            r.sends().await;
            assert_eq!(r.created().len(), if replaced { 0 } else { 1 }, "replaced: {replaced}, {}", r.word());
        }
        // … and a market found for a window followed no more is nobody's
        let r = rig(start() - 3_600_000, &[]);
        r.api.list(MID, &slug_of(start()), "OPEN");
        r.api.slow.borrow_mut().push(("/categories", 0.05));
        {
            let mut t = r.me.borrow_mut();
            let now = t.now();
            t.plan(now);
            t.planned_ms = now;
        }
        let old = r.me.borrow().track.get(&slug_of(start())).unwrap().clone();
        let (me, w) = (r.me.clone(), old.clone());
        let looking = tokio::task::spawn_local(async move { look::look(&me, &slug_of(start()), &w).await });
        crate::sync::sleep(0.01).await;
        r.me.borrow_mut().track.clear();
        looking.await.unwrap().unwrap();
        assert!(old.borrow().market.is_none() && r.me.borrow().by_market.is_empty());
    });
}

// -- windows that do not settle --

#[test]
fn a_window_that_never_settles_is_told_once_and_set_aside_by_a_resume() {
    run(async {
        let (dir, path) = store_at("never-settles");
        let r = rig_with(start(), Store::open(&path).unwrap(), FakePredict::new(), &[("RULE_MAX_DAILY_LOSS_USD", "40")]);
        let (fake, tg) = notices(&r);
        let end = start() - orders::STUCK_MS + 60_000;
        {
            // $5.50 each: one Predict has no result for, one whose market does not read, one only recorded, one settled in words
            // not understood (its record without the outcome it bought)
            let mut t = r.me.borrow_mut();
            bought(&mut t, "slow", "up", 1, end, "m2");
            bought(&mut t, "unread", "up", 1, end, "m3");
            bought(&mut t, "paper", "up", 1, end, "m2");
            t.recs.get_mut("paper").unwrap().insert("mode".into(), json!("paper"));
            bought(&mut t, "words", "up", 0, start() - 60 * 60_000, "m1");
            // (one that bought nothing, its offer gone to others, its result still to be read: no money of anyone's in it)
            bought(&mut t, "missed", "up", 1, start() - 30 * 3_600_000, "m4");
            let missed = t.recs.get_mut("missed").unwrap();
            missed.insert("seen".into(), json!({"offer_ms": 1}));
            missed["orders"][0]["filled"] = json!(0.0);
        }
        r.api.markets.borrow_mut().insert("m1".into(), settled("m1", ["Up or Flat", "Down"], 1));
        r.api.markets.borrow_mut().insert("m2".into(), market_of("m2", "slow", "CLOSED"));
        let left = |r: &Rig| r.me.borrow().risk_left(None).unwrap();
        orders::settle(&r.me).await;
        // not six hours past their end: only the one that is settled and does not read is told
        let said = told(&fake, &tg, "占着停机额度").await;
        assert!(said.len() == 1 && said[0].contains("words 已结算，但盈亏算不出（结果名称认不出：Up or Flat）"), "{said:?}");
        assert_eq!(told(&fake, &tg, "Up or Flat").await.len(), 1);
        assert!(r.me.borrow().recs["unread"].t("settle_error"));
        assert!((left(&r) - (40.0 - 3.0 * 5.5)).abs() < 1e-9, "{}", left(&r));
        let shown = r.me.borrow().status();
        assert!(shown.contains("⚠️ 1 场一直没结算（words），成本 $5.50，每天都占着停机额度"), "{shown}");
        // past them: each told once, however often it is read after that — and what is told is how it is now: a market that did
        // not read before, and does by then, has no result yet
        r.api.markets.borrow_mut().insert("m3".into(), market_of("m3", "unread", "CLOSED"));
        for _ in 0..4 {
            r.advance(3_600_000);
            orders::settle(&r.me).await;
        }
        let said = told(&fake, &tg, "占着停机额度").await;
        assert_eq!(said.len(), 3, "{said:?}");
        assert!(said.iter().any(|t| t.contains("slow 结束 6 小时了还没结算（Predict 还没给结果）") && t.contains("它的成本 $5.50")), "{said:?}");
        assert!(said.iter().any(|t| t.contains("unread 结束 6 小时了还没结算（Predict 还没给结果）")), "{said:?}");
        assert!(told(&fake, &tg, "paper").await.is_empty());
        let shown = r.me.borrow().status();
        assert!(shown.contains("⚠️ 3 场一直没结算（slow、unread、words），成本 $16.50"), "{shown}");
        // looked at: a /resume sets them aside — the day's allowance whole again, nothing of them shown or told any more
        let reply = control::command(&r.me, "/resume", "").await;
        assert!(reply.contains("3 场一直没结算的（成本 $16.50）不再占用停机额度，以后结算了照样记账"), "{reply}");
        assert_eq!(left(&r), 40.0);
        assert!(!r.me.borrow().status().contains("一直没结算"));
        assert!(r.me.borrow().store.flush(10.0));
        for key in ["slow", "unread", "words"] {
            let kept = crate::store::peek(&path, &format!("{}{key}", crate::rules::PREFIX)).unwrap().unwrap_or_default();
            assert_eq!(kept["set_aside"], json!(true), "{key}: {kept}"); // (after a restart too)
        }
        assert!(control::command(&r.me, "/resume", "").await.contains("本来就没有暂停"));
        // … and one that settles after all is booked, on the day it does
        r.api.markets.borrow_mut().insert("m2".into(), settled("m2", ["Up", "Down"], 2));
        r.advance(3_600_000);
        orders::settle(&r.me).await;
        assert_eq!((r.me.borrow().recs["slow"].f("pnl"), r.me.borrow().today_pnl(), left(&r)), (-5.5, -5.5, 34.5));
        assert_eq!(told(&fake, &tg, "占着停机额度").await.len(), 3);
        // without a loss cap nothing of the day's allowance is held: only that it is to be looked at
        let r = rig(start(), &[]);
        let (fake, tg) = notices(&r);
        bought(&mut r.me.borrow_mut(), "slow", "up", 1, start() - orders::STUCK_MS, "m2");
        r.api.markets.borrow_mut().insert("m2".into(), market_of("m2", "slow", "CLOSED"));
        orders::settle(&r.me).await;
        let said = told(&fake, &tg, "还没结算").await;
        assert!(said.len() == 1 && said[0].ends_with("请到 Predict 网站核对"), "{said:?}");
        let shown = r.me.borrow().status();
        assert!(shown.contains("1 场一直没结算（slow），成本 $5.50：到 Predict 网站核对过"), "{shown}");
        // one whose market does not read: with the reason
        bought(&mut r.me.borrow_mut(), "unread", "up", 1, start() - orders::STUCK_MS, "m3");
        orders::settle(&r.me).await;
        let said = told(&fake, &tg, "unread 结束 6 小时了还没结算（读结果出错：").await;
        assert_eq!(said.len(), 1, "{said:?}");
        let _ = std::fs::remove_dir_all(dir);
    });
}

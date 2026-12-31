//! The orders after their answer: followed to Predict's final word (their rest withdrawn, the late fills taken), withdrawn at a
//! pause or a stop; and the windows settled on Predict's result.
use super::*;
use crate::predict::{
    DOWN_WORDS, MATCH_HASHES, Resolution, UP_WORDS, order_execution, order_fill, order_final, predict_resolution, won_index_set,
};
use crate::rules::{
    book_execution, cost, filled, in_flight, net, order_avg, order_protocol, pay_of, price_wanted, untold, word_of,
};
use crate::util::{DUST, Res, bj, comma, g, round_to};
use crate::wallet::Protocol;

/// Whether an order may have a rest on the book that is to be withdrawn: Predict gave it an id, and its record was open (or its
/// answer lost) when last looked at — not a pre-sent one's (a MARKET order: Predict ends it itself) but one Predict's own
/// record showed open long after its wait (``rests``, follow_order), nor one whose withdrawal Predict confirmed.
fn may_rest(o: &Obj) -> bool {
    o.t("id") && !bare_presend(o) && !o.t("paper") && !o.t("removed") && ["open", "unknown"].contains(&o.state())
}

/// A pre-sent order as Predict treats one — ended by Predict itself, nothing of it ever on the book: every one but those its
/// record showed open PRESEND_READ_MS after they went out (``rests``).
fn bare_presend(o: &Obj) -> bool {
    o.t("presend") && !o.t("rests")
}

/// How long until an order's withdrawal is asked for again (ms): the follow's pace, then slower (REMOVE_TRIES).
fn ask_again_ms(o: &Obj) -> i64 {
    if o.i("removes") >= REMOVE_TRIES { UNKNOWN_EVERY_MS } else { FOLLOW_EVERY_MS }
}

/// How long until an order that a read said nothing of is looked for again (ms), that read counted: at the follow's pace a few
/// times, then slower (UNSEEN_FAST) — a pre-sent one at the slower pace alone (a MARKET order: nothing of it rests, and a line
/// gone for a second loses many answers at once).
fn look_again_ms(o: &mut Obj) -> i64 {
    let unseen = o.i("unseen") + 1;
    o.insert("unseen".into(), json!(unseen));
    let slow = unseen > UNSEEN_FAST || (o.state() == "unknown" && o.t("presend"));
    if slow { UNKNOWN_EVERY_MS } else { FOLLOW_EVERY_MS }
}

/// The orders due a read, read — each by itself, the turn waiting FOLLOW_HOLD_S for them at the most: one whose answer is slow
/// goes on alone, and holds up neither another's withdrawal nor the loop.
pub async fn follow(me: &Me) {
    let due: Vec<(String, String)> = {
        let t = me.borrow();
        let now = t.now();
        let mut out = vec![];
        for (key, rec) in t.recs.open() {
            if rec.sv("mode") != "on" {
                continue;
            }
            for o in rec_orders(rec) {
                let hash = o.s("hash");
                if o.t("paper")
                    || is_final(o.state())
                    || now < o.i("next_ms")
                    || t.sending.contains_key(&hash)
                    || t.following.contains(&hash)
                {
                    continue;
                }
                out.push((key.clone(), hash));
            }
        }
        out
    };
    let mut tasks = vec![];
    for (key, hash) in due {
        me.borrow_mut().following.insert(hash.clone());
        tasks.push(crate::sync::spawn(follow_one(Following(me.clone(), hash), key)));
    }
    if !tasks.is_empty() {
        let hold = std::time::Duration::from_secs_f64(FOLLOW_HOLD_S);
        let _ = tokio::time::timeout(hold, futures_util::future::join_all(tasks)).await;
    }
}

/// An order being followed: its mark, taken off however that ends.
struct Following(Me, String);

impl Drop for Following {
    fn drop(&mut self) {
        if let Ok(mut t) = self.0.try_borrow_mut() {
            t.following.remove(&self.1);
        }
    }
}

async fn follow_one(mark: Following, key: String) {
    let (me, hash) = (&mark.0, mark.1.as_str());
    let (now, cooling) = {
        let t = me.borrow();
        let Some(o) = t.order_of(&key, hash) else { return };
        let (now, cooling) = (t.now(), t.cooling() > 0.0);
        // (every key told to wait: a rest on the book is asked to be withdrawn all the same, nothing is read)
        if is_final(o.state()) || now < o.i("next_ms") || t.sending.contains_key(hash) || (cooling && !may_rest(o)) {
            return;
        }
        (now, cooling)
    };
    if cooling {
        withdraw_one(me, &key, hash).await;
    } else if let Err(error) = follow_order(me, &key, hash, now).await {
        let mut t = me.borrow_mut();
        if let Some(o) = t.order_mut(&key, hash) {
            o.insert("error".into(), json!(clean(&error)));
            // (its rest may be on the book: asked for again in a second, not in ten)
            let wait = if may_rest(o) {
                ask_again_ms(o)
            } else if o.state() == "unknown" {
                look_again_ms(o)
            } else {
                UNKNOWN_EVERY_MS
            };
            o.insert("next_ms".into(), json!(now + wait));
        }
    }
    let mut t = me.borrow_mut();
    tell_over(&mut t, &key, hash);
    t.save_key(&key);
}

/// More shares than this apart (an order's record and Predict's match events of it) are no rounding.
const OVER_SHARES: f64 = 0.01;

/// An order done with whose match events name more shares than Predict's record of it, read once more since (price_order): told
/// — what the account holds may be more than what is booked.
fn tell_over(t: &mut Taker, key: &str, hash: &str) {
    let Some(o) = t.order_mut(key, hash).filter(|o| o.t("exec_over") && is_final(o.state())) else { return };
    let (named, booked) = (o.f("exec_over"), o.f("filled"));
    o.shift_remove("exec_over");
    if named <= booked + OVER_SHARES {
        return; // (its record had only lagged)
    }
    let name = t.recs.get(key).map(|r| if r.t("name") { r.s("name") } else { r.s("slug") }).unwrap_or_default();
    t.alarm(&format!(
        "⚠️ 规则吃单：{name} 有一张单，Predict 的成交记录写着 {} 份，订单上只有 {} 份：先按订单上的记，请到 Predict 网站核对这一场的持仓",
        g(round_to(named, 4)),
        g(round_to(booked, 4))
    ));
}

pub async fn follow_order(me: &Me, key: &str, hash: &str, now: i64) -> crate::util::Res<()> {
    let (api, protocol, id, state, late, resting) = {
        let mut t = me.borrow_mut();
        t.reads += 1;
        let Some(o) = t.order_mut(key, hash) else { return Ok(()) };
        if o.state() == "placing" {
            // a request that left with the process gone before its answer: looked for by its hash
            o.insert("state".into(), json!("unknown"));
            o.insert("next_ms".into(), json!(now));
        }
        let state = o.state().to_string();
        let late = now >= o.i("expires") * 1000 + GIVE_UP_MS;
        let (protocol, id, resting) = (order_protocol(o), o.s("id"), may_rest(o));
        (t.api.clone(), protocol, id, state, late, resting)
    };
    let row = if resting {
        // (its rest is to come off the book: a read that fails, or is not back within READ_PATIENCE_S, does not keep it there —
        // withdrawn unread, and read after)
        let patience = std::time::Duration::from_secs_f64(READ_PATIENCE_S);
        match tokio::time::timeout(patience, api.order(protocol, &id, hash)).await {
            Ok(Ok(row)) => row,
            failed => {
                let why = failed.ok().and_then(Res::err).map(|e| clean(&e)).unwrap_or_else(|| format!("{READ_PATIENCE_S} 秒没答复"));
                crate::warn!("规则吃单：撤单前查单没成（{why}），不等了，直接撤");
                if let Some(o) = me.borrow_mut().order_mut(key, hash) {
                    o.insert("error".into(), json!(why));
                }
                withdraw_one(me, key, hash).await;
                return Ok(());
            }
        }
    } else {
        api.order(protocol, &id, hash).await?
    };
    let to_remove: Option<String> = 'read: {
        let mut t = me.borrow_mut();
        let Some(row) = row else {
            let mut noted = None;
            if let Some(o) = t.order_mut(key, hash) {
                if late {
                    if state == "unknown" && !o.t("id") {
                        o.insert("state".into(), json!("not_found"));
                        o.insert("error".into(), json!("按哈希一直查不到：视为没下成"));
                    } else {
                        let text =
                            format!("到期后 {} 分钟仍查不到这张单：按已知成交 {} 份记", GIVE_UP_MS / 60_000, g(o.f("filled")));
                        o.insert("state".into(), json!("final"));
                        o.insert("error".into(), json!(text));
                    }
                } else if state == "unknown" && !o.t("id") && o.t("conflict") {
                    let misses = o.i("misses") + 1;
                    o.insert("misses".into(), json!(misses));
                    let at = if o.t("at") { o.i("at") } else { now };
                    if misses >= CONFLICT_MISSES && now - at >= CONFLICT_GRACE_MS {
                        o.insert("state".into(), json!("not_found"));
                        o.insert(
                            "error".into(),
                            json!(format!("Predict 答复 409，之后按哈希查了 {misses} 次都没有这张单：视为被拒、没下成")),
                        );
                        noted = Some(());
                    } else {
                        o.insert("next_ms".into(), json!(now + UNKNOWN_EVERY_MS));
                    }
                } else if state == "closing" && o.t("left_ms") && now - o.i("left_ms") >= LATE_FILL_MS {
                    // (off the book, its late fills waited for LATE_FILL_MS, and no longer found: done with what it had)
                    o.insert("state".into(), json!("final"));
                } else {
                    // (not found — an order Predict gave an id to, or one whose answer was lost: a read just behind it, maybe.
                    // Never a read a second until its expiry)
                    let wait = look_again_ms(o);
                    o.insert("next_ms".into(), json!(now + wait));
                }
            }
            if noted.is_some() {
                let name = t.recs.get(key).map(|r| if r.t("name") { r.s("name") } else { r.s("slug") }).unwrap_or_default();
                t.note(&format!("{name} 那张答复 409 的单按哈希查不到，视为没下成（这一场可以再买）"));
            }
            break 'read None;
        };
        {
            let Some(o) = t.order_mut(key, hash) else { break 'read None };
            let row_id = row.get("id").filter(|v| crate::util::truthy(v)).map(crate::util::py_str);
            let id = row_id.unwrap_or_else(|| o.s("id"));
            o.insert("id".into(), json!(id));
            o.remove("unseen");
        }
        take_fills(&mut t, key, hash, &row);
        let Some(o) = t.order_mut(key, hash) else { break 'read None };
        let shares = o.f("shares");
        if o.f("filled") >= shares - DUST {
            o.insert("state".into(), json!("final"));
            break 'read None;
        }
        let closed = order_final(&row, shares);
        if o.t("presend") {
            // a pre-sent order (presend.rs), a MARKET one: what Predict did not match when its wait was over it cancelled —
            // nothing of it rests, nothing is to be withdrawn. Open: its match still being settled, read again. Closed with
            // nothing filled and no match told (its events): nothing bought — dropped, once PRESEND_READ_MS has passed since it
            // went out (a match is settled and shown well within it: never dropped on a read that could still be behind one).
            let (at, bare) = (o.i("at"), o.f("filled") <= DUST && !o.t("matched"));
            if !closed && now - at < PRESEND_READ_MS {
                o.insert("next_ms".into(), json!(now + FOLLOW_EVERY_MS));
                break 'read None;
            }
            // (open still PRESEND_READ_MS after it went out: resting on the book, as a MARKET order should not — given up at
            // its expiry, withdrawn meanwhile, as any order below)
            if closed && bare && now - at < PRESEND_READ_MS {
                o.insert("next_ms".into(), json!(at + PRESEND_READ_MS));
                break 'read None;
            }
            if closed && bare {
                t.drop_presend(key, hash);
                break 'read None;
            }
            if !closed {
                // (it rests: from here on a rest as any other — withdrawn while the keys cool, unread when a read of it
                // fails, asked again a second on, waited for at a stop)
                o.insert("rests".into(), json!(true));
            }
        }
        if closed && o.i("removes") == 0 && !o.t("removed") && !o.t("closed_as") {
            // closed on Predict's side, never asked of it by us (a rest is withdrawn at a follow, a pause or a stop, each
            // ask counted): its word kept — an order meeting the account's own resting one is cancelled as the taker
            // (self-trade prevention), nothing bought
            let status = row.s("status");
            o.insert("closed_as".into(), json!(if status.is_empty() { "?".to_string() } else { status }));
        }
        if closed {
            // off the book on Predict's own record: the late fills taken until LATE_FILL_MS after it left, then final
            let left = if o.t("left_ms") { o.i("left_ms") } else { now };
            o.insert("left_ms".into(), json!(left));
            if now - left >= LATE_FILL_MS || late {
                o.insert("state".into(), json!("final"));
            } else {
                o.insert("state".into(), json!("closing"));
                o.insert("next_ms".into(), json!(left + LATE_FILL_MS));
            }
            break 'read None;
        }
        if late {
            o.insert("state".into(), json!("final"));
            o.insert("error".into(), json!("到期后仍显示挂着：按已知成交记"));
            break 'read None;
        }
        if o.t("removed") {
            // its withdrawal confirmed, Predict's record of it still open: never final on the answer alone (an order still on
            // the book may take shares no read would follow) — read again shortly; still open REMOVE_SETTLE_MS on, the
            // withdrawal did not take: on the book, counted as open again, and asked to be withdrawn again
            if now - o.i("removed") < REMOVE_SETTLE_MS {
                o.insert("next_ms".into(), json!(now + ask_again_ms(o)));
                break 'read None;
            }
            o.insert("removed".into(), json!(0));
            o.insert("state".into(), json!("open"));
            // (nor off the book since that answer: its late fills waited for from the moment it does leave)
            o.remove("left_ms");
        }
        let id = o.s("id");
        if id.is_empty() {
            o.insert("next_ms".into(), json!(now + UNKNOWN_EVERY_MS));
            break 'read None;
        }
        // (counted as it is asked: an answer lost on the way may have been carried out all the same)
        let asked = o.i("removes") + 1;
        o.insert("removes".into(), json!(asked));
        Some(id)
    };
    let Some(id) = to_remove else { return Ok(()) };
    // still open: the rest withdrawn (a taker never waits on the book)
    me.borrow().record_order(key, hash, "cancel");
    let (removed, noop) = api.remove_orders(protocol, std::slice::from_ref(&id)).await?;
    let mut t = me.borrow_mut();
    if let Some(o) = t.order_mut(key, hash) {
        let every = ask_again_ms(o);
        if removed.contains(&id) || noop.contains(&id) {
            o.insert("removed".into(), json!(now));
            o.insert("left_ms".into(), json!(now));
            o.insert("state".into(), json!("cancelling"));
        }
        // (not named in the answer: withdrawn as far as anyone knows only once Predict's record says so — open as it was, its
        // shares still claimed, asked again at the next follow)
        o.insert("next_ms".into(), json!(now + every));
    }
    Ok(())
}

/// One order asked to be withdrawn, unread; not confirmed, asked again at the follow's pace (ask_again_ms).
pub async fn withdraw_one(me: &Me, key: &str, hash: &str) {
    let (api, protocol, id, now) = {
        let mut t = me.borrow_mut();
        let now = t.now();
        let api = t.api.clone();
        let Some(o) = t.order_mut(key, hash) else { return };
        let asked = o.i("removes") + 1;
        o.insert("removes".into(), json!(asked));
        let out = (api, order_protocol(o), o.s("id"), now);
        t.record_order(key, hash, "cancel");
        out
    };
    let result = api.remove_orders(protocol, std::slice::from_ref(&id)).await;
    let mut t = me.borrow_mut();
    let Some(o) = t.order_mut(key, hash) else { return };
    match result {
        Err(error) => {
            o.insert("error".into(), json!(clean(&error)));
            o.insert("next_ms".into(), json!(now + ask_again_ms(o)));
        }
        Ok((removed, noop)) => {
            // (noop: nothing left to withdraw — filled or expired already; either way off the book, as follow_order takes it)
            if removed.contains(&id) || noop.contains(&id) {
                o.insert("removed".into(), json!(now));
                o.insert("left_ms".into(), json!(now));
                o.insert("state".into(), json!("cancelling"));
                o.insert("next_ms".into(), json!(now + FOLLOW_EVERY_MS));
            } else {
                o.insert("next_ms".into(), json!(now + ask_again_ms(o)));
            }
        }
    }
}

/// The real orders that may still be on the book: (its record's key, its hash) — not a pre-sent one's (but one known to rest),
/// nor one whose withdrawal Predict confirmed.
fn still_out(t: &Taker) -> Vec<(String, String)> {
    let mut out = vec![];
    for (key, rec) in t.recs.iter().filter(|(_, r)| r.s("mode") == "on") {
        for o in rec_orders(rec) {
            let may = ["open", "unknown", "placing"].contains(&o.state()) && !o.t("removed");
            if may && !o.t("paper") && !bare_presend(o) {
                out.push((key.clone(), o.s("hash")));
            }
        }
    }
    out
}

/// At a stop: every order withdrawn, asked again each second until none may be on the book any more — ``within`` s at the most
/// (LAST_WITHDRAW_S); those left are told, each with the time it runs out by itself.
pub async fn withdraw_at_stop(me: &Me, within: f64) {
    let deadline = mono() + within;
    loop {
        let round = std::time::Duration::from_secs_f64((deadline - mono()).clamp(0.1, WITHDRAW_ROUND_S));
        let _ = tokio::time::timeout(round, withdraw_all(me, "服务停止")).await;
        if still_out(&me.borrow()).is_empty() || mono() + 1.0 >= deadline {
            break;
        }
        crate::sync::sleep(1.0).await;
    }
    let t = me.borrow();
    let left: Vec<String> = still_out(&t)
        .iter()
        .filter_map(|(key, hash)| {
            let (rec, o) = (t.recs.get(key)?, t.order_of(key, hash)?);
            let name = if rec.t("name") { rec.s("name") } else { rec.s("slug") };
            let open = o.f("shares") - o.f("filled");
            Some(format!("{name} {} 份 {}¢，{} 自动过期", g(round_to(open, 3)), g(round_to(o.f("limit") * 100.0, 1)), bj(o.i("expires") * 1000, true)))
        })
        .collect();
    if !left.is_empty() {
        t.alarm(&format!(
            "🚨 规则吃单：服务停止时还有 {} 张单没确认撤掉（{}）。服务再启动会接着撤；等不及就到 Predict 网站上撤",
            left.len(),
            left.join("；")
        ));
    }
}

/// Orders (each its record's key, its hash and its id) asked to be withdrawn at once — in one request, one a protocol when
/// they are of both —, each ask counted: the hashes of those Predict named as off the book, and the error in words.
async fn ask_withdrawn(me: &Me, api: &Rc<PredictApi>, resting: &[(String, String, String)]) -> (HashSet<String>, String) {
    let mut asked: [Vec<&(String, String, String)>; 2] = Default::default();
    {
        let mut t = me.borrow_mut();
        for entry in resting {
            let (key, hash, _) = entry;
            let mut protocol = Protocol::Legacy;
            if let Some(o) = t.order_mut(key, hash) {
                let asked = o.i("removes") + 1;
                o.insert("removes".into(), json!(asked));
                protocol = order_protocol(o);
            }
            t.record_order(key, hash, "cancel");
            asked[usize::from(protocol == Protocol::Predict)].push(entry);
        }
    }
    let of = |protocol: Protocol, entries: Vec<&(String, String, String)>| {
        let ids: Vec<String> = entries.iter().map(|(_, _, id)| id.clone()).collect();
        let hashes: Vec<String> = entries.iter().map(|(_, hash, _)| hash.clone()).collect();
        async move {
            let (off, why) = withdrawn_of(api, protocol, &ids).await;
            let done: Vec<String> = hashes.into_iter().zip(&ids).filter(|(_, id)| off.contains(*id)).map(|(hash, _)| hash).collect();
            (done, why)
        }
    };
    let [legacy, predict] = asked;
    let ((mut done, why), (more, other)) =
        futures_util::future::join(of(Protocol::Legacy, legacy), of(Protocol::Predict, predict)).await;
    done.extend(more);
    (done.into_iter().collect(), if why.is_empty() { other } else { why })
}

/// One protocol's orders asked to be withdrawn in one request: the ids Predict named as off the book, and the error in words.
async fn withdrawn_of(api: &Rc<PredictApi>, protocol: Protocol, ids: &[String]) -> (HashSet<String>, String) {
    if ids.is_empty() {
        return (HashSet::new(), String::new());
    }
    match api.remove_orders(protocol, ids).await {
        Ok((removed, noop)) => (removed.into_iter().chain(noop).collect(), String::new()),
        // (refused as a whole, not for the key's sake: one of them may be what Predict does not take — each asked by itself)
        Err(e) if ids.len() > 1 && (400..500).contains(&e.status()) && ![401, 429].contains(&e.status()) => {
            let (mut done, mut why) = (HashSet::new(), String::new());
            let each = ids.iter().map(|id| api.remove_orders(protocol, std::slice::from_ref(id)));
            for got in futures_util::future::join_all(each).await {
                match got {
                    Ok((removed, noop)) => done.extend(removed.into_iter().chain(noop)),
                    Err(e) => why = clean(&e),
                }
            }
            (done, why)
        }
        Err(e) => (HashSet::new(), clean(&e)),
    }
}

/// Every real order of this taker still on the book asked to be withdrawn now (the pause, a stop); one whose answer went
/// missing looked for by its hash, after them. The line for the reply — with the pre-sent orders still on their way, which
/// nothing withdraws —; "" when there is no real order out.
pub async fn withdraw_all(me: &Me, why: &str) -> String {
    let under_way = {
        let t = me.borrow();
        let now = t.now();
        let real = t.recs.values().filter(|rec| rec.sv("mode") == "on");
        real.flat_map(rec_orders).filter(|o| !o.t("paper") && !is_final(o.state()) && young_presend(o, now)).count()
    };
    let line = withdraw_resting(me, why).await;
    if under_way == 0 {
        return line;
    }
    let also = format!("{under_way} 张预发单刚发出、还在路上：撤不了，1 秒内出结果，碰上卖单的那张照样成交");
    if line.is_empty() { also } else { format!("{line}\n另有 {also}") }
}

/// A pre-sent order within PRESEND_READ_MS of going out: a MARKET one Predict ends itself — never resting, and its removal
/// maybe still locked: never asked beside the resting ones, whose withdrawal it could take down with it.
fn young_presend(o: &Obj, now: i64) -> bool {
    o.t("presend") && now - o.i("at") < PRESEND_READ_MS
}

async fn withdraw_resting(me: &Me, why: &str) -> String {
    {
        // (an order a process gone left "placing" — on its way no more, its answer never to come —: looked for by its hash
        // as one whose answer was lost, as follow() takes it — never left out as "still on its way")
        let mut t = me.borrow_mut();
        let now = t.now();
        let left: Vec<(String, String)> = t
            .recs
            .iter()
            .filter(|(_, rec)| rec.s("mode") == "on")
            .flat_map(|(key, rec)| rec_orders(rec).map(move |o| (key, o)))
            .filter(|(_, o)| o.state() == "placing" && !o.t("paper") && !t.sending.contains_key(&o.s("hash")))
            .map(|(key, o)| (key.clone(), o.s("hash")))
            .collect();
        for (key, hash) in &left {
            if let Some(o) = t.order_mut(key, hash) {
                o.insert("state".into(), json!("unknown"));
                o.insert("next_ms".into(), json!(now));
            }
            t.save_key(key);
        }
    }
    let (api, out): (Rc<PredictApi>, Vec<(String, String, String, String)>) = {
        let t = me.borrow();
        let now = t.now();
        let mut out = vec![];
        for (key, rec) in t.recs.iter() {
            if rec.sv("mode") != "on" {
                continue;
            }
            for o in rec_orders(rec) {
                if !o.t("paper") && !is_final(o.state()) && !young_presend(o, now) {
                    out.push((key.clone(), o.s("hash"), o.s("id"), o.state().to_string()));
                }
            }
        }
        (t.api.clone(), out)
    };
    if out.is_empty() {
        return String::new();
    }
    // those Predict gave an id to first: a look for a lost one never keeps them on the book
    let named = |t: &Taker, skip: &[(String, String, String)]| -> Vec<(String, String, String)> {
        out.iter()
            .filter(|(_, hash, _, _)| !skip.iter().any(|(_, h, _)| h == hash))
            .filter_map(|(key, hash, _, _)| {
                let o = t.order_of(key, hash)?;
                (o.t("id") && !o.t("removed") && ["open", "cancelling", "unknown"].contains(&o.state()))
                    .then(|| (key.clone(), hash.clone(), o.s("id")))
            })
            .collect()
    };
    let mut resting = named(&me.borrow(), &[]);
    let (mut done, mut error) = ask_withdrawn(me, &api, &resting).await;
    let lost: Vec<&(String, String, String, String)> =
        out.iter().filter(|(_, h, id, st)| id.is_empty() && st == "unknown" && !h.is_empty()).collect();
    if !lost.is_empty() {
        let of: Vec<Protocol> = {
            let mut t = me.borrow_mut();
            t.reads += lost.len() as u64;
            lost.iter().map(|(key, hash, _, _)| t.order_of(key, hash).map(order_protocol).unwrap_or_default()).collect()
        };
        let rows = futures_util::future::join_all(lost.iter().zip(of).map(|((_, h, _, _), p)| api.order(p, "", h))).await;
        {
            let mut t = me.borrow_mut();
            for ((key, hash, _, _), row) in lost.iter().zip(rows) {
                if let Ok(Some(row)) = row {
                    let rid_found = row.get("id").filter(|v| crate::util::truthy(v)).map(crate::util::py_str);
                    if let (Some(found), Some(o)) = (rid_found, t.order_mut(key, hash)) {
                        if !o.t("id") {
                            o.insert("id".into(), json!(found));
                        }
                    }
                }
            }
        }
        let found = named(&me.borrow(), &resting);
        let (more, why) = ask_withdrawn(me, &api, &found).await;
        done.extend(more);
        error = if error.is_empty() { why } else { error };
        resting.extend(found);
    }
    let mut t = me.borrow_mut();
    let now = t.now();
    let mut off = 0;
    for (key, hash, _) in &resting {
        let Some(o) = t.order_mut(key, hash) else { continue };
        if is_final(o.state()) || o.t("removed") || o.state() == "closing" {
            off += 1;
            continue;
        }
        if done.contains(hash) {
            let left = if o.t("left_ms") { o.i("left_ms") } else { now };
            o.insert("removed".into(), json!(now));
            o.insert("left_ms".into(), json!(left));
            o.insert("state".into(), json!("cancelling"));
            o.insert("next_ms".into(), json!(now + FOLLOW_EVERY_MS));
            off += 1;
        } else {
            o.insert("next_ms".into(), json!(0));
        }
        t.save_key(key);
    }
    let unknown: Vec<(String, String)> = out
        .iter()
        .filter(|(key, hash, _, _)| t.order_of(key, hash).is_some_and(|o| !o.t("id") && o.state() == "unknown"))
        .map(|(k, h, _, _)| (k.clone(), h.clone()))
        .collect();
    let flying = out
        .iter()
        .filter(|(key, hash, _, _)| t.order_of(key, hash).is_some_and(|o| !o.t("id") && o.state() == "placing"))
        .count();
    for (key, hash) in &unknown {
        if let Some(o) = t.order_mut(key, hash) {
            o.insert("next_ms".into(), json!(0));
        }
        t.save_key(key);
    }
    let mut parts = vec![];
    if !resting.is_empty() {
        let missed = resting.len() - off;
        let mut line = format!("{} 张挂着的单已请求撤回，Predict 确认 {off} 张", resting.len());
        if missed > 0 {
            line +=
                &format!("，{missed} 张没撤成（{}），每秒再撤", if error.is_empty() { "Predict 的应答里没有它" } else { &error });
        }
        parts.push(line);
    }
    if !unknown.is_empty() {
        parts.push(format!("{} 张下单结果未知，按哈希现在查不到：接着核对，一查到就撤", unknown.len()));
    }
    if flying > 0 {
        parts.push(format!("{flying} 张还在发送途中，应答一到就撤"));
    }
    if parts.is_empty() {
        return String::new();
    }
    crate::warn!("规则吃单：{why}——{}", parts.join("；"));
    format!("规则吃单：{}。", parts.join("；"))
}

/// What Predict's record of an order says it has filled, taken: the shares (their price is not in that record — it is read
/// from the match events right after, orders::executions, and the fill told then).
pub fn take_fills(t: &mut Taker, key: &str, hash: &str, row: &Obj) {
    let now = t.now();
    if let (Some(recorder), Some(rec), Some(o)) = (&t.recorder, t.recs.get(key), t.order_of(key, hash)) {
        // (for the recording: the order as Predict states it now — written when it changed; its average once the match
        // events gave it)
        let (stated, status) = order_fill(row, o.f("shares"));
        let avg = o.is_true("avg_stated").then(|| o.f("avg"));
        recorder.status(&rec.s("market_id"), crate::util::now_ms(), hash, &status, stated, avg);
    }
    let Some(o) = t.order_mut(key, hash) else { return };
    let (shares, _) = order_fill(row, o.f("shares"));
    let before = o.f("filled");
    if shares > before + DUST {
        if o.none("told") {
            // (what an earlier version told as it came — at the order's limit, so what that came to is kept beside it)
            o.insert("told".into(), jf(before));
            if before > DUST {
                o.insert("told_cost".into(), jf(round_to(before * order_avg(o), 6)));
            }
        }
        if o.f("avg") != 0.0 && before > DUST {
            // more of an order whose earlier fills have their price: the new shares at the limit until theirs is read
            let blended = (before * o.f("avg") + (shares - before) * o.f("limit")) / shares;
            o.insert("avg".into(), jf(round_to(blended, 12)));
        }
        o.insert("filled".into(), jf(shares));
        o.insert("filled_ms".into(), json!(now)); // (the balance read before this cannot have seen it)
        o.insert("avg_stated".into(), json!(false));
        for k in ["exec_gave_up", "exec_error"] {
            o.shift_remove(k);
        }
        o.insert("exec_ms".into(), json!(now)); // (its price asked of the match events at once)
        o.insert("exec_since".into(), json!(now));
        o.insert("exec_tries".into(), json!(0));
        t.balance_ms = 0; // (the balance read again at once: the fill spent it)
        t.pricing.insert((key.to_string(), hash.to_string()));
        late_fill(t, key, shares - before);
    }
}

/// ``more`` shares taken into a record already settled (Predict's record of the order named them after its window's result
/// was in): its P&L worked out again with them — at the order's limit until the match events give their price (price_order
/// corrects it then; should they never, it would have stayed as it was settled, the shares in no result) — and told.
fn late_fill(t: &mut Taker, key: &str, more: f64) {
    let Some(rec) = t.recs.get_mut(key) else { return };
    let Some(pay) = pay_of(rec) else { return };
    let (old, new) = (rec.f("pnl"), round_to(net(rec) * pay - cost(rec), 6));
    if new == old {
        return;
    }
    rec.insert("pnl".into(), jf(new));
    let name = if rec.t("name") { rec.s("name") } else { rec.s("slug") };
    t.notify(&format!(
        "🧾 规则吃单记账更正：{name} 结算之后 Predict 又记了 {} 份成交，这一场的盈亏 {} → {}",
        g(round_to(more, 4)),
        money(old),
        money(new)
    ));
    t.check_loss_stop("结算后又记到成交，");
}

/// The fills' real prices. Predict's record of an order states the shares filled, not what they cost: that is in its match
/// events, read here for every real order with fills they have not accounted for yet — the moment a fill is seen, then
/// again while they are short of it (EXEC_RETRY_MS on, doubling) — MATCH_HASHES orders of one protocol a read, the newest
/// fills first, one read a turn. A record already settled has its P&L worked out again at the prices read; then the fills are
/// told, and the ones told at another price before summed up in one line.
pub async fn executions(me: &Me) {
    let (api, protocol, due, more) = {
        let mut t = me.borrow_mut();
        if t.pricing.is_empty() {
            tell_repriced(&mut t);
            return;
        }
        let now = t.now();
        let mut due: Vec<(i64, String, String)> = vec![];
        for (key, hash) in &t.pricing {
            let Some(o) = t.order_of(key, hash) else { continue };
            if price_wanted(o) && (o.none("exec_ms") || now >= o.i("exec_ms")) {
                due.push((o.i("filled_ms"), key.clone(), hash.clone()));
            }
        }
        due.sort_by(|a, b| b.0.cmp(&a.0).then_with(|| (&a.1, &a.2).cmp(&(&b.1, &b.2))));
        // (more due than this read takes — or none taken while the key cools: the correction is told once, not by halves)
        let cooling = t.cooling() > 0.0;
        let batch = t.exec_batch.clamp(1, MATCH_HASHES);
        let of = |(_, key, hash): &(i64, String, String)| t.order_of(key, hash).map(order_protocol).unwrap_or_default();
        let protocol = due.first().map(of).unwrap_or_default();
        let all = due.len();
        due.retain(|d| of(d) == protocol); // (each protocol has match events of its own: the other's in the next turn)
        let more = if cooling { all > 0 } else { all > due.len().min(batch) };
        if cooling {
            due.clear();
        }
        due.truncate(batch);
        if !due.is_empty() {
            t.reads += 1;
        }
        (t.api.clone(), protocol, due, more)
    };
    if !due.is_empty() {
        let hashes: Vec<String> = due.iter().map(|d| d.2.clone()).collect();
        let (read, cut) = match api.matches(protocol, &hashes).await {
            Ok((rows, cut)) => (Ok(rows), cut),
            Err(e) => (Err(e), false),
        };
        let mut t = me.borrow_mut();
        let now = t.now();
        // (more events than a read's pages hold: the orders asked about fewer at a time until a read holds all of theirs —
        // and an order short of its fills in a read cut short is no order Predict has no more events of)
        t.exec_batch = if cut { (hashes.len() / 2).max(1) } else { MATCH_HASHES };
        let whole = !cut || hashes.len() == 1;
        for (_, key, hash) in &due {
            price_order(&mut t, key, hash, &read, whole, now);
            t.save_key(key);
        }
        // (a P&L worked out again at the prices read may reach the day's loss stop: latched now, as a settlement's — a profit
        // settled later in this turn does not lift it)
        t.check_loss_stop("按 Predict 的实际成交价重算后，");
    }
    let mut t = me.borrow_mut();
    tell_fills(&mut t);
    if !more {
        tell_repriced(&mut t);
    }
    // (priced — or given up on —, or its record gone: nothing left to do for it; a fill is kept from being told above only
    // while its price is being read — and kept here while it is not told, as the start keeps it)
    let left = |o: Option<&Obj>| o.is_some_and(|o| price_wanted(o) || crate::rules::untold(o) > DUST);
    let done: Vec<(String, String)> = t.pricing.iter().filter(|(key, hash)| !left(t.order_of(key, hash))).cloned().collect();
    for entry in &done {
        t.pricing.remove(entry);
    }
}

/// One order's fills priced from a read of the match events (or the read's failure noted), the next read set, a settled
/// record's P&L worked out again. The order is one whose price is wanted (`executions`); ``whole``: the read held every
/// event Predict has of it (no page was left unread — or it was read alone).
pub fn price_order(t: &mut Taker, key: &str, hash: &str, read: &Res<Vec<Value>>, whole: bool, now: i64) {
    let Some(o) = t.order_mut(key, hash) else { return };
    let (before, filled_now) = (order_avg(o), o.f("filled"));
    let since = if o.t("exec_since") { o.i("exec_since") } else { now };
    let tries = o.i("exec_tries") + 1;
    o.insert("exec_since".into(), json!(since));
    o.insert("exec_tries".into(), json!(tries));
    let stated = match read {
        Err(error) => {
            o.insert("exec_error".into(), json!(clean(error)));
            false
        }
        Ok(rows) => {
            let exec = order_execution(rows, hash);
            o.shift_remove("exec_error");
            let stated = book_execution(o, &exec);
            if stated && exec.shares > filled_now + OVER_SHARES {
                // (its record lags the events: read once more — one done with, too)
                o.insert("exec_over".into(), jf(exec.shares));
                if is_final(o.state()) {
                    o.insert("state".into(), json!("closing"));
                    o.insert("next_ms".into(), json!(0));
                }
            }
            if !stated && !o.t("exec_error") {
                let why = if exec.unread > 0 {
                    "Predict 的成交记录里有一笔读不懂"
                } else if exec.shares <= DUST {
                    "Predict 的成交记录里还没有这张单"
                } else {
                    "Predict 的成交记录还没有这张单的全部成交"
                };
                o.insert("exec_error".into(), json!(why));
            }
            stated
        }
    };
    let priced = stated.then(|| (o.f("filled"), o.f("avg"), o.f("fee"), (!o.none("fee_usdt")).then(|| o.f("fee_usdt"))));
    if stated {
        o.insert("exec_ms".into(), json!(0));
    } else if read.is_ok() && whole && now - since >= EXEC_GIVE_UP_MS {
        // (Predict answered, and a day after the first try its events are still short of the fills: they will not come — a
        // read that failed says nothing of them, and is tried again however long it has been)
        o.insert("exec_gave_up".into(), json!(true));
        o.insert("exec_ms".into(), json!(0));
    } else {
        let wait = EXEC_RETRY_MS.saturating_mul(1 << (tries - 1).clamp(0, 20)).min(EXEC_RETRY_MAX_MS);
        o.insert("exec_ms".into(), json!(now + wait));
    }
    let after = order_avg(o);
    let mut fixed = None;
    if stated {
        // told before at another price — by a version that booked every fill at the order's limit (it kept no count of what
        // it told), or at the limit for want of the price: what that came to, and what it comes to now
        let soft = if o.none("told") {
            Some((filled_now, filled_now * before))
        } else if !o.none("told_cost") {
            Some((o.f("told"), o.f("told_cost")))
        } else {
            None
        };
        if o.none("told") {
            o.insert("told".into(), jf(filled_now));
        }
        o.shift_remove("told_cost");
        fixed = soft.filter(|(shares, was)| *shares > DUST && (was - shares * after).abs() > DUST).map(|(s, was)| (was, s * after));
    }
    if let (Some((shares, avg, fee, fee_usdt)), Some(recorder), Some(rec)) = (priced, &t.recorder, t.recs.get(key)) {
        // (for the recording: what the fills really cost, the moment Predict's match events gave it)
        let mut fields = json!({"filled": shares, "avg": avg, "fee": fee});
        if let Some(usd) = fee_usdt {
            fields["fee_usdt"] = json!(usd);
        }
        recorder.order(&rec.s("market_id"), "price", crate::util::now_ms(), hash, fields);
    }
    if let Some((was, is)) = fixed {
        t.repriced.orders += 1;
        t.repriced.before += was;
        t.repriced.after += is;
    }
    if stated || after != before {
        // the record's P&L, when it is settled already, at the prices — and the fee — as they now stand
        let Some(rec) = t.recs.get_mut(key) else { return };
        if let Some(pay) = pay_of(rec) {
            let (old, new) = (rec.f("pnl"), round_to(net(rec) * pay - cost(rec), 6));
            if new != old {
                rec.insert("pnl".into(), jf(new));
                t.repriced.pnl += new - old;
            }
        }
    }
}

/// The fills not told yet, told: at the price Predict's match events gave — or, that price not read FILL_TELL_MS after the
/// fill was seen, at the order's limit, and said to be.
pub fn tell_fills(t: &mut Taker) {
    let now = t.now();
    let waiting: Vec<(String, String)> = t.pricing.iter().cloned().collect();
    for (key, hash) in waiting {
        let Some(rec) = t.recs.get(&key) else { continue };
        let (rule_key, name, side) = (rec.s("rule"), rec.s("name"), rec.s("side"));
        let Some(o) = t.order_mut(&key, &hash) else { continue };
        let fresh = untold(o);
        if fresh <= DUST {
            continue;
        }
        let stated = o.is_true("avg_stated");
        if !stated && now - o.i("filled_ms") < FILL_TELL_MS {
            continue; // (its price is being read: told with it in a moment)
        }
        let (shares, total, limit, live, avg) = (o.f("filled"), o.f("shares"), o.f("limit"), o.t("live"), order_avg(o));
        // (not stated: at the limit, and said to be — for now, or for good when its price was given up on before it was told)
        let note = if stated {
            ""
        } else if o.t("exec_gave_up") {
            "；Predict 的成交记录里一直没有这张单的全部成交，按限价记"
        } else {
            "；实际成交价还没从 Predict 读全，没读到的部分先按限价记，读到后更正"
        };
        let first = o.f("told") <= DUST;
        o.insert("told".into(), jf(shares));
        if !stated {
            // (what it is told to have cost, kept for the day its price is read: the correction is the difference)
            o.insert("told_cost".into(), jf(round_to(shares * avg, 6)));
        }
        t.save_key(&key);
        let rule = rule_of(&rule_key);
        // (the record's own side: a follow rule's is the window's)
        let word =
            if side.is_empty() { rule.map(|r| r.word().to_string()).unwrap_or_default() } else { word_of(&side).to_string() };
        let bought = if first {
            format!("{:.1}¢ × {} 份（累计 {}/{}", avg * 100.0, g(fresh), g(shares), g(total))
        } else {
            format!("再成交 {} 份（这张单累计 {}/{}，均价 {:.1}¢", g(fresh), g(shares), g(total), avg * 100.0)
        };
        t.notify(&format!(
            "🎯 规则吃单{}成交：{name} 买{word} {bought}；{}{} ≤{}¢{note}）",
            if live { "·盘中" } else { "" },
            rule.map(|r| r.name).unwrap_or(""),
            if live { "盘中" } else { "" },
            (limit * 100.0).round() as i64
        ));
    }
}

/// The fills told at one price and booked at another since (Predict's match events read later, or for the first time: the
/// records of a version that booked every fill at the order's limit), in one line.
pub fn tell_repriced(t: &mut Taker) {
    let fixed = std::mem::take(&mut t.repriced);
    if fixed.orders == 0 && fixed.pnl == 0.0 {
        return;
    }
    if (fixed.before - fixed.after).abs() < 0.005 {
        // (the prices came to what was told: the fee alone was another — a fill taken while the order rested pays none)
        if fixed.pnl.abs() >= 0.005 {
            t.notify(&format!(
                "🧾 规则吃单记账更正：手续费按 Predict 的成交记录改成了实际收的，已结算的盈亏相应改了 {}",
                money(fixed.pnl)
            ));
        }
        return;
    }
    t.notify(&format!(
        "🧾 规则吃单记账更正：{} 张单的成交价按 Predict 的成交记录改成了实际成交价（之前按限价记的），成本 ${} → ${}{}",
        fixed.orders,
        crate::util::comma(fixed.before, 2),
        crate::util::comma(fixed.after, 2),
        if fixed.pnl.abs() >= 0.005 { format!("；已结算的盈亏相应改了 {}", money(fixed.pnl)) } else { String::new() }
    ));
}

/// How often a window's settlement is read: every minute at first; still unsettled an hour past its end, every ten minutes;
/// a day past it, every hour (a market Predict is slow to settle, or settles in words not understood, costs a read an hour).
pub fn settle_every(since_end_ms: i64) -> i64 {
    if since_end_ms < 3_600_000 {
        SETTLE_EVERY_MS
    } else if since_end_ms < DAY_MS {
        10 * 60_000
    } else {
        3_600_000
    }
}

/// How long after its end a window that bought may still be to settle before that is told (Predict settles in minutes).
pub const STUCK_MS: i64 = 6 * 3_600_000;

/// A real window that bought and will not settle: not STUCK_MS past its end, or in words not understood. Its whole cost counts
/// against the day's loss allowance, day after day, until it does (Taker::open_risk) — or until the operator, told of it once
/// (tell_stuck()), has looked and sets it aside (/resume).
pub fn stuck(rec: &Obj, now: i64) -> bool {
    rec.sv("mode") == "on"
        && rec.none("pnl")
        && !rec.t("set_aside")
        && filled(rec) > DUST
        && (rec.t("settle_alarmed") || now - rec.i("end_ms") >= STUCK_MS)
}

impl Taker {
    /// The windows that will not settle (stuck()): their ids, and what they cost together.
    pub fn stuck(&self) -> (Vec<String>, f64) {
        let now = self.now();
        let all: Vec<(&String, &Obj)> = self.recs.open().into_iter().filter(|(_, r)| stuck(r, now)).collect();
        (all.iter().map(|(k, _)| k.to_string()).collect(), all.iter().map(|(_, r)| cost(r)).sum())
    }

    /// One of them told, once: what is known of it, and what it holds of the day's loss allowance.
    fn tell_stuck(&mut self, key: &str) {
        let now = self.now();
        let capped = self.loss_cap != 0.0;
        let Some(rec) = self.recs.get(key).filter(|r| stuck(r, now) && !r.t("stuck_told")) else { return };
        let (name, error, usd) = (if rec.t("name") { rec.s("name") } else { rec.s("slug") }, rec.s("settle_error"), cost(rec));
        let what = if rec.t("settle_alarmed") {
            format!("已结算，但盈亏算不出（{error}）")
        } else {
            let why = if error.is_empty() { "Predict 还没给结果".into() } else { format!("读结果出错：{error}") };
            format!("结束 {} 小时了还没结算（{why}）", (now - rec.i("end_ms")) / 3_600_000)
        };
        if let Some(rec) = self.recs.get_mut(key) {
            rec.insert("stuck_told".into(), json!(true));
        }
        self.alarm(&format!(
            "⚠️ 规则吃单：{name} {what}：请到 Predict 网站核对{}",
            if capped {
                format!("。它的成本 ${} 每天都按全亏占着停机额度：核对过发 /resume 就不再占用（以后结算了照样记账）", comma(usd, 2))
            } else {
                String::new()
            }
        ));
    }
}

/// A window that bought nothing and not yet told which way it settled, to be reviewed: a follow rule's (its record has "lean"),
/// an opening rule's whose premium at the start was read ("opening"), or one whose offer at the rule's price showed and went to
/// others (its watch's offer_ms) — set beside the ones bought: did the offers this taker missed settle better or worse than
/// those it got?
pub fn review_due(rec: &Obj) -> bool {
    let reviewed = (rec.t("follow") && rec.obj("lean").is_some())
        || rec.obj("seen").is_some_and(|s| s.t("offer_ms"))
        || rec.obj("stock").is_some()
        || rec.obj("opening").is_some_and(|o| o.contains_key("premium"));
    reviewed && rec.s("result").is_empty() && filled(rec) <= DUST && rec.t("market_id")
}

/// What a share the record holds paid at the settlement: by the outcome it bought (its indexSet) — the winning outcome's
/// name read only for a record without one (written before it was kept); a split pays half. None when it cannot be told.
pub fn paid(rec: &Obj, res: &Resolution, won: Option<i64>) -> Option<f64> {
    if res.split {
        return Some(0.5);
    }
    let held = rec.i("index_set");
    if let (true, Some(won)) = (held > 0, won) {
        return Some(if won == held { 1.0 } else { 0.0 });
    }
    let name = res.name.trim().to_lowercase();
    let up = if UP_WORDS.contains(&name.as_str()) {
        1.0
    } else if DOWN_WORDS.contains(&name.as_str()) {
        0.0
    } else {
        return None;
    };
    Some(if rec.s("side") == "up" { up } else { 1.0 - up })
}

pub async fn settle(me: &Me) {
    let due: Vec<String> = {
        let t = me.borrow();
        let now = t.now();
        t.recs
            .open()
            .into_iter()
            // (and a follow rule's window reviewed that bought nothing: which way it settled, for the review — no P&L)
            .filter(|(_, r)| r.none("pnl") && !in_flight(r) && (filled(r) > DUST || review_due(r)))
            .filter(|(_, r)| {
                now >= r.i("end_ms") + SETTLE_AFTER_MS && now - r.i("settle_checked") >= settle_every(now - r.i("end_ms"))
            })
            .map(|(k, _)| k.clone())
            .collect()
    };
    for key in due {
        let (api, mid, now) = {
            let mut t = me.borrow_mut();
            if t.cooling() > 0.0 {
                return;
            }
            let now = t.now();
            t.reads += 1;
            let api = t.api.clone();
            let Some(rec) = t.recs.get_mut(&key) else { continue };
            rec.insert("settle_checked".into(), json!(now));
            (api, rec.s("market_id"), now)
        };
        let market = api.market(&mid, false).await;
        let mut t = me.borrow_mut();
        let (res, won, up_set) = match market {
            Err(e) => {
                if let Some(rec) = t.recs.get_mut(&key) {
                    rec.insert("settle_error".into(), json!(clean(&e)));
                }
                t.tell_stuck(&key);
                t.save_key(&key);
                continue;
            }
            Ok(m) => match predict_resolution(&m) {
                Some(res) => {
                    let won = won_index_set(&m, &res);
                    let up = crate::predict::outcome_for_side("up", &crate::predict::parse_market(&m, 0).outcomes).0;
                    (res, won, up.map(|o| o.index_set).unwrap_or(0))
                }
                None => {
                    if let Some(rec) = t.recs.get_mut(&key) {
                        rec.shift_remove("settle_error"); // (read well this time: no result yet)
                    }
                    t.tell_stuck(&key);
                    t.save_key(&key);
                    continue;
                }
            },
        };
        let Some(rec) = t.recs.get_mut(&key) else { continue };
        if filled(rec) <= DUST {
            // (a follow rule's window that bought nothing: Up's payout tells which way it settled)
            let up: Obj = crate::obj! {"side" => "up", "index_set" => up_set};
            match paid(&up, &res, won) {
                Some(p) => {
                    rec.insert("result".into(), json!(if p == 0.5 { "split" } else if p >= 1.0 { "up" } else { "down" }));
                    rec.insert("settled_ms".into(), json!(now));
                    rec.shift_remove("settle_error");
                }
                None => {
                    rec.insert("settle_error".into(), json!(format!("结果名称认不出：{}", res.name)));
                }
            }
            t.save_key(&key);
            continue;
        }
        let Some(pay) = paid(rec, &res, won) else {
            let first = !rec.t("settle_alarmed");
            rec.insert("settle_error".into(), json!(format!("结果名称认不出：{}", res.name)));
            rec.insert("settle_alarmed".into(), json!(true));
            let (paper, name) = (rec.sv("mode") != "on", if rec.t("name") { rec.s("name") } else { rec.s("slug") });
            if paper && first {
                t.alarm(&format!("⚠️ 规则吃单：{name}（只记录）已结算，但认不出结果（{}），这一场的盈亏算不出", res.name));
            }
            t.tell_stuck(&key);
            t.save_key(&key);
            continue;
        };
        let up = if res.split || rec.s("side") == "up" { pay } else { 1.0 - pay };
        let pnl = net(rec) * pay - cost(rec);
        rec.insert(
            "result".into(),
            json!(if up == 0.5 {
                "split"
            } else if up == 1.0 {
                "up"
            } else {
                "down"
            }),
        );
        rec.insert("pnl".into(), jf(round_to(pnl, 6)));
        rec.insert("settled_ms".into(), json!(now));
        rec.insert("settled_day".into(), json!(day_of(now)));
        let (mode, rule_key, side, bought, rec_name) = (rec.s("mode"), rec.s("rule"), rec.s("side"), filled(rec), rec.s("name"));
        t.save_key(&key);
        if mode == "on" {
            t.check_form(&rule_key);
        }
        let word = if pnl > DUST {
            "赢"
        } else if pnl < -DUST {
            "输"
        } else {
            "平"
        };
        let rule = rule_of(&rule_key);
        let text = format!(
            "{} 规则吃单结算{}：{rec_name} 买{} {} 份，结果{}，{word} {}{}",
            if pnl > DUST {
                "✅"
            } else if pnl < -DUST {
                "❌"
            } else {
                "➖"
            },
            if mode == "paper" { "（只记录）" } else { "" },
            if side.is_empty() { rule.map(|r| r.word().to_string()).unwrap_or_default() } else { word_of(&side).to_string() },
            g(bought),
            if up == 1.0 {
                "涨"
            } else if up == 0.0 {
                "跌"
            } else {
                "平"
            },
            money(pnl),
            if mode == "on" && pay > 0.0 {
                "（赢的份额要在 Predict 领取：同一账户上 Railway 机器人开着自动领取会领，否则到网站上领）"
            } else {
                ""
            }
        );
        // (a US stock window recorded only: told with its day's others — Taker::stock_day)
        if mode == "paper" && rule.is_some_and(|r| r.stock()) {
            crate::info!("{text}");
        } else {
            t.notify(&text);
        }
        if mode == "on" {
            t.check_loss_stop("");
        }
    }
}

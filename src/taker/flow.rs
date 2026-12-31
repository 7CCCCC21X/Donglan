//! The loop: readiness, the turns, the pace, the warm-up, the REST reads beside the pushes, the plan of the windows, the
//! in-play guard and the reads of the course's start lines.
use super::*;
use crate::predict::{market_start_price, parse_market};
use crate::rules::{RULES, filled, held, in_flight, live_price_of, live_rule, live_rule_at, windows};
use super::watch::Side;
use crate::sync::{running, sleep, spawn, start_now};
use crate::util::{Res, bj, fmt_amount, g, round_to};
use std::str::FromStr;

fn status_open(market: &Obj) -> bool {
    market.s("tradingStatus").to_uppercase() == "OPEN"
}

/// A market read again by its id, in the place of the one ``held``: what its category alone says of it — its slug, its
/// protocol — kept. None: another one under that id since (predict::moved), its orders of another kind.
fn read_again(held: Option<&Obj>, market: Obj) -> Option<Obj> {
    let held = held?;
    if crate::predict::moved(held, &market) {
        return None;
    }
    let mut m = market;
    for k in ["categorySlug", "_protocol"] {
        if let Some(v) = held.get(k) {
            m.insert(k.into(), v.clone());
        }
    }
    Some(m)
}

impl Taker {
    /// A window's market held no more: Predict moved it to its other protocol since — its id as it was, its outcomes' new —,
    /// as a read of it or an order refused said. Found again by its category at the next look.
    pub fn find_again(&mut self, w: &mut Win) {
        let Some(mid) = w.mid() else { return };
        w.moves += 1;
        (w.market, w.open_ms, w.probe_ms, w.probes) = (None, 0, 0, 0);
        (w.rushed, w.rush_reads, w.offer, w.offer_orderable) = (false, 0, false, false);
        w.word = "Predict 把这个市场换到了另一种协议上：重新找".into();
        self.let_go_market(&mid);
        self.note(&format!("{} {}：Predict 把市场换到了另一种协议上，重新找", w.rule().name, bj(w.start, true)));
    }

    /// An order of window ``w``'s for ``protocol`` refused because its outcome is not there (predict::says_moved): its market
    /// found again — true; true as well when it was let go already (the order was for the one before). False: found again
    /// before, and refused all the same — no move, a refusal like any other.
    pub fn refused_as_moved(&mut self, w: &W, protocol: crate::wallet::Protocol) -> bool {
        let mut b = w.borrow_mut();
        let first = b.moves == 0;
        match &b.market {
            Some(market) if crate::predict::protocol_of(market) == Some(protocol) => {
                if first {
                    self.find_again(&mut b);
                }
                first
            }
            _ => true,
        }
    }

    pub fn live_cents(&self, rule: &Rule) -> i64 {
        live_price_of(&self.settings, rule)
    }

    pub fn moment(&self, w: &Win) -> i64 {
        // (a follow rule buys on Binance's premium near the start: no makers' moment of its own — nor its pre-sent orders)
        let lead = self.settings.lead_minutes * 60_000;
        let rule = w.rule();
        // (nor a US stock rule: its one order at its own moment, on Binance's numbers — stock.rs; nor an opening rule: its
        // windows' first minute)
        if lead > 0 && !rule.follow && !rule.momentum && !rule.stock() && !rule.opening() { w.start - lead } else { 0 }
    }

    /// Where a follow rule's window begins to buy before its start (RULE_OIL_SHUT_FROM_S before it, or the window's own seconds:
    /// config::FOLLOW_FROM_KEYS), ms.
    pub fn follow_from(&self, w: &Win) -> i64 {
        w.start - (self.settings.follow.from_at(w.start) * 1000.0).round() as i64
    }

    /// Whether window ``w`` is a follow rule's in its seconds before the start (RULE_OIL_SHUT_FROM_S on, its price set).
    pub fn follow_ahead(&self, w: &Win, now: i64) -> bool {
        let rule = w.rule();
        rule.follow && live_rule(&self.settings, rule) && self.follow_from(w) <= now && w.start - now > STOP_MS
    }

    /// Whether window ``w`` is a momentum rule's in its seconds before the start (HEDGE_FROM_MS on, its price set).
    pub fn hedge_ahead(&self, w: &Win, now: i64) -> bool {
        let rule = w.rule();
        rule.momentum && live_rule_at(&self.settings, rule, w.start) && w.start - HEDGE_FROM_MS <= now && w.start - now > STOP_MS
    }

    /// Where an opening rule's window begins to look at Binance's samples: OPENING_AHEAD_MS and RULE_INDEX_HOLD_S before its start.
    pub fn opening_from(&self, w: &Win) -> i64 {
        w.start - self.settings.hold_ms() - OPENING_AHEAD_MS
    }

    /// Whether window ``w`` is an opening rule's in its seconds before the start: nothing bought yet, its samples counted.
    pub fn opening_ahead(&self, w: &Win, now: i64) -> bool {
        let rule = w.rule();
        rule.opening() && self.live_cents(rule) > 0 && self.opening_from(w) <= now && now < w.start
    }

    /// An opening rule's window at its start: what Binance's premium was there, on its record ("opening": "premium", the mark
    /// price over the index in basis points; "at", ms after the start it was read) — by the first look or turn from the start on
    /// with a sample at hand no older than OPENING_OLD_MS there; "why" once none came in OPENING_LATE_MS. Once a window, whether
    /// it buys or not: the record is reviewed at the settlement (orders::review_due).
    pub fn note_opening(&mut self, slug: &str, w: &Win, now: i64) {
        let since = now - w.start;
        if since < 0 || w.market.is_none() || self.record(slug, None).is_some_and(|r| r.obj("opening").is_some()) {
            return;
        }
        let key = self.key_of(slug, None);
        let mut said = Obj::new();
        said.insert("at".into(), json!(since));
        // (read already for the other mode — RULE_GOLD_START changed since the start —: that one)
        let twin = rid(slug, if self.mode_of(w.rule()) == "paper" { "on" } else { "paper" });
        let read = self.recs.get(&twin).and_then(|r| r.obj("opening")).and_then(|o| o.get("premium").cloned());
        match self.raw_premium(w.rule(), now) {
            _ if read.is_some() => {
                said.insert("premium".into(), read.unwrap_or_default());
            }
            Ok(raw) if since <= OPENING_LATE_MS && self.sample_at(w.rule()) >= w.start - OPENING_OLD_MS => {
                said.insert("premium".into(), jf(round_to(raw, 3)));
            }
            _ if since <= OPENING_LATE_MS => return, // (the next sample is a second away)
            Ok(_) => {
                said.insert("why".into(), json!(format!("开场后 {} 秒内没读到", OPENING_LATE_MS / 1000)));
            }
            Err((why, _)) => {
                said.insert("why".into(), json!(why));
            }
        }
        if !self.recs.contains_key(&key) {
            let made = self.new_record(slug, w, w.rule(), 0, None);
            self.recs.insert(key.clone(), made);
        }
        if let Some(rec) = self.recs.get_mut(&key) {
            rec.insert("opening".into(), Value::Object(said));
        }
        self.save_key(&key);
    }

    /// note_opening() of every window at its start, at each turn: one whose looks are held back — the taker paused, no USDT left
    /// — is reviewed all the same.
    pub fn openings(&mut self, now: i64) {
        if self.settings.mode == "off" || self.settings.opening.mode == "off" {
            return;
        }
        let due: Vec<(String, W)> = self
            .track
            .iter()
            .filter(|(_, w)| w.try_borrow().is_ok_and(|b| b.rule().opening() && b.start <= now))
            .map(|(slug, w)| (slug.clone(), w.clone()))
            .collect();
        for (slug, w) in due {
            if let Ok(b) = w.try_borrow() {
                self.note_opening(&slug, &b, now);
            }
        }
    }

    /// Why an opening rule's window is not bought now ("" while it may be; before the start: while its premium would do). The
    /// premium at the start was RULE_GOLD_START_BPS or more — as its record has it, by the threshold in force — and is so now.
    pub fn opening_why(&self, slug: &str, w: &Win, now: i64) -> String {
        let least = self.settings.opening.bps;
        if now > w.start + OPENING_UNTIL_MS {
            return format!("开场 {} 秒后不再买", OPENING_UNTIL_MS / 1000);
        }
        if now >= w.start {
            let Some(said) = self.record(slug, None).and_then(|r| r.obj("opening")) else {
                return "开场那一刻的溢价还没读到".into();
            };
            match said.of("premium") {
                None => return format!("开场那一刻的溢价没读到（{}），这一场不买", said.s("why")),
                Some(raw) if raw < least => {
                    return format!("开场时溢价 {raw:+.1} 基点，不到 {} 基点，这一场不买", g(least));
                }
                Some(_) => {}
            }
        }
        match self.raw_premium(w.rule(), now) {
            Err((why, _)) => why,
            Ok(raw) if raw < least => format!("溢价现在 {raw:+.1} 基点，不到 {} 基点，不买", g(least)),
            Ok(_) => String::new(),
        }
    }

    /// An opening rule's window whose premium did: what its book had for it (its record's "opening") — the cheapest offer seen
    /// (``best``), the most at its price at once (``there``), when that first was (ms after the start). Saved as it changes.
    pub fn note_opening_book(&mut self, slug: &str, best: Option<Decimal>, there: Decimal, since: i64) {
        let key = self.key_of(slug, None);
        let Some(Value::Object(said)) = self.recs.get_mut(&key).and_then(|r| r.get_mut("opening")) else { return };
        let mut changed = !said.contains_key("looked");
        said.insert("looked".into(), json!(true));
        if let Some(best) = best.map(crate::rules::dec_f64).filter(|b| said.of("best").is_none_or(|held| *b < held)) {
            said.insert("best".into(), jf(best));
            changed = true;
        }
        let there = crate::rules::dec_f64(there);
        if there > said.f("depth") {
            if !said.contains_key("offer") {
                said.insert("offer".into(), json!(since));
            }
            said.insert("depth".into(), jf(there));
            changed = true;
        }
        if changed {
            self.save_key(&key);
        }
    }

    /// Why a momentum rule's window is not bought now ("" while it may be): outside its seconds around the start; the quarter
    /// before it not gone its way — before the start by the index now against that quarter's start (HEDGE_MARGIN_BPS under it
    /// at the least), from the start by that quarter's close (this one's start line); in the course, the index already
    /// HEDGE_AGAINST_BPS over the start. Each line the close of the index's 1-minute candle ending there (the market settles on
    /// the index).
    pub fn hedge_why(&self, w: &Win, now: i64) -> String {
        if now < w.start - HEDGE_FROM_MS {
            return format!("开场前 {} 秒起才看上一个 15 分钟的涨跌", HEDGE_FROM_MS / 1000);
        }
        if now > w.start + HEDGE_UNTIL_MS {
            return format!("开场 {} 秒后不再买", HEDGE_UNTIL_MS / 1000);
        }
        let Some(feed) = &self.index else { return "没有币安指数行情（看上一个 15 分钟的涨跌要用）".into() };
        let rule = w.rule();
        let symbol = rule.spec().symbol;
        let Some(before) = feed.close_of(symbol, w.start - rule.spec().window_ms()).filter(|p| *p > Decimal::ZERO) else {
            return "还没读到上一个 15 分钟的起点价".into();
        };
        let before = crate::rules::dec_f64(before);
        let Some(price) = feed.price(symbol).filter(|p| *p > Decimal::ZERO) else { return "还没有币安实时指数".into() };
        if let Some(s) = feed.stale_s(symbol, now) {
            return format!("币安指数 {s} 秒没更新，不买");
        }
        let price = crate::rules::dec_f64(price);
        if now < w.start {
            let under = (1.0 - price / before) * 1e4;
            if under < HEDGE_MARGIN_BPS {
                return format!(
                    "上一个 15 分钟现在{}（指数比它的起点 {:+.1} 基点，低 {} 基点以上才买）",
                    if under > 0.0 { "跌得还不够" } else { "没跌" },
                    -under,
                    g(HEDGE_MARGIN_BPS)
                );
            }
            return String::new();
        }
        let Some(start) = feed.close_of(symbol, w.start).filter(|p| *p > Decimal::ZERO) else {
            return "还没读到上一个 15 分钟的收盘价（这一场的起点）".into();
        };
        let start = crate::rules::dec_f64(start);
        if start >= before {
            return format!(
                "上一个 15 分钟收{}（{:+.1} 基点），不买",
                if start > before { "涨" } else { "平" },
                (start / before - 1.0) * 1e4
            );
        }
        let over = (price / start - 1.0) * 1e4;
        if over >= HEDGE_AGAINST_BPS {
            return format!("开场后指数已经比起点高 {over:.1} 基点，不买");
        }
        String::new()
    }

    pub fn sprinting(&self, w: &Win, now: i64) -> bool {
        let at = self.moment(w);
        at != 0 && -WARM_MS <= now - at && now - at < SPRINT_MS
    }

    pub fn hot(&self, w: &Win, now: i64) -> bool {
        let at = self.moment(w);
        at != 0 && -HOT_BEFORE_MS <= now - at && now - at < HOT_AFTER_MS
    }

    /// "before" — ahead of the start by more than its rule's stop (stop_of); "live" — in its course, for a rule that buys there;
    /// "" — neither.
    pub fn phase(&self, w: &Win, now: i64) -> &'static str {
        if w.start - now > stop_of(w.rule()) {
            return "before";
        }
        let (from, until) = course_of(w.rule(), w.start);
        if self.live_cents(w.rule()) > 0 && from <= now && now < until {
            return "live";
        }
        ""
    }

    pub fn over_at(&self, rule: &Rule, start: i64, now: i64) -> bool {
        if start - now > stop_of(rule) {
            return false;
        }
        !(self.live_cents(rule) > 0 && now < course_of(rule, start).1)
    }

    pub fn over(&self, w: &Win, now: i64) -> bool {
        self.over_at(w.rule(), w.start, now)
    }

    /// Whether window ``w``, its market seen open for matching, is to have its status read again: STATUS_OLD_MS since the last
    /// read, its makers' moment or its start within NEAR_MS.
    pub fn status_old(&self, w: &Win, now: i64) -> bool {
        let at = self.moment(w);
        let near = |at: i64| at != 0 && at - NEAR_MS <= now && now <= at;
        now - w.status_ms.max(w.open_ms) >= STATUS_OLD_MS && (near(at) || near(w.start))
    }

    pub fn rushing(w: &Win) -> bool {
        running(&w.rush_task)
    }

    pub fn rush_pace(&self) -> f64 {
        let per_min = self.api.pacer.borrow().per_min;
        let pace = if per_min > 0.0 { STATUS_RUSH_S.max(66.0 / per_min) } else { STATUS_RUSH_S };
        pace * self.track.values().filter(|w| Self::rushing(&w.borrow())).count().max(1) as f64
    }

    /// Whether a rule needs Binance's index by the settings in force: it buys in its windows' course, or chooses by the index.
    fn by_index(&self, r: &Rule) -> bool {
        self.live_cents(r) > 0 || ((r.follow || r.momentum) && live_rule(&self.settings, r))
    }

    /// Whether any rule needs the index by the settings in force: the index feed keeps its connection only then.
    pub fn index_wanted(&self) -> bool {
        self.settings.mode != "off" && RULES.iter().any(|r| self.by_index(r))
    }

    /// The rules index_wanted() is true for (the self-check's line of the index is theirs: the same rules, not a list of its own).
    pub fn index_rules(&self) -> Vec<&'static Rule> {
        if self.settings.mode == "off" {
            return vec![];
        }
        RULES.iter().filter(|r| self.by_index(r)).collect()
    }

    /// Whether a window in (or about to begin) its course needs the index now: the REST read's pace.
    pub fn index_needed(&self) -> bool {
        if self.settings.mode == "off" {
            return false;
        }
        let now = self.now();
        self.track.values().any(|w| {
            let w = w.borrow();
            let rule = w.rule();
            (self.live_cents(rule) > 0 && w.start - WARM_MS <= now && now < w.end())
                || (rule.follow && live_rule(&self.settings, rule) && self.follow_from(&w) - WARM_MS <= now && now < w.start)
                || (rule.momentum && live_rule(&self.settings, rule) && w.start - HEDGE_FROM_MS - WARM_MS <= now && now < w.start)
        })
    }

    /// The ms left of the race's seconds: around the makers' moment of a window this taker can still buy before its start, the
    /// first seconds of a window's course for a rule that buys there, a US stock window's from its signal to the last moment of
    /// its order (recorded only, too: its signal and its price are those seconds'), while an offer in hand waits for matching
    /// to open.
    pub fn quiet_ms(&self, now: i64) -> i64 {
        if self.settings.mode != "on" {
            return 0;
        }
        let mut left = 0;
        for (slug, w) in &self.track {
            let w = w.borrow();
            let rule = w.rule();
            let at = self.moment(&w);
            let begins = course_of(rule, w.start).0;
            let (until, course) = if at != 0
                && at - QUIET_BEFORE_MS <= now
                && now < at + QUIET_AFTER_MS
                && now < w.start - STOP_MS
                && self.settings.price_at(rule.key, w.start) > 0
            {
                (at + QUIET_AFTER_MS, false)
            } else if begins - QUIET_BEFORE_MS <= now
                && now < begins + COURSE_QUIET_MS
                && self.live_cents(rule) > 0
                && (rule.opening() || self.settings.price_at(rule.key, w.start) > 0)
            {
                (begins + COURSE_QUIET_MS, true)
            } else if rule.stock() && (w.start - super::stock::STOCK_QUIET_MS..w.start - super::stock::STOCK_STOP_MS).contains(&now) {
                (w.start - super::stock::STOCK_STOP_MS, false)
            } else if Self::rushing(&w) {
                (now + RUSH_QUIET_MS, false)
            } else {
                continue;
            };
            if self.finished(slug, rule, course).is_empty() {
                left = left.max(until - now);
            }
        }
        left
    }

    /// How long until the taker needs speed, ms: 0 — it does now; None — not for any window it follows.
    pub fn busy_in(&self, now: i64) -> Option<i64> {
        if self.fast && self.settings.mode != "off" {
            return Some(0);
        }
        self.busy_at(now)
    }

    /// The first moment from ``now`` on — now itself, else a whole minute — with ``for_ms`` of quiet after it, by the windows
    /// known now; None: none within a day.
    pub fn quiet_from(&self, now: i64, for_ms: i64) -> Option<i64> {
        let quiet = |left: Option<i64>| left.is_none_or(|left| left >= for_ms);
        if quiet(self.busy_in(now)) {
            return Some(now);
        }
        let next = (now / 60_000 + 1) * 60_000;
        (0..1440).map(|k| next + k * 60_000).find(|at| quiet(self.busy_at(*at)))
    }

    /// busy_in() of a moment, by the per-second hours and the windows known now alone.
    fn busy_at(&self, now: i64) -> Option<i64> {
        if self.settings.mode == "off" {
            return None;
        }
        let mut soonest = self.settings.fast_in(now);
        if soonest == Some(0) {
            return Some(0);
        }
        for w in self.track.values() {
            let w = w.borrow();
            let mut spans = vec![(
                w.start - NEAR_MS,
                if self.live_cents(w.rule()) > 0 { course_of(w.rule(), w.start).1 } else { w.start - stop_of(w.rule()) },
            )];
            if w.rule().follow && live_rule(&self.settings, w.rule()) {
                spans.push((self.follow_from(&w) - WARM_MS, w.start - STOP_MS));
            }
            if w.rule().momentum && live_rule_at(&self.settings, w.rule(), w.start) {
                spans.push((w.start - HEDGE_FROM_MS - WARM_MS, w.start - STOP_MS));
            }
            let at = self.moment(&w);
            if at != 0 {
                spans.push((at - WARM_MS, at + SPRINT_MS));
            }
            for (begin, end) in spans {
                if now >= end {
                    continue;
                }
                if now >= begin {
                    return Some(0);
                }
                soonest = Some(soonest.map_or(begin - now, |s| s.min(begin - now)));
            }
        }
        soonest
    }

    /// The per-second hours, a window at the makers' moment, a window in its course: looked at each second and prepared
    /// (warm) from WARM_MS before. True when the warm-up is due now (the caller starts it).
    pub fn pace(&mut self, now: i64) -> bool {
        let on = self.settings.mode != "off";
        let wait = if on { self.settings.fast_in(now) } else { None };
        let (mut sprint, mut course, mut near, mut soon, mut listed) = (false, false, false, false, false);
        if on {
            for w in self.track.values() {
                let w = w.borrow();
                let rule = w.rule();
                sprint |= self.sprinting(&w, now);
                course |= self.phase(&w, now) == "live"
                    || self.follow_ahead(&w, now)
                    || self.hedge_ahead(&w, now)
                    || self.opening_ahead(&w, now);
                near |= (now >= w.start - WARM_MS && self.live_cents(rule) > 0)
                    || (rule.follow && live_rule(&self.settings, rule) && now >= self.follow_from(&w) - WARM_MS)
                    || (rule.momentum && live_rule_at(&self.settings, rule, w.start) && now >= w.start - HEDGE_FROM_MS - WARM_MS);
                soon |= w.market.is_some() && 0 <= w.start - now && w.start - now <= NEAR_MS && self.settings.price_at(rule.key, w.start) > 0;
                listed |= w.market.is_some();
            }
        }
        let fast = wait == Some(0) || sprint || course;
        if fast != self.fast {
            self.fast = fast;
            crate::info!("规则吃单：每秒检查{}", if fast { "开始" } else { "结束" });
        }
        let first = on && !self.warmed && listed;
        if (wait.is_some_and(|w| w <= WARM_MS) || sprint || near || soon || first)
            && now - self.warm_ms >= WARM_EVERY_MS
            && !running(&self.warming)
        {
            self.warm_ms = now;
            self.warmed = true;
            return true;
        }
        false
    }

    /// Why nothing more is bought in this window, "" while something may be.
    pub fn finished(&self, slug: &str, rule: &Rule, course: bool) -> String {
        self.finished_with(slug, rule, course, true)
    }

    /// finished(), the window's pre-sent orders on their way counted whole (``presend_whole``) — or by their fills alone: the
    /// pre-sending's own check with RULE_PRESEND_SHARES, whose orders on their way may hold more than the window's shares.
    pub fn finished_with(&self, slug: &str, rule: &Rule, course: bool, presend_whole: bool) -> String {
        let Some(rec) = self.record(slug, None) else { return String::new() };
        let size = self.settings.shares_for(rule) as f64;
        let have = if presend_whole {
            held(rec)
        } else {
            crate::rules::orders(rec)
                .map(|o| if !is_final(o.state()) && !o.t("presend") { o.f("shares") } else { o.f("filled") })
                .sum()
        };
        if have >= size - crate::util::DUST {
            return if !in_flight(rec) {
                format!("这一场已买满 {} 份", g(size))
            } else if rec_orders(rec).filter(|o| !is_final(o.state())).all(|o| o.t("presend")) {
                // (RULE_PRESEND_MS: the shares held are pre-sent orders' on their way — most come back with nothing bought)
                format!("这一场的 {} 份都在预发单上，等它们的结果（没碰到卖单的被 Predict 撤掉，份数空出来再发）", g(size))
            } else {
                format!(
                    "这一场的 {} 份已全部下单，等结果（撤回的部分 {} 秒后确认没有晚到的成交才算空出来）",
                    g(size),
                    LATE_FILL_MS / 1000
                )
            };
        }
        if self.mode_of(rule) == "paper" && rec_orders(rec).any(|o| o.t("paper") && o.t("live") == course) {
            return format!(
                "只记录：这一场{}已记过（只记一次：没真买，盘口上的单还在，再记就重复了）",
                if course { "盘中" } else { "" }
            );
        }
        let refused =
            rec_orders(rec).filter(|o| o.state() == "rejected" || (o.state() == "not_found" && o.t("conflict"))).count();
        if refused >= MAX_REJECTS {
            return format!("Predict 拒绝了 {MAX_REJECTS} 次，这一场不再下单");
        }
        String::new()
    }

    /// A window's start lines in its course: the close of the index's 1-minute candle ending at the start, and Predict's own
    /// start price when it is within 0.1% of that (each side is judged by the one less favourable to it); none until read.
    pub fn start_lines(&self, w: &Win) -> Vec<Decimal> {
        let Some(feed) = &self.index else { return vec![] };
        let candle = feed.close_of(w.rule().spec().symbol, w.start);
        let mut line_used = candle;
        if let (Some(c), Some(strike)) = (candle, w.strike) {
            if strike > Decimal::ZERO && (strike - c).abs() <= c * Decimal::from_str("0.001").unwrap_or_default() {
                line_used = Some(strike);
            }
        }
        let mut lines: Vec<Decimal> = vec![];
        for x in [candle, line_used].into_iter().flatten() {
            if x > Decimal::ZERO && !lines.contains(&x) {
                lines.push(x);
            }
        }
        lines
    }

    /// A follow rule's window: the side its record holds once an order of it went out (or was recorded, only-record) — one
    /// side a window, never both; None before.
    pub fn follow_held(&self, slug: &str) -> Option<&'static str> {
        let rec = self.record(slug, None)?;
        let placed = rec_orders(rec).any(|o| o.t("paper") || !crate::rules::never_placed(o.state()));
        placed.then(|| if rec.s("side") == "up" { "up" } else { "down" })
    }

    /// A follow rule's side for window ``w`` (``slug``) now, from Binance's perpetual: its mark price over the index (Lean.premium)
    /// less RULE_OIL_SHUT_MID_BPS — before the start the way the index is headed; in the course where it stands
    /// against the start plus the part of the premium it still creeps through (rules::follow_edges). A side once the expected
    /// lead reaches RULE_OIL_SHUT_BPS (in the course RULE_OIL_SHUT_LIVE_BPS) and the window has not bought the other one; none
    /// while the index or the mark is stale
    /// (index::STALE_MS), the two are not of one moment, or the index stands still (FOLLOW_STILL_MS: CME's break before
    /// 2026-05-11 — the premium then says nothing of where the window settles).
    pub fn lean(&self, slug: &str, w: &Win, now: i64) -> Lean {
        let f = &self.settings.follow;
        let view = match self.premium_view(w, now, f.mid_bps) {
            Ok(view) => view,
            Err((why, premium)) => return Lean { side: "", premium, edge: 0.0, why },
        };
        let (edges, raw) = (view.edges, view.raw);
        // (where it stands, from the start line of the side that leads: the two lines are the same, or a hair apart)
        let stood = view.stands.map(|(up, down)| format!("、指数比起点 {:+.1} 基点", if edges.1 > edges.0 { -down } else { up }));
        let stood = stood.unwrap_or_default();
        // (before the start RULE_OIL_SHUT_BPS; in the course — the index's own way since the start counted — RULE_OIL_SHUT_LIVE_BPS)
        let course = view.stands.is_some();
        let bps = f.bps_at(course);
        let mut side = crate::rules::follow_side(edges, bps);
        let edge = if side == "down" { edges.1 } else { edges.0.max(edges.1) };
        let mut why = String::new();
        if side.is_empty() {
            why = format!(
                "溢价 {raw:+.1} 基点{stood}，预期领先 {edge:.1} 基点，不到{}门槛 {} 基点，不买",
                if course { "盘中" } else { "" },
                crate::util::g(bps)
            );
        } else if let Some(held) = self.follow_held(slug).filter(|h| *h != side) {
            why = format!(
                "这一场已经买了{}，现在按价差该买{}（溢价 {raw:+.1} 基点{stood}）：不换边",
                crate::rules::word_of(held),
                crate::rules::word_of(side)
            );
            side = "";
        }
        Lean { side, premium: Some(raw), edge, why }
    }

    /// Binance's numbers for window ``w`` now, as a rule on its premium judges them (premium_view's PremiumView), the point the
    /// index stands still at ``mid_bps``; Err((why, the premium as read when it was)) while they cannot be judged: no index or
    /// mark price, one stale (index::STALE_MS), the two not of one moment (FOLLOW_PAIR_MS), the index standing still
    /// (FOLLOW_STILL_MS: CME's break before 2026-05-08 — the premium then says nothing of where the window settles), in the
    /// course its start line not read yet.
    pub fn premium_view(&self, w: &Win, now: i64, mid_bps: f64) -> Result<PremiumView, (String, Option<f64>)> {
        let raw = self.raw_premium(w.rule(), now)?;
        let premium = raw - mid_bps;
        if now < w.start {
            return Ok(PremiumView { edges: crate::rules::follow_edges(premium, None), raw, stands: None });
        }
        let lines = self.start_lines(w);
        if lines.is_empty() {
            return Err(("还没读到这一场的起点价".into(), Some(raw)));
        }
        let index = self.index.as_ref().and_then(|feed| feed.price(w.rule().spec().symbol)).unwrap_or_default();
        let price = crate::rules::dec_f64(index);
        let up_line = crate::rules::dec_f64(*lines.iter().max().unwrap_or(&lines[0]));
        let down_line = crate::rules::dec_f64(*lines.iter().min().unwrap_or(&lines[0]));
        let (up, down) = ((price / up_line - 1.0) * 1e4, (1.0 - price / down_line) * 1e4);
        let left = (w.end() - now) as f64 / 60_000.0;
        Ok(PremiumView { edges: crate::rules::follow_edges(premium, Some((up, down, left))), raw, stands: Some((up, down)) })
    }

    /// Binance's premium of ``rule``'s market now: the mark price over the index, basis points; Err((why, None)) while the two say
    /// nothing (premium_view()'s reasons, but for the start line).
    pub fn raw_premium(&self, rule: &Rule, now: i64) -> Result<f64, (String, Option<f64>)> {
        let Some(feed) = &self.index else { return Err(("没有币安行情（按价差要用）".into(), None)) };
        let symbol = rule.spec().symbol;
        let Some(index) = feed.price(symbol).filter(|p| *p > Decimal::ZERO) else {
            return Err(("还没有币安实时指数".into(), None));
        };
        if let Some(s) = feed.stale_s(symbol, now) {
            return Err((format!("币安指数 {s} 秒没更新，不按价差买"), None));
        }
        let Some((mark, mark_at)) = feed.mark(symbol).filter(|m| m.0 > Decimal::ZERO) else {
            return Err(("还没有币安标记价".into(), None));
        };
        let apart = (mark_at - feed.index_at(symbol)).abs();
        if apart > FOLLOW_PAIR_MS {
            return Err((format!("标记价和指数不是同一刻的（差 {} 秒），不按价差买", (apart + 999) / 1000), None));
        }
        match feed.still_ms(symbol, now) {
            None => return Err(("币安指数刚连上、还没见它动过（不动的指数按价差说明不了结果），先不买".into(), None)),
            Some(still) if still > FOLLOW_STILL_MS => {
                return Err((format!("币安指数 {} 秒没动（休市里指数不动时价差说明不了结果），不买", still / 1000), None));
            }
            Some(_) => {}
        }
        Ok((crate::rules::dec_f64(mark) / crate::rules::dec_f64(index) - 1.0) * 1e4)
    }

    /// A follow rule's windows' review (FOLLOW_MARKS_MS before each start): what Binance's premium said then — the premium as read,
    /// the lead it expected and the side the threshold gives (the one it leans to beside it), or why it could not be judged —
    /// on the window's record under "lean", "marks"; a record made for it now if it has none (a window that buys nothing is
    /// reviewed as well). Each mark once, within FOLLOW_MARK_LATE_MS of its moment.
    pub fn follow_marks(&mut self, now: i64) {
        if self.settings.mode == "off" {
            return;
        }
        let mut due: Vec<(String, Obj)> = vec![];
        for (slug, w) in &self.track {
            let Ok(b) = w.try_borrow() else { continue };
            let rule = b.rule();
            if !rule.follow || b.market.is_none() || !(live_rule(&self.settings, rule) || self.live_cents(rule) > 0) {
                continue;
            }
            for before in FOLLOW_MARKS_MS {
                let at = b.start - before;
                if now < at || now - at > FOLLOW_MARK_LATE_MS || follow_mark(self.record(slug, None), before).is_some() {
                    continue;
                }
                let f = &self.settings.follow;
                let mut mark = Obj::new();
                mark.insert("before".into(), json!(before));
                mark.insert("at".into(), json!(now - b.start));
                match self.premium_view(&b, now, f.mid_bps) {
                    Ok(view) => {
                        // (a mark taken late, past the start, is judged as the course is)
                        let bps = f.bps_at(view.stands.is_some());
                        let side = crate::rules::follow_side(view.edges, bps);
                        let toward = if view.edges.1 > view.edges.0 { "down" } else { "up" };
                        mark.insert("premium".into(), jf(round_to(view.raw, 3)));
                        mark.insert("edge".into(), jf(round_to(view.edges.0.max(view.edges.1), 3)));
                        mark.insert("side".into(), json!(side));
                        mark.insert("toward".into(), json!(toward));
                        mark.insert("bps".into(), jf(bps));
                    }
                    Err((why, premium)) => {
                        mark.insert("why".into(), json!(why));
                        if let Some(p) = premium {
                            mark.insert("premium".into(), jf(round_to(p, 3)));
                        }
                    }
                }
                due.push((slug.clone(), mark));
            }
        }
        for (slug, mark) in due {
            let key = self.follow_record(&slug, None);
            if let Some(lean) = self.recs.get_mut(&key).map(lean_of) {
                let marks = lean.entry("marks").or_insert_with(|| json!([]));
                if let Value::Array(list) = marks {
                    list.push(Value::Object(mark));
                }
            }
            self.save_key(&key);
        }
    }

    /// Window ``slug``'s record of the mode in force, made now if it has none (from ``w``, the window as the caller holds it —
    /// else as followed) — a follow rule's window, reviewed whether it buys or not; its key.
    pub fn follow_record(&mut self, slug: &str, w: Option<&Win>) -> String {
        let key = self.key_of(slug, None);
        if !self.recs.contains_key(&key) {
            let made = match w {
                Some(w) => Some(self.new_record(slug, w, w.rule(), 0, None)),
                None => self.track.get(slug).and_then(|w| w.try_borrow().ok().map(|b| self.new_record(slug, &b, b.rule(), 0, None))),
            };
            if let Some(rec) = made {
                self.recs.insert(key.clone(), rec);
            }
        }
        if let Some(rec) = self.recs.get_mut(&key) {
            rec.insert("follow".into(), json!(true));
        }
        key
    }

    /// A fixed rule's course judged by Binance's premium (gold's, RULE_GOLD_LIVE_JUDGE premium): "" while the index is expected to
    /// end RULE_GOLD_LIVE_BPS or more ahead of the start on the rule's side, why not otherwise.
    pub fn premium_guard(&self, rule: &Rule, w: &Win, now: i64) -> String {
        let g = &self.settings.gold_live;
        let view = match self.premium_view(w, now, g.mid_bps) {
            Ok(view) => view,
            Err((why, _)) => return why,
        };
        let up = rule.side == "up";
        let edge = if up { view.edges.0 } else { view.edges.1 };
        if edge >= g.bps {
            return String::new();
        }
        let stood = view.stands.map(|(u, d)| format!("、指数比起点 {:+.1} 基点", if up { u } else { -d })).unwrap_or_default();
        format!(
            "按价差：溢价 {:+.1} 基点{stood}，{}预期领先 {edge:.1} 基点，不到门槛 {} 基点，不买",
            view.raw,
            rule.word(),
            crate::util::g(g.bps)
        )
    }

    /// Why window ``slug``'s order of ``side`` (a follow rule's) does not go out now ("" while it may): the premium no longer
    /// points to that side by RULE_OIL_SHUT_BPS. No side named never passes.
    pub fn follow_guard(&self, slug: &str, side: &str, now: i64) -> String {
        let Some(w) = self.track.get(slug) else { return "这一场不在跟踪".into() };
        let Ok(b) = w.try_borrow() else { return STATE_BUSY.into() };
        let lean = self.lean(slug, &b, now);
        if lean.side.is_empty() {
            lean.why
        } else if side.is_empty() {
            "这一场还没定买哪一边".into()
        } else if lean.side == side {
            String::new()
        } else {
            format!("现在该买{}，不是{}", crate::rules::word_of(lean.side), crate::rules::word_of(side))
        }
    }

    /// The own time of the sample of Binance's ``rule``'s go rests on now (RULE_INDEX_HOLD_S counts on it; 0: none held): the
    /// index's — where the premium decides (a follow rule's side, gold's course by it) the older of the index's and the mark
    /// price's: either renewed alone is no new sample.
    pub fn sample_at(&self, rule: &Rule) -> i64 {
        let Some(feed) = &self.index else { return 0 };
        let symbol = rule.spec().symbol;
        let index = feed.index_at(symbol);
        let judged = rule.market == "gold" && !rule.momentum && self.settings.gold_live.by_premium();
        if rule.follow || rule.opening() || judged {
            index.min(feed.mark(symbol).map(|(_, at)| at).unwrap_or(0))
        } else {
            index
        }
    }

    /// Why window ``slug``'s order of ``side`` does not go out now by RULE_INDEX_HOLD_S ("" while it may): the run of samples it
    /// was decided on has ended since — another go, a gap —, and the one there is has not held yet.
    pub fn hold_guard(&self, slug: &str, side: &str) -> String {
        let hold_ms = self.settings.hold_ms();
        if hold_ms == 0 {
            return String::new();
        }
        let Some(w) = self.track.get(slug) else { return "这一场不在跟踪".into() };
        let Ok(b) = w.try_borrow() else { return STATE_BUSY.into() };
        let left = if b.streak == side && b.streak_from != 0 { still_to_hold(&b, hold_ms) } else { hold_ms };
        if left > 0 { format!("信号断过，{}", hold_word(self.settings.index_hold_s, left)) } else { String::new() }
    }

    /// Why the rule's side is not bought in the window's course right now ("" while it may be). A follow rule's: while the
    /// premium points to no side now (Taker::lean — the window's earlier choice not gone by: it may have changed since).
    pub fn live_guard(&self, slug: &str, rule: &Rule, now: i64) -> String {
        if rule.momentum {
            let Some(w) = self.track.get(slug) else { return "这一场不在跟踪".into() };
            let Ok(b) = w.try_borrow() else { return STATE_BUSY.into() };
            return self.hedge_why(&b, now);
        }
        if rule.follow {
            let Some(w) = self.track.get(slug) else { return "这一场不在跟踪".into() };
            let Ok(b) = w.try_borrow() else { return STATE_BUSY.into() };
            let lean = self.lean(slug, &b, now);
            return if lean.side.is_empty() { lean.why } else { String::new() };
        }
        if rule.opening() {
            let Some(w) = self.track.get(slug) else { return "这一场不在跟踪".into() };
            let Ok(b) = w.try_borrow() else { return STATE_BUSY.into() };
            return self.opening_why(slug, &b, now);
        }
        let Some(feed) = &self.index else { return "没有币安指数行情（盘中吃单要用）".into() };
        let Some(w) = self.track.get(slug) else { return "这一场不在跟踪".into() };
        let Ok(w) = w.try_borrow() else { return STATE_BUSY.into() };
        if rule.market == "gold" && self.settings.gold_live.by_premium() {
            // (RULE_GOLD_LIVE_JUDGE premium: gold's course on Binance's premium, as the oil break rule's)
            return self.premium_guard(rule, &w, now);
        }
        let symbol = rule.spec().symbol;
        let lines = self.start_lines(&w);
        let price = feed.price(symbol);
        if lines.is_empty() {
            return "还没读到这一场的起点价".into();
        }
        let Some(price) = price.filter(|p| *p > Decimal::ZERO) else { return "还没有实时指数".into() };
        if let Some(s) = feed.stale_s(symbol, now) {
            return format!("币安指数 {s} 秒没更新，不买");
        }
        let up = rule.side == "up";
        let line = if up { *lines.iter().max().unwrap_or(&lines[0]) } else { *lines.iter().min().unwrap_or(&lines[0]) };
        let ahead = if up { price - line } else { line - price };
        if ahead / line >= rule.lead() {
            return String::new();
        }
        let pct = crate::rules::dec_f64(rule.lead()) * 100.0;
        format!(
            "{}还没领先（指数 {}，起点 {}，要{}出 {}% 以上），不买",
            rule.word(),
            fmt_amount(crate::rules::dec_f64(price)),
            fmt_amount(crate::rules::dec_f64(line)),
            if up { "高" } else { "低" },
            g(pct)
        )
    }

    pub fn due(&self, w: &mut Win, now: i64) -> bool {
        let near = w.start - now <= NEAR_MS;
        let Some(mid) = w.mid() else {
            let expected = w.start - LISTED_AHEAD_MS;
            if now < expected - PROBE_EARLY_MS {
                return false;
            }
            let every = if w.rule().stock() {
                (PROBE_FAST_S * f64::from(1u32 << w.probes.saturating_sub(1).min(5))).min(PROBE_STOCK_S)
            } else if now <= expected + PROBE_LATE_MS || near {
                PROBE_FAST_S
            } else {
                PROBE_SLOW_S
            };
            return (now - w.probe_ms) as f64 >= every * 1000.0;
        };
        if now < w.look_ms {
            self.take_mark(&mid);
            w.changed = false;
            // (the looks a push of Binance's or a pre-sent order's fate asked for, not run: the next one is not theirs)
            w.indexed = 0;
            w.freed = 0;
            return false;
        }
        if w.changed || self.stream.changed.borrow().contains(&mid) {
            return true;
        }
        let every = if self.fast {
            FAST_LOOK_S
        } else if near {
            FAST_S
        } else if w.offer && w.open_ms == 0 {
            OFFER_STATUS_S
        } else if w.open_ms != 0 {
            SLOW_S
        } else {
            CLOSED_SLOW_S
        };
        (now - w.look_ms) as f64 >= every * 1000.0
    }

    /// How often the REST read beside the pushes may run (s): RULE_VERIFY_MS, never more than 80% of the key's budget
    /// (PREDICT_RATE_PER_MIN; the default 340 ms is three a second, within the standard key's 220 a minute).
    pub fn verify_every(&self) -> f64 {
        let budget = if self.config.rate_per_min > 0.0 { 60.0 / (0.8 * self.config.rate_per_min) } else { 0.0 };
        (self.config.verify_ms / 1000.0).max(budget)
    }

    /// How often RULE_SNIPE_MS's reads may go out (s): RULE_SNIPE_MS, never so often that one burst (SNIPE_FROM_MS to
    /// SNIPE_UNTIL_MS) spends more than SNIPE_SHARE of a minute's budget (PREDICT_RATE_PER_MIN); None when they are off.
    pub fn snipe_every(&self) -> Option<f64> {
        if self.config.snipe_ms <= 0.0 {
            return None;
        }
        let burst = (SNIPE_UNTIL_MS - SNIPE_FROM_MS) as f64 / 1000.0;
        let budget = if self.config.rate_per_min > 0.0 { burst / (SNIPE_SHARE * self.config.rate_per_min) } else { 0.0 };
        Some((self.config.snipe_ms / 1000.0).max(budget))
    }

    /// Why RULE_SNIPE_MS's reads are held now ("" when they may go): the main key cooling (they never go through a spare), or
    /// its budget left this minute down to SNIPE_RESERVE.
    pub fn snipe_held(&self) -> &'static str {
        if self.api.key_cooling(0) > 0.0 {
            "主用 Key 限流冷却中，暂停"
        } else if self.key_left().is_some_and(|left| left < SNIPE_RESERVE) {
            "这把 Key 这一分钟剩的额度太少，暂停"
        } else {
            ""
        }
    }

    /// Whether window ``w`` is in its sniping seconds: SNIPE_FROM_MS to SNIPE_UNTIL_MS after its makers' moment, its market
    /// open for matching.
    pub fn in_snipe(&self, w: &Win, now: i64) -> bool {
        let at = self.moment(w);
        at != 0 && SNIPE_FROM_MS <= now - at && now - at < SNIPE_UNTIL_MS && w.market.is_some() && w.open_ms != 0
    }

    /// What is left of the main key's budget this minute as its own last answer stated it (ratelimit-remaining) — never a
    /// spare's answer; None: not stated.
    pub fn key_left(&self) -> Option<i64> {
        self.api.key_budget(0).map(|(_, left)| left)
    }

    /// ``take`` within the USDT at hand, the day's cap and the loss stop's money left, whole shares.
    pub fn clamp(&self, take: Decimal, limit: Decimal, now: i64) -> Decimal {
        let mut take = take;
        if let Some(usd_left) = self.usd(None) {
            if limit > Decimal::ZERO {
                take = take.min((crate::rules::f64_dec(usd_left.max(0.0)) / limit).floor());
            }
        }
        if self.settings.max_day_usd != 0.0 && limit > Decimal::ZERO {
            let left = self.settings.max_day_usd - self.spent_today(now, &self.settings.mode);
            take = take.min(crate::rules::f64_dec(left.max(0.0)) / limit);
        }
        if let (Some(left), true) = (self.risk_left(None), limit > Decimal::ZERO) {
            take = take.min(crate::rules::f64_dec(left.max(0.0)) / limit);
        }
        take.floor().max(Decimal::ZERO)
    }

    /// The windows of the enabled rules from now to a day on; a window of a rule switched off is dropped, and so is one this
    /// close to its start (or, for a rule that buys in its course too, to its end). Old finished records removed.
    pub fn plan(&mut self, now: i64) {
        // the holiday calendar running out: told once a day for its last CALENDAR_WARN_DAYS (then no real order goes out)
        if let (Some(left), Some(last)) = (self.calendar_left(now), self.cal_last) {
            let today = day_of(now);
            if left <= CALENDAR_WARN_DAYS && self.cal_told != today && self.settings.mode == "on" {
                self.cal_told = today;
                self.alarm(&if left == 0 {
                    format!("⛔ 规则吃单：{}", self.calendar_why(now))
                } else {
                    format!(
                        "⚠️ 规则吃单：CME 休市日历只排到 {last}（还剩 {left} 天），到期后不再下单。{}",
                        super::CALENDAR_ADD
                    )
                });
            }
        }
        // a holiday evening ahead: its break windows are left out (rules::windows), said once — each minute looked for
        if self.settings.mode != "off" && now >= self.holiday_next_ms {
            self.holiday_next_ms = now + 60_000;
            let ahead = crate::rules::holiday_evenings(&self.settings, now, now + HORIZON_MS);
            if let Some(last) = ahead.last().map(|e| e.0).filter(|at| *at > self.holiday_told) {
                self.holiday_told = last;
                self.notify(&format!(
                    "📅 规则吃单：{}是 CME 节假日的晚上，这几场不买（那时市场早已停盘，平常晚上的规律用不上）",
                    crate::rules::holiday_text(&ahead)
                ));
            }
        }
        self.stock_day(now);
        let mut want: IndexMap<String, (&'static str, i64)> = IndexMap::new();
        if self.settings.mode != "off" {
            for rule in RULES.iter() {
                let course = self.live_cents(rule) > 0;
                if live_rule(&self.settings, rule) || course {
                    let back = if course { rule.spec().window_ms() - 1 } else { -stop_of(rule) };
                    // (a US stock rule's windows: minutes ahead, not a day — a thousand of them a day, each found and its book
                    // subscribed only for its last minutes)
                    let ahead = if rule.stock() { super::stock::STOCK_PLAN_MS } else { HORIZON_MS };
                    for start in windows(rule, now - back, now + ahead) {
                        // (a 黄金休市 4 档 window set to 0 of its own, nothing in its course: not followed)
                        if !self.over_at(rule, start, now) && (course || live_rule_at(&self.settings, rule, start)) {
                            want.insert(crate::rules::track_key(rule, start), (rule.key, start));
                        }
                    }
                }
            }
        }
        let gone: Vec<String> = self.track.keys().filter(|s| !want.contains_key(*s)).cloned().collect();
        for slug in gone {
            let Some(w) = self.track.shift_remove(&slug) else { continue };
            let (mid, start, kept) = {
                let b = w.borrow();
                (b.mid(), b.start, b.kept)
            };
            if let Some(mid) = mid {
                self.let_go_market(&mid);
            }
            // (a US stock window let go by the settings ahead of its last moment, its signal set: said on the signal's record)
            if w.borrow().rule().stock() && start - now > super::stock::STOCK_STOP_MS {
                self.stock_left(&slug, "看盘口前设置改了（股票、时段或开关），不再跟这一场");
            }
            self.stock_out(&slug, &w); // (a US stock window: its speed record, on its signal's record)
            if start - now <= STOP_MS && !kept {
                self.keep_watch(&slug, &w);
            }
        }
        for (slug, (key, start)) in want {
            if self.track.contains_key(&slug) {
                continue;
            }
            let w = self.new_win(key, start);
            // (its pre-sending over before a restart, or before a setting took it off: over still)
            w.borrow_mut().presend_over = self.record(&slug, Some("on")).is_some_and(|r| r.t("presend_over"));
            let kept = self.record(&slug, None).and_then(|r| r.obj("seen")).cloned();
            if let Some(kept) = kept.filter(|k| k.t("open")) {
                let mut seen = crate::rules::watch_default();
                for (k, v) in seen.iter_mut() {
                    if let Some(x) = kept.get(k) {
                        *v = x.clone();
                    }
                }
                w.borrow_mut().seen = Some(seen);
            }
            self.track.insert(slug, w);
        }
        let old: Vec<String> = self
            .recs
            .iter()
            .filter(|(_, r)| {
                r.i("start_ms") < now - KEEP_DAYS * DAY_MS && !in_flight(r) && (!r.none("pnl") || filled(r) <= crate::util::DUST)
            })
            .map(|(k, _)| k.clone())
            .collect();
        if !old.is_empty() {
            let keys: Vec<String> = old.iter().map(|k| format!("{PREFIX}{k}")).collect();
            self.store.delete_keys(&keys);
            for k in old {
                self.recs.shift_remove(&k);
            }
        }
        // the order tests' records (test:<hash>) and the trials' (trial:<at>) go the same way, KEEP_DAYS after the test
        for prefix in ["test:", "trial:"] {
            let tests: Vec<String> = self
                .store
                .items(prefix)
                .filter(|(_, v)| v.get("at").and_then(Value::as_i64).is_some_and(|at| at > 0 && at < now - KEEP_DAYS * DAY_MS))
                .map(|(k, _)| k.clone())
                .collect();
            if !tests.is_empty() {
                self.store.delete_keys(&tests);
            }
        }
    }
}

// --- the steps that wait -------------------------------------------------------------------------------------------------
/// Real orders' readiness: the sign-in, the Predict account checked on-chain (its key must be the account's owner).
pub async fn prepare(me: &Me) {
    let (api, wallet, chain, has_key) = {
        let t = me.borrow();
        (t.api.clone(), t.wallet.clone(), t.chain.clone(), !t.config.api_key.is_empty())
    };
    let Some(wallet) = wallet else { return };
    match api.renew_auth().await {
        Ok(()) => {
            let mut t = me.borrow_mut();
            t.ready_error.clear();
            t.ready_ms = t.now();
        }
        Err(e) if api.usable() => {
            // a renewal ahead of the token's end that failed: the token in hand is good a while yet (an order uses it as it
            // is) — nothing held up; the readiness loop tries again within READY_RETRY_MS, long before it runs out
            let mut t = me.borrow_mut();
            t.ready_error.clear();
            crate::warn!("规则吃单：登录提前续期没成（{}），手上的登录还能用：稍后再续", clean(&e));
        }
        Err(e) => {
            let mut t = me.borrow_mut();
            t.ready_error = clean(&e);
            if matches!(e.status(), 401 | 403) && !has_key {
                t.ready_error += "（可能需要 PREDICT_API_KEY）";
            }
        }
    }
    let (Some(chain), false) = (chain, wallet.predict_account.is_empty()) else { return };
    match chain.account_owner(&wallet.predict_account).await {
        Err(e) => {
            let mut t = me.borrow_mut();
            if !t.account_checked {
                t.account_error = format!("无法在链上核对 PREDICT_ACCOUNT 的控制钥匙：{}", clean(&e));
            }
        }
        Ok(owner) => {
            let mut t = me.borrow_mut();
            let zero = owner.trim_start_matches("0x").chars().all(|c| c == '0');
            t.account_error = if zero {
                "链上没有这个 Predict 账户的签名记录：地址填错，或账户还没在链上激活（先在网站交易一次）".into()
            } else if owner.to_lowercase() != wallet.signer.to_lowercase() {
                "PREDICT_PRIVATE_KEY 不是 PREDICT_ACCOUNT 这个 Predict 账户的控制钥匙：请导出该账户的 Privy 钱包私钥".into()
            } else {
                String::new()
            };
            t.account_checked = t.account_error.is_empty();
        }
    }
}

pub async fn refresh_balance(me: &Me) {
    let Some(chain) = me.borrow().chain.clone() else { return };
    let asked = me.borrow().now();
    let (usdt, bnb) = tokio::join!(chain.usdt_balance(), chain.bnb_balance());
    let mut t = me.borrow_mut();
    // (the BNB is only shown: its read failing says nothing of the USDT's, which sizes the orders)
    if let Ok(b) = bnb {
        t.bnb = Some(b);
    }
    match usdt {
        Ok(u) => {
            t.usdt = Some(u);
            t.balance_ms = t.now();
            t.balance_asked_ms = asked;
            t.balance_error.clear();
            t.balance_fails = 0;
            t.balance_retry_ms = 0;
        }
        Err(e) => {
            // (the balance read before kept, its time with it; tried again 15 s on, then 30, then every minute)
            t.balance_error = clean(&e);
            t.balance_fails = t.balance_fails.saturating_add(1);
            let wait = (BALANCE_RETRY_MS << (t.balance_fails - 1).min(8)).min(BALANCE_RETRY_MAX_MS);
            t.balance_retry_ms = t.now() + wait;
        }
    }
}

/// A balance read due now: the last one ``every`` ms old (or none yet), and no failed read's backoff in the way.
pub fn balance_due(t: &Taker, now: i64, every: i64) -> bool {
    now - t.balance_ms >= every && now >= t.balance_retry_ms
}

/// Signed in, checked, the balance read — and kept so.
pub async fn ready_loop(me: Me) {
    let stop = me.borrow().stop.clone();
    while !stop.is_set() {
        let (on, now, retry) = {
            let t = me.borrow();
            let now = t.now();
            let on = t.settings.mode == "on" && t.wallet.is_some();
            let retry = (!t.ready() || !t.api.fresh()) && now - t.ready_ms >= if t.ready_ms != 0 { READY_RETRY_MS } else { 0 };
            (on, now, retry)
        };
        if on {
            if retry {
                me.borrow_mut().ready_ms = now;
                prepare(&me).await;
            }
            let due = {
                let t = me.borrow();
                let every = if t.busy_in(now).is_some_and(|b| b <= WARM_MS) { BALANCE_BUSY_MS } else { BALANCE_IDLE_MS };
                balance_due(&t, now, every)
            };
            if due {
                refresh_balance(&me).await;
            }
        }
        let _ = stop.wait_for(2.0).await;
    }
}

/// ready_loop() of a taker still there.
async fn ready_task(me: Weak<RefCell<Taker>>) {
    if let Some(me) = me.upgrade() {
        ready_loop(me).await;
    }
}

pub async fn lag_loop(me: Weak<RefCell<Taker>>) {
    loop {
        let began = mono();
        sleep(LAG_EVERY_S).await;
        let lag = ((mono() - began - LAG_EVERY_S) * 1000.0).max(0.0);
        let Some(me) = me.upgrade() else { return };
        if let Ok(mut t) = me.try_borrow_mut() {
            t.loop_lags.push_back(lag);
            while t.loop_lags.len() > (60.0 / LAG_EVERY_S) as usize {
                t.loop_lags.pop_front();
            }
        }
    }
}

/// The service: the push connections, the readiness, the turns; at a stop the orders on their way given their answers, the
/// resting ones withdrawn, the store written.
pub async fn run(me: Me) {
    let (stream, index, stop) = {
        let t = me.borrow();
        (t.stream.clone(), t.index.clone(), t.stop.clone())
    };
    let weak = Rc::downgrade(&me);
    let mut side = vec![
        Side::start("盘口推送", {
            let stream = stream.clone();
            move || stream.clone().run()
        }),
        Side::start("主循环延迟测量", {
            let me = weak.clone();
            move || lag_loop(me.clone())
        }),
        Side::start("登录、账户和余额", {
            let me = weak.clone();
            move || ready_task(me.clone())
        }),
        Side::start("REST 核对", {
            let me = weak.clone();
            move || verify_loop(me.clone())
        }),
        Side::start("美股", move || super::stock::stock_loop(weak.clone())),
    ];
    if let Some(index) = index.clone() {
        side.push(Side::start("币安行情", move || index.clone().run()));
    }
    {
        let mut t = me.borrow_mut();
        t.running = true;
        t.started_ms = t.now();
    }
    while !stop.is_set() {
        turn(&me).await;
        super::watch::mind(&me, &mut side);
        super::watch::back_up(&me);
        super::watch::mind_claims(&me);
        me.borrow_mut().empty_journal();
        rest(&me).await;
    }
    me.borrow_mut().running = false;
    {
        // the reads first (the sniping bursts, the check reads, the connections kept warm): nothing is read for an order
        // any more — the orders on their way waited for below
        let mut t = me.borrow_mut();
        let reads: Vec<JoinHandle<()>> = t.sniping.drain(..).collect();
        for task in reads.into_iter().chain(t.verifying.take()).chain(t.warming.take()).chain(t.prewarming.take()) {
            task.abort();
        }
    }
    let pending: Vec<JoinHandle<()>> =
        std::mem::take(&mut me.borrow_mut().sends).into_iter().filter(|t| !t.is_finished()).collect();
    if !pending.is_empty() {
        // an order's answer still on its way: its record made whole (and its rest withdrawn: halted) before the process goes
        let _ =
            tokio::time::timeout(std::time::Duration::from_secs_f64(SEND_WAIT_S), futures_util::future::join_all(pending)).await;
    }
    super::orders::withdraw_at_stop(&me, LAST_WITHDRAW_S).await;
    let waiter = me.borrow().store.flush_waiter(10.0);
    let _ = crate::store::flush_async(waiter).await;
    if let Some(recorder) = me.borrow().recorder.clone() {
        recorder.flush(2.0);
    }
    stream.stop();
    if let Some(index) = index {
        index.stop();
    }
    let mut held = me.borrow_mut();
    let t = &mut *held;
    if let Some(feed) = t.presend_feed.take() {
        feed.close();
    }
    let sniping: Vec<JoinHandle<()>> = t.sniping.drain(..).collect();
    for task in side
        .into_iter()
        .map(|s| s.task)
        .chain(t.side_tasks.drain(..))
        .chain(t.warming.take())
        .chain(t.verifying.take())
        .chain(t.prewarming.take())
        .chain(sniping)
    {
        task.abort();
    }
}

pub fn rest_s(t: &Taker) -> f64 {
    let changed = !t.stream.changed.borrow().is_empty();
    if !changed {
        TICK_S
    } else if t.stream.arrivals.get() != t.looked {
        REST_SOON_S
    } else {
        REST_MIN_S
    }
}

pub async fn rest(me: &Me) {
    let (stream, wakeup, stop, wait) = {
        let t = me.borrow();
        (t.stream.clone(), t.wakeup.clone(), t.stop.clone(), rest_s(&t))
    };
    stream.pushed.clear();
    if wakeup.is_set() {
        // (set while the turn ran — an order's first read is due: the next turn at once)
        wakeup.clear();
        tokio::task::yield_now().await;
        return;
    }
    tokio::select! {
        _ = stop.wait() => {}
        _ = stream.pushed.wait() => {}
        _ = wakeup.wait() => {}
        _ = sleep(wait) => {}
    }
    wakeup.clear();
}

/// The loop woken in ``seconds`` (an order's first read, FILL_READ_MS after its answer: not up to a tick later).
pub fn wake_in(me: &Me, seconds: f64) {
    let wakeup = me.borrow().wakeup.clone();
    spawn(async move {
        sleep(seconds).await;
        wakeup.set();
    });
}

/// A followed window's book just changed: that window is looked at now, in this very turn — its order signed and its request
/// started before anything else gets a turn. True when the change was taken (the loop need not wake).
pub fn on_change(me: &Me, mid: &str) -> bool {
    // (each window of the market: one rule's, and a momentum rule's beside it on the same market — by_market's first)
    let windows: Vec<(String, W)> = {
        let Ok(t) = me.try_borrow() else { return false };
        if !t.running || t.stop.is_set() || t.settings.mode == "off" {
            return false;
        }
        let Some(first) = t.by_market.get(mid).cloned() else { return false };
        let mut windows: Vec<(String, W)> = t.track.get(&first).map(|w| vec![(first.clone(), w.clone())]).unwrap_or_default();
        for (slug, w) in &t.track {
            if *slug != first && w.try_borrow().map(|b| b.mid().as_deref() == Some(mid)).unwrap_or(false) {
                windows.push((slug.clone(), w.clone()));
            }
        }
        windows
    };
    if windows.is_empty() {
        return false;
    }
    for (slug, w) in windows {
        {
            let Ok(mut b) = w.try_borrow_mut() else { continue };
            if b.busy {
                b.again = true; // looked at again the moment the look under way ends
                continue;
            }
        }
        // (the change is each window's to see: the look before took the market's mark and passed it on — Taker::take_mark)
        me.borrow_mut().first_ticks += 1;
        if let Some(task) = start_now(look_now(me.clone(), slug, w)) {
            me.borrow_mut().side_tasks.push(task);
            tidy(me);
        }
    }
    !me.borrow().stream.changed.borrow().contains(mid)
}

/// The side tasks that ended dropped from the list.
pub fn tidy(me: &Me) {
    if let Ok(mut t) = me.try_borrow_mut() {
        if t.side_tasks.len() > 64 {
            t.side_tasks.retain(|h| !h.is_finished());
        }
        if t.sends.len() > 64 {
            t.sends.retain(|h| !h.is_finished());
        }
    }
}

struct Busy(W);

impl Drop for Busy {
    fn drop(&mut self) {
        if let Ok(mut w) = self.0.try_borrow_mut() {
            w.busy = false;
        }
    }
}

/// A window's look, one at a time a window (another change while it runs: looked at again right after).
pub async fn look_now(me: Me, slug: String, w: W) {
    {
        let mut b = w.borrow_mut();
        if b.busy {
            b.again = true;
            return;
        }
        b.busy = true;
    }
    let _busy = Busy(w.clone());
    for _ in 0..5 {
        w.borrow_mut().again = false;
        if let Err(error) = super::look::look(&me, &slug, &w).await {
            let word = format!("读取失败：{}", clean(&error));
            w.borrow_mut().word = word.clone();
            me.borrow_mut().note(&format!("{slug}：{word}"));
        }
        super::look::note_miss(&me, &slug, &w);
        let again = w.borrow().again;
        let (stopped, same) = {
            let t = me.borrow();
            (t.stop.is_set(), t.track.get(&slug).is_some_and(|x| Rc::ptr_eq(x, &w)))
        };
        if !again || stopped || !same {
            break;
        }
    }
}

/// The last moment before its start a window of ``rule`` takes an order (ms): STOP_MS — a US stock rule's own, STOCK_STOP_MS.
pub fn stop_of(rule: &Rule) -> i64 {
    if rule.stock() {
        super::stock::STOCK_STOP_MS
    } else if rule.opening() {
        0 // (nothing of it goes out before the start: "before" is up to the start itself, its looks counting samples)
    } else {
        STOP_MS
    }
}

/// The part of its window's course (starting at ``start``) a rule that buys there may buy in, by the clock: from its first
/// moment to the one it is over at — LIVE_START_MS after the start to LIVE_STOP_MS before the end; an opening rule's: the start
/// itself (it is judged by no start line) to OPENING_UNTIL_MS after it.
pub fn course_of(rule: &Rule, start: i64) -> (i64, i64) {
    if rule.opening() {
        (start, start + OPENING_UNTIL_MS)
    } else {
        (start + LIVE_START_MS, rule.spec().end_of(start) - LIVE_STOP_MS)
    }
}

/// RULE_INDEX_HOLD_S: two of Binance's samples further apart than this (their own times) begin a window's run of one go again:
/// they come each second, and one missed is let pass.
pub const HOLD_GAP_MS: i64 = 2_500;
/// … and a run whose last sample is within this of the whole of it has held: Binance's own times are a hair off the second,
/// and the sample after would be a second more.
pub const HOLD_HAIR_MS: i64 = 250;

/// RULE_INDEX_HOLD_S: window ``b``'s run of one go — ``side`` said by each sample of Binance's without a break — carried on to
/// the sample at ``at`` (its own time: Taker::sample_at). Counted on Binance's clock alone: looks at one sample, however many
/// and for however long, add nothing. A sample of another side, or more than HOLD_GAP_MS after the one before, begins it
/// again. The ms still to hold of ``hold_ms`` (0: long enough).
pub fn hold_left(b: &mut Win, side: &'static str, at: i64, hold_ms: i64) -> i64 {
    if b.streak != side || b.streak_from == 0 || at - b.streak_seen > HOLD_GAP_MS {
        b.streak = side;
        b.streak_from = at;
        b.streak_seen = at;
    }
    b.streak_seen = b.streak_seen.max(at);
    still_to_hold(b, hold_ms)
}

/// The ms window ``b``'s run has still to hold of ``hold_ms`` as it stands (0: long enough — never on its first sample alone).
fn still_to_hold(b: &Win, hold_ms: i64) -> i64 {
    let left = hold_ms - (b.streak_seen - b.streak_from);
    if left <= HOLD_HAIR_MS && b.streak_seen > b.streak_from { 0 } else { left.max(0) }
}

/// A look that says no go: window ``b``'s run ends (RULE_INDEX_HOLD_S).
pub fn hold_break(b: &mut Win) {
    b.streak = "";
    b.streak_from = 0;
}

/// A look held back by RULE_INDEX_HOLD_S, in words.
pub fn hold_word(hold_s: f64, left: i64) -> String {
    format!("要连续 {} 秒都是这样才买（还差 {:.1} 秒）", g(hold_s), left as f64 / 1000.0)
}

/// The index of a card just moved (or the start line of its window was read): the window in its course is looked at as the
/// index comes. Not ``moved`` — a newer sample of the same prices —: only the windows whose run still has to hold are looked
/// at; a run that has held is carried on to it as a look would have (the same prices say the same) — or it would be a thing
/// of the past HOLD_GAP_MS after its last look, and the offer that shows then would wait the whole hold over again.
pub fn on_index(me: &Me, symbol: &str, at_ms: i64, moved: bool) {
    let mids = {
        let Ok(mut t) = me.try_borrow_mut() else { return };
        if !t.running || t.settings.mode == "off" {
            return;
        }
        let now = t.now();
        let hold_ms = t.settings.hold_ms();
        if !moved && hold_ms == 0 {
            return;
        }
        let mut hit: Vec<W> = vec![];
        let mut carried: Vec<(W, i64)> = vec![];
        let mut late = 0;
        for (slug, w) in &t.track {
            let b = w.borrow();
            if !moved && b.streak_from == 0 {
                continue;
            }
            let held = !moved && still_to_hold(&b, hold_ms) == 0;
            let rule = b.rule();
            // (a follow rule's window before its start, in its seconds: its side moves with the index as well)
            let course = t.phase(&b, now) == "live";
            if b.market.is_none()
                || rule.spec().symbol != symbol
                || !(course || t.follow_ahead(&b, now) || t.hedge_ahead(&b, now) || t.opening_ahead(&b, now))
                || now < b.look_ms
                || !t.finished(slug, rule, course).is_empty()
            {
                continue;
            }
            if at_ms != 0 && now - at_ms > INDEX_FRESH_MS {
                late += u64::from(!held);
                continue;
            }
            if held {
                carried.push((w.clone(), t.sample_at(rule)));
                continue;
            }
            hit.push(w.clone());
        }
        for (w, at) in carried {
            // (what hold_left does with a sample of the run's own side: one further off than the gap is left to the next look,
            // which begins the run again)
            let mut b = w.borrow_mut();
            if at - b.streak_seen <= HOLD_GAP_MS {
                b.streak_seen = b.streak_seen.max(at);
            }
        }
        t.index_late += late;
        if hit.is_empty() || (t.settings.mode == "on" && !t.block(0.0, None).is_empty()) || t.cooling() > 0.0 {
            return;
        }
        let warm = if !t.fast { t.pace(now) } else { false };
        let wall = now_ms();
        let mids: Vec<String> = hit
            .iter()
            .filter_map(|w| {
                let mut b = w.borrow_mut();
                b.indexed = wall;
                b.mid()
            })
            .collect();
        t.index_looks += 1;
        drop(t);
        if warm {
            start_warm(me);
        }
        mids
    };
    let stream = me.borrow().stream.clone();
    stream.nudge(&mids);
}

pub fn start_warm(me: &Me) {
    let task = spawn(warm(me.clone()));
    me.borrow_mut().warming = Some(task);
}

/// One tick's work: the plan, the pace, the looks that are due, a REST read beside the pushes, the orders signed
/// beforehand, the follow-ups and the results.
pub async fn turn(me: &Me) {
    let (order, warm, planned) = {
        let mut t = me.borrow_mut();
        t.ticks += 1;
        t.mind_clock();
        t.check_loss_stop("");
        let now = t.now();
        t.feed_upkeep(now);
        t.watch_troubles(now);
        t.follow_marks(now);
        t.openings(now);
        let planned = now - t.planned_ms >= PLAN_EVERY_MS;
        if planned {
            t.plan(now);
            t.planned_ms = now;
        }
        let warm = t.pace(now);
        let markets: HashSet<String> = t.by_market.keys().cloned().collect();
        t.stream.changed.borrow_mut().retain(|m| markets.contains(m));
        if t.settings.mode == "off" || t.cooling() > 0.0 {
            t.stream.changed.borrow_mut().clear();
            for w in t.track.values() {
                let mut b = w.borrow_mut();
                b.changed = false;
                b.indexed = 0;
                b.freed = 0;
            }
        }
        let mut order: Vec<(String, W)> = vec![];
        if t.settings.mode != "off" {
            let changed: HashSet<String> = t.stream.changed.borrow().clone();
            t.looked = t.stream.arrivals.get();
            order = t.track.iter().map(|(s, w)| (s.clone(), w.clone())).collect();
            order.sort_by_key(|(_, w)| {
                let b = w.borrow();
                (b.mid().map(|m| !changed.contains(&m)).unwrap_or(true), b.start)
            });
        }
        (order, warm, planned)
    };
    if warm {
        start_warm(me);
    }
    if planned {
        read_approvals(me);
    }
    let off = me.borrow().settings.mode == "off";
    if !off {
        for (slug, w) in order {
            let (stopped, cooling, same) = {
                let t = me.borrow();
                (t.stop.is_set(), t.cooling() > 0.0, t.track.get(&slug).is_some_and(|x| Rc::ptr_eq(x, &w)))
            };
            if stopped || cooling {
                break;
            }
            if w.borrow().busy || !same {
                continue;
            }
            look_now(me.clone(), slug, w).await;
        }
        if me.borrow().fast {
            verify_tick(me);
        }
        let now = me.borrow().now();
        keep_warm(me, now);
        course_reads(me, now);
        preopen_tick(me, now);
        super::look::presign(&mut me.borrow_mut(), now);
    }
    {
        let t = me.borrow();
        let ids: std::collections::BTreeSet<String> = t.by_market.keys().cloned().collect();
        t.stream.want(&ids);
    }
    super::orders::follow(me).await;
    super::orders::executions(me).await;
    super::orders::settle(me).await;
    super::journal::check_let_go(me);
    tidy(me);
}

/// An offer at the rule's price in hand on a market whose matching has not been seen open: its status asked every rush_pace()
/// seconds for STATUS_RUSH_MS; the moment it says OPEN the window is looked at.
pub fn rush(t: &mut Taker, me: &Me, slug: &str, w: &W) {
    if t.settings.mode != "on" {
        return;
    }
    let mut b = w.borrow_mut();
    if Taker::rushing(&b) || b.rush_reads >= RUSH_READS_MAX {
        return;
    }
    b.rush_wall = now_ms();
    let task = spawn(rush_run(me.clone(), slug.to_string(), w.clone()));
    b.rush_task = Some(task);
}

async fn rush_run(me: Me, slug: String, w: W) {
    // (a task of its own: it begins once the look that started it has let go)
    let began = mono();
    loop {
        let (mid, pace) = {
            let t = me.borrow();
            let b = w.borrow();
            let same = t.track.get(&slug).is_some_and(|x| Rc::ptr_eq(x, &w));
            if b.open_ms != 0
                || !b.offer
                || !same
                || b.market.is_none()
                || t.stop.is_set()
                || t.settings.mode != "on"
                || mono() - began >= STATUS_RUSH_MS as f64 / 1000.0
                || b.rush_reads >= RUSH_READS_MAX
            {
                return;
            }
            (b.mid().unwrap_or_default(), t.rush_pace())
        };
        let asked = mono();
        let cooling = me.borrow().cooling() > 0.0;
        if !cooling {
            let api = {
                let mut t = me.borrow_mut();
                t.reads += 1;
                t.status_reads += 1;
                w.borrow_mut().rush_reads += 1;
                t.api.clone()
            };
            match api.market(&mid, true).await {
                Err(e) => w.borrow_mut().rush_error = clean(&e),
                Ok(market) => {
                    let opened = {
                        let mut t = me.borrow_mut();
                        let same = t.track.get(&slug).is_some_and(|x| Rc::ptr_eq(x, &w));
                        let mut b = w.borrow_mut();
                        if !same || b.market.is_none() {
                            return;
                        }
                        let open = status_open(&market);
                        let Some(market) = read_again(b.market.as_ref(), market) else {
                            t.find_again(&mut b);
                            return;
                        };
                        b.market = Some(market);
                        if open {
                            if b.open_ms == 0 {
                                b.open_ms = t.now();
                                b.open_wall = now_ms();
                                let at = b.open_ms;
                                let seen = b.watch();
                                if seen.i("open_ms") == 0 {
                                    seen.insert("open_ms".into(), json!(at));
                                }
                            }
                        }
                        open
                    };
                    if opened {
                        let stream = me.borrow().stream.clone();
                        stream.nudge(&[mid]); // looked at now: the offer in hand is bought
                        return;
                    }
                }
            }
        }
        sleep((pace - (mono() - asked)).max(0.0)).await;
    }
}

/// Ready before an offer shows: every window not yet found looked for at the next tick, a market not yet seen open for matching
/// read once more, and — real orders — the sign-in, the exchange allowances and the balance in hand.
pub async fn warm(me: Me) {
    if let Err(error) = warm_inner(&me).await {
        me.borrow_mut().note(&format!("每秒检查的准备没做完：{}", clean(&error)));
    }
}

async fn warm_inner(me: &Me) -> Res<()> {
    let windows: Vec<(String, W)> = {
        let t = me.borrow();
        let now = t.now();
        for w in t.track.values() {
            let mut b = w.borrow_mut();
            if b.market.is_none() && b.probe_ms <= now {
                b.probe_ms = 0;
            }
        }
        if t.cooling() > 0.0 {
            return Ok(());
        }
        let mut list: Vec<(String, W)> = t.track.iter().map(|(s, w)| (s.clone(), w.clone())).collect();
        list.sort_by_key(|(_, w)| w.borrow().start);
        list
    };
    for (slug, w) in windows {
        let (mid, api, seen_open) = {
            let t = me.borrow();
            let b = w.borrow();
            if b.market.is_none() || t.stop.is_set() || !t.track.contains_key(&slug) {
                continue;
            }
            if b.open_ms != 0 && !t.status_old(&b, t.now()) {
                continue;
            }
            (b.mid().unwrap_or_default(), t.api.clone(), b.open_ms != 0)
        };
        let now = {
            let mut t = me.borrow_mut();
            t.reads += 1;
            t.now()
        };
        let market = match api.market(&mid, false).await {
            Ok(market) => market,
            Err(_) if seen_open => continue, // (open as far as anyone knows: the next warm-up asks again)
            Err(error) => return Err(error),
        };
        let mut b = w.borrow_mut();
        if b.market.is_none() {
            continue; // (let go meanwhile)
        }
        let open = status_open(&market);
        let status = market.s("tradingStatus");
        let Some(market) = read_again(b.market.as_ref(), market) else {
            me.borrow_mut().find_again(&mut b);
            continue;
        };
        b.market = Some(market);
        b.status_ms = now;
        if seen_open {
            if !open && !status.is_empty() {
                // (as a market not opened yet: asked at the rush's pace once an offer shows, bought on when it is open again)
                (b.open_ms, b.rushed, b.rush_reads) = (0, false, 0);
                drop(b);
                me.borrow_mut().note(&format!("{slug}：撮合开过，现在又停了（{status}），等它再开"));
            }
            continue;
        }
        if open {
            b.open_ms = now;
            b.open_wall = now_ms();
            let seen = b.watch();
            if seen.i("open_ms") == 0 {
                seen.insert("open_ms".into(), json!(now));
            }
        }
    }
    let (api, chain, exchanges) = {
        let t = me.borrow();
        if t.settings.mode != "on" || !t.block(0.0, None).is_empty() {
            return Ok(());
        }
        let exchanges: std::collections::BTreeSet<&'static str> = t
            .track
            .values()
            .filter_map(|w| w.borrow().market.as_ref().map(|m| parse_market(m, t.config.fee_bps).exchange()))
            .collect();
        (t.api.clone(), t.chain.clone(), exchanges)
    };
    api.renew_auth().await?; // (a busy stretch begun with a token good for all of it)
    if let Some(chain) = chain {
        for exchange in exchanges {
            let got = chain.allowance(exchange).await?;
            let mut t = me.borrow_mut();
            let now = t.now();
            t.allowance.insert(exchange.to_string(), (now, got));
        }
    }
    let due = {
        let t = me.borrow();
        balance_due(&t, t.now(), BALANCE_BUSY_MS)
    };
    if due {
        refresh_balance(me).await;
    }
    Ok(())
}

/// RULE_SNIPE_MS: the windows in their sniping seconds — just after their makers' moment, where the offers show — read over
/// REST one after another every snipe_every(), up to SNIPE_PARALLEL reads on their way at once, beside the pushes: whichever
/// brings the offer first, the order goes out on it (a read's book is looked at on the spot, as a push's is). Never while the
/// key's own budget left this minute is under SNIPE_RESERVE. True when a window is in those seconds (the pace of the other
/// reads leaves it be).
pub fn snipe_tick(me: &Me) -> bool {
    let mid = {
        let mut held = me.borrow_mut();
        let t = &mut *held;
        let Some(every) = t.snipe_every() else { return false };
        let now = t.now();
        let mut due: Vec<(f64, String, W)> = vec![];
        for (slug, w) in &t.track {
            let b = w.borrow();
            if !t.in_snipe(&b, now) || t.phase(&b, now) != "before" {
                continue;
            }
            let rule = b.rule();
            if !crate::rules::live_rule_at(&t.settings, rule, b.start) || !t.finished(slug, rule, false).is_empty() {
                continue;
            }
            due.push((b.rest_at.unwrap_or(0.0), slug.clone(), w.clone()));
        }
        if due.is_empty() {
            return false;
        }
        if !t.snipe_held().is_empty() {
            // (held — the main key cooling, its budget down to the reserve —: the windows read at the REST reads' own pace
            // meanwhile, as any other: verify_tick)
            return false;
        }
        t.sniping.retain(|task| !task.is_finished());
        let m = mono();
        if t.sniping.len() >= SNIPE_PARALLEL
            || m - t.snipe_at < every
            || (t.settings.mode == "on" && !t.block(0.0, None).is_empty())
        {
            return true;
        }
        // (the window read longest ago: two windows of the same moment take turns)
        due.sort_by(|a, b| a.0.partial_cmp(&b.0).unwrap_or(std::cmp::Ordering::Equal).then_with(|| a.1.cmp(&b.1)));
        let w = due[0].2.clone();
        w.borrow_mut().rest_at = Some(m);
        t.snipe_at = m;
        t.snipes += 1;
        w.borrow().mid().unwrap_or_default()
    };
    let task = spawn(snipe(me.clone(), mid));
    me.borrow_mut().sniping.push(task);
    true
}

/// The REST reads beside the pushes on a clock of their own (VERIFY_POLL_S) while the taker checks every second: a turn waits
/// for a push or for a second, so the reads of a quiet book — the one an offer is about to show on — went no faster than a
/// second, whatever RULE_VERIFY_MS asked.
pub async fn verify_loop(me: Weak<RefCell<Taker>>) {
    loop {
        let wait = {
            let Some(me) = me.upgrade() else { return };
            let fast = {
                let t = me.borrow();
                if t.stop.is_set() {
                    return;
                }
                t.fast && t.settings.mode != "off"
            };
            if fast {
                verify_tick(&me);
                VERIFY_POLL_S
            } else {
                0.25
            }
        };
        sleep(wait).await;
    }
}

/// The REST read beside the pushes (in the per-second stretches): one window's book at a time, the longest unread first, at most
/// every verify_every() (three a second by default) and a window not again within a second. At the makers' moment the reads are
/// that window's; a market not yet seen open for matching is asked its status instead. The pre-sent orders' turn and
/// RULE_SNIPE_MS's reads begin here too.
pub fn verify_tick(me: &Me) {
    super::presend::presend_tick(me); // (the orders first: the reads after them)
    let snipe_on = snipe_tick(me); // (its reads held: the windows in their sniping seconds are read here)
    let pick = {
        let t = me.borrow();
        if running(&t.verifying) {
            return;
        }
        let m = mono();
        let every = t.verify_every();
        if m - t.verify_at < every || t.cooling() > 0.0 || (t.settings.mode == "on" && !t.block(0.0, None).is_empty()) {
            return;
        }
        let now = t.now();
        let mut open_to: Vec<(String, W)> = vec![];
        for (slug, w) in &t.track {
            let b = w.borrow();
            if b.market.is_none() {
                continue;
            }
            let phase = t.phase(&b, now);
            if phase.is_empty() || now < b.look_ms || (snipe_on && phase == "before" && t.in_snipe(&b, now)) {
                continue; // (one in its sniping seconds is read at that pace: snipe_tick)
            }
            let rule = b.rule();
            if rule.stock() {
                continue; // (a US stock window's one look reads its book itself, a push missing: no reads beside them)
            }
            let on = if phase == "live" { t.live_cents(rule) > 0 } else { crate::rules::live_rule_at(&t.settings, rule, b.start) };
            if !on || !t.finished(slug, rule, phase == "live").is_empty() {
                continue;
            }
            // (a follow rule's window before its start: read only in its seconds, its premium pointing to a side — hours
            // before them its book is nothing it would buy)
            if rule.follow && phase == "before" && !(t.follow_ahead(&b, now) && !t.lean(slug, &b, now).side.is_empty()) {
                continue;
            }
            // (a momentum rule's window before its start: read only in its seconds, the quarter before gone its way)
            if rule.momentum && phase == "before" && !(t.hedge_ahead(&b, now) && t.hedge_why(&b, now).is_empty()) {
                continue;
            }
            drop(b);
            if phase == "live" && !t.live_guard(slug, rule, now).is_empty() {
                continue;
            }
            open_to.push((slug.clone(), w.clone()));
        }
        let hot: Vec<(String, W)> = open_to.iter().filter(|(_, w)| t.hot(&w.borrow(), now)).cloned().collect();
        let often = if hot.is_empty() { VERIFY_AGAIN_S.max(every) } else { every };
        let pool = if hot.is_empty() { &open_to } else { &hot };
        let due = pool
            .iter()
            .map(|(s, w)| (w.borrow().rest_at.unwrap_or(0.0), s.clone(), w.clone()))
            .filter(|(at, _, _)| m - at >= often)
            .min_by(|a, b| a.0.partial_cmp(&b.0).unwrap_or(std::cmp::Ordering::Equal).then_with(|| a.1.cmp(&b.1)));
        let Some((_, slug, w)) = due else { return };
        let status = {
            let b = w.borrow();
            let mid = b.mid().unwrap_or_default();
            !hot.is_empty() && b.open_ms == 0 && t.stream.alive() && t.stream.held(&mid).is_some()
        };
        (slug, w, status, m)
    };
    let (slug, w, status, m) = pick;
    w.borrow_mut().rest_at = Some(m);
    me.borrow_mut().verify_at = m;
    let task = if status {
        spawn(verify_status(me.clone(), slug, w))
    } else {
        let mid = w.borrow().mid().unwrap_or_default();
        spawn(verify(me.clone(), mid))
    };
    me.borrow_mut().verifying = Some(task);
}

/// Through every busy stretch a pooled connection to Predict is kept used within WARM_CONN_S (an order reuses only a connection
/// that fresh; on a cold one it waits for a TCP + TLS handshake): a book of the soonest window read and merged. Out of them,
/// while a window may still buy at any moment (its market open for matching, before its start or in its course, its price
/// set): a just-opened connection kept parked instead — no request, so nothing of the key's budget (11-25 17:22, 53 minutes
/// before a start, an offer's order waited 21 ms for a handshake).
pub fn keep_warm(me: &Me, now: i64) {
    let mid = {
        let t = me.borrow();
        if t.settings.mode != "on" || t.cooling() > 0.0 {
            return;
        }
        let http = crate::http::http();
        let many = t.conns_wanted(now);
        if many > 1 && http.pool_ready(&t.api.host, 443, WARM_CONN_S) < many && t.block(0.0, None).is_empty() {
            drop(t);
            park(me, many);
            return;
        }
        if running(&t.verifying) || http.pool_fresh(&t.api.host, 443).is_some_and(|f| f < WARM_CONN_S) {
            return;
        }
        if !t.block(0.0, None).is_empty() {
            return;
        }
        if t.busy_in(now) != Some(0) {
            drop(t);
            prewarm(me, now);
            return;
        }
        let soon = t
            .track
            .iter()
            .filter(|(_, w)| {
                let b = w.borrow();
                b.market.is_some() && !t.phase(&b, now).is_empty()
            })
            .min_by_key(|(s, w)| (w.borrow().start, (*s).clone()));
        let Some((_, w)) = soon else { return };
        let m = mono();
        w.borrow_mut().rest_at = Some(m);
        let mid = w.borrow().mid().unwrap_or_default();
        drop(t);
        me.borrow_mut().verify_at = m;
        mid
    };
    let task = spawn(verify(me.clone(), mid));
    me.borrow_mut().verifying = Some(task);
}

impl Taker {
    /// How many connections the orders about to go out one on another's heels want ready (WARM_CONNS, WARM_CONNS_MOST); 0 —
    /// none are due within WARM_AHEAD_MS.
    pub fn conns_wanted(&self, now: i64) -> usize {
        let soon = |at: i64| at - WARM_AHEAD_MS <= now && now < at;
        let (mut presend, mut stock) = (false, 0);
        for w in self.track.values() {
            let b = w.borrow();
            let rule = b.rule();
            if b.market.is_none() || b.open_ms == 0 || self.mode_of(rule) != "on" {
                continue;
            }
            if rule.stock() {
                // (those with a signal; until the signals are in, those that may have one)
                let may = |st: &Obj| !st.t("s_asked") && super::stock::stock_may(st, &self.settings.stock);
                let near = soon(b.start - self.settings.stock.at_ms);
                stock += usize::from(near && (!b.chosen.is_empty() || b.stock.as_ref().is_some_and(may)));
            } else if self.presend_every().is_some() && !b.presend_over && live_rule_at(&self.settings, rule, b.start) {
                let at = self.moment(&b);
                presend |= at != 0 && soon(at + self.presend_span().0);
            }
        }
        stock.max(if presend { WARM_CONNS } else { 0 }).min(WARM_CONNS_MOST)
    }
}

/// A just-opened connection to Predict parked for an order (PredictApi::prewarm), while a window may buy at any moment.
fn prewarm(me: &Me, now: i64) {
    {
        let t = me.borrow();
        let buyable = t.track.iter().any(|(slug, w)| {
            let b = w.borrow();
            let phase = t.phase(&b, now);
            let rule = b.rule();
            b.market.is_some()
                && b.open_ms != 0
                && !phase.is_empty()
                && (phase == "live" || t.settings.price_at(rule.key, b.start) > 0)
                && t.finished(slug, rule, phase == "live").is_empty()
        });
        if !buyable {
            return;
        }
    }
    park(me, 1);
}

/// ``count`` connections to Predict parked for orders, one such task at a time.
fn park(me: &Me, count: usize) {
    let mut t = me.borrow_mut();
    if running(&t.prewarming) {
        return;
    }
    let api = t.api.clone();
    t.prewarming = Some(spawn(async move {
        let _ = api.prewarm(WARM_CONN_S, count).await; // (none to be had now: the orders make their own, as before)
    }));
}

pub async fn verify_status(me: Me, slug: String, w: W) {
    let (api, mid, now) = {
        let mut t = me.borrow_mut();
        t.reads += 1;
        t.status_reads += 1;
        (t.api.clone(), w.borrow().mid().unwrap_or_default(), t.now())
    };
    match api.market(&mid, false).await {
        Err(e) => me.borrow_mut().note(&format!("撮合状态没读到：{}", clean(&e))),
        Ok(market) => {
            let nudge = {
                let mut t = me.borrow_mut();
                let same = t.track.get(&slug).is_some_and(|x| Rc::ptr_eq(x, &w));
                let mut b = w.borrow_mut();
                if !same || b.market.is_none() {
                    return;
                }
                let open = status_open(&market);
                let Some(market) = read_again(b.market.as_ref(), market) else {
                    t.find_again(&mut b);
                    return;
                };
                b.market = Some(market);
                b.status_ms = now.max(b.status_ms);
                if open && b.open_ms == 0 {
                    b.open_ms = t.now();
                    b.open_wall = now_ms();
                    let at = b.open_ms;
                    let seen = b.watch();
                    if seen.i("open_ms") == 0 {
                        seen.insert("open_ms".into(), json!(at));
                    }
                    b.offer
                } else {
                    false
                }
            };
            if nudge {
                let stream = me.borrow().stream.clone();
                stream.nudge(&[mid]);
            }
        }
    }
}

pub async fn verify(me: Me, mid: String) {
    read_book(me, mid, false).await
}

/// RULE_SNIPE_MS's read: as verify, through the main key alone and outside the steady pace (PredictApi::orderbook_burst).
pub async fn snipe(me: Me, mid: String) {
    read_book(me, mid, true).await
}

async fn read_book(me: Me, mid: String, burst: bool) {
    let asked = mono();
    let api = {
        let mut t = me.borrow_mut();
        t.reads += 1;
        t.verifies += 1;
        t.api.clone()
    };
    let got = if burst { api.orderbook_burst(&mid).await } else { api.orderbook_stamped(&mid).await };
    match got {
        Err(e) => {
            let mut t = me.borrow_mut();
            t.verify_error = format!("{} {}", bj(t.now(), false), clean(&e));
        }
        Ok((bids, asks, stamp)) => {
            let stream = {
                let mut t = me.borrow_mut();
                t.verify_error.clear();
                push_cap_i(&mut t.verify_ms, ((mono() - asked) * 1000.0) as i64, 120);
                t.stream.clone()
            };
            if stream.merge(&mid, bids, asks, asked, stamp) {
                me.borrow_mut().verify_diffs += 1;
            }
        }
    }
}

fn push_cap_i(q: &mut VecDeque<i64>, v: i64, cap: usize) {
    q.push_back(v);
    while q.len() > cap {
        q.pop_front();
    }
}

/// The pre-break premium of the latest gold break begun (PREOPEN_*): read once it began, beside the looks — kept by day,
/// alarmed when low (Taker::note_preopen). Gold switched on, Binance's feed configured; again each PREOPEN_RETRY_MS while a
/// read fails, to PREOPEN_UNTIL_MS into the break.
pub fn preopen_tick(me: &Me, now: i64) {
    let (feed, start) = {
        let t = me.borrow();
        if t.settings.mode == "off" || !t.settings.on("gold") || running(&t.preopen_task) || now - t.preopen_tried < PREOPEN_RETRY_MS {
            return;
        }
        let (Some(feed), Some(rule)) = (t.index.clone(), crate::rules::rule_of("gold_shut")) else { return };
        let begun = windows(rule, now - PREOPEN_UNTIL_MS, now + 1)
            .into_iter()
            .rev()
            .find(|s| crate::config::shut_slot(*s) == Some(0) && *s + PREOPEN_AFTER_MS <= now);
        let Some(start) = begun else { return };
        if t.preopen.contains_key(&day_of(start)) {
            return;
        }
        (feed, start)
    };
    me.borrow_mut().preopen_tried = now;
    let m = me.clone();
    let task = spawn(async move {
        let symbol = crate::rules::rule_of("gold_shut").map(|r| r.spec().symbol).unwrap_or("XAUUSDT");
        if let Ok(closes) = feed.premium_closes(symbol, start - PREOPEN_MINUTES * 60_000, start).await {
            m.borrow_mut().note_preopen(start, &closes);
        }
    });
    me.borrow_mut().preopen_task = Some(task);
}

/// 盘中: the start line of a window in (or entering) its course read once its minute is over, and Predict's own start price
/// asked for every STRIKE_EVERY_MS through the course's first minutes — beside the looks, never in their way.
pub fn course_reads(me: &Me, now: i64) {
    let t = me.borrow();
    let Some(index) = t.index.clone() else { return };
    let mut jobs: Vec<(String, W, bool, bool)> = vec![];
    let mut before_jobs: Vec<(W, i64)> = vec![];
    for (slug, w) in &t.track {
        let b = w.borrow();
        let rule = b.rule();
        // (a momentum rule's window: the start line of the quarter before it, from its seconds' coming on)
        if rule.momentum
            && b.market.is_some()
            && (live_rule_at(&t.settings, rule, b.start) || t.live_cents(rule) > 0)
            && b.start - HEDGE_FROM_MS - WARM_MS <= now
            && now < b.start + HEDGE_UNTIL_MS
            && !running(&b.candle_task)
        {
            let before = b.start - rule.spec().window_ms();
            if index.close_of(rule.spec().symbol, before).is_none() {
                before_jobs.push((w.clone(), before));
                continue;
            }
        }
        // (an opening rule's window is judged by no start line)
        if t.live_cents(rule) <= 0 || rule.opening() || b.market.is_none() || !(b.start <= now && now < b.end()) {
            continue;
        }
        let candle = index.close_of(rule.spec().symbol, b.start).is_none() && !running(&b.candle_task);
        let strike = b.strike.is_none()
            && now - b.start < STRIKE_FOR_MS
            && now - b.strike_ms >= STRIKE_EVERY_MS
            && !running(&b.strike_task)
            && t.cooling() <= 0.0;
        if candle || strike {
            jobs.push((slug.clone(), w.clone(), candle, strike));
        }
    }
    drop(t);
    for (w, before) in before_jobs {
        let symbol = w.borrow().rule().spec().symbol;
        let feed = index.clone();
        let task = spawn(async move {
            feed.ensure_start(symbol, before, now).await;
        });
        w.borrow_mut().candle_task = Some(task);
    }
    for (slug, w, candle, strike) in jobs {
        let (symbol, start) = {
            let b = w.borrow();
            (b.rule().spec().symbol, b.start)
        };
        if candle {
            let feed = index.clone();
            let task = spawn(async move {
                feed.ensure_start(symbol, start, now).await;
            });
            w.borrow_mut().candle_task = Some(task);
        }
        if strike {
            w.borrow_mut().strike_ms = now;
            let task = spawn(read_strike(me.clone(), slug, w.clone()));
            w.borrow_mut().strike_task = Some(task);
        }
    }
}

/// The account's USDT allowance for an exchange, read on-chain.
pub async fn read_allowance(me: &Me, exchange: &str) -> Res<(i64, u128)> {
    let Some(chain) = me.borrow().chain.clone() else { return Err(crate::util::RemoteError::new("没有链上节点")) };
    let got = chain.allowance(exchange).await?;
    let mut t = me.borrow_mut();
    let pair = (t.now(), got);
    t.allowance.insert(exchange.to_string(), pair);
    Ok(pair)
}

pub async fn read_allowance_quietly(me: Me, exchange: &'static str) {
    if let Err(e) = read_allowance(&me, exchange).await {
        me.borrow_mut().note(&format!("交易所授权额度没读到（沿用上一次的）：{}", clean(&e)));
    }
}

/// The exchanges the windows' real orders go to (Taker::needs), each plan's time: one not asked yet what the account approved it
/// for is asked now — the day before its first window, not in its last minute —, one short of an order (Taker::approval_texts)
/// again until it is not: approved meanwhile, the orders go out and its alarm ends by themselves.
fn read_approvals(me: &Me) {
    let due: Vec<&'static str> = {
        let t = me.borrow();
        if t.chain.is_none() || running(&t.allowance_task) {
            return;
        }
        let wanted = t.needs();
        wanted.iter().filter(|(e, o)| t.allowance.get(**e).is_none_or(|(_, a)| *a < crate::wallet::to_wei(o.usd))).map(|(e, _)| *e).collect()
    };
    if due.is_empty() {
        return;
    }
    let of = me.clone();
    me.borrow_mut().allowance_task = Some(spawn(async move {
        for exchange in due {
            read_allowance_quietly(of.clone(), exchange).await;
        }
    }));
}

pub async fn read_strike(me: Me, slug: String, w: W) {
    let (api, mid) = {
        let mut t = me.borrow_mut();
        t.reads += 1;
        (t.api.clone(), w.borrow().mid().unwrap_or_default())
    };
    let Ok(market) = api.market(&mid, false).await else { return };
    let symbol = {
        let t = me.borrow();
        if !t.track.get(&slug).is_some_and(|x| Rc::ptr_eq(x, &w)) {
            return;
        }
        let mut b = w.borrow_mut();
        b.strike = market_start_price(&market);
        if b.strike.is_none() || t.index.is_none() {
            return;
        }
        b.rule().spec().symbol
    };
    on_index(&me, symbol, 0, true);
}

/// A record's mark ``before`` ms before its window's start (follow_marks), None without one.
pub fn follow_mark(rec: Option<&Obj>, before: i64) -> Option<&Value> {
    rec?.obj("lean")?.get("marks")?.as_array()?.iter().find(|m| m.get("before").and_then(Value::as_i64) == Some(before))
}

/// A follow record's review ("lean": its marks, the first side chosen), made empty when it has none.
pub fn lean_of(rec: &mut Obj) -> &mut serde_json::Map<String, Value> {
    if !matches!(rec.get("lean"), Some(Value::Object(_))) {
        rec.insert("lean".into(), json!({}));
    }
    match rec.get_mut("lean") {
        Some(Value::Object(m)) => m,
        _ => unreachable!("lean made an object just above"),
    }
}

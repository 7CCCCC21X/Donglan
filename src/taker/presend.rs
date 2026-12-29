//! RULE_PRESEND_MS: orders sent before an offer shows. In a window's seconds after its makers' moment (RULE_PRESEND_FROM_S to
//! RULE_PRESEND_UNTIL_S), until an offer at the rule's price shows, a MARKET buy at the rule's price goes out every
//! RULE_PRESEND_MS: Predict holds each for its speed bump (250 ms on the gold markets — by the window of 12-09 06:30, 0.27 to
//! 0.30 s from an order's leaving to its matching; 150 ms from its taking to its fate in the trial of 12-04, on a BTC
//! market), then matches it against the book as it stands by then, or cancels it — it never rests on the book: with nothing
//! on offer it buys nothing and costs nothing (the trial, 12-04). The one whose wait ends just after the makers' ladder shows
//! buys there, ahead of every order sent on seeing it (each of those waits out the same bump, after the push's delay).
//!
//! Never more than the rule's shares: each buys RULE_PRESEND_PART's part of them, and one goes out only while the window's
//! orders not known done — the pre-sent ones on their way among them, counted whole — and its fills leave room for it:
//! those on their way may all fill at once. With RULE_PRESEND_SHARES each buys that many instead (never more than the
//! rule's shares) and up to RULE_PRESEND_PART of them are on their way at once — the operator's choice: one order takes a
//! whole offer as it shows, the window then coming to more than its shares when several meet one large offer (12-23 07:00:
//! 686.8 for 300) — by RULE_PRESEND_OVER_SHARES at the most, as many again when that is not set; the pre-sending stops at
//! the first match, and the window's own order keeps to the rule's shares (look counts every order on its way). Each is
//! written down (the journal, the record) before it leaves, as a rule order is; its fate comes from the wallet's events
//! (none subscribed: none goes out). Not taken (nothing on offer): it is dropped from the record, counted there, and a
//! journal line says so (a restart does not look for it). Matched: the window's pre-sending ends, and the order is followed
//! as any other (its fills, their price). No event of it PRESEND_READ_MS on: read by its hash. Once an offer at the rule's
//! price shows, the window's own order (look) takes the rest, counting the pre-sent orders still on their way as bought.
use super::look::{Placed, Sending, answered_duplicate, expiry_for, sent_or_not};
use super::*;
use crate::predict::{outcome_for_side, parse_market, wei_units};
use crate::rules::{dec_f64, f64_dec, held, order_protocol, protocol_onto};
use crate::sync::start_now;
use crate::util::{DUST, g};
use crate::wallet::{MAX_SALT, build_order, limit_amounts, market_body, to_wei};
use sha2::{Digest, Sha256};

/// A window's next pre-sent order by the numbers (Taker::presend_sizes): the rule's shares and price, the dense orders'
/// own shares, the ceiling the window's orders and fills may come to, this one's shares, and the room left under the ceiling
/// by the window's orders not known done (counted whole) and its fills.
struct Sizes {
    shares: i64,
    limit: Decimal,
    dense: Decimal,
    ceiling: Decimal,
    slice: Decimal,
    room: Decimal,
}

impl Taker {
    /// The pre-sent orders' interval (s); None when they are off (RULE_PRESEND_MS 0).
    pub fn presend_every(&self) -> Option<f64> {
        let ms = self.settings.presend.ms;
        (ms > 0.0).then_some(ms / 1000.0)
    }

    /// RULE_PRESEND_FROM_S and RULE_PRESEND_UNTIL_S, in ms after the makers' moment.
    pub fn presend_span(&self) -> (i64, i64) {
        let p = &self.settings.presend;
        ((p.from_s * 1000.0).round() as i64, (p.until_s * 1000.0).round() as i64)
    }

    /// Where the pre-sent orders end, in ms after the makers' moment: RULE_PRESEND_TAIL_S, the sparse ones' end — without
    /// them RULE_PRESEND_UNTIL_S.
    pub fn presend_end(&self) -> i64 {
        let until = self.presend_span().1;
        until.max((self.settings.presend.tail_s * 1000.0).round() as i64)
    }

    /// Which of its pre-send seconds window ``w`` is in, its market open for matching: Some(false) — RULE_PRESEND_FROM_S to
    /// RULE_PRESEND_UNTIL_S after its makers' moment, an order every RULE_PRESEND_MS; Some(true) — from there to
    /// RULE_PRESEND_TAIL_S, the sparse ones, every RULE_PRESEND_TAIL_MS; None — neither.
    pub fn presend_phase(&self, w: &Win, now: i64) -> Option<bool> {
        let at = self.moment(w);
        let (from, until) = self.presend_span();
        if at == 0 || w.market.is_none() || w.open_ms == 0 || now - at < from || now - at >= self.presend_end() {
            return None;
        }
        Some(now - at >= until)
    }

    /// Whether window ``w`` is in its pre-send seconds (the sparse ones among them).
    pub fn in_presend(&self, w: &Win, now: i64) -> bool {
        self.presend_phase(w, now).is_some()
    }

    /// The pre-sent orders' interval (ms) in the dense seconds, or in the sparse ones (``tail``).
    pub fn presend_gap(&self, tail: bool) -> i64 {
        let p = &self.settings.presend;
        (if tail { p.tail_ms } else { p.ms }).round() as i64
    }

    /// Whether the wallet's events are wanted now: pre-sending on (real orders) and a window within PRESEND_FEED_LEAD_MS of its
    /// pre-send seconds or PRESEND_FEED_TAIL_MS past them — or a pre-sent order whose fate the events have yet to tell.
    pub fn presend_feed_wanted(&self, now: i64) -> bool {
        // (first: a pre-sent order on its way is told by them — pre-sending switched off meanwhile (RULE_PRESEND_MS 0, the bot's
        // /set) or the mode changed, its fate is what frees its shares)
        if !self.presend_live.is_empty() {
            return true;
        }
        if self.presend_every().is_none() || self.settings.mode != "on" {
            return false;
        }
        let (from, end) = (self.presend_span().0, self.presend_end());
        self.track.values().any(|w| {
            let b = w.borrow();
            let at = self.moment(&b);
            at != 0 && b.market.is_some() && at + from - PRESEND_FEED_LEAD_MS <= now && now < at + end + PRESEND_FEED_TAIL_MS
        })
    }

    /// Why no pre-sent order may go out now ("" when one may): the wallet's events not subscribed (an order's fate unknown
    /// would hold the window's shares), the main key cooling, its budget left this minute down to PRESEND_RESERVE.
    pub fn presend_why(&self) -> String {
        match &self.presend_feed {
            None => return "钱包事件推送还没连上（预发单买没买到靠它告诉）".into(),
            Some(feed) if !feed.ok() => {
                let state = feed.state.borrow().clone();
                return if state.is_empty() {
                    "钱包事件推送连接中".into()
                } else {
                    format!("钱包事件推送{state}，{} 秒后重连", PRESEND_FEED_RETRY_MS / 1000)
                };
            }
            _ => {}
        }
        if self.api.key_cooling(0) > 0.0 {
            return "主用 Key 限流冷却中".into();
        }
        if self.key_left().is_some_and(|left| left < PRESEND_RESERVE) {
            return "这把 Key 这一分钟剩的额度太少".into();
        }
        String::new()
    }

    /// The shares of one pre-sent order of a rule that buys ``shares`` a window at ``limit``: RULE_PRESEND_SHARES of them
    /// (never more than the rule's), or without it RULE_PRESEND_PART's part of them, whole — at least what makes Predict's least
    /// order (1 USDT).
    pub fn presend_slice(&self, shares: i64, limit: Decimal) -> Decimal {
        let p = &self.settings.presend;
        let part = if p.shares > 0 {
            Decimal::from(p.shares.min(shares))
        } else {
            (Decimal::from(shares) / Decimal::from(p.part.max(1))).floor()
        };
        let least = if limit > Decimal::ZERO { (Decimal::ONE / limit).ceil() } else { Decimal::ZERO };
        part.max(least)
    }

    /// presend_slice() for one of the sparse orders past RULE_PRESEND_UNTIL_S: RULE_PRESEND_TAIL_SHARES of the rule's
    /// ``shares`` (never more than them; a dollar's at the least) — none set: as the dense ones'.
    pub fn presend_tail_slice(&self, shares: i64, limit: Decimal) -> Decimal {
        let own = self.settings.presend.tail_shares;
        if own <= 0 {
            return self.presend_slice(shares, limit);
        }
        let least = if limit > Decimal::ZERO { (Decimal::ONE / limit).ceil() } else { Decimal::ZERO };
        Decimal::from(own.min(shares)).max(least)
    }

    /// What a window's orders not known done (counted whole) and its fills may come to with one more pre-sent order of ``slice``
    /// out: the rule's ``shares`` — with RULE_PRESEND_SHARES, RULE_PRESEND_PART orders of ``slice`` (all of them meeting one
    /// large offer), and never RULE_PRESEND_OVER_SHARES past the rule's shares (not set: as many again).
    pub fn presend_ceiling(&self, shares: i64, slice: Decimal) -> Decimal {
        let p = &self.settings.presend;
        if p.shares <= 0 {
            return Decimal::from(shares);
        }
        let most = shares.saturating_add(p.over.unwrap_or(shares));
        (slice * Decimal::from(p.part.max(1))).min(Decimal::from(most))
    }

    /// Window ``b``'s next pre-sent order by the numbers (``tail``: one of the sparse ones — larger or not, within what the
    /// dense ones may come to, never larger than the ceiling itself, which none on its way would leave room for).
    fn presend_sizes(&self, slug: &str, b: &Win, tail: bool) -> Sizes {
        let rule = b.rule();
        let limit = Decimal::from(self.settings.price_at(rule.key, b.start)) / Decimal::from(100);
        let shares = self.settings.shares_for(rule);
        let dense = self.presend_slice(shares, limit);
        let ceiling = self.presend_ceiling(shares, dense);
        let slice = if tail { self.presend_tail_slice(shares, limit).min(ceiling) } else { dense };
        let room = ceiling - f64_dec(self.recs.get(&rid(slug, "on")).map(held).unwrap_or(0.0));
        Sizes { shares, limit, dense, ceiling, slice, room }
    }

    /// How many of window ``b``'s pre-sent orders may be on their way at once now: those that are, and as many more as the
    /// ceiling leaves room for and the money (clamp()) lets out — of the money, its part: ``sharers`` windows pre-send on it
    /// now, and each counting the whole of it would pace itself by orders the others take (rounded up: none of them is
    /// counted out of the last of it). On their way: out no longer than twice ``took``, the wait Predict's last word took —
    /// one out past that (its event lost: read by its hash PRESEND_READ_MS on; its answer lost) holds its shares and its
    /// money as ever, but is not one that comes back and leaves again within the wait: the pace is not shared with it.
    fn presend_slots(&self, slug: &str, b: &Win, now: i64, tail: bool, sharers: usize, took: i64) -> i64 {
        let z = self.presend_sizes(slug, b, tail);
        let Some(market) = b.market.as_ref().filter(|_| z.slice > Decimal::ZERO) else { return 0 };
        let out = |o: &&Obj| o.t("presend") && !is_final(o.state()) && now - o.i("at") <= 2 * took;
        let flying = self.recs.get(&rid(slug, "on")).map(|rec| crate::rules::orders(rec).filter(out).count()).unwrap_or(0);
        let each = parse_market(market, self.config.fee_bps).most_a_share(z.limit);
        let by_ceiling = dec_f64((z.room.max(Decimal::ZERO) / z.slice).floor()) as i64;
        // (what the money alone would let out, whatever the window's own room: no more of them than the ceiling's are asked about)
        let asked = z.slice * Decimal::from(by_ceiling.max(0) * sharers.max(1) as i64);
        let by_money = dec_f64((self.clamp(asked, each, now) / z.slice).floor()) as i64;
        let sharers = sharers.max(1) as i64;
        flying as i64 + by_ceiling.min((by_money + sharers - 1) / sharers)
    }

    /// The pace (ms) of window ``w``'s pre-sent orders while Predict's word of them comes late — the last one's
    /// PRESEND_SLOW_MS or more after its leaving, and heard within twice that wait (an older word says nothing of now) —:
    /// that wait shared out over the orders that may be on their way at once (presend_slots()), so that they leave evenly
    /// through it. Each holds its shares and its money until its word comes: at the interval set they would all leave at
    /// once, and none after them until the first is told (12-24 02:00, three at a time, 1.5 s a word: 40 ms, 40 ms, then
    /// 1 400 ms with none on its way to meet an offer). None while the word comes as it does: the interval set, as ever.
    /// ``sharers``: how many windows pre-send on the money now (presend_sharers()) — asked only once a word is late.
    fn presend_spread(&self, slug: &str, w: &W, now: i64, tail: bool, sharers: impl FnOnce() -> usize) -> Option<i64> {
        let b = w.borrow();
        let (took, _) = b.presend_told.filter(|(took, at)| *took >= PRESEND_SLOW_MS && now - at <= 2 * took)?;
        let slots = self.presend_slots(slug, &b, now, tail, sharers(), took);
        (slots > 0).then(|| took / slots)
    }

    /// Why no pre-sent order goes out for window ``b`` whatever room and money there are ("" when one may): its rule off at
    /// this window, or only recorded (RULE_PAPER_RULES), or the window done — by its fills and its own orders alone, or
    /// (``whole``) with its pre-sent orders on their way counted whole.
    fn presend_off(&self, slug: &str, b: &Win, whole: bool) -> String {
        let rule = b.rule();
        if !crate::rules::live_rule_at(&self.settings, rule, b.start) {
            return super::off_word(&self.settings, rule).into();
        }
        if self.mode_of(rule) != "on" {
            return "这条规则只记录（RULE_PAPER_RULES）：不发预发单，卖单出现时按盘口记一次".into();
        }
        self.finished_with(slug, rule, false, whole)
    }

    /// How many of ``windows`` (in their pre-send seconds) pre-sent orders really go out for — the ones that share the money
    /// between them: not a window whose rule is off there or only recorded, nor one done (presend_off(); its pre-sent orders
    /// on their way not counted whole — a window with all its shares out on them is one that sends).
    pub fn presend_sharers(&self, windows: &[(String, W, bool)]) -> usize {
        windows.iter().filter(|(slug, w, _)| w.try_borrow().is_ok_and(|b| self.presend_off(slug, &b, false).is_empty())).count()
    }

    /// The money the next moment's pre-sent orders may take, and which of the limits it is by (as clamp() counts them): the
    /// balance, what the loss line has left, what the day's cap has left — a moment past midnight has its own day's whole
    /// line and cap. Infinite, and "" for the limit, with none known.
    fn presend_money(&self, now: i64) -> (f64, &'static str) {
        let s = &self.settings;
        let (_, end) = self.presend_span();
        let moment = |w: &W| Some(self.moment(&*w.try_borrow().ok()?)).filter(|at| *at != 0 && at + end > now);
        let today = day_of(now);
        let another = self.track.values().filter_map(moment).min().is_some_and(|at| day_of(at) != today);
        let line = if another {
            Some(self.loss_cap).filter(|cap| *cap != 0.0).map(|cap| cap - self.open_risk(None))
        } else {
            self.risk_left(None)
        };
        let spent = if another { 0.0 } else { self.spent_today(now, &s.mode) };
        let cap = Some(s.max_day_usd).filter(|cap| *cap != 0.0).map(|cap| cap - spent);
        [(self.usd(None), "余额"), (line, "停机线剩下的钱"), (cap, "每天上限剩下的钱")]
            .into_iter()
            .filter_map(|(usd, why)| Some((usd?.max(0.0), why)))
            .fold((f64::INFINITY, ""), |least, one| if one.0 < least.0 { one } else { least })
    }

    /// The dense pre-sent orders' real pace at the next moment: how many of a window's may be on their way at once — by
    /// RULE_PRESEND_PART, the ceiling and the money left (presend_money()) —, the ms between two that leaves, each holding its
    /// shares PRESEND_FLIGHT_MS until its fate is known, and which money it is by ("": the ceiling). By the first of the rules
    /// that pre-send now; None without one.
    pub fn presend_pace(&self, now: i64) -> Option<(i64, i64, &'static str)> {
        let every = (self.presend_every()? * 1000.0).round() as i64;
        let makers = |r: &&Rule| !r.follow && !r.momentum && !r.stock() && crate::rules::live_rule(&self.settings, r);
        let rule = crate::rules::RULES.iter().filter(makers).find(|r| self.mode_of(r) == "on")?;
        let limit = Decimal::from(self.settings.top_price(rule.key)) / Decimal::from(100);
        let shares = self.settings.shares_for(rule);
        let slice = self.presend_slice(shares, limit);
        if slice <= Decimal::ZERO {
            return None;
        }
        // (what a share takes of the money at the most, as the rule's markets found say: the fee on top on the second protocol)
        let each = |w: &W| {
            let b = w.try_borrow().ok().filter(|b| b.rule == rule.key)?;
            Some(crate::predict::most_a_share(b.market.as_ref()?, limit, self.config.fee_bps))
        };
        let each = self.track.values().find_map(each).unwrap_or(limit);
        let ceiling = self.presend_ceiling(shares, slice);
        let (usd, short) = self.presend_money(now);
        let money = if usd.is_finite() && each > Decimal::ZERO { (crate::rules::f64_dec(usd) / each).floor() } else { ceiling };
        let (room, why) = if money < ceiling { (money, short) } else { (ceiling, "") };
        let out = (dec_f64((room / slice).floor()) as i64).min(self.settings.presend.part.max(1));
        Some((out, if out > 0 { every.max(PRESEND_FLIGHT_MS / out) } else { 0 }, why))
    }

    /// The salt of a window's ``n``-th pre-sent order made at ``now``: its own (the window's own order's comes from its count
    /// of the others — order_for — and never meets one of these).
    pub fn presend_salt(&self, w: &Win, market_id: &str, token: &str, n: i64, now: i64) -> u64 {
        let maker = self.wallet.as_ref().map(|x| x.maker.to_lowercase()).unwrap_or_default();
        let identity = format!("presend-v1|{}|{maker}|{market_id}|{token}|{}|{n}|{now}", self.config.chain_id, w.start);
        let digest = Sha256::digest(identity.as_bytes());
        let mut head = [0u8; 8];
        head.copy_from_slice(&digest[..8]);
        u64::from_be_bytes(head) % MAX_SALT
    }

    /// RULE_PRESEND_MS in the status: what it does and what it did ("" when it is off).
    pub fn presend_text(&self) -> String {
        let Some(every) = self.presend_every() else { return String::new() };
        let (from, until) = self.presend_span();
        let p = &self.settings.presend;
        let (part, own) = (p.part, p.shares);
        let each = if own > 0 {
            // (each market's most: the rule's shares and what the pre-sent orders may add, RULE_PRESEND_OVER_SHARES at the most)
            let s = &self.settings;
            let most: Vec<(&str, i64)> = ["gold", "oil"]
                .into_iter()
                .filter(|m| s.on(m))
                .map(|m| (crate::rules::market_name(m), s.window_most(s.shares_of(m))))
                .collect();
            let said = match most.as_slice() {
                [(_, a), (_, b)] if a != b => most.iter().map(|(n, m)| format!("{n} {m} 份")).collect::<Vec<_>>().join("、"),
                _ => format!("{} 份", most.first().map(|m| m.1).unwrap_or(own)),
            };
            // (named where it is what holds them: RULE_PRESEND_PART orders would come to more)
            let held = ["gold", "oil"].into_iter().filter(|m| s.on(m)).map(|m| s.shares_of(m)).any(|n| {
                own.min(n) * part > n.saturating_add(p.over.unwrap_or(n))
            });
            let over = match p.over {
                _ if !held => String::new(),
                None => "，RULE_PRESEND_OVER_SHARES 没设＝最多到每场份数的 2 倍".to_string(),
                Some(0) => "，RULE_PRESEND_OVER_SHARES=0＝不超过每场份数".to_string(),
                Some(n) => format!("，RULE_PRESEND_OVER_SHARES={n}＝最多比每场份数多 {n} 份"),
            };
            format!(
                "每张 {own} 份（不超过每场份数）、同一时间最多 {part} 张在路上：几张同时碰上一笔大卖单时，一场最多可能买到 {said}{over}"
            )
        } else {
            format!("每张买规则份数的 1/{part}")
        };
        // (the sparse ones past RULE_PRESEND_UNTIL_S, when RULE_PRESEND_TAIL_S has any)
        let tail = if p.tail_s > 0.0 {
            let each = if p.tail_shares > 0 { format!("每张 {} 份", p.tail_shares) } else { "份数同上".to_string() };
            format!("；之后到 {} 秒每 {} ms 一张（{each}）", g(p.tail_s), g(p.tail_ms))
        } else {
            String::new()
        };
        let mut text = format!(
            "｜预发单（RULE_PRESEND_MS）：对手挂单时刻后 {}～{} 秒、卖单出现之前，每 {} ms 发一张市价买单（不高于规则价，{each}）{tail}；已发 {} 张，买到 {} 张",
            g(from as f64 / 1000.0),
            g(until as f64 / 1000.0),
            g(every * 1000.0),
            self.presends,
            self.presend_matched
        );
        if self.presend_waits > 0 {
            text += &format!("，等额度跳过 {} 次（PREDICT_RATE_PER_MIN）", self.presend_waits);
        }
        if !self.presend_held.is_empty() {
            text += &format!("；暂停：{}", self.presend_held);
        }
        text
    }

    /// The pace the settings and the money leave the pre-sent orders at the next moment, and what holds it: said when it is
    /// well short of the one set ("" when not).
    pub fn presend_pace_text(&self) -> String {
        let (Some(every), "on") = (self.presend_every(), self.settings.mode.as_str()) else { return String::new() };
        match self.presend_pace(self.now()) {
            Some((0, _, why)) => format!("预发单：{why}不够发一张，把每张份数（RULE_PRESEND_SHARES）改小"),
            Some((out, gap, why)) if gap as f64 > every * 1300.0 => format!(
                "预发单：按{}，同一时间只能有 {out} 张在路上，实际约每 {gap} ms 一张（设的是 {} ms）。想发得密，把每张份数（RULE_PRESEND_SHARES）改小",
                if why.is_empty() { "每场份数和超买上限" } else { why },
                g(every * 1000.0)
            ),
            _ => String::new(),
        }
    }

    /// No more pre-sent orders for window ``slug``: an offer at its price seen, one of them matched — or ``why`` (said on the
    /// window, told to the operator once).
    pub fn presend_stop(&mut self, slug: &str, why: &str) {
        let Some(w) = self.track.get(slug).cloned() else { return };
        let first = {
            let mut b = w.borrow_mut();
            let first = !b.presend_over;
            b.presend_over = true;
            if !why.is_empty() {
                b.word = why.to_string();
            }
            first
        };
        if self.mark_presend_over(slug) {
            self.save_key(&rid(slug, "on"));
        }
        if first && !why.is_empty() {
            let name = self.recs.get(&rid(slug, "on")).map(|r| r.s("name")).filter(|n| !n.is_empty()).unwrap_or(slug.to_string());
            self.note(&format!("{name} {why}：这一场不再预发"));
        }
    }

    /// Window ``slug``'s pre-sending is over: on its record too (when it has one), for a window made anew — after a restart, a
    /// rule switched off and on. True when it was not there yet.
    pub fn mark_presend_over(&mut self, slug: &str) -> bool {
        let key = rid(slug, "on");
        if self.recs.get(&key).is_none_or(|rec| rec.t("presend_over")) {
            return false;
        }
        if let Some(rec) = self.recs.get_mut(&key) {
            rec.insert("presend_over".into(), json!(true));
        }
        true
    }

    /// A pre-sent order's fate as the wallet's events told it, for its window's recording (the order still on its record):
    /// ``event`` "matched" or "gone" at ``at`` (the event's arrival, wall ms), with the order's number and when it left —
    /// and Predict's own ``stamps`` of it, where its events state them (its clock's ms): when it took the order ("taken")
    /// and when it decided ("decided"), for the replay to say where the wait went (rules::word_parts).
    pub fn record_fate(&self, key: &str, hash: &str, event: &str, at: i64, mut fields: Obj, stamps: [Option<i64>; 2]) {
        let Some(recorder) = &self.recorder else { return };
        let Some(rec) = self.recs.get(key) else { return };
        let Some(o) = self.order_of(key, hash) else { return };
        for name in ["presend", "sent_wall"] {
            if let Some(v) = o.get(name).filter(|v| crate::util::truthy(v)) {
                fields.insert(name.to_string(), v.clone());
            }
        }
        for (name, stamp) in ["taken", "decided"].into_iter().zip(stamps) {
            if let Some(stamp) = stamp {
                fields.insert(name.to_string(), json!(stamp));
            }
        }
        recorder.order(&rec.s("market_id"), event, at, hash, Value::Object(fields));
    }

    /// Predict's word, come at ``arrived``, that a pre-sent order of window ``slug`` met nothing: how long it took from the
    /// order's leaving — on the window (the last one's: the pace follows it while it is slow, presend_spread()) and, by all
    /// of the window's, on its record: their count, median and longest (``presend_told``, the race's line; counted over this
    /// run's — a restart in the middle of a race starts the count again).
    ///
    /// And where that wait went, by Predict's own ``stamps`` of the order (when it took it, when it decided; either not
    /// stated: None — rules::word_parts): up to its deciding and from there to the word's coming (``presend_parts``: their
    /// count and the median of each), and from its taking the order to its deciding, by its clock alone (``presend_bump``:
    /// count and median, then the median of the rest of those waits — the two ways together, rules::rest_of —; with the
    /// market's speed bump, where it states one, for the line to set beside it: ``speed_bump``).
    /// Kept beside the wait itself: nothing of the orders goes by them.
    fn note_told(&mut self, key: &str, hash: &str, slug: &str, arrived: i64, now: i64, [taken, decided]: [Option<i64>; 2]) {
        // (from its request's start, as the replay counts it — the wall's ms both; an event stamped on the taker's own clock:
        // from that clock's moment the order was made at. A wait neither gives is none of Predict's: left out)
        let Some(left) = self.order_of(key, hash).map(|o| [o.i("sent_wall"), o.i("at")]) else { return };
        let mut waits = left.into_iter().map(|at| (at, arrived - at));
        let Some((left, took)) = waits.find(|(_, ms)| (0..=PRESEND_TOLD_MOST_MS).contains(ms)) else { return };
        let Some(w) = self.track.get(slug) else { return };
        let Ok(mut b) = w.try_borrow_mut() else { return };
        b.presend_told = Some((took, now));
        put_in(&mut b.presend_tolds, took);
        let told = json!([b.presend_tolds.len(), middle_of(&b.presend_tolds), b.presend_tolds[b.presend_tolds.len() - 1]]);
        let (pair, bump) = crate::rules::word_parts(left, arrived, taken, decided);
        let mut parts: [Option<Value>; 2] = [None, None];
        if let Some((up_to, way)) = pair {
            put_in(&mut b.presend_decided, up_to);
            put_in(&mut b.presend_way, way);
            parts[0] = Some(json!([b.presend_way.len(), middle_of(&b.presend_decided), middle_of(&b.presend_way)]));
        }
        let mut set = None;
        if let Some(bump) = bump {
            put_in(&mut b.presend_bump, bump);
            if let Some(rest) = crate::rules::rest_of(took, Some(bump)) {
                put_in(&mut b.presend_rest, rest);
            }
            let mut kept = vec![b.presend_bump.len() as i64, middle_of(&b.presend_bump)];
            if !b.presend_rest.is_empty() {
                kept.push(middle_of(&b.presend_rest));
            }
            parts[1] = Some(json!(kept));
            set = b.market.as_ref().and_then(crate::predict::speed_bump);
        }
        drop(b);
        if let Some(rec) = self.recs.get_mut(key) {
            rec.insert("presend_told".into(), told);
            for (name, part) in ["presend_parts", "presend_bump"].into_iter().zip(parts) {
                if let Some(part) = part {
                    rec.insert(name.into(), part);
                }
            }
            if let Some(set) = set {
                rec.insert("speed_bump".into(), json!(set));
            }
        }
    }

    /// A pre-sent order that bought nothing, out of its record (counted there: ``presend_gone``) and out of the journal's
    /// recovery (a line saying so): nothing of it is held, owed or read again — but, once it can no longer trade, looked for in
    /// the match events (journal::check_let_go), unless Predict never took it.
    pub fn drop_presend(&mut self, key: &str, hash: &str) {
        self.drop_presend_at(key, hash, now_ms());
    }

    /// drop_presend(), its shares free since ``freed`` (the wall's ms): Predict's word of it, come then and taken up now.
    pub fn drop_presend_at(&mut self, key: &str, hash: &str, freed: i64) {
        self.presend_live.remove(hash);
        self.presend_taken.remove(hash);
        let Some(rec) = self.recs.get_mut(key) else { return };
        let Some(Value::Array(list)) = rec.get_mut("orders") else { return };
        let Some(at) = list.iter().position(|o| o.sv("hash") == hash) else { return };
        let Value::Object(order) = list.remove(at) else { return };
        let gone = rec.i("presend_gone") + 1;
        rec.insert("presend_gone".into(), json!(gone));
        let slug = rec.s("slug");
        if !never_placed(order.state()) {
            self.let_go.insert(hash.to_string(), super::journal::LetGo::new(key, order));
        }
        self.journal_gone(key, hash);
        self.save_key(key);
        // shares come free: the window looked at at once when the offer at its price is still in its last sight — look()
        // buys them, not the next push or the next turn
        if let Some(w) = self.track.get(&slug) {
            // (the look this sets off: its order waited for this word, not for the taker — look(), the race's line)
            if let Ok(mut b) = w.try_borrow_mut() {
                if b.offer && b.freed == 0 {
                    b.freed = freed;
                }
            }
            if let Ok(b) = w.try_borrow() {
                if let Some(mid) = b.mid().filter(|m| b.offer && !self.presend_freed.contains(m)) {
                    self.presend_freed.push(mid);
                }
            }
        }
    }

    /// The wallet's events come since the last turn: each pre-sent order's fate as Predict tells it (presend_fate). The
    /// orders it can no longer tell (gone from their records, or done) let go of.
    fn take_events(&mut self, now: i64) {
        if let Some(feed) = self.presend_feed.clone() {
            // (taken out of the feed as they are read: none read twice, none piling up — every order of the account's is
            // told there, huice's too — while it stays open)
            let fresh: Vec<(i64, Value)> = feed.events.borrow_mut().drain(..).collect();
            for (arrived, data) in fresh {
                self.presend_fate(&data, arrived, now);
            }
        }
        let stale: Vec<String> = self
            .presend_live
            .iter()
            .filter(|(hash, key)| self.order_of(key, hash).is_none_or(|o| is_final(o.state())))
            .map(|(hash, _)| hash.clone())
            .collect();
        for hash in stale {
            self.presend_live.remove(&hash);
            self.presend_taken.remove(&hash);
        }
    }

    /// One of the wallet's events. A pre-sent order matched (its plan names shares filled): the window's pre-sending over, the
    /// order read soon for its fills. Not taken: dropped from its record (nothing bought, nothing owed) — and when that was
    /// for anything but nothing on offer, the window's pre-sending over too (its next would be refused the same way). Events
    /// of other orders (a matched one's among them: it waits for none more), and the other events of these, are left to the
    /// reads.
    ///
    /// The event came at ``arrived`` (wall ms): its window's recording keeps the fate at that moment — "matched" (the shares
    /// Predict plans to fill), "gone" (not taken: why) —, for the replay to say how long each took. Predict stamps its
    /// events itself: the one that says it took the order is kept for that stamp alone (presend_taken), the fate's goes with
    /// it into the recording and the window's measure — where the wait went (note_told). Nothing is done on a stamp.
    pub fn presend_fate(&mut self, data: &Value, arrived: i64, now: i64) {
        let hash = data.s("orderHash").to_lowercase();
        let planned =
            if data.sv("type") == "orderMarketMatchPlan" { wei_units(data.get("plannedFill")).unwrap_or(0.0) } else { 0.0 };
        let Some(key) = self.presend_live.get(&hash).cloned() else {
            if planned > DUST {
                self.take_back(&hash, planned, false); // (one let go already, matched after all)
            }
            return;
        };
        let slug = self.recs.get(&key).map(|r| r.s("slug")).unwrap_or_default();
        let stamp = super::trial::stamp_of(data);
        match data.sv("type") {
            "orderAccepted" => {
                if let Some(stamp) = stamp {
                    self.presend_taken.insert(hash, stamp);
                }
            }
            "orderMarketMatchPlan" => {
                if planned <= DUST {
                    return;
                }
                self.presend_live.remove(&hash);
                let stamps = [self.presend_taken.remove(&hash), stamp];
                self.presend_matched += 1;
                if let Some(o) = self.order_mut(&key, &hash) {
                    o.insert("matched".into(), jf(planned));
                    if o.state() == "open" {
                        o.insert("next_ms".into(), json!(now + FILL_READ_MS));
                    }
                }
                self.record_fate(&key, &hash, "matched", arrived, crate::obj! {"planned" => jf(planned)}, stamps);
                self.presend_stop(&slug, "");
                self.save_key(&key);
            }
            "orderNotAccepted" if data.t("settlementId") => {
                // (one of its fills failed to settle — it was matched, and others of its fills may stand —: no word that it
                // bought nothing; the order says, read soon)
                if let Some(o) = self.order_mut(&key, &hash).filter(|o| o.state() == "open") {
                    o.insert("next_ms".into(), json!(now + FILL_READ_MS));
                }
            }
            "orderNotAccepted" => {
                let reason = super::trial::plain(&data.s("reason"));
                let stamps = [self.presend_taken.remove(&hash), stamp];
                if reason != "noMarketMatch" {
                    self.presend_stop(&slug, &format!("Predict 没接预发单（{reason}）"));
                } else {
                    self.note_told(&key, &hash, &slug, arrived, now, stamps);
                }
                self.record_fate(&key, &hash, "gone", arrived, crate::obj! {"reason" => reason}, stamps);
                // (its shares free since the word came, not since this turn got round to it — up to a tick later, the
                // taker's own time: an order that then leaves says so. An arrival no wall's clock gave — ahead of it, or
                // further back than a look goes by —: this moment, as for a fate the taker finds out itself)
                let wall = now_ms();
                let freed = if (0..FREED_FRESH_MS).contains(&(wall - arrived)) { arrived } else { wall };
                self.drop_presend_at(&key, &hash, freed);
            }
            _ => {}
        }
    }

    /// The wallet's events opened while presend_feed_wanted() — with the sign-in's token (none yet: not opened; the busy
    /// stretch's warm-up signs in) — and closed when not; one that failed opened again PRESEND_FEED_RETRY_MS after the last try.
    fn keep_feed(&mut self, now: i64) {
        if !self.presend_feed_wanted(now) {
            if let Some(feed) = self.presend_feed.take() {
                feed.close();
            }
            return;
        }
        let failed = self.presend_feed.as_ref().is_some_and(|f| !f.ok() && !f.state.borrow().is_empty());
        if (self.presend_feed.is_none() || failed) && now - self.presend_feed_ms >= PRESEND_FEED_RETRY_MS {
            let jwt = self.api.jwt.borrow().clone();
            if jwt.is_empty() {
                return;
            }
            if let Some(feed) = self.presend_feed.take() {
                feed.close();
            }
            self.presend_feed = Some(self.stream.wallet_feed(&jwt));
            self.presend_feed_ms = now;
        }
    }

    /// The wallet's feed, while one is open, looked after each turn of the main loop too — not only in the fast reads' ticks
    /// (presend_tick), which stop with the mode off or the fast hours over: its events taken, the feed closed once not wanted.
    pub fn feed_upkeep(&mut self, now: i64) {
        if self.presend_feed.is_some() {
            self.take_events(now);
            self.keep_feed(now);
        }
    }

    /// The windows due a pre-sent order now (in their pre-send seconds, before their start, their pre-sending not over — an
    /// offer at their price seen ends it, look —, the last one RULE_PRESEND_MS ago), one made for each while the key's tokens stay above
    /// PRESEND_FLOOR: (its record's key, its hash, the window, the request's bytes).
    fn presend_due(&mut self, now: i64) -> Vec<(String, String, String, Rc<Vec<u8>>)> {
        if self.presend_every().is_none() {
            return vec![];
        }
        // (each with which of its seconds it is in: the dense ones, or the sparse ones past them)
        let windows: Vec<(String, W, bool)> = self
            .track
            .iter()
            .filter_map(|(s, w)| {
                let b = w.borrow();
                let tail = self.presend_phase(&b, now)?;
                // (an offer worth an order on the book now — one shown before its seconds, the window's own order on it —: no pre-sent
                // one beside it; a crumb no order takes holds nothing back)
                (self.phase(&b, now) == "before" && !b.presend_over && !b.offer_orderable).then(|| (s.clone(), w.clone(), tail))
            })
            .collect();
        if windows.is_empty() || self.settings.mode != "on" {
            self.presend_held.clear();
            return vec![];
        }
        let why = match self.block(0.0, None) {
            why if why.is_empty() => self.presend_why(),
            why => why,
        };
        self.presend_held = why.clone();
        if !why.is_empty() {
            for (_, w, _) in &windows {
                w.borrow_mut().word = format!("预发暂停：{why}");
            }
            return vec![];
        }
        // (how many of them share the money: counted once, and only when a late word asks — presend_spread())
        let (mut out, sharers) = (vec![], std::cell::OnceCell::new());
        for (slug, w, tail) in &windows {
            let (slug, tail) = (slug.as_str(), *tail);
            let (gap, since) = (self.presend_gap(tail), now - w.borrow().presend_last);
            if since < gap {
                continue;
            }
            // (Predict's word of them coming late: they leave evenly through the wait, not all at once — presend_spread())
            let count = || *sharers.get_or_init(|| self.presend_sharers(&windows));
            let pace = self.presend_spread(slug, w, now, tail, count).map_or(gap, |ms| ms.max(gap));
            if since < pace {
                continue;
            }
            // (the requests made in this turn not taken from the tokens yet: they go out after it)
            if self.api.pacer.borrow_mut().left() - (out.len() as f64) < PRESEND_FLOOR {
                self.presend_waits += 1;
                break;
            }
            if let Some(made) = self.presend_one(slug, w, now, tail, pace) {
                out.push(made);
            }
        }
        out
    }

    /// Window ``slug``'s next pre-sent order, made now: presend_slice() of the rule's shares (``tail``, one of the sparse
    /// ones: presend_tail_slice()), a MARKET buy at the rule's price, signed (a salt of its own), on the window's record with
    /// its shares held, on its way (sending). None — and the window's word says why — while there is no room for it (the
    /// window's orders not known done and its fills leave less than presend_ceiling() does), the window has bought its shares,
    /// the balance or the day's cap does not allow it, or the market's tokens cannot be told apart. ``pace``: the interval it
    /// goes out at (ms) — the one set, or presend_spread()'s.
    fn presend_one(&mut self, slug: &str, w: &W, now: i64, tail: bool, pace: i64) -> Option<(String, String, String, Rc<Vec<u8>>)> {
        let b = w.borrow();
        let rule = b.rule();
        let cents = self.settings.price_at(rule.key, b.start);
        // (RULE_PRESEND_SHARES: the window full by its fills — the pre-sent orders on their way may hold more than its shares)
        let own = self.settings.presend.shares > 0;
        let off = self.presend_off(slug, &b, !own);
        if !off.is_empty() {
            drop(b);
            w.borrow_mut().word = off;
            return None;
        }
        let key = rid(slug, "on");
        let Sizes { shares, limit, dense, ceiling, slice, room } = self.presend_sizes(slug, &b, tail);
        let info = parse_market(b.market.as_ref()?, self.config.fee_bps);
        let usd = info.most(dec_f64(slice * limit));
        let why = if dec_f64(slice * limit) < 1.0 {
            "这一场的份数太少，一张预发单不到 1 美元（Predict 不收）".to_string()
        } else if slice > room {
            if own && ceiling < dense * Decimal::from(self.settings.presend.part.max(1)) {
                // (RULE_PRESEND_OVER_SHARES is what holds it back)
                format!(
                    "在路上的预发单已到一场的上限（{} 份：每场 {shares} 份，最多再多 {} 份），等它们的结果",
                    ceiling.normalize(),
                    (ceiling - Decimal::from(shares)).normalize()
                )
            } else if own {
                format!("在路上的预发单已到上限（{} 张 × {} 份），等它们的结果", self.settings.presend.part, dense.normalize())
            } else {
                "再发一张就超过规则份数，等在途的单的结果".to_string()
            }
        } else if self.clamp(slice, info.most_a_share(limit), now) < slice {
            "USDT 余额、每天上限或日亏损停机线剩的额度不够一张预发单".to_string()
        } else {
            self.block(usd, None)
        };
        if !why.is_empty() {
            drop(b);
            w.borrow_mut().word = format!("预发：{why}");
            return None;
        }
        let wallet = self.wallet.clone()?;
        let (outcome, assumed) = outcome_for_side(b.side(), &info.outcomes);
        let outcome = outcome.filter(|_| assumed.is_empty())?;
        // (the exchange's allowance as last read — none read yet: sent, the real order's way reads it): one known short
        // never sends orders Predict refuses
        if self.allowance.get(info.exchange()).is_some_and(|(_, amount)| *amount < to_wei(usd)) {
            drop(b);
            w.borrow_mut().word = format!("预发：{}", super::look::approval_word(info.exchange()));
            return None;
        }
        let n = self.recs.get(&key).map(|r| r.i("presend_sent")).unwrap_or(0);
        let salt = self.presend_salt(&b, &info.market_id, &outcome.token, n, now);
        let expires = expiry_for(b.start, STOP_MS, now).min(now.div_euclid(1000) + PRESEND_EXPIRY_S);
        let amounts = limit_amounts(true, to_wei(dec_f64(limit)), to_wei(dec_f64(slice))).ok()?;
        let order =
            build_order(&wallet, info.exchange(), &outcome.token, amounts.maker, amounts.taker, info.fee_bps, expires, salt);
        let (digest, signature) = wallet.sign_order(&order).ok()?;
        let hash = digest.to_lowercase();
        let take = Decimal::try_from_i128_with_scale(amounts.taker as i128, 18).map(|d| d.normalize()).unwrap_or(slice);
        let body = Rc::new(market_body(&order, &signature, &digest, amounts.price_per_share, true));
        let mut o = Obj::new();
        o.insert("hash".into(), json!(hash));
        o.insert("id".into(), json!(""));
        o.insert("state".into(), json!("placing"));
        o.insert("shares".into(), jf(dec_f64(take)));
        o.insert("limit".into(), jf(dec_f64(limit)));
        o.insert("filled".into(), json!(0.0));
        o.insert("avg".into(), Value::Null);
        o.insert("fee_bps".into(), json!(info.fee_bps));
        protocol_onto(&mut o, &info);
        o.insert("at".into(), json!(now));
        o.insert("expires".into(), json!(expires));
        o.insert("presend".into(), json!(n + 1));
        o.insert("signed_wall".into(), json!(now_ms()));
        if !self.recs.contains_key(&key) {
            let rec = self.new_record(slug, &b, rule, outcome.index_set, Some("on"));
            self.recs.insert(key.clone(), rec);
        }
        drop(b);
        let rec = self.recs.get_mut(&key)?;
        if rec.i("index_set") == 0 {
            rec.insert("index_set".into(), json!(outcome.index_set));
        }
        rec.insert("presend_sent".into(), json!(n + 1));
        push_order(rec, o);
        self.sending.insert(hash.clone(), slug.to_string()); // (on its way from here: follow() leaves it to send_presend())
        self.decided.insert(hash.clone(), self.settings.clone());
        self.presend_live.insert(hash.clone(), key.clone());
        self.presends += 1;
        let gap = self.presend_gap(tail);
        let mut b = w.borrow_mut();
        // (the interval kept on the average: the clock turns every 10 ms or so, and one sent a few ms late is not followed by
        // one a whole turn later still — its due moment is counted from the last one's. Late by an interval set or more, as
        // after a wait for room: counted from now, none sent in a burst to make up — at the pace of a late word too, whose
        // first order waited for the word itself)
        b.presend_last = if now - b.presend_last - pace < gap { b.presend_last + pace } else { now };
        b.presend_n += 1;
        b.word = format!(
            "预发中{}：已发 {} 张（每张 {} 份，≤{cents}¢），等卖单出现",
            if tail { "（稀疏）" } else { "" },
            b.presend_n,
            take.normalize()
        );
        if let (true, Some((took, _))) = (pace > gap, b.presend_told) {
            // (from the order's leaving to the word's coming: Predict's speed bump and the way there and back — not named
            // as Predict's alone)
            b.word += &format!("｜撤单消息慢（发出后 {took} ms 才收到），预发单匀开发：约每 {pace} ms 一张");
        }
        Some((key, hash, slug.to_string(), body))
    }
}

/// ``x`` put into ``sorted`` (the smallest first) where it belongs.
fn put_in(sorted: &mut Vec<i64>, x: i64) {
    let at = sorted.partition_point(|y| *y <= x);
    sorted.insert(at, x);
}

/// The middle one of ``sorted`` (the smallest first; of an even count the two middle ones' mean, a half rounded up); 0 of none.
fn middle_of(sorted: &[i64]) -> i64 {
    match sorted.len() {
        0 => 0,
        n if n % 2 == 1 => sorted[n / 2],
        n => (sorted[n / 2 - 1] + sorted[n / 2] + 1) / 2,
    }
}

/// RULE_PRESEND_MS, each turn of the REST reads' clock (VERIFY_POLL_S): the wallet's events taken (each pre-sent order's
/// fate), their feed opened or closed as the windows want it, then a pre-sent order for each window due one — its request
/// started within this very call.
pub fn presend_tick(me: &Me) {
    let sends = {
        let mut held_t = me.borrow_mut();
        let t = &mut *held_t;
        if t.presend_every().is_none() && t.presend_feed.is_none() && t.presend_live.is_empty() {
            return; // (off — RULE_PRESEND_MS 0 —, no feed open, none on its way: nothing to send nor to hear of)
        }
        let now = t.now();
        t.take_events(now);
        t.keep_feed(now);
        t.presend_due(now)
    };
    let freed = std::mem::take(&mut me.borrow_mut().presend_freed);
    if !freed.is_empty() {
        let stream = me.borrow().stream.clone();
        stream.nudge(&freed);
    }
    for (key, hash, slug, body) in sends {
        let task = start_now(send_presend(me.clone(), slug, key.clone(), hash, body));
        let mut t = me.borrow_mut();
        // (the record written behind once the request is out: its journal line went before it)
        t.save_key(&key);
        if let Some(task) = task {
            t.sends.push(task);
        }
    }
}

/// One pre-sent order out: its line in the journal first (none to be had with a store on disk: not sent — a pre-sent order
/// never waits on the store's writing), then the request; Predict's answer onto its record. Taken: its fate awaited from the wallet's events (read by its
/// hash PRESEND_READ_MS on; FILL_READ_MS once matched). Refused or never sent: dropped (refused: the window's pre-sending
/// over, the operator told). No answer: looked for by its hash, as any order whose answer is lost.
pub async fn send_presend(me: Me, slug: String, key: String, hash: String, body: Rc<Vec<u8>>) {
    let _sending = Sending(me.clone(), hash.clone());
    let (api, protocol) = {
        let mut t = me.borrow_mut();
        let Some(order) = t.order_of(&key, &hash).cloned() else { return };
        if !t.journal_write(&key, &order) && t.store.persistent() {
            t.drop_presend(&key, &hash);
            t.presend_stop(&slug, "订单日志写不进，预发单不发");
            return;
        }
        if let Some(o) = t.order_mut(&key, &hash) {
            o.insert("sent_wall".into(), json!(now_ms()));
        }
        (t.api.clone(), order_protocol(&order))
    };
    let gate = api.order_gate(&hash);
    let mut request = std::pin::pin!(api.create_presend(protocol, body, gate));
    let first = std::future::poll_fn(|cx| std::task::Poll::Ready(request.as_mut().poll(cx))).await;
    me.borrow().record_order(&key, &hash, "order");
    let result = match first {
        std::task::Poll::Ready(result) => result,
        std::task::Poll::Pending => request.await,
    };
    let mut held_t = me.borrow_mut();
    let t = &mut *held_t;
    let now = t.now();
    t.decided.remove(&hash);
    // (its outcome not there: the market moved to Predict's other protocol — found again, and pre-sent for on that one)
    let gone = result.as_ref().is_err_and(|error| crate::predict::says_moved(&error.code));
    let window = t.track.get(&slug).filter(|_| gone).cloned();
    let moved = window.is_some_and(|w| t.refused_as_moved(&w, protocol));
    let Some(o) = t.order_mut(&key, &hash) else { return }; // (its fate came before its answer: dropped already)
    o.insert("answered_wall".into(), json!(now_ms()));
    let mut named = String::new();
    let gone = match result {
        Ok(created) => {
            named = created.hash.clone();
            let next = if o.t("matched") { FILL_READ_MS } else { PRESEND_READ_MS };
            o.insert("id".into(), json!(created.order_id));
            o.insert("state".into(), json!("open"));
            o.insert("next_ms".into(), json!(now + next));
            o.insert("queued_ms".into(), jf(crate::util::round_to(created.queued_ms, 1)));
            if let Some(c) = created.connect_ms {
                o.insert("connect_ms".into(), jf(crate::util::round_to(c, 1)));
            }
            if created.wrote_wall > 0 {
                o.insert("wrote_wall".into(), json!(created.wrote_wall));
            }
            None
        }
        Err(error) => {
            let text = clean(&error);
            match sent_or_not(&error) {
                Placed::NotSent => {
                    o.insert("state".into(), json!("not_sent"));
                    o.insert("error".into(), json!(text));
                    Some(String::new())
                }
                Placed::Refused => {
                    o.insert("state".into(), json!("rejected"));
                    o.insert("error".into(), json!(text.clone()));
                    Some(text)
                }
                Placed::Maybe => {
                    // a timeout, a lost answer, a 409 or a duplicate: it may exist — looked for by its hash (its events may
                    // still tell)
                    let duplicate = answered_duplicate(&error);
                    o.insert("state".into(), json!("unknown"));
                    o.insert("error".into(), json!(text));
                    o.insert("next_ms".into(), json!(now + if duplicate { FILL_READ_MS } else { UNKNOWN_EVERY_MS }));
                    if duplicate {
                        o.insert("conflict".into(), json!(true));
                    }
                    None
                }
            }
        }
    };
    t.record_order(&key, &hash, "answer");
    t.check_hash(&hash, &named);
    match gone {
        None => t.save_key(&key),
        Some(why) => {
            t.drop_presend(&key, &hash);
            if !why.is_empty() && !moved {
                t.presend_stop(&slug, &format!("Predict 拒收预发单：{why}"));
            }
        }
    }
}

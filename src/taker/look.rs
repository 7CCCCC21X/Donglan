//! A window's look and its order: the market found, the book (pushed, or read), the offers at the rule's price, matching's
//! status, the take; the order signed (beforehand when it can be), recorded, journalled and sent.
use super::*;
use crate::predict::{MarketInfo, Outcome, book_up_first, most_a_share, outcome_for_side, parse_market, says_duplicate};
use crate::rules::{Level, claims, dec_f64, f64_dec, filled, held, offered, open_orders, walk, without, word_of};
use crate::sync::{spawn, start_now};
use crate::util::{Kind, Res, comma, g, round_to};
use crate::wallet::{Amounts, MAX_SALT, Order, build_order, limit_amounts, order_body, to_wei};
use sha2::{Digest, Sha256};

fn levels_json(levels: &[Level]) -> Value {
    Value::Array(levels.iter().take(5).map(|(p, q)| json!([jf(dec_f64(*p)), jf(dec_f64(*q))])).collect())
}

fn total(levels: &[Level]) -> Decimal {
    levels.iter().map(|(_, q)| *q).sum()
}

fn same(t: &Taker, slug: &str, w: &W) -> bool {
    t.track.get(slug).is_some_and(|x| Rc::ptr_eq(x, w))
}

/// The window's own orders on a record (the pre-sent ones apart: they come and go — presend.rs): the count each new one's
/// salt is made of, so no two of them are ever the same order.
pub fn own_count(rec: &Obj) -> usize {
    rec_orders(rec).filter(|o| !o.t("presend")).count()
}

/// A follow rule's record: the window's side, and the outcome token it buys, while none of its orders went out (or was recorded)
/// — those all came to nothing, the side the premium chose before may give way to the one it chooses now; once one went out
/// the window keeps that side (Taker::lean never chooses the other then).
pub fn follow_side_of(rec: &mut Obj, side: &str, index_set: i64) {
    rec.insert("follow".into(), json!(true));
    let placed = rec_orders(rec).any(|o| o.t("paper") || !crate::rules::never_placed(o.state()));
    if !placed && !side.is_empty() && rec.s("side") != side {
        rec.insert("side".into(), json!(side));
        rec.insert("index_set".into(), json!(index_set));
    }
}

/// Whether offers ``levels`` at the rule's price ``limit`` are worth an order of the window's own: a whole share at the least, and
/// Predict's least order (1 USDT) — a crumb left over from a fill (0.4 share at 57.5¢) is not: no order takes it, so it can lie
/// on the book for hours.
pub fn orderable(levels: &[Level], limit: Decimal) -> bool {
    let take = total(levels).floor();
    take >= Decimal::ONE && dec_f64(take * limit) >= 1.0
}

/// A price in whole cents, as the looks show the rule's price ("≤58¢").
fn cents_of(limit: Decimal) -> i64 {
    dec_f64((limit * Decimal::from(100)).trunc()) as i64
}

/// What kept the look just run from an order (Win::miss — a follow rule's), onto the window's record: Taker::note_miss. After
/// the look, never within it: nothing of an order waits for it.
pub fn note_miss(me: &Me, slug: &str, w: &W) {
    let Ok(mut b) = w.try_borrow_mut() else { return };
    let Some(miss) = b.miss.take() else { return };
    let Ok(mut t) = me.try_borrow_mut() else { return };
    t.note_miss(slug, &mut b, miss);
}

/// A follow rule's order: the premium it went out on (the mark price over the index) and the lead it expected, basis points.
pub fn lean_onto(order: &mut Obj, w: &Win) {
    if let (true, Some((premium, edge))) = (w.rule().follow, w.lean) {
        order.insert("premium".into(), jf(round_to(premium, 3)));
        order.insert("edge".into(), jf(round_to(edge, 3)));
    }
}

/// A follow rule's window, its last look's numbers as a clause: "（溢价 +6.2 基点、预期领先 6.2 基点）"; "" for any other.
pub fn lean_text(w: &Win) -> String {
    match (w.rule().follow, w.lean) {
        (true, Some((premium, edge))) => format!("（按价差：溢价 {premium:+.1} 基点、预期领先 {edge:.1} 基点）"),
        _ => String::new(),
    }
}

/// ``f"{d:g}"`` of a Decimal: its digits as they stand.
pub fn dg(d: Decimal) -> String {
    d.to_string()
}

/// An order's signed expiry (s) for a window's line — its start before it, its end in its course: EXPIRY_BEFORE_S before the
/// line; once that is too soon for Predict (under PREDICT_EXPIRY_MIN_S + EXPIRY_SLACK_S from now: the last two minutes),
/// late enough for the last order that may still go out (`stop_ms` before the line) — one value for all of them, so an order
/// signed beforehand is still the one the look signs. It then outlasts the line; what does not fill at once is withdrawn at
/// the follow, FILL_READ_MS after the answer, as always.
pub fn expiry_for(line_ms: i64, stop_ms: i64, now_ms: i64) -> i64 {
    let line = line_ms.div_euclid(1000);
    let early = line - EXPIRY_BEFORE_S;
    if early * 1000 - now_ms >= (PREDICT_EXPIRY_MIN_S + EXPIRY_SLACK_S) * 1000 {
        early
    } else {
        line - stop_ms.div_euclid(1000) + PREDICT_EXPIRY_MIN_S + EXPIRY_SLACK_S
    }
}

impl Taker {
    pub fn new_record(&self, slug: &str, w: &Win, rule: &Rule, index_set: i64, mode: Option<&str>) -> Obj {
        let card = rule.spec();
        let mut r = Obj::new();
        r.insert("slug".into(), json!(slug));
        r.insert("rule".into(), json!(rule.key));
        r.insert("card".into(), json!(card.key));
        r.insert("side".into(), json!(if rule.follow || rule.stock() { w.side() } else { rule.side }));
        r.insert("mode".into(), json!(mode.unwrap_or(self.mode_of(rule))));
        if rule.follow {
            r.insert("follow".into(), json!(true));
        }
        r.insert("name".into(), json!(card.name_of(w.start)));
        r.insert("start_ms".into(), json!(w.start));
        r.insert("end_ms".into(), json!(card.end_of(w.start)));
        r.insert("market_id".into(), json!(w.mid().unwrap_or_default()));
        r.insert("index_set".into(), json!(index_set));
        r.insert("cents".into(), json!(self.settings.price_at(rule.key, w.start)));
        if rule.momentum {
            r.insert("hedge".into(), json!(true));
        }
        r.insert("orders".into(), json!([]));
        r.insert("created_ms".into(), json!(self.now()));
        r.insert("result".into(), json!(""));
        r.insert("pnl".into(), Value::Null);
        r
    }

    /// A follow rule's window: the first side its premium chose, on its record's review ("lean", "chose") — when (ms from the
    /// start), on what premium and expected lead, the cheapest offer of that side then (``best``; None: nobody sold it) and the
    /// price in force; once a window.
    pub fn note_choice(&mut self, slug: &str, w: &Win, best: Option<Decimal>, limit: Decimal, course: bool, now: i64) {
        if self.record(slug, None).and_then(|r| r.obj("lean")).is_some_and(|l| l.contains_key("chose")) {
            return;
        }
        let key = self.follow_record(slug, Some(w));
        let mut chose = Obj::new();
        chose.insert("at".into(), json!(now - w.start));
        chose.insert("side".into(), json!(w.side()));
        if let Some((premium, edge)) = w.lean {
            chose.insert("premium".into(), jf(round_to(premium, 3)));
            chose.insert("edge".into(), jf(round_to(edge, 3)));
        }
        chose.insert("best".into(), best.map(|p| jf(dec_f64(p))).unwrap_or(Value::Null));
        chose.insert("limit".into(), jf(dec_f64(limit)));
        if course {
            chose.insert("live".into(), json!(true));
        }
        if let Some(rec) = self.recs.get_mut(&key) {
            super::flow::lean_of(rec).insert("chose".into(), Value::Object(chose));
        }
        self.save_key(&key);
    }

    /// A follow rule's window: what kept a look from an order (``miss``), on its record's review ("lean", "missed") — each kind
    /// once before the start and once in the course, as first met: when (ms from the start), the side then, the kind's own
    /// numbers; a price too high keeps the cheapest offer met since as well ("low"). The two that are of a side — a price too
    /// high, an offer under the least order — are told again for the other side, should the premium turn to it with nothing
    /// ordered. Nothing once the window bought (what it bought is its review then), and a look with no side is told only
    /// after a side was chosen. A kind already there costs a bit's test; the record is written only for a new one, or a
    /// cheaper offer.
    pub fn note_miss(&mut self, slug: &str, w: &mut Win, miss: Miss) {
        if w.missed & MISS_OVER != 0 {
            return;
        }
        let now = self.now();
        let live = now >= w.start;
        let sided = matches!(miss, Miss::Price { .. } | Miss::Crumb { .. });
        if sided && w.miss_side != w.side() {
            // (another side than the one these were told for: told anew)
            for of_side in [Miss::Price { best: None, cents: 0 }, Miss::Crumb { shares: 0.0, cents: 0 }] {
                w.missed &= !(of_side.bit(false) | of_side.bit(true));
            }
            w.miss_low = [0, 0];
            w.miss_side = w.side();
        }
        let (bit, phase) = (miss.bit(live), usize::from(live));
        // (a price too high: the cheapest offer of the side on this look, tenths of a cent — 0: nobody sold it)
        let low = match &miss {
            Miss::Price { best: Some(p), .. } => (p * 1000.0).round() as i64,
            _ => 0,
        };
        if w.missed & bit != 0 && (low == 0 || (w.miss_low[phase] != 0 && low >= w.miss_low[phase])) {
            return;
        }
        let rec = self.record(slug, None);
        if rec.is_some_and(|r| filled(r) > crate::util::DUST) {
            w.missed |= MISS_OVER;
            return;
        }
        let chose = rec.and_then(|r| r.obj("lean")).is_some_and(|l| l.contains_key("chose"));
        if matches!(miss, Miss::NoSide { .. }) && !chose {
            return; // (no side yet: the premium has not reached the threshold — its marks say so)
        }
        let key = self.follow_record(slug, Some(w));
        let Some(rec) = self.recs.get_mut(&key) else { return };
        let list = super::flow::lean_of(rec).entry("missed").or_insert_with(|| json!([]));
        let Value::Array(list) = list else { return };
        let (kind, side) = (miss.kind(), w.side());
        let same = |e: &&mut Obj| e.s("kind") == kind && e.t("live") == live && (!sided || e.s("side") == side);
        let met = list.iter_mut().filter_map(Value::as_object_mut).find(same);
        let mut changed = false;
        if let Some(e) = met {
            // (on the record already — this run's, or the one before a restart: its cheapest offer alone may change)
            let had = e.of("low").map(|p| (p * 1000.0).round() as i64).unwrap_or(0);
            if low != 0 && (had == 0 || low < had) {
                e.insert("low".into(), jf(low as f64 / 1000.0));
                changed = true;
            }
            w.miss_low[phase] = if had == 0 || (low != 0 && low < had) { low } else { had };
        } else {
            let mut e = Obj::new();
            e.insert("at".into(), json!(now - w.start));
            e.insert("kind".into(), json!(kind));
            if !w.side().is_empty() && !matches!(miss, Miss::NoSide { .. }) {
                e.insert("side".into(), json!(w.side()));
            }
            if live {
                e.insert("live".into(), json!(true));
            }
            match miss {
                Miss::Price { best, cents } => {
                    e.insert("best".into(), best.map(jf).unwrap_or(Value::Null));
                    if let Some(p) = best {
                        e.insert("low".into(), jf(p));
                    }
                    e.insert("cents".into(), json!(cents));
                }
                Miss::Crumb { shares, cents } => {
                    e.insert("shares".into(), jf(shares));
                    e.insert("cents".into(), json!(cents));
                }
                Miss::Stop { pnl, open, floor, left } => {
                    for (name, value) in [("pnl", pnl), ("open", open), ("floor", floor), ("left", left)] {
                        e.insert(name.into(), jf(round_to(value, 2)));
                    }
                }
                Miss::Cap { spent, cap } => {
                    e.insert("spent".into(), jf(round_to(spent, 2)));
                    e.insert("cap".into(), jf(cap));
                }
                Miss::Money { usd } => {
                    // (what is at hand less what the orders gone out since the balance was read may take: never under nothing)
                    e.insert("usd".into(), jf(round_to(usd.max(0.0), 2)));
                }
                Miss::Closed { status } => {
                    e.insert("status".into(), json!(status));
                }
                Miss::Other => {}
                Miss::NoSide { why } | Miss::Blocked { why } => {
                    e.insert("why".into(), json!(why));
                }
            }
            list.push(Value::Object(e));
            w.miss_low[phase] = low;
            changed = true;
        }
        w.missed |= bit;
        if changed {
            self.save_key(&key);
        }
    }

    pub fn observe(&self, w: &mut Win, rule: &Rule, now: i64) -> bool {
        // (a follow rule has no makers' ladder to watch: its side is Binance's premium's, near the start — nor a momentum rule)
        if rule.follow || rule.momentum {
            return false;
        }
        let Some(seen) = &w.seen else { return false };
        if !seen.t("offer_ms") || seen.t("gone_ms") {
            return false;
        }
        let Some(mid) = w.mid() else { return false };
        let (got, stamp) = (self.stream.held(&mid), self.stream.stamp(&mid));
        let limit = Decimal::from(self.settings.price_at(rule.key, w.start)) / Decimal::from(100);
        let (Some(got), Some(stamp)) = (got, stamp) else { return false };
        if limit <= Decimal::ZERO {
            return false;
        }
        let there = dec_f64(total(&offered(&got.0, &got.1, rule.side, limit)));
        Self::clock_offers(w, there, now, stamp.0)
    }

    pub fn note_offers(w: &mut Win, levels: &[Level], best: &[Level], now: i64) -> bool {
        if let Some((p, _)) = best.first() {
            let seen = w.watch();
            let held_best = seen.of("best").unwrap_or(1.0);
            seen.insert("best".into(), jf(dec_f64(*p).min(held_best)));
        }
        let stamp = w.book_at.0;
        let noted = Self::clock_offers(w, dec_f64(total(levels)), now, stamp);
        let open = w.open_ms;
        let seen = w.watch();
        if open != 0 && !seen.t("open_ms") {
            seen.insert("open_ms".into(), json!(open));
        }
        noted
    }

    pub fn clock_offers(w: &mut Win, total: f64, now: i64, stamp: i64) -> bool {
        let there = w.there;
        let seen = w.watch();
        let mut noted = false;
        if total > seen.f("offer_max") {
            seen.insert("offer_max".into(), jf(total));
            noted = true;
        }
        if total > 0.0 && !seen.t("offer_ms") {
            seen.insert("offer_ms".into(), json!(now));
            seen.insert("offer_ts".into(), json!(stamp));
            noted = true;
        } else if seen.t("offer_ms") && !seen.t("cut_ms") && total < there - crate::util::DUST {
            seen.insert("cut_ms".into(), json!(now));
            seen.insert("cut_ts".into(), json!(stamp));
            noted = true;
        }
        if total <= 0.0 && seen.t("offer_ms") && !seen.t("gone_ms") {
            seen.insert("gone_ms".into(), json!(now));
            seen.insert("gone_ts".into(), json!(stamp));
            noted = true;
        }
        w.there = total;
        noted
    }

    pub fn save_watch(&mut self, slug: &str, w: &Win, rule: &Rule) {
        let Some(seen) = &w.seen else { return };
        if w.market.is_none()
            || self.settings.mode == "off"
            || self.settings.price_at(rule.key, w.start) <= 0
            || rule.follow
            || rule.momentum
        {
            return;
        }
        let mut rec = self.record(slug, None).cloned().unwrap_or_else(|| self.new_record(slug, w, rule, 0, None));
        let mut seen = seen.clone();
        seen.insert("start_ms".into(), json!(w.start));
        seen.insert("cents".into(), json!(self.settings.price_at(rule.key, w.start)));
        seen.insert("open".into(), json!(true));
        rec.insert("seen".into(), Value::Object(seen));
        self.save(rec);
    }

    pub fn keep_watch(&mut self, slug: &str, w: &W) {
        let w = w.borrow();
        let Some(seen) = &w.seen else { return };
        let rule = w.rule();
        if !seen.t("listed_ms")
            || w.market.is_none()
            || self.settings.mode == "off"
            || self.settings.price_at(rule.key, w.start) <= 0
            || rule.follow
            || rule.momentum
            || rule.stock()
        {
            return;
        }
        let mut rec = self.record(slug, None).cloned().unwrap_or_else(|| self.new_record(slug, &w, rule, 0, None));
        let mut seen = seen.clone();
        seen.insert("start_ms".into(), json!(w.start));
        seen.insert("cents".into(), json!(self.settings.price_at(rule.key, w.start)));
        seen.insert("bought".into(), jf(round_to(filled(&rec), 4)));
        rec.insert("seen".into(), Value::Object(seen));
        self.save(rec);
    }

    /// 只记录: what the order would have bought, at the book's prices — no order.
    pub fn paper(&mut self, slug: &str, w: &mut Win, rule: &Rule, levels: &[Level], take: Decimal, limit: Decimal, course: bool) {
        let Some(market) = &w.market else { return };
        let info = parse_market(market, self.config.fee_bps);
        let side = w.side();
        let (outcome, _) = outcome_for_side(side, &info.outcomes);
        let index_set = outcome.as_ref().map(|o| o.index_set).unwrap_or(0);
        let mut rec =
            self.record(slug, Some("paper")).cloned().unwrap_or_else(|| self.new_record(slug, w, rule, index_set, Some("paper")));
        if rule.follow {
            follow_side_of(&mut rec, side, index_set);
        }
        if rec.i("index_set") == 0 {
            rec.insert("index_set".into(), json!(index_set));
        }
        let avg = walk(levels, take);
        let mut order = Obj::new();
        order.insert("paper".into(), json!(true));
        order.insert("state".into(), json!("final"));
        order.insert("shares".into(), jf(dec_f64(take)));
        order.insert("filled".into(), jf(dec_f64(take)));
        order.insert("limit".into(), jf(dec_f64(limit)));
        order.insert("avg".into(), jf(dec_f64(avg)));
        order.insert("fee_bps".into(), json!(info.fee_bps));
        crate::rules::protocol_onto(&mut order, &info);
        order.insert("at".into(), json!(self.now()));
        if course {
            order.insert("live".into(), json!(true));
        }
        lean_onto(&mut order, w);
        order.insert("book".into(), levels_json(levels));
        push_order(&mut rec, order);
        let name = rec.s("name");
        self.save(rec);
        let cents = dec_f64(avg) * 100.0;
        w.word = format!("{}只记录：{} {:.1}¢ × {} 份", if course { "盘中 " } else { "" }, word_of(side), cents, dg(take));
        let text = format!(
            "🧪 规则吃单{}（只记录，没下单）：{name} 买{} 均价 {:.1}¢ × {} 份（{}{} ≤{}¢{}）",
            if course { "·盘中" } else { "" },
            word_of(side),
            cents,
            dg(take),
            rule.name,
            if course { "盘中" } else { "" },
            (limit * Decimal::from(100)).trunc(),
            match self.record(slug, Some("paper")).and_then(|r| r.obj("opening")).and_then(|o| o.of("premium")) {
                Some(raw) => format!("；开场时溢价 {raw:+.1} 基点"),
                None => lean_text(w),
            }
        );
        // (the US stocks': dozens of windows a day, told together once a day — Taker::stock_day)
        if rule.stock() {
            crate::info!("{text}");
        } else {
            self.notify(&text);
        }
    }

    /// The order a look would send now, unsigned: (the order, amounts, info, outcome, expires); None when the market's tokens
    /// cannot be told apart.
    pub fn order_for(
        &self,
        w: &Win,
        rule: &Rule,
        take: Decimal,
        limit: Decimal,
        course: bool,
        count: usize,
    ) -> Option<(Order, Amounts, MarketInfo, Outcome, i64)> {
        let wallet = self.wallet.as_ref()?;
        let info = parse_market(w.market.as_ref()?, self.config.fee_bps);
        let side = if rule.follow || rule.stock() { w.side() } else { rule.side };
        if side.is_empty() {
            return None;
        }
        let (outcome, assumed) = outcome_for_side(side, &info.outcomes);
        let outcome = outcome?;
        if !assumed.is_empty() {
            return None;
        }
        let expires = if course {
            expiry_for(w.end(), LIVE_STOP_MS, self.now())
        } else {
            expiry_for(w.start, super::flow::stop_of(rule), self.now())
        };
        let amounts = limit_amounts(true, to_wei(dec_f64(limit)), to_wei(dec_f64(take))).ok()?;
        // (an opening rule's orders buy the outcome the market's own rule buys: never one and the same order, whatever the
        // prices and shares of the two)
        let identity = format!(
            "rule-v1|{}|{}|{}|{}|{}|{count}{}",
            self.config.chain_id,
            wallet.maker.to_lowercase(),
            info.market_id,
            outcome.token,
            w.start,
            if rule.opening() { rule.suffix() } else { "" }
        );
        let digest = Sha256::digest(identity.as_bytes());
        let mut head = [0u8; 8];
        head.copy_from_slice(&digest[..8]);
        let salt = u64::from_be_bytes(head) % MAX_SALT;
        let order =
            build_order(wallet, info.exchange(), &outcome.token, amounts.maker, amounts.taker, info.fee_bps, expires, salt);
        Some((order, amounts, info, outcome, expires))
    }

    /// (hash, signature, signed beforehand) — the same fields always make the same order and the same signature, so an order
    /// signed ahead of the offer (presign) is the one the look would sign itself.
    pub fn sign(&mut self, order: &Order) -> Result<(String, String, bool), String> {
        let key = format!(
            "{}|{}|{}|{}|{}|{}|{}|{}",
            order.exchange,
            order.salt,
            order.token_id,
            order.maker_amount,
            order.taker_amount,
            order.fee_rate_bps,
            order.expiration,
            order.maker
        );
        if let Some((h, s)) = self.signed.get(&key) {
            return Ok((h.clone(), s.clone(), true));
        }
        let wallet = self.wallet.clone().ok_or("没有签名钱包")?;
        let (digest, signature) = wallet.sign_order(order)?;
        self.signed.insert(key, (digest.clone(), signature.clone()));
        while self.signed.len() > SIGN_CACHE {
            self.signed.shift_remove_index(0);
        }
        Ok((digest, signature, false))
    }
}

/// The order a window would send the moment the makers' ladder shows — all the window may still buy, at the rule's price —
/// signed ahead (real orders; the windows at the makers' moment, in the per-second hours or near their start).
pub fn presign(t: &mut Taker, now: i64) {
    if t.settings.mode != "on" || t.wallet.is_none() || !t.fast || !t.block(0.0, None).is_empty() {
        return;
    }
    let windows: Vec<(String, W)> = t.track.iter().map(|(s, w)| (s.clone(), w.clone())).collect();
    for (slug, w) in windows {
        let Ok(b) = w.try_borrow() else { continue };
        if b.market.is_none() || t.phase(&b, now) != "before" || b.busy {
            continue;
        }
        let rule = b.rule();
        let limit = Decimal::from(t.settings.price_at(rule.key, b.start)) / Decimal::from(100);
        if rule.follow
            || rule.momentum
            || rule.stock()
            || t.mode_of(rule) != "on"
            || !crate::rules::live_rule_at(&t.settings, rule, b.start)
            || !t.finished(&slug, rule, false).is_empty()
        {
            continue;
        }
        let rec = t.record(&slug, Some("on"));
        if rec.map(|r| open_orders(r).iter().filter(|o| !o.t("presend")).count()).unwrap_or(0) >= MAX_OPEN_ORDERS {
            continue;
        }
        let room = Decimal::from(t.settings.shares_for(rule)) - f64_dec(rec.map(held).unwrap_or(0.0));
        let count = rec.filter(|r| r.s("mode") == "on").map(own_count).unwrap_or(0);
        let Some(info) = b.market.as_ref().map(|m| parse_market(m, t.config.fee_bps)) else { continue };
        let take = t.clamp(room, info.most_a_share(limit), now);
        if take < Decimal::ONE || dec_f64(take * limit) < 1.0 {
            continue;
        }
        if let Some((order, ..)) = t.order_for(&b, rule, take, limit, false, count) {
            drop(b);
            let before = t.signed.len();
            if t.sign(&order).is_ok() && t.signed.len() > before {
                t.presigned += 1;
            }
        }
    }
}

/// The window's watch saved when its look ends — after the order it led to is out, never on its way.
struct WatchSave<'a> {
    me: &'a Me,
    slug: &'a str,
    w: &'a W,
    due: std::cell::Cell<bool>,
}

impl Drop for WatchSave<'_> {
    fn drop(&mut self) {
        if !self.due.get() {
            return;
        }
        if let (Ok(mut t), Ok(b)) = (self.me.try_borrow_mut(), self.w.try_borrow()) {
            let rule = b.rule();
            t.save_watch(self.slug, &b, rule);
        }
    }
}

/// One look at a window: its market found as Predict lists it; its book (pushed, or read); the offers at the rule's price;
/// matching's status read when there is something to buy and it has not opened; then the take.
pub async fn look(me: &Me, slug: &str, w: &W) -> Res<()> {
    let saver = WatchSave { me, slug, w, due: std::cell::Cell::new(false) };
    let watch_due = &saver.due;
    // -- the window's phase, whether it is due --
    let (rule, course, early, cents, settings, api, waiting) = {
        let mut held_t = me.borrow_mut();
        let t = &mut *held_t;
        let now = t.now();
        let rule = w.borrow().rule();
        let phase = t.phase(&w.borrow(), now);
        let course = phase == "live";
        if phase != "before" && !w.borrow().kept {
            w.borrow_mut().kept = true;
            t.keep_watch(slug, w);
        }
        if phase.is_empty() {
            if t.over(&w.borrow(), now) {
                if rule.follow {
                    t.follow_marks(now); // (a review mark of its due at this very moment: taken before it is let go)
                }
                t.track.shift_remove(slug);
                let mid = w.borrow().mid();
                if let Some(mid) = mid {
                    t.let_go_market(&mid);
                }
                t.stock_out(slug, w); // (a US stock window: its speed record, on its signal's record)
            } else {
                w.borrow_mut().word = "开场前后这几秒不下单（等这一场的起点价）".into();
            }
            return Ok(());
        }
        let mut b = w.borrow_mut();
        if !t.due(&mut b, now) {
            return Ok(());
        }
        b.look_wall = now_ms();
        b.fresh = false;
        let indexed = std::mem::take(&mut b.indexed);
        // (set off by a pre-sent order's fate that left shares free — presend::drop_presend —: an order of this look's waited
        // for that word since its book came)
        let freed = std::mem::take(&mut b.freed);
        b.freed_wall = if (0..FREED_FRESH_MS).contains(&(b.look_wall - freed)) { freed } else { 0 };
        // (an index push's look: in the course, and a follow or momentum rule's before its start — the index decides there too)
        let by_index = course || rule.follow || rule.momentum || rule.opening();
        b.index_wall = if by_index && (0..2_000).contains(&(b.look_wall - indexed)) { indexed } else { 0 };
        if let Some(mid) = b.mid() {
            // (the market's mark, or the one another window of the market took and passed on)
            let own = std::mem::take(&mut b.changed);
            b.fresh = (t.take_mark(&mid) || own) && indexed == 0;
            if !course && t.observe(&mut b, rule, now) {
                watch_due.set(true);
            }
        }
        // (an opening rule buys in the course alone: before it its market is found, its samples are counted)
        let ahead = if rule.opening() { t.live_cents(rule) > 0 } else { crate::rules::live_rule_at(&t.settings, rule, b.start) };
        if !course && !ahead {
            b.word = super::off_word(&t.settings, rule).into();
            return Ok(());
        }
        let mut cents = if course { t.live_cents(rule) } else { t.settings.price_at(rule.key, b.start) };
        // (a momentum rule's seconds in the course are the first minute's, and an opening rule's: their own price there, not held
        // to the one before)
        let early = course && now - b.start < LIVE_FULL_MS && rule.suffix().is_empty();
        if early {
            cents = cents.min(t.settings.price_at(rule.key, b.start));
        }
        let done = t.finished(slug, rule, course);
        // (nothing more bought now, its market not found yet, and orders of its on their way whose shares may come free — the
        // service began again in the seconds of its race —: the market is found below all the same, as it was before the
        // stop. Its book is followed and recorded from there on, the offers on it are seen, and the shares that come free
        // are ordered without that read first; nothing is bought on this look. Not a US stock window's, bought once at its
        // second; not while nothing is ordered anyway)
        let find = !done.is_empty()
            && b.market.is_none()
            && !rule.stock()
            && t.record(slug, None).is_some_and(crate::rules::in_flight)
            && (t.mode_of(rule) != "on" || t.block(0.0, None).is_empty());
        if !done.is_empty() && !find {
            if rule.opening() && course {
                // (bought, or recorded once: what the book has for it is looked at to the end of its minute all the same)
                if let Some((bids, asks)) = b.mid().and_then(|mid| t.stream.book(&mid)) {
                    let there = total(&offered(&bids, &asks, rule.side, Decimal::from(cents) / Decimal::from(100)));
                    let best = offered(&bids, &asks, rule.side, Decimal::new(99, 2)).first().map(|l| l.0);
                    t.note_opening_book(slug, best, there, now - b.start);
                }
            }
            if !course && !rule.follow && !rule.stock() {
                // (its shares all held — pre-sent orders on their way —: the pushed book looked at all the same, so an offer at
                // the rule's price is on the record from its first sight and ends the pre-sending — the shares that come free
                // are this look's to buy)
                if let Some((bids, asks)) = b.mid().and_then(|mid| t.stream.book(&mid)) {
                    let limit = Decimal::from(t.settings.price_at(rule.key, b.start)) / Decimal::from(100);
                    let levels = offered(&bids, &asks, rule.side, limit);
                    let best: Vec<Level> = offered(&bids, &asks, rule.side, Decimal::new(99, 2)).into_iter().take(1).collect();
                    b.book_at = b.mid().and_then(|mid| t.stream.stamp(&mid)).unwrap_or((0, 0));
                    b.offer = !levels.is_empty();
                    b.offer_orderable = orderable(&levels, limit);
                    if b.offer_orderable && t.in_presend(&b, now) {
                        b.presend_over = true;
                        t.mark_presend_over(slug);
                    }
                    if Taker::note_offers(&mut b, &levels, &best, now) {
                        watch_due.set(true);
                    }
                }
            }
            b.word = done;
            return Ok(());
        }
        if t.mode_of(rule) == "on" {
            let why = t.block(0.0, None);
            if !why.is_empty() {
                if rule.follow && b.market.is_some() && (course || now >= t.follow_from(&b)) {
                    b.miss = Some(t.block_miss(&why)); // (its seconds: no side is chosen while nothing may be ordered)
                }
                b.word = why;
                return Ok(());
            }
        }
        if b.market.is_none() {
            b.probe_ms = now;
            t.reads += 1;
        }
        (rule, course, early, cents, t.settings.clone(), t.api.clone(), if find { done } else { String::new() })
    };
    // -- the market, as Predict lists it --
    if w.borrow().market.is_none() {
        let now = me.borrow().now();
        w.borrow_mut().probes += 1;
        let Some(market) = api.category_market(crate::rules::market_slug(slug)).await? else {
            w.borrow_mut().word = "还没发布".into();
            return Ok(());
        };
        let mut t = me.borrow_mut();
        let mut b = w.borrow_mut();
        let question = if market.t("question") { market.s("question") } else { market.s("title") };
        let problem = rule.spec().title_problem(&question, b.start);
        if !problem.is_empty() {
            b.word = format!("市场标题和场次对不上：{problem}");
            b.probe_ms = now + 10 * 60_000;
            return Ok(());
        }
        if crate::predict::protocol_of(&market).is_none() {
            b.word = UNKNOWN_PROTOCOL.into();
            b.unknown_protocol = true; // (told: troubles_now)
            b.probe_ms = now + 10 * 60_000;
            return Ok(());
        }
        if !book_up_first(&market) {
            b.word = "这个市场把“跌”列在第一个结果，盘口方向未确认，不做".into();
            b.probe_ms = now + 10 * 60_000;
            return Ok(());
        }
        drop(b);
        if !same(&t, slug, w) {
            return Ok(());
        }
        let mut b = w.borrow_mut();
        let open = market.s("tradingStatus").to_uppercase() == "OPEN";
        b.market = Some(market);
        b.listed_ms = now;
        b.status_ms = now;
        t.index_market(slug, &b);
        if open {
            b.open_ms = now;
        }
        let seen = b.watch();
        if seen.i("listed_ms") == 0 {
            seen.insert("listed_ms".into(), json!(now));
        }
        let ids: std::collections::BTreeSet<String> = t.by_market.keys().cloned().collect();
        t.stream.want(&ids); // subscribed now, not at the tick's end
    }
    if !waiting.is_empty() {
        // (its market found, for the looks to come: the one its book's first push sets off, the one a fate that frees its
        // shares asks for — this one bought nothing, as it said)
        w.borrow_mut().word = waiting;
        return Ok(());
    }
    // -- a follow rule's side for this look: Binance's premium's, RULE_OIL_SHUT_FROM_S before the start on and in the course
    // (its market found and its book subscribed long before) --
    if rule.follow {
        let t = me.borrow();
        let now = t.now();
        let mut b = w.borrow_mut();
        if !course && now < t.follow_from(&b) {
            b.word = format!("开场前 {} 秒起才按币安价差看", g(t.settings.follow.from_at(b.start)));
            b.look_ms = now; // (looked at: the next due by the window's pace, not at every turn)
            return Ok(());
        }
        let lean = t.lean(slug, &b, now);
        b.lean = lean.premium.map(|p| (p, lean.edge));
        if lean.side.is_empty() {
            b.word = format!("{}{}", if course { "盘中：" } else { "" }, lean.why);
            b.miss = Some(Miss::NoSide { why: lean.why });
            b.look_ms = now;
            super::flow::hold_break(&mut b);
            if t.follow_held(slug).is_none() {
                b.chosen = ""; // (the side it pointed to before is no longer what it says: none bought on it, none kept)
            }
            return Ok(());
        }
        if b.chosen != lean.side {
            b.chosen = lean.side;
            t.record_window(slug, &b); // (its recording's window line says the side from here on: the replay looks at that one)
        }
        // (RULE_INDEX_HOLD_S: the side said by one sample of Binance's after another that long — never a second's jump of the
        // index, never one sample looked at again)
        let left = super::flow::hold_left(&mut b, lean.side, t.sample_at(rule), t.settings.hold_ms());
        if left > 0 {
            b.word = format!(
                "{}按价差该买{}（溢价 {:+.1} 基点、预期领先 {:.1} 基点），{}",
                if course { "盘中：" } else { "" },
                crate::rules::word_of(lean.side),
                lean.premium.unwrap_or(0.0),
                lean.edge,
                super::flow::hold_word(t.settings.index_hold_s, left)
            );
            b.look_ms = now;
            return Ok(());
        }
    }
    // -- a momentum rule's window: bought only once the quarter before it went its way, in its seconds around the start --
    if rule.momentum {
        let t = me.borrow();
        let now = t.now();
        let mut b = w.borrow_mut();
        let why = t.hedge_why(&b, now);
        if !why.is_empty() {
            b.word = format!("{}{}", if course { "盘中：" } else { "" }, why);
            b.look_ms = now; // (looked at: the next due by the window's pace, not at every turn)
            super::flow::hold_break(&mut b);
            return Ok(());
        }
        // (RULE_INDEX_HOLD_S before the start, by the index of the moment; from the start on the quarter's result is a candle
        // that closed: it changes no more, and nothing is waited out for it)
        let left = if course { 0 } else { super::flow::hold_left(&mut b, rule.side, t.sample_at(rule), t.settings.hold_ms()) };
        if left > 0 {
            b.word = format!("上一个 15 分钟跌了，{}", super::flow::hold_word(t.settings.index_hold_s, left));
            b.look_ms = now;
            return Ok(());
        }
    }
    // -- an opening rule's window: Binance's premium at its start — noted there, once — and in each sample since; the run of
    // samples may have begun before the start --
    if rule.opening() {
        let mut held_t = me.borrow_mut();
        let t = &mut *held_t;
        let now = t.now();
        let mut b = w.borrow_mut();
        b.look_ms = now; // (looked at: the next due by the window's pace, not at every turn)
        if !course && now < t.opening_from(&b) {
            b.word = format!("开场那一刻看币安溢价，≥{} 基点就在开场后 {} 秒内买", g(t.settings.opening.bps), OPENING_UNTIL_MS / 1000);
            return Ok(());
        }
        t.note_opening(slug, &b, now);
        let why = t.opening_why(slug, &b, now);
        if !why.is_empty() {
            b.word = why;
            super::flow::hold_break(&mut b);
            return Ok(());
        }
        let left = super::flow::hold_left(&mut b, rule.side, t.sample_at(rule), t.settings.hold_ms());
        if !course {
            b.word = "溢价够了，等开场".into();
            return Ok(());
        }
        if left > 0 {
            b.word = format!("溢价够了，{}", super::flow::hold_word(t.settings.index_hold_s, left));
            return Ok(());
        }
    }
    // -- a US stock window: one look, RULE_STOCK_AT_MS before its start, on the side its signal set 8 s before it (stock.rs) --
    if rule.stock() {
        let mut held_t = me.borrow_mut();
        let t = &mut *held_t;
        let now = t.now();
        let mut b = w.borrow_mut();
        b.look_ms = now;
        let stock = &t.settings.stock;
        let st = b.stock.clone().unwrap_or_default();
        // (its speed record: what the book in hand holds at the rule's price, noted at each look that buys nothing — without
        // a side to buy, before its moment, after its one look: Taker::stock_watch. The look that buys notes the book it
        // takes: stock_found)
        if b.chosen.is_empty() {
            t.stock_watch(&mut b, stock.cents, now);
            b.word = super::stock::stock_word(&st, b.start, now, stock);
            return Ok(());
        }
        // (the signal judged again on the settings in force now, its numbers as they were read: a side, a judge or a threshold
        // changed since it was set)
        let off = super::stock::stock_changed(&st, b.chosen, stock);
        if now < b.start - stock.at_ms {
            t.stock_watch(&mut b, stock.cents, now);
            b.word = if off.is_empty() {
                format!(
                    "信号买{}（{}），开场前 {} 秒看盘口买",
                    word_of(b.chosen),
                    super::stock::stock_numbers(&st),
                    g(stock.at_ms as f64 / 1000.0)
                )
            } else {
                off
            };
            return Ok(());
        }
        if st.t("looked") {
            t.stock_watch(&mut b, stock.cents, now);
            b.word = "这一场已经看过一次盘口了（只看一次，不追）".into();
            return Ok(());
        }
        b.stock.get_or_insert_with(Obj::new).insert("looked".into(), json!(true));
        b.speed.look = now;
        t.stock_record_now(slug, &b);
        if !off.is_empty() {
            drop(b);
            drop(held_t);
            stock_missed(me, slug, w, format!("{off}，这一场不买"), None);
            return Ok(());
        }
    }
    // -- the book --
    let (mid, pushed, asked) = {
        let mut t = me.borrow_mut();
        let now = t.now();
        let mut b = w.borrow_mut();
        b.look_ms = now;
        if early && t.mode_of(rule) == "paper" {
            b.word = "盘中：只记录模式从开场 1 分钟后按盘中的价格记一次（第 1 分钟的价格和盘前一样）".into();
            return Ok(());
        }
        if cents <= 0 {
            b.word = if early {
                "盘中：开场后第 1 分钟最高按盘前的价格买（盘前价格是 0，不买），1 分钟后按盘中的价格".into()
            } else {
                "盘前不买这条（盘前价格是 0），开场 1 分钟后按盘中的价格买".into()
            };
            return Ok(());
        }
        if course {
            drop(b);
            let why = t.live_guard(slug, rule, now);
            // (RULE_INDEX_HOLD_S: gold's judges — lead or premium — saying yes that long; a follow rule's side, the hedge's gate
            // and an opening rule's premium were held above)
            let judged = !rule.follow && rule.suffix().is_empty();
            if !why.is_empty() {
                let mut held = w.borrow_mut();
                held.word = format!("盘中：{why}");
                if judged {
                    super::flow::hold_break(&mut held);
                }
                return Ok(());
            }
            b = w.borrow_mut();
            if judged {
                let left = super::flow::hold_left(&mut b, rule.side, t.sample_at(rule), t.settings.hold_ms());
                if left > 0 {
                    b.word = format!("盘中：{}已经领先，{}", rule.word(), super::flow::hold_word(t.settings.index_hold_s, left));
                    return Ok(());
                }
            }
        }
        let mid = b.mid().unwrap_or_default();
        let mut pushed = t.stream.book(&mid);
        let asked = mono();
        if t.fast {
            t.fast_looks += 1;
            if pushed.is_none() {
                let got = t.stream.held(&mid);
                if let Some(got) = got.filter(|g| t.stream.alive() || asked - g.2 <= FAST_STALE_S) {
                    pushed = Some((got.0, got.1));
                } else if !rule.stock() && asked - b.rest_at.unwrap_or(-1e9) < FAST_STALE_S {
                    // (a US stock window has this one look only: it reads its book itself, whoever tried a moment ago)
                    b.word = "每秒检查：等盘口（推送还没送到，REST 轮流读取中）".into();
                    return Ok(());
                } else {
                    b.rest_at = Some(asked);
                }
            }
        }
        if pushed.is_none() {
            t.reads += 1;
        }
        (mid, pushed, asked)
    };
    let stream = me.borrow().stream.clone();
    // (a US stock window's speed record: how long its look's own read of the book took, read or not — None: the book was in
    // hand already)
    let mut book_ms = None;
    let (bids, asks, from_push, read_stamp) = match pushed {
        Some((b, a)) => (b, a, true, 0),
        None => {
            let (b, a, stamp) = if rule.stock() {
                let start = w.borrow().start;
                let read = stock_book(me, &api, &mid, start).await;
                book_ms = Some(((mono() - asked) * 1000.0).round() as i64);
                match read {
                    Ok(book) => book,
                    Err(why) => {
                        me.borrow().stock_unread(&mut w.borrow_mut(), book_ms);
                        stock_missed(me, slug, w, format!("盘口没读到（{why}），这一场不买"), None);
                        return Ok(());
                    }
                }
            } else {
                api.orderbook_stamped(&mid).await?
            };
            // (either way the book in hand is the newest there is: the change that came while the read was out — the market's
            // mark, or this window's own once another window took that — is this look's)
            let book = match stream.held(&mid) {
                Some(got) if got.2 > asked => {
                    (got.0, got.1, true, 0) // a book was pushed while this read was out: the push is the newer
                }
                _ => {
                    let (b, a) = (Rc::new(b), Rc::new(a));
                    stream.merge(&mid, (*b).clone(), (*a).clone(), asked, stamp);
                    (b, a, false, stamp)
                }
            };
            let mut seen = w.borrow_mut();
            me.borrow().take_mark(&mid);
            seen.changed = false;
            drop(seen);
            book
        }
    };
    // -- the offers --
    let pending_read = {
        let mut held_t = me.borrow_mut();
        let t = &mut *held_t;
        let now = t.now();
        let mut b = w.borrow_mut();
        b.book_at = if from_push { t.stream.stamp(&mid).unwrap_or((0, 0)) } else { (read_stamp, now_ms()) };
        // (who brought the book: a REST read — the look's own, or one beside the pushes merged in — or a push)
        b.book_rest = !from_push || t.stream.via_rest(&mid);
        let limit = Decimal::from(cents) / Decimal::from(100);
        let side = b.side();
        let mut levels = if limit > Decimal::ZERO { offered(&bids, &asks, side, limit) } else { vec![] };
        if course && t.mode_of(rule) == "paper" && !levels.is_empty() {
            if let Some(rec) = t.record(slug, None) {
                let bought: f64 = rec_orders(rec).filter(|o| o.t("paper") && !o.t("live")).map(|o| o.f("filled")).sum();
                levels = without(&levels, f64_dec(bought));
            }
        }
        b.offer = !levels.is_empty();
        b.offer_orderable = orderable(&levels, limit);
        if levels.is_empty() {
            b.rushed = false;
        } else if !course && b.offer_orderable && t.in_presend(&b, now) {
            // (an offer at the rule's price worth an order shows in the pre-send window: the window's own order takes it from here
            // — presend.rs; a crumb under Predict's least order is no offer here: none of ours takes it)
            b.presend_over = true;
            t.mark_presend_over(slug);
        }
        let best: Vec<Level> = offered(&bids, &asks, side, Decimal::new(99, 2)).into_iter().take(1).collect();
        if !course && !rule.follow && !rule.stock() && Taker::note_offers(&mut b, &levels, &best, now) {
            watch_due.set(true);
        }
        if rule.follow {
            t.note_choice(slug, &b, best.first().map(|l| l.0), limit, course, now);
        }
        if rule.stock() {
            t.stock_found(slug, &mut b, best.first().map(|l| l.0), total(&levels), now, book_ms);
        }
        if rule.opening() {
            t.note_opening_book(slug, best.first().map(|l| l.0), total(&levels), now - b.start);
        }
        if levels.is_empty() {
            let shown = (limit * Decimal::from(100)).trunc();
            let word = format!(
                "{}盘口没有 ≤{shown}¢ 的{}{}{}",
                if course { "盘中：" } else { "" },
                word_of(side),
                match best.first() {
                    Some((p, _)) => format!("（最低 {}¢）", g(dec_f64(*p) * 100.0)),
                    None => "（没人卖）".into(),
                },
                lean_text(&b)
            );
            if rule.stock() {
                // (its one look ends here)
                drop(b);
                drop(held_t);
                stock_missed(me, slug, w, format!("{word}，这一场不买"), Some(Decimal::ZERO));
                return Ok(());
            }
            if rule.follow {
                b.miss = Some(Miss::Price { best: best.first().map(|l| dec_f64(l.0)), cents: cents_of(limit) });
            }
            b.word = word;
            return Ok(());
        }
        let mut read = false;
        if b.open_ms == 0 {
            let near = b.start - now <= NEAR_MS;
            if !b.rushed {
                b.rushed = true;
                drop(b);
                super::flow::rush(t, me, slug, w);
                b = w.borrow_mut();
            }
            let every = if near || t.fast { FAST_S } else { OFFER_STATUS_S };
            if (now - b.status_ms) as f64 >= every * 1000.0 && !crate::sync::running(&b.status_task) {
                b.status_ms = now;
                read = true;
            }
        }
        (levels, limit, read)
    };
    let (levels, limit, read) = pending_read;
    if read {
        // (beside the look, never waited on here: a push for this window while the read is out is looked at at once — not
        // after it, however long Predict takes to answer (12 s at the most); the status OPEN nudges the window, and that look
        // buys)
        let task = spawn(super::flow::verify_status(me.clone(), slug.to_string(), w.clone()));
        w.borrow_mut().status_task = Some(task);
    }
    // -- the take --
    let decided = {
        let t = me.borrow();
        let now = t.now();
        let pace = t.rush_pace();
        let mut b = w.borrow_mut();
        if t.phase(&b, now) != if course { "live" } else { "before" } {
            // (the book's read took that long: past the line no real order goes out, so no paper one is recorded either)
            b.word = "开场前 15 秒（盘中：结束前 15 秒）已到，这一轮不下单也不记录".into();
            return Ok(());
        }
        let there = total(&levels);
        if b.open_ms == 0 {
            let status = b.market.as_ref().map(|m| m.s("tradingStatus")).filter(|s| !s.is_empty()).unwrap_or_else(|| "?".into());
            b.word = format!(
                "盘口已有 ≤{}¢ 的{} {} 份，等撮合开启就买（现在 {status}{}）",
                (limit * Decimal::from(100)).trunc(),
                word_of(b.side()),
                dg(there),
                if Taker::rushing(&b) { format!("，每 {} 秒读一次状态", g(pace)) } else { String::new() }
            );
            if rule.follow {
                b.miss = Some(Miss::Closed { status });
            }
            return Ok(());
        }
        let size = t.settings.shares_for(rule);
        let rec = t.record(slug, None);
        let room = Decimal::from(size) - f64_dec(rec.map(held).unwrap_or(0.0));
        let mut take = there.min(room);
        let cents_shown = (limit * Decimal::from(100)).trunc();
        // (what a share takes of the money at the most: its limit — on the second protocol Predict's fee on top of it too)
        let each = b.market.as_ref().map(|m| most_a_share(m, limit, t.config.fee_bps)).unwrap_or(limit);
        if t.mode_of(rule) == "on" {
            // (the pre-sent orders on their way are counted whole in ``room`` — held — and in ``fresh`` — claims —, never here)
            let out: Vec<&Obj> = rec.map(open_orders).unwrap_or_default().into_iter().filter(|o| !o.t("presend")).collect();
            if out.len() >= MAX_OPEN_ORDERS {
                b.word = format!("这一场已有 {} 张单在途，等它们的结果", out.len());
                return Ok(());
            }
            if t.other_side_out(slug) {
                b.word = OTHER_SIDE_OUT.into();
                b.miss = rule.follow.then_some(Miss::Other);
                return Ok(());
            }
            let claimed = f64_dec(rec.map(claims).unwrap_or(0.0));
            let fresh = there - claimed;
            if fresh < Decimal::ONE && rule.stock() && claimed <= Decimal::ZERO {
                // (a US stock window's one look, and a crumb there: a book short of its shares, counted with the others — as
                // the record-only mode counts it — and never left with the signal's "would buy" as its last word)
                let why = format!(
                    "盘口 ≤{cents_shown}¢ 的{}只有 {} 份，不够 {} 份整笔，这一场不买",
                    word_of(b.side()),
                    dg(there),
                    room.floor()
                );
                drop(b);
                drop(t);
                stock_missed(me, slug, w, why, Some(there));
                return Ok(());
            }
            if fresh < Decimal::ONE {
                // (under a share left: what the orders on their way take — or, none out, a crumb no order takes)
                b.word = if claimed > Decimal::ZERO {
                    format!("盘口 ≤{cents_shown}¢ 的{} {} 份，在途的单正在吃", word_of(b.side()), dg(there))
                } else {
                    if rule.follow {
                        b.miss = Some(Miss::Crumb { shares: dec_f64(there), cents: cents_of(limit) });
                    }
                    format!("盘口 ≤{cents_shown}¢ 的{}只有 {} 份，不够一张最小订单", word_of(b.side()), dg(there))
                };
                return Ok(());
            }
            // (never a US stock window's: it buys its shares whole when the book holds them, not an order for more than is there)
            let sweep = !rule.stock()
                && fresh >= Decimal::from(SWEEP_SHARES)
                && (fresh >= room / Decimal::from(SWEEP_PART) || t.sprinting(&b, now));
            take = if sweep { room } else { fresh.min(room) };
            if let Some(usd_left) = t.usd(None) {
                let afford = (f64_dec(usd_left.max(0.0)) / each).floor();
                if afford < Decimal::ONE || dec_f64(afford * limit) < 1.0 {
                    b.word = format!("USDT 余额 ${} 不够一张最小订单", comma(usd_left, 2));
                    b.miss = rule.follow.then_some(Miss::Money { usd: usd_left });
                    return Ok(());
                }
                take = take.min(afford);
            }
        }
        // (real orders': what a rule only records is a sample of its windows, cut short by no cap)
        if t.settings.max_day_usd != 0.0 && t.mode_of(rule) == "on" {
            let left = t.settings.max_day_usd - t.spent_today(now, "on");
            take = take.min(f64_dec(left.max(0.0)) / each);
            if left < 1.0 {
                b.word = format!(
                    "今天已花 ${}，到了每天上限 ${}（RULE_MAX_DAY_USD）",
                    comma(t.settings.max_day_usd - left, 2),
                    g(t.settings.max_day_usd)
                );
                let (spent, cap) = (t.settings.max_day_usd - left, t.settings.max_day_usd);
                b.miss = rule.follow.then_some(Miss::Cap { spent, cap });
                return Ok(());
            }
        }
        if t.mode_of(rule) == "on" {
            if let Some(left) = t.risk_left(None) {
                take = take.min(f64_dec(left.max(0.0)) / each);
                if left < 1.0 {
                    b.word = format!(
                        "算上没结算的仓位 ${}，今天最坏情况已到 RULE_MAX_DAILY_LOSS_USD 的停机线 {}：不开新单",
                        comma(t.open_risk(None), 2),
                        crate::util::money(t.loss_floor().unwrap_or(0.0))
                    );
                    if rule.follow {
                        b.miss = t.stop_miss();
                    }
                    return Ok(());
                }
            }
        }
        take = take.floor();
        if rule.stock() && take < room.floor() {
            // (a US stock window buys its shares whole or not at all: the book short of them at its price — or the money, the
            // day's cap, the loss line —, its one look ends here)
            let why = if there < room {
                format!(
                    "盘口 ≤{cents_shown}¢ 的{}只有 {} 份，不够 {} 份整笔，这一场不买",
                    word_of(b.side()),
                    dg(there),
                    room.floor()
                )
            } else {
                format!("余额或额度只够 {take} 份，不够 {} 份整笔，这一场不买", room.floor())
            };
            drop(b);
            drop(t);
            stock_missed(me, slug, w, why, (there < room).then_some(there));
            return Ok(());
        }
        if take < Decimal::ONE || dec_f64(take * limit) < 1.0 {
            b.word = format!(
                "盘口 ≤{cents_shown}¢ 的{}只有 {} 份，不够一张最小订单（或额度、余额剩得不够）",
                word_of(b.side()),
                dg(there)
            );
            if rule.follow {
                // (the offer itself under the least order — or one worth an order that the money's limits cut to under it)
                let least = dec_f64((Decimal::ONE / limit).ceil().max(Decimal::ONE) * each);
                b.miss = if !orderable(&levels, limit) {
                    Some(Miss::Crumb { shares: dec_f64(there), cents: cents_of(limit) })
                } else if t.mode_of(rule) == "on" {
                    t.short_miss(now, least)
                } else {
                    None
                };
            }
            return Ok(());
        }
        if t.settings != settings {
            b.word = "设置刚改过：这一轮不下单，下一轮按新设置重新看".into();
            look_again(&mut b);
            return Ok(());
        }
        (take, t.mode_of(rule) == "paper")
    };
    let (take, is_paper) = decided;
    if is_paper {
        let mut t = me.borrow_mut();
        let mut b = w.borrow_mut();
        t.paper(slug, &mut b, rule, &levels, take, limit, course);
        return Ok(());
    }
    place(me, slug, w, rule, &levels, take, limit, course).await
}

/// A US stock window's book read for its one look: a read that failed is tried again, a book pushed meanwhile taken, until the
/// window's last moment (STOCK_STOP_MS before its ``start``); why there is none by then.
async fn stock_book(me: &Me, api: &Rc<PredictApi>, mid: &str, start: i64) -> Result<(Vec<Level>, Vec<Level>, i64), String> {
    let mut why = String::new();
    loop {
        let left = start - super::stock::STOCK_STOP_MS - me.borrow().now();
        if left <= 0 {
            return Err(if why.is_empty() { "最后几百毫秒里没读完".into() } else { why });
        }
        let limit = std::time::Duration::from_millis(left as u64);
        match tokio::time::timeout(limit, api.orderbook_stamped(mid)).await {
            Ok(Ok(book)) => return Ok(book),
            Ok(Err(error)) => why = clean(&error),
            Err(_) => return Err("开场前 6 秒还没读回来".into()),
        }
        crate::sync::sleep(super::stock::STOCK_AGAIN_S).await;
        let pushed = me.borrow().stream.book(mid);
        if let Some((bids, asks)) = pushed {
            return Ok(((*bids).clone(), (*asks).clone(), 0));
        }
    }
}

/// A US stock window's one look ended with nothing bought: ``why``, in its word and on its record (``there``: the shares its
/// book had at the rule's price, too few or none).
fn stock_missed(me: &Me, slug: &str, w: &W, why: String, there: Option<Decimal>) {
    let mut t = me.borrow_mut();
    let state = {
        let mut b = w.borrow_mut();
        b.word = why.clone();
        let st = b.stock.get_or_insert_with(Obj::new);
        st.insert("why".into(), json!(why));
        if let Some(there) = there {
            st.insert("depth".into(), jf(dec_f64(there)));
            st.insert("short".into(), json!(true));
        }
        st.clone()
    };
    let key = t.key_of(slug, None);
    if let Some(rec) = t.recs.get_mut(&key) {
        rec.insert("stock".into(), Value::Object(state));
        t.save_key(&key);
    }
}

/// A window whose look came to nothing for the settings changed under it: due again at once on the ones in force — a US stock
/// window's one look not spent, made again right after this one (flow::look_now).
fn look_again(b: &mut Win) {
    b.look_ms = 0;
    if b.rule().stock() {
        if let Some(st) = b.stock.as_mut() {
            st.shift_remove("looked");
        }
        b.again = true;
    }
}

/// The word of a window held back by Taker::other_side_out().
const OTHER_SIDE_OUT: &str = "同一场反方向的单还没有结果或没撤完，等它撤掉再买（不和自己的单成交）";

impl Taker {
    /// Whether another window on ``key``'s market that buys the other side (黄金休市跌后买跌 beside 黄金休市 4 档 and
    /// 黄金休市开场溢价: Down beside Up, each followed under its own key) has an order that may rest on the book: buying this side
    /// would meet it — Predict trades nobody with themselves, it drops the taker's order. (Withdrawn a second and a half after
    /// it went; a pre-sent one never rests.)
    pub fn other_side_out(&self, key: &str) -> bool {
        use crate::rules::{HEDGE_SUFFIX, OPENING_SUFFIX};
        let slug = crate::rules::market_slug(key);
        let others: &[&str] = if key.ends_with(HEDGE_SUFFIX) { &["", OPENING_SUFFIX] } else { &[HEDGE_SUFFIX] };
        others.iter().any(|suffix| {
            let rec = self.recs.get(&rid(&format!("{slug}{suffix}"), "on"));
            rec.is_some_and(|rec| open_orders(rec).iter().any(|o| !o.t("presend")))
        })
    }

    /// Why a US stock order of ``usd`` (0: one on its record already) may not go out beside those of the windows starting with its
    /// own ("" when it may): RULE_STOCK_MOST_USD, what a start's US stock windows may cost together — by the real records of every
    /// US stock there is, not by the windows followed now: one taken out of RULE_STOCK_SYMBOLS once its order is out has spent
    /// its part all the same.
    pub fn stock_over(&self, start: i64, usd: f64) -> String {
        let most = self.settings.stock.most_usd;
        if most <= 0.0 {
            return String::new();
        }
        let recs = crate::rules::RULES.iter().filter(|r| r.stock());
        let recs = recs.filter_map(|r| self.recs.get(&rid(&crate::rules::track_key(r, start), "on")));
        let out: f64 = recs.flat_map(crate::rules::orders).map(spent).sum();
        if out + usd <= most + 0.005 {
            return String::new();
        }
        if usd == 0.0 {
            return format!(
                "算上这张单，同一时刻开场的美股要花 ${}，超过合计上限 ${}（RULE_STOCK_MOST_USD），这一场不买",
                comma(out, 2),
                g(most)
            );
        }
        format!(
            "同一时刻开场的美股已经买了 ${}，再买 ${} 会超过合计上限 ${}（RULE_STOCK_MOST_USD），这一场不买",
            comma(out, 2),
            comma(usd, 2),
            g(most)
        )
    }
}

/// What an order cost, or may yet: the fills once it is over, the whole of it before that.
fn spent(o: &Obj) -> f64 {
    if crate::rules::is_final(o.state()) { crate::rules::order_cost(o) } else { crate::rules::order_most(o, o.f("shares")) }
}

/// Why an order's exchange cannot take the USDT it needs: what the account approved it for is short of it. (The second
/// protocol has an exchange of its own: approved once more, for all its markets.)
pub fn approval_word(exchange: &str) -> &'static str {
    if exchange == crate::wallet::PREDICT_EXCHANGE {
        "Predict 新协议的交易所还没授权（在 Predict 网站用这个账户、在同类市场上手动买一次最小的单，网站会顺带授权；只要一次）"
    } else {
        "交易所授权额度不足（在 Predict 网站用这个账户交易一次，或运行 huice 的 python main.py --approve）"
    }
}

#[allow(clippy::too_many_arguments)]
pub async fn place(
    me: &Me,
    slug: &str,
    w: &W,
    rule: &'static Rule,
    levels: &[Level],
    take: Decimal,
    limit: Decimal,
    course: bool,
) -> Res<()> {
    let (settings, info, usd, cached, api, read_now) = {
        let mut held_t = me.borrow_mut();
        let t = &mut *held_t;
        let b = w.borrow();
        let Some(market) = &b.market else { return Ok(()) };
        let info = parse_market(market, t.config.fee_bps);
        let usd = info.most(dec_f64(take * limit));
        let why = t.block(usd, None);
        if !why.is_empty() {
            let miss = rule.follow.then(|| t.block_miss(&why));
            drop(b);
            let mut b = w.borrow_mut();
            b.miss = miss;
            b.word = why;
            return Ok(());
        }
        let side = b.side();
        let (outcome, assumed) = outcome_for_side(side, &info.outcomes);
        if outcome.is_none() || !assumed.is_empty() {
            drop(b);
            let word = format!("认不出{}的代币：{}", word_of(side), if assumed.is_empty() { "缺字段".to_string() } else { assumed });
            let mut b = w.borrow_mut();
            b.miss = rule.follow.then(|| Miss::Blocked { why: word.clone() });
            b.word = word;
            return Ok(());
        }
        let cached = t.allowance.get(info.exchange()).copied();
        let now = t.now();
        let mut read_now = false;
        if t.chain.is_some() {
            match cached {
                Some((at, amount)) if amount >= ALLOWANCE_UNLIMITED => {
                    if now - at > ALLOWANCE_LONG_MS && !crate::sync::running(&t.allowance_task) {
                        t.allowance_task = Some(spawn(super::flow::read_allowance_quietly(me.clone(), info.exchange())));
                    }
                }
                Some((at, _)) if now - at <= ALLOWANCE_MS => {}
                _ => read_now = true,
            }
        }
        (t.settings.clone(), info, usd, cached, t.api.clone(), read_now)
    };
    let cached = if read_now { Some(super::flow::read_allowance(me, info.exchange()).await?) } else { cached };
    if let Some((_, amount)) = cached {
        if amount < to_wei(usd) {
            let mut b = w.borrow_mut();
            b.word = approval_word(info.exchange()).into();
            b.miss = rule.follow.then(|| Miss::Blocked { why: b.word.clone() });
            return Ok(());
        }
    }
    api.ensure_auth().await?;
    // -- from here to the request started nothing is waited for: the day's cap, the balance and the window's shares are
    // counted again on the records as they stand now (another window's order may have gone out meanwhile)
    let send = {
        let mut held_t = me.borrow_mut();
        let t = &mut *held_t;
        if t.settings != settings {
            let mut b = w.borrow_mut();
            b.word = "设置刚改过：这张单不下了，下一轮按新设置重新看".into();
            look_again(&mut b);
            return Ok(());
        }
        let now = t.now();
        let mut b = w.borrow_mut();
        if t.phase(&b, now) != if course { "live" } else { "before" } || !same(t, slug, w) {
            b.word = "开场前 15 秒（盘中：结束前 15 秒）已到，这张单不下了".into();
            return Ok(());
        }
        let key = rid(slug, "on");
        let (bought, count) = t.recs.get(&key).map(|r| (held(r), own_count(r))).unwrap_or((0.0, 0));
        let room = Decimal::from(t.settings.shares_for(rule)) - f64_dec(bought);
        let take = t.clamp(take.min(room), info.most_a_share(limit), now);
        let usd = info.most(dec_f64(take * limit));
        if rule.stock() {
            // (whole or not at all, by the records as they stand now — the batch's other windows' orders among them —, and
            // within what the batch may cost)
            let why = if take < room.floor() {
                format!("余额或额度只够 {take} 份，不够 {} 份整笔，这一场不买", room.floor())
            } else {
                t.stock_over(b.start, usd)
            };
            if !why.is_empty() {
                drop(b);
                drop(held_t);
                stock_missed(me, slug, w, why, None);
                return Ok(());
            }
        }
        if take < Decimal::ONE || dec_f64(take * limit) < 1.0 {
            return Ok(());
        }
        if t.other_side_out(slug) {
            b.word = OTHER_SIDE_OUT.into();
            b.miss = rule.follow.then_some(Miss::Other);
            return Ok(());
        }
        let why = t.block(usd, None);
        if !why.is_empty() {
            b.miss = rule.follow.then(|| t.block_miss(&why));
            b.word = why;
            return Ok(());
        }
        let exchange = info.exchange();
        let Some((order, amounts, info, outcome, expires)) = t.order_for(&b, rule, take, limit, course, count) else {
            b.word = format!("认不出{}的代币", word_of(b.side()));
            b.miss = rule.follow.then(|| Miss::Blocked { why: b.word.clone() });
            return Ok(());
        };
        if order.exchange != exchange {
            return Ok(()); // (another market under its id meanwhile — moved to the other protocol: looked at again as that)
        }
        // the record's shares are the ones signed: Predict keeps 5 significant digits of a quantity (a whole number up to the
        // settings' 100 000 keeps every one; a longer one is cut, and its fills are read against what was cut)
        let take = Decimal::try_from_i128_with_scale(amounts.taker as i128, 18).map(|d| d.normalize()).unwrap_or(take);
        let (digest, signature, ahead) = t.sign(&order).map_err(crate::util::RemoteError::new)?;
        if ahead {
            t.presign_hits += 1;
        }
        let (book_ts, seen_wall) = b.book_at;
        let hash = digest.to_lowercase();
        let mut o = Obj::new();
        o.insert("hash".into(), json!(hash));
        o.insert("id".into(), json!(""));
        o.insert("state".into(), json!("placing"));
        o.insert("shares".into(), jf(dec_f64(take)));
        o.insert("limit".into(), jf(dec_f64(limit)));
        o.insert("filled".into(), json!(0.0));
        o.insert("avg".into(), Value::Null);
        o.insert("fee_bps".into(), json!(info.fee_bps));
        crate::rules::protocol_onto(&mut o, &info);
        o.insert("at".into(), json!(now));
        o.insert("expires".into(), json!(expires));
        o.insert("book".into(), levels_json(levels));
        o.insert("book_ts".into(), json!(book_ts));
        o.insert("seen_wall".into(), json!(seen_wall));
        if b.book_rest {
            o.insert("via".into(), json!("rest"));
        }
        o.insert("fresh".into(), json!(b.fresh));
        o.insert("look_wall".into(), json!(b.look_wall));
        // (its book in hand before the fate of a pre-sent order left it shares: held back until then — the race's line says so)
        if b.freed_wall != 0 && seen_wall != 0 && b.freed_wall >= seen_wall {
            o.insert("freed_wall".into(), json!(b.freed_wall));
        }
        o.insert("signed_wall".into(), json!(now_ms()));
        if ahead {
            o.insert("presigned".into(), json!(true));
        }
        if b.open_wall != 0 && b.rush_wall != 0 && !b.open_told {
            o.insert("open_wait".into(), json!(b.open_wall - b.rush_wall));
            o.insert("open_reads".into(), json!(b.rush_reads));
        }
        o.insert("seen".into(), jf(dec_f64(total(levels))));
        if course {
            o.insert("live".into(), json!(true));
        }
        // (set off by Binance's push: in the course, or a follow rule's before its start)
        if b.index_wall != 0 {
            o.insert("index_wall".into(), json!(b.index_wall));
        }
        lean_onto(&mut o, &b);
        b.open_told = true;
        if !t.recs.contains_key(&key) {
            let rec = t.new_record(slug, &b, rule, outcome.index_set, Some("on"));
            t.recs.insert(key.clone(), rec);
        }
        let side = b.side();
        drop(b);
        let rec = t.recs.get_mut(&key).expect("the window's record");
        if rule.follow {
            follow_side_of(rec, side, outcome.index_set);
        }
        if rec.i("index_set") == 0 {
            rec.insert("index_set".into(), json!(outcome.index_set));
        }
        push_order(rec, o);
        t.sending.insert(hash.clone(), slug.to_string()); // (on its way from here: follow() leaves it to send(), which ends it)
        t.decided.insert(hash.clone(), settings);
        let body = Rc::new(order_body(&order, &signature, &digest, amounts.price_per_share));
        (key, hash, body, take)
    };
    // the request started within this very call: its bytes out before anything else gets a turn; the look does not wait for
    // the answer — another change of this window's book is looked at at once
    let (key, hash, body, take) = send;
    let task = start_now(send_order(me.clone(), slug.to_string(), w.clone(), rule, key.clone(), hash, body, take, limit));
    let mut t = me.borrow_mut();
    t.save_key(&key); // (the record written behind once the request is out: its journal line went before it)
    if let Some(task) = task {
        t.sends.push(task);
    }
    Ok(())
}

/// What a failed order request tells about the order: nothing went out (a local gate, the keys' cooldown, a 429), Predict
/// refused it outright (a 4xx that is no conflict nor a duplicate), or it may be there (a timeout, a lost answer, a 5xx, a
/// 408 or 499 from a gateway, a 409) — then it is looked for by its hash and never sent again.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Placed {
    NotSent,
    Refused,
    Maybe,
}

pub fn sent_or_not(error: &crate::util::RemoteError) -> Placed {
    if error.unsent() {
        return Placed::NotSent;
    }
    let status = error.status();
    if status == 429 {
        return Placed::NotSent;
    }
    // (408, 499: a gateway's word on a request that may have reached Predict all the same — looked for by its hash, as an
    // answer lost; 409 and a duplicate's words: the order may be there)
    let definite = (error.kind == Kind::Rejected || (400..500).contains(&status)) && ![408, 409, 499].contains(&status);
    if definite && !says_duplicate(&clean(error), &error.code) {
        return Placed::Refused;
    }
    Placed::Maybe
}

/// An answer that says the order is there already (409, a duplicate's words or name): looked for by its hash at once, and
/// taken as never placed once it stays unfound (CONFLICT_MISSES reads over CONFLICT_GRACE_MS).
pub fn answered_duplicate(error: &crate::util::RemoteError) -> bool {
    error.status() == 409 || says_duplicate(&clean(error), &error.code)
}

pub(super) struct Sending(pub(super) Me, pub(super) String);

impl Drop for Sending {
    fn drop(&mut self) {
        if let Ok(mut t) = self.0.try_borrow_mut() {
            t.sending.remove(&self.1);
            t.decided.remove(&self.1);
        }
    }
}

/// One prepared order out: its hash on the disk first (a crash in between is found by it), then the request; Predict's answer
/// onto the record. The order is "on its way" (``sending`` — follow() leaves it alone) from the moment place() recorded it
/// until this is wholly done, its rest withdrawn when real trading stopped meanwhile.
#[allow(clippy::too_many_arguments)]
pub async fn send_order(
    me: Me,
    slug: String,
    w: W,
    rule: &'static Rule,
    key: String,
    hash: String,
    body: Rc<Vec<u8>>,
    take: Decimal,
    limit: Decimal,
) {
    let _sending = Sending(me.clone(), hash.clone());
    // -- the journal: the order's line on disk before its request leaves --
    let (journalled, protocol) = {
        let mut t = me.borrow_mut();
        let order = t.order_of(&key, &hash).cloned().unwrap_or_default();
        (!order.is_empty() && t.journal_write(&key, &order), crate::rules::order_protocol(&order))
    };
    if !journalled {
        // no journal line (none open, or the disk refused it): the record itself must be on disk before the request leaves —
        // queued now, and the flush waits for it (a waiter counts what was queued when it was made)
        let (persistent, waiter) = {
            let mut t = me.borrow_mut();
            t.save_key(&key);
            let wait = t.flush_wait_s;
            (t.store.persistent(), t.store.flush_waiter(wait))
        };
        if persistent && !crate::store::flush_async(waiter).await {
            let mut t = me.borrow_mut();
            if let Some(o) = t.order_mut(&key, &hash) {
                o.insert("state".into(), json!("not_sent"));
                o.insert("error".into(), json!("数据库写入未完成，没有发单"));
            }
            t.save_key(&key);
            let name = t.recs.get(&key).map(|r| r.s("name")).unwrap_or_default();
            w.borrow_mut().word = "没下成：数据库写入未完成，没有发单".into();
            t.note(&format!("{name} 没下成：数据库写入未完成，没有发单"));
            return;
        }
    }
    let api = {
        let mut t = me.borrow_mut();
        t.sending.insert(hash.clone(), slug.clone());
        if let Some(o) = t.order_mut(&key, &hash) {
            o.insert("sent_wall".into(), json!(now_ms()));
        }
        t.api.clone()
    };
    let gate = api.order_gate(&hash);
    // the request started — its bytes handed to the network in this very turn — and only then, for the recording, written
    // down that it left; then its answer waited for
    let mut request = std::pin::pin!(api.create_order(protocol, body, gate));
    let first = std::future::poll_fn(|cx| std::task::Poll::Ready(request.as_mut().poll(cx))).await;
    me.borrow().record_order(&key, &hash, "order");
    let result = match first {
        std::task::Poll::Ready(result) => result,
        std::task::Poll::Pending => request.await,
    };
    let gone = result.as_ref().is_err_and(|error| crate::predict::says_moved(&error.code));
    let (withdraw, state, moved) = {
        let mut t = me.borrow_mut();
        let now = t.now();
        let halted = t.halted();
        t.decided.remove(&hash);
        let moved = gone && t.refused_as_moved(&w, protocol);
        let mut named = String::new();
        let Some(o) = t.order_mut(&key, &hash) else { return };
        match result {
            Ok(created) => {
                named = created.hash.clone();
                o.insert("id".into(), json!(created.order_id));
                o.insert("state".into(), json!("open"));
                o.insert("next_ms".into(), json!(now + FILL_READ_MS));
                // its way out, in parts: the wait for the key's budget and a slot, a new connection (if one was needed),
                // and the moment its bytes were all written
                o.insert("queued_ms".into(), jf(round_to(created.queued_ms, 1)));
                if let Some(c) = created.connect_ms {
                    o.insert("connect_ms".into(), jf(round_to(c, 1)));
                }
                if created.wrote_wall > 0 {
                    o.insert("wrote_wall".into(), json!(created.wrote_wall));
                }
            }
            Err(error) if error.unsent() => {
                o.insert("state".into(), json!("not_sent"));
                o.insert("error".into(), json!(clean(&error)));
                if error.kind == Kind::NoConnection {
                    o.insert("no_connection".into(), json!(true));
                }
                o.shift_remove("sent_wall");
            }
            Err(error) => {
                let text = clean(&error);
                match sent_or_not(&error) {
                    Placed::NotSent => {
                        o.insert("state".into(), json!("not_sent"));
                        o.insert("error".into(), json!(text));
                    }
                    Placed::Refused => {
                        o.insert("state".into(), json!("rejected"));
                        o.insert("error".into(), json!(text));
                    }
                    Placed::Maybe => {
                        // a timeout, a lost answer, a 409 or a duplicate: it may exist, its rest on the book — looked for by
                        // its hash as soon as an answered one is read, never sent again
                        let duplicate = answered_duplicate(&error);
                        o.insert("state".into(), json!("unknown"));
                        o.insert("error".into(), json!(text));
                        o.insert("next_ms".into(), json!(now + FILL_READ_MS));
                        if duplicate {
                            o.insert("conflict".into(), json!(true));
                        }
                    }
                }
            }
        }
        o.insert("answered_wall".into(), json!(now_ms()));
        let state = o.state().to_string();
        let out = (state == "open" && o.t("id") && halted, state, moved);
        t.record_order(&key, &hash, "answer");
        t.check_hash(&hash, &named);
        out
    };
    if withdraw {
        // real trading stopped while the request was out: its rest withdrawn now, by the id this answer brought
        super::orders::withdraw_one(&me, &key, &hash).await;
    }
    let mut t = me.borrow_mut();
    t.save_key(&key);
    let state_now = t.order_of(&key, &hash).map(|o| o.state().to_string()).unwrap_or(state);
    if state_now == "open" || state_now == "unknown" {
        drop(t);
        super::flow::wake_in(&me, FILL_READ_MS as f64 / 1000.0 + 0.01);
        t = me.borrow_mut();
    }
    let order = t.order_of(&key, &hash).cloned().unwrap_or_default();
    let live = if order.t("live") { "盘中 " } else { "" };
    let cents_shown = (limit * Decimal::from(100)).trunc();
    // (the side the record buys: a follow rule's is the window's own)
    let bought = t.recs.get(&key).map(|r| word_of(&r.s("side"))).unwrap_or(rule.word());
    let word = match state_now.as_str() {
        "open" => format!("{live}已下单：{bought} ≤{cents_shown}¢ × {} 份", dg(take)),
        "unknown" => format!("{live}下单结果未知（{}），按哈希核对", order.s("error")),
        other => format!("{live}没下成：{}", if order.t("error") { order.s("error") } else { other.to_string() }),
    };
    let name = t.recs.get(&key).map(|r| r.s("name")).unwrap_or_default();
    let mut b = w.borrow_mut();
    b.word = word;
    if never_placed(&state_now) {
        let error = if order.t("error") { order.s("error") } else { state_now.clone() };
        drop(b);
        t.note(&format!("{name} 没下成：{error}"));
        let mut b = w.borrow_mut();
        let held_back = state_now == "not_sent" && RECHECKED.iter().any(|p| order.s("error").starts_with(p));
        b.held_back = if held_back { b.held_back + 1 } else { 0 };
        if state_now == "not_sent" && order.t("no_connection") {
            b.look_ms = t.now() + CONNECT_RETRY_MS; // (the network: tried again in a moment, never hammered)
        } else if moved {
            // (its market found again at once: MAX_REJECTS bounds how often — a US stock window's one look with it: the order
            // went nowhere, and nothing else looks at such a window again within its last seconds)
            look_again(&mut b);
            if std::mem::take(&mut b.again) {
                drop(b);
                drop(t);
                spawn(super::flow::look_now(me.clone(), slug.clone(), w.clone()));
            }
        } else if !held_back || b.held_back >= HELD_BACK_MAX {
            b.held_back = 0;
            b.look_ms = t.now() + REJECT_PAUSE_MS;
        } else {
            look_again(&mut b);
            if std::mem::take(&mut b.again) {
                // (a US stock window: nothing else looks at it again within its last seconds)
                drop(b);
                drop(t);
                spawn(super::flow::look_now(me.clone(), slug.clone(), w.clone()));
            }
        }
    } else {
        b.held_back = 0;
        let trip = order.i("answered_wall") - if order.t("sent_wall") { order.i("sent_wall") } else { order.i("answered_wall") };
        crate::info!("规则吃单下单：{name} {bought} ≤{cents_shown}¢ × {} 份 → {state_now}（往返 {trip} ms）", dg(take));
    }
}

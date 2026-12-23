//! 美股 15 分钟（RULE_STOCK_*）：12 只美股和 ETF 的每一场 15 分钟涨跌，各按自己的币安 USDT 永续定方向。
//!
//! 场次按币安指数结算，指数跟着永续走、慢十几分钟：开场前永续比指数高（低）得多，指数开场后多半往上（下）补。
//!
//! 开场前 57 秒（那一分钟 3 秒前收完）读币安的 1 分钟 K 线：永续和指数最近 120 根，每根“永续收盘比指数收盘高多少”（基点）的均值
//! 是平时的差，D = 最新一根减去它（rules::stock_d）；指数最近 255 根算近 4 小时每 15 分钟一般动多少（rules::stock_vol）。
//! 开场前 7.8 秒读永续在开场前 8 秒或之前的最后一笔成交，和那时的指数，定方向（RULE_STOCK_JUDGE）：
//!   gap（默认）：缺口 = 成交价比指数高多少 − 平时的差；到 RULE_STOCK_GAP_BPS、也到波动的 RULE_STOCK_GAP 倍才买（stock_gap_side）。
//!   ds：M = 成交价比 D 最后那根永续收盘涨跌多少，S = D + M；D、S 都到门槛才买（stock_side）。
//! 开场前 RULE_STOCK_AT_MS（6.64 秒）看一次盘口：规则价以内整笔 RULE_STOCK_SHARES 份买得到才买（look.rs 的美股那一段），开场前
//! 6 秒起不再发单。只做 RULE_STOCK_HOURS 的时段（默认盘前、盘后：指数跟得慢的是这两段）。
//!
//! 来源：ds 是两份 2026-12-19 的研究交接（LoadedTriggerExtend888 的 375 笔美股买入，12-09～12-18）里写给开发的“C”规则，三个实例
//! （12-15 18:15 AVGO、12-17 18:15 AMZN 和 AVGO）用币安存档逐位核对过；gap 是 2026-12-23 用币安 7-01～12-21 的存档（12 只、174 天）
//! 比出来的，见 README。两个都没有盘口历史可查：先只记录（RULE_STOCK=paper）。
//!
//! 场次只在开场前 STOCK_PLAN_MS 才跟上（找市场、订阅盘口），开场前 6 秒放开：一天一千多场，不像黄金那样提前一天订阅。
//! 每场的数字记在窗口上（Win.stock），有信号的场次另建记录（买没买到都结算、都算方向对错），每一批的汇总留在 control:stock。

use super::*;
use crate::rules::{
    RULES, STOCK_BARS, STOCK_GAP_MOST, STOCK_INDEX_BARS, StockBasis, dec_f64, filled, stock_d, stock_gap, stock_gap_least, stock_gap_side,
    stock_m, stock_side, stock_vol, word_of,
};
use crate::sync::{sleep, spawn};
use crate::util::{DUST, bj, g, round_to};
use std::collections::BTreeMap;

/// D 在开场前这么久读（120 根里最新那根开场前 60 秒收完：留 3 秒给币安把它写完）。
pub const STOCK_D_AT_MS: i64 = 57_000;
/// D 第一次没读成，开场前这么久再读一次。
pub const STOCK_D_RETRY_MS: i64 = 45_000;
/// S 用的最后一笔成交：开场前这么久或更早的。
pub const STOCK_S_AT_MS: i64 = 8_000;
/// S 在开场前这么久去读（比上面晚 200 ms：币安把那一刻之前的成交都写进去）。RULE_STOCK_AT_MS 不能比它早。
pub const STOCK_S_ASK_MS: i64 = 7_800;
/// 美股这条规则最晚的发单时刻：开场前这么久（其他规则是 STOP_MS 15 秒）。
pub const STOCK_STOP_MS: i64 = 6_000;
/// 从这时（开场前）到 STOCK_STOP_MS 不让大的计算（复盘、状态、CSV）占住发单的线程：S 的读数回来、看盘口、发单都在这两秒里。
pub const STOCK_QUIET_MS: i64 = 8_300;
/// 那一次看盘口，读失败了隔这么久（秒）再读，直到上面那个时刻。
pub const STOCK_AGAIN_S: f64 = 0.03;
/// 美股场次提前这么久才跟上：找市场、订阅盘口。
pub const STOCK_PLAN_MS: i64 = 4 * 60_000;
/// 找最后一笔成交时依次看的时段（开场前 8 秒往前）：先窄后宽，一页最多 1000 笔。gap 判断只看前两段：更旧的成交和现在的指数
/// 不是一回事（存档里盘前盘后的信号，成交都在最近两分钟内）。
pub const STOCK_TRADE_SPANS: [i64; 3] = [10_000, 120_000, 900_000];
pub const STOCK_GAP_SPANS: usize = 2;
/// control:stock 留多少批（一天）。
pub const STOCK_LOG_KEPT: usize = 96;

/// The stock rule's window state's number ``k`` (Win.stock).
fn num(st: &Obj, k: &str) -> Option<f64> {
    st.get(k).and_then(Value::as_f64)
}

/// Whether Binance's minutes were read for a batch's row (stock_log_batch): its D is a number — 0 is one, the perpetual level
/// with its index.
pub fn stock_read(row: &Obj) -> bool {
    num(row, "d").is_some()
}

/// What a signal was set on, in words: the gap and how it stands to the stock's usual move — or D and S.
pub fn stock_numbers(st: &Obj) -> String {
    match (num(st, "gap"), num(st, "vol")) {
        (Some(gap), Some(vol)) if vol > 0.0 => format!("缺口 {gap:+.1} 基点、波动的 {:.2} 倍", gap.abs() / vol),
        _ => format!("D {:+.1}、S {:+.1} 基点", st.f("d"), st.f("s")),
    }
}

/// Whether a window whose minutes are in may have a signal yet: the gap judge's from half its threshold on — the last minute may
/// make up the rest —, the first judge's at its own. (Connections are kept warm for those: Taker::conns_wanted.)
pub fn stock_may(st: &Obj, stock: &crate::config::Stock) -> bool {
    let Some(d) = num(st, "d") else { return false };
    if !stock.gap {
        return d.abs() >= stock.d_bps;
    }
    num(st, "vol").is_some_and(|vol| d.abs() >= 0.5 * stock_gap_least(vol, stock.gap_bps, stock.gap_times))
}

/// What the reads of 8 s before the start brought: the perpetual's last trade (its time, its price) — and, for the gap judge,
/// the index then (its own time, its price).
struct Tick {
    at: i64,
    price: f64,
    index: Option<(i64, f64)>,
}

impl Taker {
    /// The stock windows followed now: (slug, window).
    pub fn stock_windows(&self) -> Vec<(String, W)> {
        self.track.iter().filter(|(_, w)| w.borrow().rule().stock()).map(|(s, w)| (s.clone(), w.clone())).collect()
    }

    /// The soonest moment after ``now`` a stock window's step is due (its loop sleeps till then): its D, its D again, its S,
    /// its one look.
    pub fn stock_next(&self, now: i64) -> Option<i64> {
        let at_ms = self.settings.stock.at_ms;
        let mut next: Option<i64> = None;
        for (_, w) in self.stock_windows() {
            let b = w.borrow();
            let empty = Obj::new();
            let st = b.stock.as_ref().unwrap_or(&empty);
            let mut due = vec![];
            if !st.contains_key("d") {
                due.push(b.start - STOCK_D_AT_MS);
                due.push(b.start - STOCK_D_RETRY_MS);
            }
            if !st.t("s_asked") {
                due.push(b.start - STOCK_S_ASK_MS);
            }
            if !st.t("buy_asked") {
                due.push(b.start - at_ms);
            }
            for at in due.into_iter().filter(|at| *at > now) {
                next = Some(next.map_or(at, |n| n.min(at)));
            }
        }
        next
    }

    /// A stock window's signal on its record (made now if it has none): the side the signal set — bought or not —, the outcome
    /// it holds, the numbers it was set on. A record with one is reviewed at the settlement (orders::review_due): its signal
    /// right or wrong whether or not anything was bought.
    pub fn stock_record(&mut self, slug: &str, w: &Win) {
        let Some(st) = w.stock.clone() else { return };
        let side = st.s("side");
        if side.is_empty() {
            return;
        }
        let index_set = w
            .market
            .as_ref()
            .and_then(|m| crate::predict::outcome_for_side(&side, &crate::predict::parse_market(m, self.config.fee_bps).outcomes).0)
            .map(|o| o.index_set)
            .unwrap_or(0);
        let key = self.key_of(slug, None);
        if !self.recs.contains_key(&key) {
            let rec = self.new_record(slug, w, w.rule(), index_set, None);
            self.recs.insert(key.clone(), rec);
        }
        if let Some(rec) = self.recs.get_mut(&key) {
            rec.insert("side".into(), json!(side));
            if rec.i("index_set") == 0 {
                rec.insert("index_set".into(), json!(index_set));
            }
            rec.insert("stock".into(), Value::Object(st));
        }
        self.save_key(&key);
    }

    /// A stock window at its one look: its signal on the record of the mode in force now — RULE_STOCK (or the whole taker's
    /// mode) changed since the signal was set, that is another record than the signal's, which then says why it holds none.
    pub fn stock_record_now(&mut self, slug: &str, w: &Win) {
        if self.record(slug, None).is_some_and(|r| r.obj("stock").is_some()) {
            return;
        }
        let now = mode_name(self.mode_for(slug));
        self.stock_left(slug, &format!("看盘口前改成了“{now}”，这一场记在那边"));
        self.stock_record(slug, w);
    }

    /// Why a US stock signal came to nothing, on its record — whichever mode's it is — when no order of it went out and it says
    /// nothing yet: the settings follow its window no more, or record it elsewhere.
    pub fn stock_left(&mut self, slug: &str, why: &str) {
        for mode in ["on", "paper"] {
            let key = rid(slug, mode);
            let Some(rec) = self.recs.get_mut(&key) else { continue };
            if rec_orders(rec).next().is_some() {
                continue;
            }
            let Some(st) = rec.get_mut("stock").and_then(Value::as_object_mut).filter(|st| !st.t("why")) else { continue };
            st.insert("why".into(), json!(why));
            self.save_key(&key);
        }
    }

    /// Why a US stock order of the record's ``side`` may not leave after all ("" when it may), judged right before it does: the
    /// window's signal under the settings in force, and what the windows of its start cost with it (RULE_STOCK_MOST_USD).
    pub fn stock_guard(&self, slug: &str, side: &str, start: i64) -> String {
        let Some(w) = self.track.get(slug) else { return "这一场不在跟踪".into() };
        let Ok(b) = w.try_borrow() else { return STATE_BUSY.into() };
        let why = b.stock.as_ref().map_or("没有信号".to_string(), |st| stock_changed(st, side, &self.settings.stock));
        // (the order is on its record already: counted among them)
        if why.is_empty() { self.stock_over(start, 0.0) } else { why }
    }

    /// What a stock window's one look found on its side — the cheapest offer, the shares at the rule's price —, bought or not: on
    /// its record, saved with what comes of the look.
    pub fn stock_found(&mut self, slug: &str, w: &mut Win, best: Option<Decimal>, there: Decimal) {
        let st = w.stock.get_or_insert_with(Obj::new);
        if let Some(best) = best {
            st.insert("ask".into(), jf(round_to(dec_f64(best) * 100.0, 2)));
        }
        st.insert("depth".into(), jf(dec_f64(there)));
        let st = st.clone();
        let key = self.key_of(slug, None);
        if let Some(rec) = self.recs.get_mut(&key) {
            rec.insert("stock".into(), Value::Object(st));
        }
    }

    /// Once each trading day, in the hour New York has no windows (from 20:10): what the US stock rule's last day came to. (Its
    /// windows recorded only send no message each: there are dozens a day.)
    pub fn stock_day(&mut self, now: i64) {
        const TOLD: &str = "control:stock_day";
        let (_, hour, minute) = crate::clock::et_parts(now);
        if self.settings.mode == "off" || self.settings.stock.mode == "off" || hour != 20 || minute < 10 {
            return;
        }
        let day = day_of(now);
        if self.store.get(TOLD) == Some(json!(day)) {
            return;
        }
        self.store.put(TOLD, &json!(day));
        // (real ones and recorded only: each by its own record — the setting may have changed in the middle of the day)
        let (real, paper) = by_mode(&self.stock_recs(now - DAY_MS));
        let text = match (real.is_empty(), paper.is_empty()) {
            (true, true) => return,
            (true, false) => format!("（只记录，没下单）：{}。", stock_tally(&paper)),
            (false, true) => format!("（真实下单）：{}。", stock_tally(&real)),
            (false, false) => format!("：\n· 真实下单：{}\n· 只记录（没下单）：{}\n", stock_tally(&real), stock_tally(&paper)),
        };
        self.notify(&format!("📊 美股 15 分钟，过去一天{text}更多看 /status"));
    }

    /// The records of the US stock windows with a signal that started at ``since`` or later.
    fn stock_recs(&self, since: i64) -> Vec<&Obj> {
        self.recs
            .values()
            .filter(|r| r.i("start_ms") >= since && r.sv("rule").starts_with("stock_") && r.obj("stock").is_some())
            .collect()
    }

    /// A batch of stock windows (one start) once its signals are set: each symbol's numbers, side and why — the status's last
    /// batches (control:stock, STOCK_LOG_KEPT of them).
    pub fn stock_log_batch(&mut self, start: i64, rows: Vec<Obj>) {
        let mut batch = Obj::new();
        batch.insert("start".into(), json!(start));
        batch.insert("rows".into(), Value::Array(rows.into_iter().map(Value::Object).collect()));
        self.stock_log.retain(|b| b.i("start") != start);
        self.stock_log.push_back(batch);
        while self.stock_log.len() > STOCK_LOG_KEPT {
            self.stock_log.pop_front();
        }
        let saved: Vec<Value> = self.stock_log.iter().cloned().map(Value::Object).collect();
        self.store.put("control:stock", &Value::Array(saved));
    }
}

/// The stock rule's clock: each step of each stock window followed, at its moment (stock_tick), sleeping till the next.
pub async fn stock_loop(me: Weak<RefCell<Taker>>) {
    loop {
        let wait_ms = {
            let Some(me) = me.upgrade() else { return };
            if me.borrow().stop.is_set() {
                return;
            }
            stock_tick(&me);
            let t = me.borrow();
            let now = t.now();
            t.stock_next(now).map(|at| (at - now).clamp(5, 1_000)).unwrap_or(1_000)
        };
        sleep(wait_ms as f64 / 1000.0).await;
    }
}

/// The stock windows' steps due now: the minutes' reads (STOCK_D_AT_MS, once more at STOCK_D_RETRY_MS), the batch's signals
/// (STOCK_S_ASK_MS: the trade, and the index, read for those that may have one — the gap judge's all, the first judge's whose D
/// reached its threshold —, the others set at once), the one look of those with a side (RULE_STOCK_AT_MS before the start,
/// before STOCK_STOP_MS).
pub fn stock_tick(me: &Me) {
    let mut d_jobs: Vec<(String, W, &'static str, i64)> = vec![];
    let mut s_jobs: BTreeMap<i64, Vec<(String, W, &'static str, bool)>> = BTreeMap::new();
    let mut buys: Vec<(String, W)> = vec![];
    {
        let t = me.borrow();
        if t.settings.mode == "off" || t.settings.stock.mode == "off" {
            return;
        }
        let now = t.now();
        let stock = &t.settings.stock;
        for (slug, w) in t.stock_windows() {
            let mut b = w.borrow_mut();
            let (start, symbol) = (b.start, b.rule().spec().symbol);
            let st = b.stock.get_or_insert_with(Obj::new);
            let tries = st.i("d_try");
            let late = now >= start - STOCK_S_ASK_MS;
            if !st.contains_key("d")
                && !late
                && ((tries == 0 && now >= start - STOCK_D_AT_MS) || (tries == 1 && now >= start - STOCK_D_RETRY_MS))
            {
                st.insert("d_try".into(), json!(tries + 1));
                d_jobs.push((slug.clone(), w.clone(), symbol, start));
            }
            if late && !st.t("s_asked") && now < start - STOCK_STOP_MS {
                st.insert("s_asked".into(), json!(true));
                let read = if stock.gap { num(st, "vol").is_some() } else { num(st, "d").is_some_and(|d| d.abs() >= stock.d_bps) };
                s_jobs.entry(start).or_default().push((slug.clone(), w.clone(), symbol, read));
            }
            let side = b.chosen;
            let st = b.stock.get_or_insert_with(Obj::new);
            if !side.is_empty() && !st.t("buy_asked") && now >= start - stock.at_ms && now < start - STOCK_STOP_MS {
                st.insert("buy_asked".into(), json!(true));
                // (its look at its moment, whatever the pace of the looks before it: due at once)
                b.look_ms = 0;
                buys.push((slug, w.clone()));
            }
        }
    }
    let mut tasks = vec![];
    if !d_jobs.is_empty() {
        tasks.push(spawn(stock_d_read(me.clone(), d_jobs)));
    }
    for (start, jobs) in s_jobs {
        tasks.push(spawn(stock_s_read(me.clone(), start, jobs)));
    }
    for (slug, w) in buys {
        tasks.push(spawn(super::flow::look_now(me.clone(), slug, w)));
    }
    if !tasks.is_empty() {
        let mut t = me.borrow_mut();
        t.stock_tasks.retain(|h| !h.is_finished());
        t.stock_tasks.extend(tasks);
    }
}

/// D of each of ``jobs`` (slug, window, Binance symbol, start): its minutes read (the perpetual's and the index's closes) beside
/// the others', D, the usual gap, the close it ended on and the index's usual move on the window the moment they are in — or why
/// not. (Each by itself: a slow symbol's read holds no other's.)
async fn stock_d_read(me: Me, jobs: Vec<(String, W, &'static str, i64)>) {
    let (feed, gap) = {
        let t = me.borrow();
        (t.index.clone(), t.settings.stock.gap)
    };
    let reads = jobs.into_iter().map(|(_, w, symbol, start)| {
        let feed = feed.clone();
        async move {
            let read = async {
                let Some(feed) = feed else { return Err("没有币安行情".to_string()) };
                let from = |bars: usize| start - (bars as i64 + 1) * 60_000;
                let bars = feed.stock_bars(symbol, from(STOCK_BARS), from(STOCK_INDEX_BARS), start - 60_000).await;
                let bars = bars.map_err(|e| format!("读不到币安 K 线：{}", clean_error(&e)))?;
                let basis = stock_d(&bars.pairs, start)?;
                // (the first judge does without the index's usual move)
                match stock_vol(&bars.index, start) {
                    Err(why) if gap => Err(why),
                    vol => Ok((basis, vol.ok())),
                }
            };
            let res = read.await;
            let mut b = w.borrow_mut();
            let st = b.stock.get_or_insert_with(Obj::new);
            match res {
                Ok((StockBasis { d, mean, close }, vol)) => {
                    st.insert("d".into(), jf(round_to(d, 4)));
                    st.insert("mean".into(), jf(mean));
                    st.insert("close".into(), jf(close));
                    if let Some(vol) = vol {
                        st.insert("vol".into(), jf(round_to(vol, 4)));
                    }
                    st.remove("d_why");
                }
                Err(why) => {
                    st.insert("d_why".into(), json!(why));
                }
            }
        }
    });
    futures_util::future::join_all(reads).await;
}

/// The batch starting at ``start``'s signals: the last trade at or before 8 s before it — and, for the gap judge, the index now,
/// beside it — read for those of ``jobs`` (slug, window, Binance symbol, read?) that may have one, each one's signal set the
/// moment its own reads are in (stock_signal) — a slow symbol holds no other's buy —; the batch on the log once all are.
async fn stock_s_read(me: Me, start: i64, jobs: Vec<(String, W, &'static str, bool)>) {
    let (feed, gap) = {
        let t = me.borrow();
        (t.index.clone(), t.settings.stock.gap)
    };
    let cut = start - STOCK_S_AT_MS;
    let reads = jobs.into_iter().map(|(slug, w, symbol, read)| {
        let (me, feed) = (me.clone(), feed.clone());
        async move {
            let tick = async {
                if !read {
                    return Ok(None);
                }
                let Some(feed) = feed else { return Err("没有币安行情".to_string()) };
                let spans = if gap { &STOCK_TRADE_SPANS[..STOCK_GAP_SPANS] } else { &STOCK_TRADE_SPANS[..] };
                let index = async {
                    if !gap {
                        return Ok(None);
                    }
                    feed.stock_index(symbol).await.map(Some).map_err(|e| format!("读不到币安指数：{}", clean_error(&e)))
                };
                let (last, index) = futures_util::future::join(feed.last_trade(symbol, cut, spans), index).await;
                let last = last.map_err(|e| format!("读不到币安成交：{}", clean_error(&e)))?;
                let index = index?;
                Ok(last.map(|(at, price)| Tick { at, price, index }))
            };
            let tick = tick.await;
            let row = stock_signal(&mut me.borrow_mut(), &slug, &w, symbol, cut, read, tick);
            // (S come after the buy's moment — a slow read —: its look now, not at the clock's next tick)
            let due = {
                let t = me.borrow();
                let now = t.now();
                now >= start - t.settings.stock.at_ms && now < start - STOCK_STOP_MS
            };
            if due {
                stock_tick(&me);
            }
            row
        }
    });
    let rows = futures_util::future::join_all(reads).await;
    me.borrow_mut().stock_log_batch(start, rows);
}

/// The side a window's kept numbers (Win.stock, as they were read) say under ``stock``, or "" and why. The one judge of a signal:
/// where it is set (stock_signal), at the window's look and right before its order leaves (stock_buys) — each time under the
/// settings in force then, on the same numbers: nothing is read again.
pub fn stock_judge(st: &Obj, stock: &crate::config::Stock) -> (&'static str, String) {
    let Some(d) = num(st, "d") else {
        return ("", if st.t("d_why") { st.s("d_why") } else { "没读到 D".into() });
    };
    let Some(p8) = num(st, "p8") else { return ("", "没读到开场前 8 秒的成交".into()) };
    if !stock.gap {
        let s = d + stock_m(p8, num(st, "close").unwrap_or(p8));
        let side = stock_side(d, s, stock.d_bps, stock.s_bps);
        let why = match side {
            "" if d.abs() < stock.d_bps => format!("D {d:+.1} 不到 ±{}", g(stock.d_bps)),
            "" => format!("S {s:+.1} 不到 ±{}", g(stock.s_bps)),
            _ => String::new(),
        };
        return (side, why);
    }
    // (the first judge reads no index: switched to this one after its reads, there is none to hold the trade against)
    let Some(index) = num(st, "i8") else { return ("", "开场前 8 秒没读币安指数，算不出缺口".into()) };
    let (Some(mean), Some(vol)) = (num(st, "mean"), num(st, "vol")) else { return ("", "没算出近来的波动".into()) };
    let (gap, least) = (stock_gap(p8, index, mean), stock_gap_least(vol, stock.gap_bps, stock.gap_times));
    let old = st.i("i8_age");
    if old > crate::index::STALE_MS {
        return ("", format!("币安指数 {} 秒没更新，不按价差买", old / 1000));
    }
    if gap.abs() >= STOCK_GAP_MOST {
        return ("", format!("缺口 {gap:+.0} 基点，大得不正常，不买"));
    }
    let side = stock_gap_side(gap, least);
    (side, if side.is_empty() { format!("缺口 {gap:+.1} 基点，不到 ±{least:.1}") } else { String::new() })
}

/// What a window's kept numbers say to buy under ``stock``: stock_judge()'s side, or "" and why — none, or one RULE_STOCK_SIDES
/// leaves out.
pub fn stock_buys(st: &Obj, stock: &crate::config::Stock) -> (&'static str, String) {
    let (side, why) = stock_judge(st, stock);
    if side.is_empty() || stock.takes(side) {
        return (side, why);
    }
    ("", format!("信号买{}，RULE_STOCK_SIDES 不买这边（只记下来看对不对）", word_of(side)))
}

/// Why the signal ``chosen`` of a window with the numbers ``st`` is bought no more under ``stock``, the settings changed since it was
/// set ("" while it is).
pub fn stock_changed(st: &Obj, chosen: &str, stock: &crate::config::Stock) -> String {
    match stock_buys(st, stock) {
        (side, _) if side == chosen => String::new(),
        ("", why) => format!("设置刚改过：{why}"),
        (side, _) => format!("设置刚改过：现在的信号是买{}，和原来的相反", word_of(side)),
    }
}

/// A window's side from its minutes and its ``tick`` (what was read 8 s before the start, ``cut``; ``read``: whether anything was
/// asked for), or why it has none; the side's record (stock_record). Its row for the batch's log.
fn stock_signal(t: &mut Taker, slug: &str, w: &W, symbol: &str, cut: i64, read: bool, tick: Result<Option<Tick>, String>) -> Obj {
    let stock = t.settings.stock.clone();
    let mut b = w.borrow_mut();
    let mut st = b.stock.clone().unwrap_or_default();
    let unread = match (num(&st, "d"), read, tick) {
        (None, _, _) => stock_judge(&st, &stock).1,
        (Some(_), false, _) if stock.gap => "没算出近来的波动".to_string(), // (read while the first judge was set)
        (Some(_), false, _) => format!("D 不到 ±{}", g(stock.d_bps)),
        (Some(_), true, Err(why)) => why,
        (Some(_), true, Ok(None)) => "开场前 8 秒往前找不到最近的成交".to_string(),
        (Some(d), true, Ok(Some(tick))) => {
            let p8 = tick.price;
            let m = stock_m(p8, num(&st, "close").unwrap_or(p8));
            st.insert("p8".into(), jf(p8));
            st.insert("p8_age".into(), json!(cut - tick.at));
            st.insert("m".into(), jf(round_to(m, 4)));
            st.insert("s".into(), jf(round_to(d + m, 4)));
            if let Some((at, index)) = tick.index {
                st.insert("i8".into(), jf(index));
                st.insert("i8_age".into(), json!(cut - at));
                if let Some(mean) = num(&st, "mean") {
                    st.insert("gap".into(), jf(round_to(stock_gap(p8, index, mean), 4)));
                }
            }
            String::new()
        }
    };
    // (the signal's side, bought or not — RULE_STOCK_SIDES may leave it out —, and the one that is)
    let (side, buys, why) = if unread.is_empty() {
        let (buys, why) = stock_buys(&st, &stock);
        (stock_judge(&st, &stock).0, buys, why)
    } else {
        ("", "", unread)
    };
    st.insert("side".into(), json!(side));
    st.insert("why".into(), json!(why));
    b.chosen = buys;
    b.stock = Some(st.clone());
    let mut row = Obj::new();
    row.insert("sym".into(), json!(symbol.trim_end_matches("USDT")));
    for k in ["d", "m", "s", "gap", "vol"] {
        if let Some(x) = num(&st, k) {
            row.insert(k.into(), jf(round_to(x, 2)));
        }
    }
    row.insert("side".into(), json!(side));
    row.insert("why".into(), json!(why));
    if !side.is_empty() {
        t.stock_record(slug, &b);
    }
    row
}

/// A stock window's word while it has no side to buy: what it waits for, or why it buys nothing.
pub fn stock_word(st: &Obj, start: i64, now: i64, stock: &crate::config::Stock) -> String {
    if st.t("s_asked") && st.t("why") {
        return st.s("why").to_string();
    }
    match num(st, "d") {
        Some(d) if now < start - STOCK_S_AT_MS => match num(st, "vol").filter(|_| stock.gap) {
            Some(vol) => format!(
                "开场前 60 秒缺口 {d:+.1} 基点（要到 ±{:.1}），开场前 8 秒再算一次",
                stock_gap_least(vol, stock.gap_bps, stock.gap_times)
            ),
            None => format!("D {d:+.1} 基点（门槛 ±{}），开场前 8 秒读币安成交算 S", g(stock.d_bps)),
        },
        Some(_) => "开场前 8 秒的成交读取中".into(),
        None if st.t("d_why") => format!("没算出来：{}", st.s("d_why")),
        None if stock.gap => format!("开场前 {} 秒读币安 K 线，开场前 8 秒算缺口", STOCK_D_AT_MS / 1000),
        None => format!("开场前 {} 秒读币安 K 线算 D，开场前 8 秒算 S", STOCK_D_AT_MS / 1000),
    }
}

impl Taker {
    /// The status's US stock section: the rule as set, the next batch, the last one's signals, today's and the last 7 days'.
    pub fn stock_status(&self, now: i64) -> Vec<String> {
        let st = &self.settings.stock;
        let mut lines = vec![];
        let all = st.symbols.len() == crate::rules::STOCK_SYMBOLS.len();
        lines.push(format!(
            "美股 15 分钟：{}｜{}｜{}｜{}｜≤{}¢ 整笔 {} 份{}｜{}｜开场前 {} 秒看一次盘口",
            if st.mode == "paper" {
                "只记录（RULE_STOCK=paper）"
            } else if self.settings.mode == "paper" {
                "只记录（总模式是只记录；RULE_STOCK=on，切到真实吃单它就真买）"
            } else {
                "真买（RULE_STOCK=on）"
            },
            if all { "全部 12 只".to_string() } else { st.symbols.join("、") },
            st.hours_text(),
            match st.sides.as_str() {
                "up" => "只买涨",
                "down" => "只买跌",
                _ => "涨跌都买",
            },
            st.cents,
            st.shares,
            if st.most_usd > 0.0 { format!("，同一时刻合计最多 ${}", g(st.most_usd)) } else { String::new() },
            st.judge_text(),
            g(st.at_ms as f64 / 1000.0)
        ));
        // (the next batch: the windows followed now, or the next start on the grid)
        let tracked = self.stock_windows();
        let next = tracked.iter().map(|(_, w)| w.borrow().start).min();
        match next {
            Some(start) => {
                let of = tracked.iter().filter(|(_, w)| w.borrow().start == start).count();
                let found = tracked.iter().filter(|(_, w)| w.borrow().start == start && w.borrow().market.is_some()).count();
                lines.push(format!("· 下一批 {}：跟着 {of} 只，{found} 只找到了市场", bj(start, false)));
            }
            None => {
                let rule = RULES.iter().find(|r| r.stock() && st.has(r.spec().coin));
                let starts = rule.map(|r| crate::rules::windows(r, now, now + 7 * DAY_MS)).unwrap_or_default();
                if let Some(start) = starts.into_iter().find(|start| st.open_at(*start)) {
                    lines.push(format!("· 下一批 {}（开场前 {} 分钟跟上）", bj(start, true), STOCK_PLAN_MS / 60_000));
                }
            }
        }
        if let Some(last) = self.stock_log.back() {
            let rows: Vec<&Obj> = last.arr("rows").iter().filter_map(Value::as_object).collect();
            let signals: Vec<String> = rows
                .iter()
                .filter(|r| !r.s("side").is_empty())
                .map(|r| format!("{} 买{}（{}）", r.s("sym"), word_of(&r.s("side")), stock_numbers(r)))
                .collect();
            let failed = rows.iter().filter(|r| !stock_read(r)).count();
            lines.push(format!(
                "· 上一批 {}：{} 只，{}{}",
                bj(last.i("start"), false),
                rows.len(),
                if signals.is_empty() { "都没到门槛".to_string() } else { format!("信号 {}", signals.join("；")) },
                if failed > 0 { format!("；{failed} 只没读到币安数据") } else { String::new() }
            ));
        }
        let (today, month) = (day_of(now), self.stock_recs(now - 30 * DAY_MS));
        let mut last = [0, 0];
        for (label, days) in [("今天", 0), ("近 7 天", 7), ("近 30 天", 30)] {
            let within = |r: &&Obj| if days > 0 { r.i("start_ms") >= now - days * DAY_MS } else { day_of(r.i("start_ms")) == today };
            let (real, paper) = by_mode(&month.iter().copied().filter(within).collect::<Vec<_>>());
            for (k, (mode, recs)) in [("真实", real), ("只记录", paper)].into_iter().enumerate() {
                // (a longer stretch only where it holds more than the shorter one)
                if recs.is_empty() || (days == 30 && recs.len() == last[k]) {
                    continue;
                }
                last[k] = recs.len();
                lines.push(format!("· {label}（{mode}）：{}", stock_tally(&recs)));
            }
        }
        lines
    }
}

/// Records parted by their own mode: the real ones, and those recorded only.
fn by_mode<'a>(recs: &[&'a Obj]) -> (Vec<&'a Obj>, Vec<&'a Obj>) {
    recs.iter().copied().partition(|r| r.sv("mode") == "on")
}

/// What the US stock windows with a signal — of one mode (by_mode) — came to: how many; the windows bought, those with an order
/// that got nothing, those short of a whole order; the cheapest offer their one look found; how many went the signal's way,
/// bought or not, and how the bought ones did.
fn stock_tally(recs: &[&Obj]) -> String {
    let ups = recs.iter().filter(|r| r.sv("side") == "up").count();
    let bought: Vec<&&Obj> = recs.iter().filter(|r| filled(r) > DUST).collect();
    let sent = recs.iter().filter(|r| rec_orders(r).next().is_some()).count();
    let short = recs.iter().filter(|r| filled(r) <= DUST && r.obj("stock").is_some_and(|s| s.t("short"))).count();
    let settled: Vec<&&Obj> = recs.iter().filter(|r| ["up", "down"].contains(&r.sv("result"))).collect();
    let right = settled.iter().filter(|r| r.sv("result") == r.sv("side")).count();
    let mut line = format!(
        "信号 {} 场（涨 {ups}、跌 {}），买到 {} 场{}{}",
        recs.len(),
        recs.len() - ups,
        bought.len(),
        if sent > bought.len() { format!("（下单 {sent} 场，{} 场没成交）", sent - bought.len()) } else { String::new() },
        if short > 0 { format!("，盘口不够整笔 {short} 场") } else { String::new() }
    );
    let mut asks: Vec<f64> = recs.iter().filter_map(|r| r.obj("stock").and_then(|s| num(s, "ask"))).collect();
    asks.sort_by(f64::total_cmp);
    if !asks.is_empty() {
        line += &format!("；看盘口时最低卖价中位 {}¢", g(asks[asks.len() / 2]));
    }
    if !settled.is_empty() {
        let up_settled = settled.iter().filter(|r| r.sv("side") == "up").count();
        let up_right = settled.iter().filter(|r| r.sv("side") == "up" && r.sv("result") == "up").count();
        line += &format!(
            "；已结算 {} 场，方向对 {right}（{:.0}%；买涨 {up_right}/{up_settled}，买跌 {}/{}）",
            settled.len(),
            100.0 * right as f64 / settled.len() as f64,
            right - up_right,
            settled.len() - up_settled
        );
    }
    let paid: Vec<&&&Obj> = bought.iter().filter(|r| !r.none("pnl")).collect();
    if !paid.is_empty() {
        let won = paid.iter().filter(|r| r.sv("result") == r.sv("side")).count();
        line += &format!("；买到的已结算 {} 场，对 {won} 场，{}", paid.len(), money(paid.iter().map(|r| r.f("pnl")).sum()));
    }
    line
}

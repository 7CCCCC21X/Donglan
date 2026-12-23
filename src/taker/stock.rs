//! 美股 15 分钟（RULE_STOCK_*）：12 只美股和 ETF 的每一场 15 分钟涨跌，各按自己的币安 USDT 永续定方向。
//!
//! 开场前 57 秒（那一分钟 3 秒前收完）读币安永续和指数的 120 根 1 分钟 K 线：每根“永续收盘比指数收盘高多少”（基点），
//! D = 最新一根减去 120 根的均值（rules::stock_d）。开场前 8 秒读永续在那一刻或之前的最后一笔成交，M = 它比 D 最后那根永续收盘
//! 涨跌多少，S = D + M。D ≥ +门槛且 S ≥ +门槛买涨，负的买跌，其他不买（rules::stock_side）。开场前 RULE_STOCK_AT_MS（6.64 秒）
//! 看一次盘口：规则价以内整笔 RULE_STOCK_SHARES 份买得到才买（look.rs 的美股那一段），开场前 6 秒起不再发单。
//!
//! 来源：两份 2026-12-19 的研究交接（LoadedTriggerExtend888 的 375 笔美股买入，12-09～12-18）——其中写给开发的“C”规则，三个
//! 实例（12-15 18:15 AVGO、12-17 18:15 AMZN 和 AVGO）用币安存档逐位核对过。研究本身建议先只记录（RULE_STOCK=paper）。
//!
//! 场次只在开场前 STOCK_PLAN_MS 才跟上（找市场、订阅盘口），开场前 6 秒放开：一天一千多场，不像黄金那样提前一天订阅。
//! 每场的数字记在窗口上（Win.stock），有信号的场次另建记录（买没买到都结算、都算方向对错），每一批的汇总留在 control:stock。

use super::*;
use crate::rules::{RULES, STOCK_BARS, filled, stock_d, stock_m, stock_side, word_of};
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
/// 那一次看盘口，读失败了隔这么久（秒）再读，直到上面那个时刻。
pub const STOCK_AGAIN_S: f64 = 0.03;
/// 美股场次提前这么久才跟上：找市场、订阅盘口。
pub const STOCK_PLAN_MS: i64 = 4 * 60_000;
/// 找最后一笔成交时依次看的时段（开场前 8 秒往前）：先窄后宽，一页最多 1000 笔。
pub const STOCK_TRADE_SPANS: [i64; 3] = [10_000, 120_000, 900_000];
/// control:stock 留多少批（一天）。
pub const STOCK_LOG_KEPT: usize = 96;

/// The stock rule's window state's number ``k`` (Win.stock).
fn num(st: &Obj, k: &str) -> Option<f64> {
    st.get(k).and_then(Value::as_f64)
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

/// The stock windows' steps due now: D's reads (STOCK_D_AT_MS, once more at STOCK_D_RETRY_MS), the batch's S (STOCK_S_AT_MS:
/// a trade read for those whose D reached the threshold, the others set at once), the one look of those with a side
/// (RULE_STOCK_AT_MS before the start, before STOCK_STOP_MS).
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
                let read = num(st, "d").is_some_and(|d| d.abs() >= stock.d_bps);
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

/// D of each of ``jobs`` (slug, window, Binance symbol, start): its 120 minutes read (the perpetual's and the index's closes)
/// beside the others', D and the close it ended on on the window the moment they are in — or why not. (Each by itself: a slow
/// symbol's read holds no other's.)
async fn stock_d_read(me: Me, jobs: Vec<(String, W, &'static str, i64)>) {
    let feed = me.borrow().index.clone();
    let reads = jobs.into_iter().map(|(_, w, symbol, start)| {
        let feed = feed.clone();
        async move {
            let read = async {
                let Some(feed) = feed else { return Err("没有币安行情".to_string()) };
                let from = start - (STOCK_BARS as i64 + 1) * 60_000;
                let bars = feed.basis_bars(symbol, from, start - 60_000).await;
                stock_d(&bars.map_err(|e| format!("读不到币安 K 线：{}", clean_error(&e)))?, start)
            };
            let res = read.await;
            let mut b = w.borrow_mut();
            let st = b.stock.get_or_insert_with(Obj::new);
            match res {
                Ok((d, close)) => {
                    st.insert("d".into(), jf(round_to(d, 4)));
                    st.insert("close".into(), jf(close));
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

/// The batch starting at ``start``'s signals: the last trade at or before 8 s before it read for those of ``jobs`` (slug,
/// window, Binance symbol, read?) whose D reached the threshold, each one's signal set the moment its own trade is in
/// (stock_signal) — a slow symbol holds no other's buy —; the batch on the log once all are.
async fn stock_s_read(me: Me, start: i64, jobs: Vec<(String, W, &'static str, bool)>) {
    let feed = me.borrow().index.clone();
    let cut = start - STOCK_S_AT_MS;
    let reads = jobs.into_iter().map(|(slug, w, symbol, read)| {
        let (me, feed) = (me.clone(), feed.clone());
        async move {
            let trade = async {
                if !read {
                    return Ok(None);
                }
                let Some(feed) = feed else { return Err("没有币安行情".to_string()) };
                let last = feed.last_trade(symbol, cut, &STOCK_TRADE_SPANS).await;
                last.map_err(|e| format!("读不到币安成交：{}", clean_error(&e)))
            };
            let trade = trade.await;
            let row = stock_signal(&mut me.borrow_mut(), &slug, &w, symbol, cut, read, trade);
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

/// A window's S and side from its D and its ``trade`` (the last at or before ``cut``; ``read``: its D reached the threshold, so
/// one was asked for), or why it has none; the side's record (stock_record). Its row for the batch's log.
fn stock_signal(
    t: &mut Taker, slug: &str, w: &W, symbol: &str, cut: i64, read: bool, trade: Result<Option<(i64, f64)>, String>,
) -> Obj {
    let stock = t.settings.stock.clone();
    let mut b = w.borrow_mut();
    let mut st = b.stock.clone().unwrap_or_default();
    let d = num(&st, "d");
    let mut side = "";
    let why = match (d, read, trade) {
        (None, _, _) => st.s("d_why").to_string(),
        (Some(_), false, _) => format!("D 不到 ±{}", g(stock.d_bps)),
        (Some(_), true, Err(why)) => why,
        (Some(_), true, Ok(None)) => "开场前 8 秒之前 15 分钟没有成交".to_string(),
        (Some(d), true, Ok(Some((at, p8)))) => {
            let m = stock_m(p8, num(&st, "close").unwrap_or(p8));
            let s = d + m;
            st.insert("p8".into(), jf(p8));
            st.insert("p8_age".into(), json!(cut - at));
            st.insert("m".into(), jf(round_to(m, 4)));
            st.insert("s".into(), jf(round_to(s, 4)));
            side = stock_side(d, s, stock.d_bps, stock.s_bps);
            if side.is_empty() {
                format!("S {:+.1} 不到 ±{}", s, g(stock.s_bps))
            } else if !stock.takes(side) {
                format!("信号买{}，RULE_STOCK_SIDES 不买这边（只记下来看对不对）", word_of(side))
            } else {
                String::new()
            }
        }
    };
    let why = if why.is_empty() && d.is_none() { "没读到 D".to_string() } else { why };
    st.insert("side".into(), json!(side));
    st.insert("why".into(), json!(why));
    if !side.is_empty() && stock.takes(side) {
        b.chosen = side;
    }
    b.stock = Some(st.clone());
    let mut row = Obj::new();
    row.insert("sym".into(), json!(symbol.trim_end_matches("USDT")));
    for k in ["d", "m", "s"] {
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
        Some(d) if now < start - STOCK_S_AT_MS => {
            format!("D {d:+.1} 基点（门槛 ±{}），开场前 8 秒读币安成交算 S", g(stock.d_bps))
        }
        Some(_) => "开场前 8 秒的成交读取中".into(),
        None if st.t("d_why") => format!("D 没算出来：{}", st.s("d_why")),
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
            "美股 15 分钟：{}｜{}｜{}｜≤{}¢ 整笔 {} 份{}｜D ≥{}、S ≥{} 基点（开场前 60 秒的 D，开场前 8 秒的 S）｜开场前 {} 秒看一次盘口",
            if st.mode == "paper" {
                "只记录（RULE_STOCK=paper）"
            } else if self.settings.mode == "paper" {
                "只记录（总模式是只记录；RULE_STOCK=on，切到真实吃单它就真买）"
            } else {
                "真买（RULE_STOCK=on）"
            },
            if all { "全部 12 只".to_string() } else { st.symbols.join("、") },
            match st.sides.as_str() {
                "up" => "只买涨",
                "down" => "只买跌",
                _ => "涨跌都买",
            },
            st.cents,
            st.shares,
            if st.most_usd > 0.0 { format!("，同一时刻合计最多 ${}", g(st.most_usd)) } else { String::new() },
            g(st.d_bps),
            g(st.s_bps),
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
                if let Some(start) = rule.and_then(|r| crate::rules::windows(r, now, now + 7 * DAY_MS).first().copied()) {
                    lines.push(format!("· 下一批 {}（开场前 {} 分钟跟上）", bj(start, true), STOCK_PLAN_MS / 60_000));
                }
            }
        }
        if let Some(last) = self.stock_log.back() {
            let rows: Vec<&Obj> = last.arr("rows").iter().filter_map(Value::as_object).collect();
            let signals: Vec<String> = rows
                .iter()
                .filter(|r| !r.s("side").is_empty())
                .map(|r| format!("{} 买{}（D {:+.1}、S {:+.1}）", r.s("sym"), word_of(&r.s("side")), r.f("d"), r.f("s")))
                .collect();
            let failed = rows.iter().filter(|r| !r.t("d")).count();
            lines.push(format!(
                "· 上一批 {}：{} 只，{}{}",
                bj(last.i("start"), false),
                rows.len(),
                if signals.is_empty() { "都没到门槛".to_string() } else { format!("信号 {}", signals.join("；")) },
                if failed > 0 { format!("；{failed} 只没读到币安数据") } else { String::new() }
            ));
        }
        let today = day_of(now);
        for (label, week) in [("今天", false), ("近 7 天", true)] {
            let recs: Vec<&Obj> = self
                .recs
                .values()
                .filter(|r| r.s("rule").starts_with("stock_") && r.obj("stock").is_some())
                .filter(|r| if week { r.i("start_ms") >= now - 7 * DAY_MS } else { day_of(r.i("start_ms")) == today })
                .collect();
            if recs.is_empty() {
                continue;
            }
            let ups = recs.iter().filter(|r| r.s("side") == "up").count();
            let bought: Vec<&&Obj> = recs.iter().filter(|r| filled(r) > DUST).collect();
            let short = recs.iter().filter(|r| filled(r) <= DUST && r.obj("stock").is_some_and(|s| s.t("depth"))).count();
            let settled: Vec<&&Obj> = recs.iter().filter(|r| ["up", "down"].contains(&r.s("result").as_str())).collect();
            let right = settled.iter().filter(|r| r.s("result") == r.s("side")).count();
            let mut line = format!(
                "· {label}：信号 {} 场（涨 {ups}、跌 {}），买到 {} 场{}",
                recs.len(),
                recs.len() - ups,
                bought.len(),
                if short > 0 { format!("，盘口不够整笔 {short} 场") } else { String::new() }
            );
            if !settled.is_empty() {
                let up_settled = settled.iter().filter(|r| r.s("side") == "up").count();
                let up_right = settled.iter().filter(|r| r.s("side") == "up" && r.s("result") == "up").count();
                line += &format!(
                    "；已结算 {} 场，方向对 {right}（{:.0}%；买涨 {up_right}/{up_settled}，买跌 {}/{}）",
                    settled.len(),
                    100.0 * right as f64 / settled.len() as f64,
                    right - up_right,
                    settled.len() - up_settled
                );
            }
            let paid: Vec<f64> = bought.iter().filter(|r| !r.none("pnl")).map(|r| r.f("pnl")).collect();
            if !paid.is_empty() {
                line += &format!("；买到的已结算 {} 场 {}", paid.len(), money(paid.iter().sum()));
            }
            lines.push(line);
        }
        lines
    }
}

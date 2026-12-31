//! The rules, their windows, the book's arithmetic and the records' sums (the parts of huice rules.py 1.154.27 that are not the
//! taker itself).
//!
//! A few fixed windows of the gold and oil 15-minute cards have an outcome that is not the coin flip the book prices — gold's
//! index drifts while CME is shut (an end equal to the start settles Up), the first window after the daily reopen and gold's
//! 05:15 New York window lean Down — and are bought on the rule's side whenever, before the window starts, the book offers that
//! side at or under the rule's price. 盘中: gold's shut quarter hours and the reopen's first window are bought in the window's
//! course too, while the index stands ahead of the start on the rule's side by Rule.lead.
use crate::cards::{CL, STOCKS, WindowCard, XAU};
use crate::clock::{et_parts, market_shuts};
use crate::config::RuleSettings;
use crate::util::{DUST, Obj, Py, bj, bj_clock, g, jf, jopt_f, jopt_i, median, round_to};
use crate::wallet::Protocol;
use indexmap::IndexMap;
use rust_decimal::Decimal;
use serde_json::{Value, json};
use std::str::FromStr;

pub type Recs = IndexMap<String, Obj>;

/// Records to count over, however they are held: the taker's own, or some of them by reference (the review's) — never copied
/// for it: it is worked out on the one thread the orders go out on.
pub trait Rows {
    fn rows(&self) -> impl Iterator<Item = &Obj>;
}

impl Rows for Recs {
    fn rows(&self) -> impl Iterator<Item = &Obj> {
        self.values()
    }
}

impl Rows for Vec<&Obj> {
    fn rows(&self) -> impl Iterator<Item = &Obj> {
        self.iter().copied()
    }
}
pub type Level = (Decimal, Decimal);

pub const PREFIX: &str = "rule:";
pub const FINAL_STATES: [&str; 4] = ["final", "rejected", "not_sent", "not_found"];
pub const NEVER_PLACED: [&str; 3] = ["rejected", "not_sent", "not_found"];
pub const OPEN_STATES: [&str; 3] = ["placing", "open", "unknown"];
pub const RACES_SHOWN: usize = 8;

pub fn is_final(state: &str) -> bool {
    FINAL_STATES.contains(&state)
}
pub fn never_placed(state: &str) -> bool {
    NEVER_PLACED.contains(&state)
}
pub fn is_open_state(state: &str) -> bool {
    OPEN_STATES.contains(&state)
}

pub fn mode_name(mode: &str) -> &'static str {
    match mode {
        "off" => "关",
        "paper" => "只记录（不下单）",
        "on" => "真实吃单",
        _ => "关",
    }
}

pub fn market_name(market: &str) -> &'static str {
    if market == "oil" { "原油" } else { "黄金" }
}

// --- the windows --------------------------------------------------------------------------------------------------------
/// A quarter hour of CME's daily one-hour break: 17:00–17:45 New York, Monday to Thursday.
pub fn daily_break(start_ms: i64) -> bool {
    let (weekday, hour, minute) = et_parts(start_ms);
    weekday <= 3 && hour == 17 && minute % 15 == 0
}

/// The longest a stretch CME is shut may be and still be its daily one-hour break (ms).
const HOUR_BREAK_MS: i64 = 65 * 60_000;

/// Whether the stretch CME is shut in at ``at_ms`` is its daily one-hour break — not a holiday's, shut since that day's noon or
/// through the next session: the break rules' numbers are the ordinary evenings' (gold since 2026-05, Binance's index: Up in 86
/// of 96 windows on the evenings beside a holiday's, 5 of 12 on the holidays' own). True where CME is not shut.
pub fn hour_break(at_ms: i64) -> bool {
    market_shuts("cme", at_ms, at_ms + 60_000).iter().all(|s| s.1 - s.0 <= HOUR_BREAK_MS)
}

/// The first quarter hour after CME's daily break: 18:00 New York, Monday to Thursday, the stretch shut before it the one-hour
/// break itself — not the weekend's nor a holiday's.
pub fn daily_reopen(start_ms: i64) -> bool {
    let (weekday, hour, minute) = et_parts(start_ms);
    if weekday > 3 || (hour, minute) != (18, 0) {
        return false;
    }
    let ending: Vec<(i64, i64)> =
        market_shuts("cme", start_ms - 60_000, start_ms).into_iter().filter(|s| s.1 == start_ms).collect();
    !ending.is_empty() && ending[0].1 - ending[0].0 <= HOUR_BREAK_MS
}

/// The quarter hour from hour:minute New York, Monday to Friday, CME open through it.
pub fn ny_slot(hour: u32, minute: u32, start_ms: i64) -> bool {
    let (weekday, h, mi) = et_parts(start_ms);
    weekday <= 4 && (h, mi) == (hour, minute) && market_shuts("cme", start_ms, start_ms + 15 * 60_000).is_empty()
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Matcher {
    DailyBreak,
    /// the break's quarters after its first: 17:15, 17:30, 17:45 New York
    BreakAfterFirst,
    DailyReopen,
    Slot(u32, u32),
    /// the US stocks' 15-minute windows Predict lists: New York Sunday 21:00 to Friday 19:45, every quarter hour but the 20:00
    /// hour (Beijing in winter: Monday 10:00 to Saturday 08:45, none 09:00–09:59) — a US holiday's are not listed: their markets
    /// are never found, the windows skipped
    StockHours,
}

impl Matcher {
    /// Whether a window that matches() is one to trade: of the break's quarters only an ordinary evening's (hour_break()).
    pub fn trades(self, start_ms: i64) -> bool {
        !matches!(self, Matcher::DailyBreak | Matcher::BreakAfterFirst) || hour_break(start_ms)
    }

    pub fn matches(self, start_ms: i64) -> bool {
        match self {
            Matcher::DailyBreak => daily_break(start_ms),
            Matcher::BreakAfterFirst => daily_break(start_ms) && et_parts(start_ms).2 != 0,
            Matcher::DailyReopen => daily_reopen(start_ms),
            Matcher::Slot(h, m) => ny_slot(h, m, start_ms),
            Matcher::StockHours => {
                let (weekday, hour, _) = et_parts(start_ms);
                hour != 20
                    && match weekday {
                        0..=3 => true,
                        4 => hour < 20,
                        6 => hour >= 21,
                        _ => false,
                    }
            }
        }
    }
}

#[derive(Clone, Debug)]
pub struct Rule {
    pub key: &'static str,
    pub market: &'static str,
    /// the market its windows are: by itself, never by a name that might be no market's
    pub card: &'static WindowCard,
    pub side: &'static str,
    pub name: &'static str,
    pub when: &'static str,
    pub matcher: Matcher,
    /// 盘中: bought in the window's course while the index is ahead of the start on the rule's side by this much (relative);
    /// 0 — only before the window
    pub lead: &'static str,
    /// its side chosen window by window from Binance's premium (RuleSettings.follow, follow_edges) — ``side`` unused — before
    /// the start (RULE_OIL_SHUT_FROM_S on) and in the course
    pub follow: bool,
    /// bought only once the quarter before its window went its way (the index the market settles on), around its start
    /// (HEDGE_FROM_MS before it, HEDGE_UNTIL_MS into it): 黄金休市跌后买跌. Its windows are the market's own as another rule's
    /// are: followed apart under track_key() — its own record beside that rule's, one market and two sides.
    pub momentum: bool,
}

/// A momentum rule's windows are followed under their market's slug and this: another rule may follow the same market.
pub const HEDGE_SUFFIX: &str = "~down";
/// … and an opening rule's (Rule::opening) under this.
pub const OPENING_SUFFIX: &str = "~start";
/// The opening rule's key.
pub const OPENING: &str = "gold_start";

/// The key a window of ``rule`` starting at ``start`` is followed and recorded under: its market's slug — a momentum rule's
/// with HEDGE_SUFFIX, an opening rule's with OPENING_SUFFIX.
pub fn track_key(rule: &Rule, start: i64) -> String {
    let mut key = rule.spec().slug_of(start);
    key.push_str(rule.suffix());
    key
}

/// The market's slug of a key track_key() made.
pub fn market_slug(key: &str) -> &str {
    key.split_once('~').map_or(key, |(slug, _)| slug)
}

/// The rule whose window a key track_key() made is: the one of its kind (the key's suffix) whose windows start at the slug's
/// time (its last part, in seconds) on its market; None for a key no rule's window has.
pub fn rule_for_key(key: &str) -> Option<&'static Rule> {
    let slug = market_slug(key);
    let start = slug.rsplit('-').next()?.parse::<i64>().ok()? * 1000;
    RULES.iter().find(|r| r.suffix() == &key[slug.len()..] && r.spec().slug_of(start) == slug && r.matches(start))
}

/// 涨 / 跌: the word of a side.
pub fn word_of(side: &str) -> &'static str {
    if side == "up" { "涨" } else { "跌" }
}

/// A follow rule's index: how fast it creeps toward the perpetual in CME's break — the gap left shrinks as e^(−minutes / this).
/// CLUSDT 2026-05-11 … 12-14, the break's minutes: 31 (each minute the index moves about 3% of the mark price's premium over
/// it, from where it stands still: about −1 basis point).
pub const FOLLOW_PULL_MIN: f64 = 31.0;

/// A follow rule's view of a window, in basis points (1 = 0.01%): how far the index is expected to end ahead of the start on
/// each side — (Up, Down). ``premium``: the mark price over the index less RULE_OIL_SHUT_MID_BPS. Before the start (``course``
/// None) the premium alone says which way the index is headed. In the course, ``course`` = (how far the index stands above the
/// start line the Up side is judged by, how far below the one the Down side is: the lines are the same, or within a hair — the
/// one less favourable to each) and the minutes left: the expected end is where it stands plus the part of the premium it still
/// creeps through by then (1 − e^(−left / FOLLOW_PULL_MIN)).
pub fn follow_edges(premium: f64, course: Option<(f64, f64, f64)>) -> (f64, f64) {
    match course {
        None => (premium, -premium),
        Some((up, down, left_min)) => {
            let pull = 1.0 - (-left_min.max(0.0) / FOLLOW_PULL_MIN).exp();
            (up + premium * pull, down - premium * pull)
        }
    }
}

/// The side the edges point to by at least ``bps``: "up", "down", "" — neither (both are never: their sum is never above 0).
pub fn follow_side(edges: (f64, f64), bps: f64) -> &'static str {
    if edges.0 >= bps {
        "up"
    } else if edges.1 >= bps {
        "down"
    } else {
        ""
    }
}

impl Rule {
    pub fn word(&self) -> &'static str {
        word_of(self.side)
    }
    pub fn spec(&self) -> &'static WindowCard {
        self.card
    }
    pub fn matches(&self, start_ms: i64) -> bool {
        self.matcher.matches(start_ms)
    }
    pub fn lead(&self) -> Decimal {
        Decimal::from_str(self.lead).unwrap_or(Decimal::ZERO)
    }
    pub fn in_play(&self) -> bool {
        self.follow || self.momentum || self.opening() || self.lead() > Decimal::ZERO
    }
    /// 黄金休市开场溢价 (RULE_GOLD_START): bought in the first minute after its windows' start alone, once Binance's premium — the
    /// mark price over the index — was RULE_GOLD_START_BPS or more as they started. Its price, its shares and whether it buys or
    /// records only are its own settings' (config::Opening); its windows are the market's own as another rule's are: followed
    /// apart under track_key().
    pub fn opening(&self) -> bool {
        self.key == OPENING
    }
    /// What its windows' keys have past their market's slug ("": nothing — of the rules on one market's windows, one alone).
    pub fn suffix(&self) -> &'static str {
        if self.momentum {
            HEDGE_SUFFIX
        } else if self.opening() {
            OPENING_SUFFIX
        } else {
            ""
        }
    }
    /// One of the US stock rules (RULE_STOCK_*): its side set window by window by Binance's perpetual against its index at 8 s
    /// before the start (``side`` unused), its one order at RULE_STOCK_AT_MS before it.
    pub fn stock(&self) -> bool {
        self.market == "stock"
    }
}

/// The US stock rule's symbols: Predict's 15-minute markets of these, Binance's USDT perpetual of each.
pub const STOCK_SYMBOLS: [&str; 12] = ["AMZN", "AVGO", "GOOGL", "META", "MSFT", "MU", "NVDA", "QQQ", "SNDK", "SPCX", "SPY", "TSM"];
/// The stock rule's one-minute closes: the 120 minutes ending 60 s before the start.
pub const STOCK_BARS: usize = 120;

/// The gap judge's volatility (stock_vol): the index's moves over STOCK_MOVE_MIN minutes, one ending each of the last
/// STOCK_MOVES — and the closes they are made of.
pub const STOCK_MOVES: usize = 240;
pub const STOCK_MOVE_MIN: usize = 15;
pub const STOCK_INDEX_BARS: usize = STOCK_MOVES + STOCK_MOVE_MIN;
/// The index's last closes all alike for this many minutes: it stands still (a halt), its gap says nothing. (Never so before
/// the start in the 174 days the gap judge was tried on.)
pub const STOCK_STILL: usize = 3;
/// A gap this wide, an index moving this much in 15 minutes as a rule (basis points): a bad price, or a day nothing here was
/// tried on — not traded on.
pub const STOCK_GAP_MOST: f64 = 150.0;
pub const STOCK_VOL_MOST: f64 = 500.0;

/// What the stock rule's minutes come to (stock_d).
#[derive(Clone, Copy, Debug, PartialEq)]
pub struct StockBasis {
    /// the latest minute's basis less the mean of all (basis points), that mean, and the perpetual close the latest ended on
    pub d: f64,
    pub mean: f64,
    pub close: f64,
}

/// The stock rule's D for the window starting at ``start``: the latest of 120 one-minute basis points of the perpetual's close
/// over its index's close, less the mean of all 120 — the latest the minute ending 60 s before the start; and that minute's
/// perpetual close (M is measured from it). ``bars``: (minute open ms, perpetual close, index close), oldest first. An error —
/// the window skipped, the reason kept — unless they are exactly the minutes opening at start − 121 min … start − 2 min.
pub fn stock_d(bars: &[(i64, f64, f64)], start: i64) -> Result<StockBasis, String> {
    if bars.len() != STOCK_BARS {
        return Err(format!("币安给了 {} 根 1 分钟 K 线（要 {STOCK_BARS} 根）", bars.len()));
    }
    let mut basis = Vec::with_capacity(STOCK_BARS);
    for (i, (open, perp, index)) in bars.iter().enumerate() {
        if *open != start - (STOCK_BARS - i + 1) as i64 * 60_000 {
            return Err("币安的 1 分钟 K 线和开场时间对不上（缺了某几分钟）".into());
        }
        if !(perp.is_finite() && index.is_finite() && *perp > 0.0 && *index > 0.0) {
            return Err("币安的 K 线价格无效".into());
        }
        basis.push(1e4 * (perp / index - 1.0));
    }
    let mean = basis.iter().sum::<f64>() / STOCK_BARS as f64;
    Ok(StockBasis { d: basis[STOCK_BARS - 1] - mean, mean, close: bars[STOCK_BARS - 1].1 })
}

/// The usual size of the index's 15-minute move of late (basis points): the root mean square of its moves over 15 minutes, one
/// ending each of the 240 minutes up to 60 s before ``start``. ``index``: (minute open ms, close), oldest first — an error
/// unless they are exactly the minutes opening at start − 256 min … start − 2 min, or while the index stands still.
pub fn stock_vol(index: &[(i64, f64)], start: i64) -> Result<f64, String> {
    if index.len() != STOCK_INDEX_BARS {
        return Err(format!("币安给了 {} 根 1 分钟指数 K 线（要 {STOCK_INDEX_BARS} 根）", index.len()));
    }
    for (i, (open, close)) in index.iter().enumerate() {
        if *open != start - (STOCK_INDEX_BARS - i + 1) as i64 * 60_000 {
            return Err("币安的 1 分钟指数 K 线和开场时间对不上（缺了某几分钟）".into());
        }
        if !(close.is_finite() && *close > 0.0) {
            return Err("币安的指数 K 线价格无效".into());
        }
    }
    let last = index[STOCK_INDEX_BARS - 1].1;
    if index[STOCK_INDEX_BARS - STOCK_STILL..].iter().all(|(_, close)| *close == last) {
        return Err(format!("币安指数最近 {STOCK_STILL} 分钟没动（可能停牌），不按价差买"));
    }
    let squares = index.windows(STOCK_MOVE_MIN + 1).map(|w| (1e4 * (w[STOCK_MOVE_MIN].1 / w[0].1 - 1.0)).powi(2));
    let vol = (squares.sum::<f64>() / STOCK_MOVES as f64).sqrt();
    if vol >= STOCK_VOL_MOST {
        return Err(format!("币安指数近 4 小时每 15 分钟平均动 {vol:.0} 基点，太大，不按价差买"));
    }
    Ok(vol)
}

/// RULE_STOCK_JUDGE=gap: how far the perpetual (``last``, its last trade) stands from the ``index`` just before the start,
/// against its usual distance (``mean``: stock_d's), in basis points.
pub fn stock_gap(last: f64, index: f64, mean: f64) -> f64 {
    1e4 * (last / index - 1.0) - mean
}

/// The gap it takes for a side: ``bps`` at the least, and ``times`` the index's usual 15-minute move (``vol``).
pub fn stock_gap_least(vol: f64, bps: f64, times: f64) -> f64 {
    bps.max(times * vol)
}

/// The gap judge's side: the perpetual that far above the index Up, that far below it Down, "" else — the index follows.
pub fn stock_gap_side(gap: f64, least: f64) -> &'static str {
    if gap >= least {
        "up"
    } else if gap <= -least {
        "down"
    } else {
        ""
    }
}

/// The stock rule's M (basis points): the perpetual's last trade at or before 8 s before the start against the close D ended on.
pub fn stock_m(p8: f64, close: f64) -> f64 {
    1e4 * (p8 / close - 1.0)
}

/// The stock rule's side: D ≥ +``d_bps`` and S = D + M ≥ +``s_bps`` Up, D ≤ −``d_bps`` and S ≤ −``s_bps`` Down, "" else.
pub fn stock_side(d: f64, s: f64, d_bps: f64, s_bps: f64) -> &'static str {
    if d >= d_bps && s >= s_bps {
        "up"
    } else if d <= -d_bps && s <= -s_bps {
        "down"
    } else {
        ""
    }
}

/// The US stock rules' windows, in words.
pub const STOCK_WHEN: &str =
    "每 15 分钟一场：纽约周日 21:00 到周五 19:45，纽约每天 20:00–20:59 没有（北京冬令时周一 10:00 到周六 08:45，每天 09:00–09:59 没有）";

/// One of the US stock rules: all alike but for the stock. Its side is set window by window (``stock``): the one here stands
/// for nothing.
const fn stock(key: &'static str, name: &'static str, card: &'static WindowCard) -> Rule {
    Rule {
        key,
        market: "stock",
        card,
        side: "up",
        name,
        when: STOCK_WHEN,
        matcher: Matcher::StockHours,
        lead: "0",
        follow: false,
        momentum: false,
    }
}

pub static RULES: [Rule; 22] = [
    Rule {
        key: "gold_shut",
        market: "gold",
        card: &XAU,
        side: "up",
        name: "黄金休市 4 档",
        when: "纽约 17:00–17:45，周一至周四（北京冬令时 06:00–06:45、夏令时 05:00–05:45）",
        matcher: Matcher::DailyBreak,
        lead: "0.00005",
        follow: false,
        momentum: false,
    },
    Rule {
        key: "gold_open",
        market: "gold",
        card: &XAU,
        side: "down",
        name: "黄金开盘第一档",
        when: "纽约 18:00，周一至周四（北京冬令时 07:00、夏令时 06:00；周一早上那场不做）",
        matcher: Matcher::DailyReopen,
        lead: "0.0002",
        follow: false,
        momentum: false,
    },
    Rule {
        key: "gold_0515",
        market: "gold",
        card: &XAU,
        side: "down",
        name: "黄金纽约 05:15",
        when: "纽约 05:15，周一至周五（北京冬令时 18:15、夏令时 17:15）",
        matcher: Matcher::Slot(5, 15),
        lead: "0",
        follow: false,
        momentum: false,
    },
    Rule {
        key: "gold_0500",
        market: "gold",
        card: &XAU,
        side: "up",
        name: "黄金纽约 05:00",
        when: "纽约 05:00，周一至周五（北京冬令时 18:00、夏令时 17:00）",
        matcher: Matcher::Slot(5, 0),
        lead: "0",
        follow: false,
        momentum: false,
    },
    Rule {
        key: "gold_1645",
        market: "gold",
        card: &XAU,
        side: "up",
        name: "黄金休市前一档",
        when: "纽约 16:45，周一至周五（北京冬令时 05:45、夏令时 04:45）",
        matcher: Matcher::Slot(16, 45),
        lead: "0",
        follow: false,
        momentum: false,
    },
    Rule {
        key: "oil_shut",
        market: "oil",
        card: &CL,
        // (its side is chosen window by window — follow —: this one stands for the records of the version that always bought
        // Down, and for the review's rows of a rule that names none)
        side: "down",
        name: "原油休市 4 档",
        when: "纽约 17:00–17:45，周一至周四（北京冬令时 06:00–06:45、夏令时 05:00–05:45）",
        matcher: Matcher::DailyBreak,
        lead: "0",
        follow: true,
        momentum: false,
    },
    Rule {
        key: "oil_0045",
        market: "oil",
        card: &CL,
        side: "down",
        name: "原油纽约 00:45",
        when: "纽约 00:45，周一至周五（北京冬令时 13:45、夏令时 12:45）",
        matcher: Matcher::Slot(0, 45),
        lead: "0",
        follow: false,
        momentum: false,
    },
    Rule {
        key: "oil_open",
        market: "oil",
        card: &CL,
        side: "down",
        name: "原油开盘第一档",
        when: "纽约 18:00，周一至周四（北京冬令时 07:00、夏令时 06:00；周一早上那场不做）",
        matcher: Matcher::DailyReopen,
        lead: "0",
        follow: false,
        momentum: false,
    },
    Rule {
        key: "gold_hedge",
        market: "gold",
        card: &XAU,
        side: "down",
        name: "黄金休市跌后买跌",
        when: "纽约 17:15–17:45，周一至周四（北京冬令时 06:15–06:45、夏令时 05:15–05:45），上一个 15 分钟收跌时",
        matcher: Matcher::BreakAfterFirst,
        lead: "0",
        follow: false,
        momentum: true,
    },
    Rule {
        key: OPENING,
        market: "gold",
        card: &XAU,
        side: "up",
        name: "黄金休市开场溢价",
        when: "纽约 17:00–17:45，周一至周四（北京冬令时 06:00–06:45、夏令时 05:00–05:45），开场那一刻币安溢价够高时",
        matcher: Matcher::DailyBreak,
        lead: "0",
        follow: false,
        momentum: false,
    },
    stock("stock_amzn", "美股 AMZN", &STOCKS[0]),
    stock("stock_avgo", "美股 AVGO", &STOCKS[1]),
    stock("stock_googl", "美股 GOOGL", &STOCKS[2]),
    stock("stock_meta", "美股 META", &STOCKS[3]),
    stock("stock_msft", "美股 MSFT", &STOCKS[4]),
    stock("stock_mu", "美股 MU", &STOCKS[5]),
    stock("stock_nvda", "美股 NVDA", &STOCKS[6]),
    stock("stock_qqq", "美股 QQQ", &STOCKS[7]),
    stock("stock_sndk", "美股 SNDK", &STOCKS[8]),
    stock("stock_spcx", "美股 SPCX", &STOCKS[9]),
    stock("stock_spy", "美股 SPY", &STOCKS[10]),
    stock("stock_tsm", "美股 TSM", &STOCKS[11]),
];

pub fn rule_of(key: &str) -> Option<&'static Rule> {
    RULES.iter().find(|r| r.key == key)
}

/// The starts of the rule's windows in [from_ms, to_ms) — a holiday evening's left out (holiday_windows()).
pub fn windows(rule: &Rule, from_ms: i64, to_ms: i64) -> Vec<i64> {
    starts_where(rule, from_ms, to_ms, |start| rule.matcher.trades(start))
}

/// The starts windows() leaves out: the rule's windows of a holiday evening, in [from_ms, to_ms).
pub fn holiday_windows(rule: &Rule, from_ms: i64, to_ms: i64) -> Vec<i64> {
    starts_where(rule, from_ms, to_ms, |start| !rule.matcher.trades(start))
}

fn starts_where(rule: &Rule, from_ms: i64, to_ms: i64, keep: impl Fn(i64) -> bool) -> Vec<i64> {
    let card = rule.spec();
    let mut out = vec![];
    let mut start = card.first_start(from_ms);
    while start < to_ms {
        if rule.matches(start) && keep(start) {
            out.push(start);
        }
        start = card.next_start(start);
    }
    out
}

/// The holiday evenings with a window in [from_ms, to_ms) that the rules in use leave out: (its hour's start, the rules).
pub fn holiday_evenings(settings: &RuleSettings, from_ms: i64, to_ms: i64) -> Vec<(i64, Vec<&'static str>)> {
    const HOUR: i64 = 3_600_000;
    let mut out: Vec<(i64, Vec<&'static str>)> = vec![];
    for rule in RULES.iter().filter(|r| live_rule(settings, r) || live_price_of(settings, r) != 0) {
        for start in holiday_windows(rule, from_ms, to_ms) {
            // (the break's hour begins on a whole one)
            let hour = start.div_euclid(HOUR) * HOUR;
            match out.iter_mut().find(|e| e.0 == hour) {
                Some(e) if e.1.contains(&rule.name) => {}
                Some(e) => e.1.push(rule.name),
                None => out.push((hour, vec![rule.name])),
            }
        }
    }
    out.sort_by_key(|e| e.0);
    out
}

/// holiday_evenings() in words: "12-25 06:00–07:00（黄金休市 4 档、原油休市 4 档）" each; "" for none.
pub fn holiday_text(evenings: &[(i64, Vec<&'static str>)]) -> String {
    let one = |(at, names): &(i64, Vec<&str>)| format!("{}–{}（{}）", bj(*at, true), bj(*at + 3_600_000, false), names.join("、"));
    evenings.iter().map(one).collect::<Vec<_>>().join("；")
}

/// Whether a rule buys before its windows by the settings: its market switched on and a price set — for one of its windows at
/// least (黄金休市 4 档's may have their own: RuleSettings::price_at).
pub fn live_rule(settings: &RuleSettings, rule: &Rule) -> bool {
    settings.on(rule.market) && settings.top_price(rule.key) > 0
}

/// Whether a rule buys before its window starting at ``start_ms``: its market switched on and that window's price set.
pub fn live_rule_at(settings: &RuleSettings, rule: &Rule, start_ms: i64) -> bool {
    settings.on(rule.market) && settings.price_at(rule.key, start_ms) > 0
}

/// 黄金休市 4 档's windows' prices before their start when one has its own (RuleSettings::shut_each), Beijing's times in the
/// season of ``now_ms``: "06:00 ≤60¢、06:15 ≤60¢、06:30 ≤58¢、06:45 开场前不买"; None while none has.
pub fn shut_each_text(settings: &RuleSettings, now_ms: i64) -> Option<String> {
    if settings.shut_each.iter().all(Option::is_none) {
        return None;
    }
    let parts: Vec<String> = (0..4)
        .map(|slot| {
            let label = shut_label(slot, now_ms);
            match settings.shut_each[slot].unwrap_or_else(|| settings.price("gold_shut")) {
                c if c > 0 => format!("{label} ≤{c}¢"),
                _ => format!("{label} 开场前不买"),
            }
        })
        .collect();
    Some(parts.join("、"))
}

/// Beijing's time of CME's break's quarter hour ``slot`` (0 … 3: New York 17:00 … 17:45) in the season of ``now_ms``: "06:00" …
/// "06:45" in winter, "05:00" … "05:45" in summer.
pub fn shut_label(slot: usize, now_ms: i64) -> String {
    let to_beijing = 8 - crate::clock::us_eastern_offset(now_ms);
    let minutes = (17 * 60 + 15 * slot as i64 + to_beijing * 60).rem_euclid(24 * 60);
    format!("{:02}:{:02}", minutes / 60, minutes % 60)
}

/// From when 原油休市 4 档 buys before its windows' start, in words: "开场前 300 秒起" — with a window's own seconds
/// (Follow::from_each) that are not the others', each window's, Beijing's times in the season of ``now_ms``: "开场前 06:00 930
/// 秒、06:15 930 秒、06:30 930 秒、06:45 480 秒起".
pub fn follow_from_text(follow: &crate::config::Follow, now_ms: i64) -> String {
    let all = follow.from_all();
    if all.iter().all(|s| *s == all[0]) {
        return format!("开场前 {} 秒起", g(all[0]));
    }
    let parts: Vec<String> = all.iter().enumerate().map(|(slot, s)| format!("{} {} 秒", shut_label(slot, now_ms), g(*s))).collect();
    format!("开场前 {}起", parts.join("、"))
}

/// The rule's name as a page shows it beside its (highest) price: with each window's own price where they have one, and whether it
/// records only while the taker buys.
pub fn name_in_force(settings: &RuleSettings, rule: &Rule, now_ms: i64) -> String {
    let each = if rule.key == "gold_shut" && settings.on(rule.market) { shut_each_text(settings, now_ms) } else { None };
    let paper = if settings.mode == "on" && settings.paper_rule(rule.key) { "（只记录）" } else { "" };
    format!("{}{}{paper}", rule.name, each.map(|t| format!("（{t}）")).unwrap_or_default())
}

/// The rule's price in its window's course (RULE_*_LIVE_CENTS), 0 = none.
pub fn live_price_of(settings: &RuleSettings, rule: &Rule) -> i64 {
    if !rule.in_play() || !settings.on(rule.market) {
        return 0;
    }
    settings.live_price(rule.key)
}

pub fn lead_note(rule: &Rule) -> String {
    if rule.follow {
        return "按已走的和价差算，预期领先到门槛才买".into();
    }
    let pct = rule.lead().to_string().parse::<f64>().unwrap_or(0.0) * 100.0;
    format!("指数比起点{} {}% 以上才买", if rule.side == "up" { "高" } else { "低" }, g(pct))
}

// --- the book -----------------------------------------------------------------------------------------------------------
/// What a buy of ``side`` at ``limit`` or under takes, the cheapest first: (price, shares). Predict's book is quoted for 涨 (Up):
/// its asks are the Up shares for sale; a bid for Up at p is Down for sale at 1 − p.
pub fn offered(bids: &[Level], asks: &[Level], side: &str, limit: Decimal) -> Vec<Level> {
    if side == "up" {
        let mut out: Vec<Level> = asks.iter().copied().filter(|(p, _)| *p <= limit).collect();
        out.sort_by(|a, b| a.cmp(b));
        out
    } else {
        let mut sorted: Vec<Level> = bids.to_vec();
        sorted.sort_by(|a, b| b.cmp(a));
        sorted.into_iter().map(|(p, q)| (Decimal::ONE - p, q)).filter(|(p, _)| *p <= limit).collect()
    }
}

/// The shares a buy of ``side`` at ``limit`` or under finds in a book: what offered()'s levels come to, counted without making
/// them (a book looked at for what it holds, nothing bought from it).
pub fn depth_at(bids: &[Level], asks: &[Level], side: &str, limit: Decimal) -> Decimal {
    if side == "up" {
        asks.iter().filter(|(p, _)| *p <= limit).map(|(_, q)| *q).sum()
    } else {
        // (a bid for Up at p is Down for sale at 1 − p: within the limit from p = 1 − limit up — decimals, exact)
        let least = Decimal::ONE - limit;
        bids.iter().filter(|(p, _)| *p >= least).map(|(_, q)| *q).sum()
    }
}

/// ``levels`` (the cheapest first) less ``shares`` taken from the cheapest.
pub fn without(levels: &[Level], shares: Decimal) -> Vec<Level> {
    let mut out = vec![];
    let mut left = shares;
    for &(price, size) in levels {
        let took = size.min(left);
        left -= took;
        if size > took {
            out.push((price, size - took));
        }
    }
    out
}

/// The average price of ``shares`` bought from ``levels`` (cheapest first).
pub fn walk(levels: &[Level], shares: Decimal) -> Decimal {
    let mut left = shares;
    let mut total = Decimal::ZERO;
    for &(price, size) in levels {
        let took = size.min(left);
        total += price * took;
        left -= took;
        if left <= Decimal::ZERO {
            break;
        }
    }
    if shares > left { total / (shares - left) } else { Decimal::ZERO }
}

const POW10: [f64; 23] = [
    1e0, 1e1, 1e2, 1e3, 1e4, 1e5, 1e6, 1e7, 1e8, 1e9, 1e10, 1e11, 1e12, 1e13, 1e14, 1e15, 1e16, 1e17, 1e18, 1e19, 1e20, 1e21,
    1e22,
];

/// ``float(d)``: correctly rounded (an exact quotient of two exact doubles when the digits allow, else through the text).
pub fn dec_f64(d: Decimal) -> f64 {
    let m = d.mantissa();
    let scale = d.scale() as usize;
    if m.unsigned_abs() < (1u128 << 53) && scale < POW10.len() {
        return m as f64 / POW10[scale];
    }
    d.to_string().parse().unwrap_or(0.0)
}

/// A float as the Decimal ``D(str(x))`` makes of it.
pub fn f64_dec(x: f64) -> Decimal {
    Decimal::from_str(&format!("{x}")).or_else(|_| Decimal::from_scientific(&format!("{x:e}"))).unwrap_or(Decimal::ZERO)
}

// --- the records --------------------------------------------------------------------------------------------------------
/// A record's id (its store key after PREFIX): the window's slug for a real one, ``paper:<slug>`` for a paper one.
pub fn rid(slug: &str, mode: &str) -> String {
    if mode == "on" { slug.to_string() } else { format!("{mode}:{slug}") }
}

/// The part of a taker's shares Predict keeps as its fee: rate × min(p, 1 − p) a share, taken in shares, not USDT.
pub fn fee_share(avg: f64, bps: i64) -> f64 {
    if avg > 0.0 { bps as f64 / 10_000.0 * avg.min(1.0 - avg) / avg } else { 0.0 }
}

pub fn order_avg(o: &Obj) -> f64 {
    let avg = o.f("avg");
    if avg != 0.0 { avg } else { o.f("limit") }
}

pub fn order_bps(o: &Obj) -> i64 {
    if o.none("fee_bps") { 200 } else { o.get("fee_bps").map(crate::util::as_i64).unwrap_or(200) }
}

/// The protocol an order was placed on: its record names Predict's second one (protocol_onto); none named is the first.
pub fn order_protocol(o: &Obj) -> Protocol {
    if o.sv("protocol") == Protocol::Predict.name() { Protocol::Predict } else { Protocol::Legacy }
}

/// What an order's record keeps of its market's protocol, for everything read or asked of it later: nothing on the first one;
/// on the second its name and its fee's curve.
pub fn protocol_onto(o: &mut Obj, info: &crate::predict::MarketInfo) {
    if info.protocol == Protocol::Predict {
        o.insert("protocol".into(), json!(info.protocol.name()));
        o.insert("fee_exp".into(), json!(info.fee_exp));
    }
}

/// Predict's fee on a share bought at ``price`` on its second protocol, in USDT on top of the price: rate × (p(1 − p))^exponent.
pub fn fee_on_top(price: f64, bps: i64, exponent: i64) -> f64 {
    if price > 0.0 && price < 1.0 { bps as f64 / 10_000.0 * (price * (1.0 - price)).powi(exponent.clamp(1, 10) as i32) } else { 0.0 }
}

/// Predict's fee on an order's fills taken in USDT, on top of their price: the second protocol's — as its match events state it
/// once they account for every fill (``avg_stated``); until then the rate's, at the order's price. The first takes a buy's in
/// shares (order_net): none here.
pub fn order_fee(o: &Obj) -> f64 {
    if order_protocol(o) == Protocol::Legacy {
        return 0.0;
    }
    if o.is_true("avg_stated") && !o.none("fee_usdt") {
        return o.f("fee_usdt");
    }
    o.f("filled") * fee_on_top(order_avg(o), order_bps(o), if o.none("fee_exp") { 1 } else { o.i("fee_exp") })
}

/// What an order's fills cost in USDT: its shares at its average price (its limit while Predict states none), and the fee taken
/// on top of it.
pub fn order_cost(o: &Obj) -> f64 {
    o.f("filled") * order_avg(o) + order_fee(o)
}

/// The most ``shares`` of an order may cost in USDT: at its limit, and with the fee on top at its most (predict::most_of).
pub fn order_most(o: &Obj, shares: f64) -> f64 {
    shares * crate::predict::most_of(order_protocol(o), o.f("limit"), order_bps(o))
}

pub fn orders(rec: &Obj) -> impl Iterator<Item = &Obj> {
    rec.arr("orders").iter().filter_map(Value::as_object)
}

pub fn filled(rec: &Obj) -> f64 {
    orders(rec).map(|o| o.f("filled")).sum()
}

/// What the fills cost in USDT (order_cost).
pub fn cost(rec: &Obj) -> f64 {
    orders(rec).map(order_cost).sum()
}

/// The shares the account holds of an order's fills: those bought less the fee Predict takes in shares — the fee its match
/// events state, once they account for every fill (``avg_stated``); until then the rate's, at the order's price. On the second
/// protocol all of them: the fee there is USDT on top (order_fee).
pub fn order_net(o: &Obj) -> f64 {
    let filled = o.f("filled");
    if order_protocol(o) == Protocol::Predict {
        return filled;
    }
    if o.is_true("avg_stated") && !o.none("fee") {
        return (filled - o.f("fee")).max(0.0);
    }
    filled * (1.0 - fee_share(order_avg(o), order_bps(o)))
}

/// The shares the account holds of the fills: those bought less the fee Predict takes in shares.
pub fn net(rec: &Obj) -> f64 {
    orders(rec).map(order_net).sum()
}

/// What a share a settled record holds paid — by its result and the side it bought; None for a record not settled.
pub fn pay_of(rec: &Obj) -> Option<f64> {
    let up = match rec.s("result").as_str() {
        "up" => 1.0,
        "down" => 0.0,
        "split" => 0.5,
        _ => return None,
    };
    if rec.none("pnl") {
        return None;
    }
    Some(if rec.s("side") == "up" { up } else { 1.0 - up })
}

/// A real order with fills whose price Predict's match events have yet to give: not stated, and not given up on.
pub fn price_wanted(o: &Obj) -> bool {
    !o.t("paper") && o.f("filled") > DUST && !o.is_true("avg_stated") && !o.t("exec_gave_up")
}

/// The shares of an order's fills not told to the operator yet (a record of an earlier version told each as it came: it has
/// no count, and nothing left to tell).
pub fn untold(o: &Obj) -> f64 {
    if o.none("told") { 0.0 } else { (o.f("filled") - o.f("told")).max(0.0) }
}

/// What an order's record takes from its execution as Predict's match events state it (predict::order_execution): the
/// average its fills really cost and the fee kept of them, once the events account for every share filled — true then.
/// Events short of the fills: those they name at their price, the rest at the limit (never booked under what it cost),
/// and false. A price above the limit is not a buy's: nothing taken, false. On the second protocol the average is the price
/// alone, and the fee in USDT is kept apart (``fee_usdt``): every buy there has one, and an average with it in could pass the
/// limit it was bought under.
pub fn book_execution(o: &mut Obj, exec: &crate::predict::Execution) -> bool {
    let (filled, limit) = (o.f("filled"), o.f("limit"));
    let known = exec.shares;
    if filled <= DUST || known <= DUST {
        return false;
    }
    if exec.value / known > limit + 1e-9 {
        o.insert("exec_error".into(), json!("成交记录里的价格高过这张单的限价：没有采用"));
        return false;
    }
    o.insert("exec_shares".into(), jf(round_to(known, 6)));
    let on_top = order_protocol(o) == Protocol::Predict;
    let paid = if on_top { exec.value } else { exec.value + exec.fee_usdt };
    if exec.unread == 0 && known >= filled - (DUST + 1e-9 * filled) {
        // (events for more than the order's record shows — it lags them, or names one twice: the part that is the record's)
        let part = if known > filled + (DUST + 1e-9 * filled) { filled / known } else { 1.0 };
        o.insert("avg".into(), jf(round_to(paid / known, 12)));
        o.insert("fee".into(), jf(round_to(exec.fee_shares * part, 12)));
        if on_top {
            o.insert("fee_usdt".into(), jf(round_to(exec.fee_usdt * part, 12)));
        }
        o.insert("avg_stated".into(), json!(true));
        o.shift_remove("exec_error");
        return true;
    }
    let covered = known.min(filled);
    o.insert("avg".into(), jf(round_to((paid * (covered / known) + (filled - covered) * limit) / filled, 12)));
    false
}

pub fn avg_price(rec: &Obj) -> f64 {
    let shares = filled(rec);
    if shares > DUST { orders(rec).map(|o| o.f("filled") * order_avg(o)).sum::<f64>() / shares } else { 0.0 }
}

pub fn in_flight(rec: &Obj) -> bool {
    orders(rec).any(|o| !is_final(o.state()))
}

/// The window's shares bought or being bought: the fills, and the whole of an order whose word is not final.
pub fn held(rec: &Obj) -> f64 {
    orders(rec).map(|o| if !is_final(o.state()) { o.f("shares") } else { o.f("filled") }).sum()
}

/// The window's orders that may still take from the book: on their way, or on it and not withdrawn.
pub fn open_orders(rec: &Obj) -> Vec<&Obj> {
    orders(rec).filter(|o| is_open_state(o.state()) && !o.t("removed")).collect()
}

/// The shares those orders may still take: asked for and not known filled.
pub fn claims(rec: &Obj) -> f64 {
    open_orders(rec).iter().map(|o| (o.f("shares") - o.f("filled")).max(0.0)).sum()
}

/// The real records' money not yet settled: fills unsettled at their cost, orders not final at the most they may.
pub fn open_cost<'a>(recs: impl IntoIterator<Item = &'a Obj>) -> f64 {
    let mut total = 0.0;
    for rec in recs {
        if rec.s("mode") != "on" || !rec.none("pnl") {
            continue;
        }
        for o in orders(rec) {
            total += if is_final(o.state()) { order_cost(o) } else { order_most(o, o.f("shares")) };
        }
    }
    total
}

/// A window's watch: the lowest offer of the rule's side at any price, the most on offer at the rule's price at once, when that
/// first showed, when the window was listed and matching first seen open; Predict's own stamps of the offer's coming and going,
/// and of when the amount on offer first went down.
pub fn watch_default() -> Obj {
    let mut m = Obj::new();
    m.insert("best".into(), Value::Null);
    m.insert("offer_max".into(), json!(0.0));
    for k in ["offer_ms", "listed_ms", "open_ms", "offer_ts", "gone_ms", "gone_ts", "cut_ms", "cut_ts"] {
        m.insert(k.into(), json!(0));
    }
    m
}

fn mid(xs: Vec<f64>) -> Value {
    let mut xs = xs;
    jopt_f(median(&mut xs))
}

/// The pre-break premium's marks (taker::PREOPEN_*): under the first, the break's windows were a coin's toss (Up 56%, 8
/// mornings since 2026-05); at the second or more, Up 91% (58 mornings), the first window every time.
pub const PREOPEN_LOW_BPS: f64 = 3.0;
pub const PREOPEN_HIGH_BPS: f64 = 7.0;

/// A pre-break premium's word: (short, with what it meant since 2026-05).
pub fn preopen_note(bps: f64) -> (&'static str, &'static str) {
    if bps < PREOPEN_LOW_BPS {
        ("偏低", "偏低：2026-05 以来低于 3 基点的早上，休市 4 档涨约一半（平常约 85%）")
    } else if bps >= PREOPEN_HIGH_BPS {
        ("偏高", "偏高：2026-05 以来 7 基点以上的早上，休市 4 档涨 91%，06:00 那场每次都涨")
    } else {
        ("平常", "平常")
    }
}

/// How many of a rule's last settled real windows its form is judged on (recent_form): fewer, none judged.
pub const FORM_WINDOWS: usize = 10;

/// A rule's last ``n`` settled real windows that bought (the latest ends first): how many won, the average price paid, and
/// the share that must win for no loss — what they cost over the shares held of them, Predict's fee counted as it takes it (in
/// shares, or in USDT on top) — {"n", "wins", "avg", "even", "below"}; None with fewer than ``n``.
pub fn recent_form(recs: &Recs, rule: &str, n: usize) -> Option<Obj> {
    let mut done: Vec<&Obj> =
        recs.values().filter(|r| r.s("rule") == rule && r.s("mode") == "on" && !r.none("pnl") && filled(r) > DUST).collect();
    if done.len() < n {
        return None;
    }
    done.sort_by_key(|r| -r.i("end_ms"));
    let last = &done[..n];
    let wins = last.iter().filter(|r| r.f("pnl") > DUST).count();
    let sum = |of: &dyn Fn(&Obj) -> f64| last.iter().map(|r| of(r)).sum::<f64>();
    let (shares, kept) = (sum(&filled), sum(&net));
    let avg = if shares > 0.0 { sum(&|r| filled(r) * avg_price(r)) / shares } else { 0.0 };
    let even = if kept > 0.0 { sum(&cost) / kept } else { 1.0 };
    let mut out = Obj::new();
    out.insert("n".into(), json!(n));
    out.insert("wins".into(), json!(wins));
    out.insert("avg".into(), jf(round_to(avg, 4)));
    out.insert("even".into(), jf(round_to(even, 4)));
    out.insert("below".into(), json!((wins as f64) < even * n as f64 - 1e-9));
    Some(out)
}

/// recent_form() said: "近 10 场赢 4 场（40%），按均价 57.0¢ 不亏要 58%".
pub fn form_text(f: &Obj) -> String {
    format!(
        "近 {} 场赢 {} 场（{:.0}%），按均价 {:.1}¢ 不亏要 {:.0}%",
        f.i("n"),
        f.i("wins"),
        100.0 * f.f("wins") / f.f("n").max(1.0),
        f.f("avg") * 100.0,
        f.f("even") * 100.0
    )
}

/// What the watches of a rule's windows saw since ``since_ms``. "offered" counts the windows that had an offer at the price in
/// force when each was watched (its range: "cents_lo" … "cents_hi"); "best_in", those whose lowest offer seen was at or under
/// ``cents_now`` — the price set now (0: not counted) — so a price changed since is judged on what was there.
pub fn watch_stats(recs: &impl Rows, rule: &str, mode: &str, since_ms: i64, cents_now: i64) -> Obj {
    let pairs: Vec<(&Obj, &Obj)> = recs
        .rows()
        .filter(|r| r.sv("rule") == rule && r.sv("mode") == mode)
        .filter_map(|r| r.obj("seen").map(|x| (r, x)))
        .filter(|(_, x)| x.i("start_ms") >= since_ms && !x.t("open"))
        .collect();
    let seen: Vec<&Obj> = pairs.iter().map(|(_, x)| *x).collect();
    // (the windows whose offer showed, settled: those bought, and those whose offer went to others — the rule's side right?)
    let side = rule_of(rule).map(|r| r.side).unwrap_or("");
    let told = |bought: bool| -> (usize, usize) {
        let settled: Vec<&Obj> = pairs
            .iter()
            .filter(|(r, x)| x.f("offer_max") > 0.0 && (x.f("bought") > DUST) == bought && !r.sv("result").is_empty())
            .map(|(r, _)| *r)
            .collect();
        (settled.len(), settled.iter().filter(|r| r.sv("result") == side).count())
    };
    let (bought_told, bought_right) = told(true);
    let (missed_told, missed_right) = told(false);
    let offers: Vec<&Obj> = seen.iter().copied().filter(|x| x.f("offer_max") > 0.0).collect();
    let lost: Vec<&Obj> = offers.iter().copied().filter(|x| x.t("gone_ms") && x.f("bought") <= DUST).collect();
    let won: Vec<&Obj> = offers.iter().copied().filter(|x| x.t("gone_ts") && x.t("offer_ts") && x.f("bought") > DUST).collect();
    let stood = |x: &Obj| -> i64 {
        if x.t("gone_ts") && x.t("offer_ts") { x.i("gone_ts") - x.i("offer_ts") } else { x.i("gone_ms") - x.i("offer_ms") }
    };
    let offer_avg = if offers.is_empty() {
        Value::Null
    } else {
        jf(round_to(offers.iter().map(|x| x.f("offer_max")).sum::<f64>() / offers.len() as f64, 2))
    };
    let mut out = Obj::new();
    out.insert("watched".into(), json!(seen.len()));
    out.insert("offered".into(), json!(offers.len()));
    out.insert("offer_avg".into(), offer_avg);
    out.insert("best_mid".into(), mid(seen.iter().filter(|x| !x.none("best")).map(|x| x.f("best")).collect()));
    out.insert(
        "open_lead".into(),
        mid(seen.iter().filter(|x| x.t("open_ms")).map(|x| (x.i("start_ms") - x.i("open_ms")) as f64 / 1000.0).collect()),
    );
    out.insert(
        "offer_lead".into(),
        mid(offers.iter().filter(|x| x.t("offer_ms")).map(|x| (x.i("start_ms") - x.i("offer_ms")) as f64 / 60_000.0).collect()),
    );
    out.insert("lost".into(), json!(lost.len()));
    out.insert("life".into(), mid_i(lost.iter().map(|x| stood(x).max(0)).collect()));
    out.insert("won".into(), json!(won.len()));
    out.insert("won_life".into(), mid_i(won.iter().map(|x| stood(x).max(0)).collect()));
    out.insert("bought_told".into(), json!(bought_told));
    out.insert("bought_right".into(), json!(bought_right));
    out.insert("missed_told".into(), json!(missed_told));
    out.insert("missed_right".into(), json!(missed_right));
    let prices: Vec<i64> = seen.iter().map(|x| x.i("cents")).filter(|c| *c > 0).collect();
    out.insert("cents_lo".into(), opt_i(prices.iter().copied().min()));
    out.insert("cents_hi".into(), opt_i(prices.iter().copied().max()));
    out.insert(
        "best_in".into(),
        if cents_now > 0 {
            json!(seen.iter().filter(|x| !x.none("best") && x.f("best") <= cents_now as f64 / 100.0 + 1e-9).count())
        } else {
            Value::Null
        },
    );
    out
}

fn opt_i(v: Option<i64>) -> Value {
    jopt_i(v)
}

/// An order sent on a book Predict stamped within this of the offer's first showing answered that showing.
pub const FIRST_BOOK_MS: i64 = 1_000;

/// The windows' races since ``since_ms``, the latest start first.
pub fn races(recs: &impl Rows, mode: &str, since_ms: i64) -> Vec<Obj> {
    races_first(recs, mode, since_ms, usize::MAX)
}

/// races(), the first ``most`` rows of them: the others — a page shows the latest few — not made.
pub fn races_first(recs: &impl Rows, mode: &str, since_ms: i64, most: usize) -> Vec<Obj> {
    // (a US stock window is no race: its one order at its own moment — the status's stock section has them)
    let race = |r: &&Obj| {
        r.sv("mode") == mode
            && r.i("start_ms") >= since_ms
            && !r.sv("rule").starts_with("stock_")
            && (r.obj("seen").is_some_and(|seen| seen.t("offer_ms")) || r.i("presend_sent") != 0 || orders(r).any(|o| !o.t("live")))
    };
    let mut held: Vec<&Obj> = recs.rows().filter(race).collect();
    held.sort_by_key(|r| -r.i("start_ms"));
    held.truncate(most);
    let mut rows: Vec<Obj> = vec![];
    for r in held {
        let empty = Obj::new();
        let seen = r.obj("seen").unwrap_or(&empty);
        let ords: Vec<&Obj> = orders(r).filter(|o| !o.t("live")).collect();
        let shown = seen.i("offer_ts");
        let gap = |kind: &str| -> Option<i64> {
            let ms = format!("{kind}_ms");
            let ts = format!("{kind}_ts");
            if !seen.t(&ms) {
                return None;
            }
            if seen.t(&ts) && shown != 0 {
                return Some((seen.i(&ts) - shown).max(0));
            }
            Some((seen.i(&ms) - seen.i("offer_ms")).max(0))
        };
        let rule = rule_of(&r.s("rule"));
        let start_ms = r.i("start_ms");
        let cents = if seen.t("cents") { seen.i("cents") } else { r.i("cents") };
        let mut row = Obj::new();
        row.insert("slug".into(), r.get("slug").cloned().unwrap_or(Value::Null));
        row.insert("rule".into(), r.get("rule").cloned().unwrap_or(Value::Null));
        // (a follow rule's window: the side the premium chose for it, beside the rule's name — the review page shows the name)
        let follow = r.t("follow");
        let mut name = rule.map(|x| x.name.to_string()).unwrap_or_else(|| r.s("rule"));
        if follow {
            name += &format!("·按价差买{}", word_of(&r.s("side")));
        }
        row.insert("name".into(), json!(name));
        if follow {
            row.insert("follow".into(), json!(true));
        }
        // (a momentum rule's window: no makers' ladder — bought around its start once the quarter before went its way)
        let hedge = r.t("hedge");
        if hedge {
            row.insert("hedge".into(), json!(true));
        }
        row.insert("window".into(), r.get("name").cloned().unwrap_or(Value::Null));
        row.insert("start_ms".into(), json!(start_ms));
        row.insert("cents".into(), json!(cents));
        row.insert("offer_at".into(), json!(if shown != 0 { shown } else { seen.i("offer_ms") }));
        row.insert("stamped".into(), json!(shown != 0));
        row.insert(
            "lead_min".into(),
            if seen.t("offer_ms") { jf(round_to((start_ms - seen.i("offer_ms")) as f64 / 60_000.0, 1)) } else { Value::Null },
        );
        row.insert("peak".into(), jf(seen.f("offer_max")));
        row.insert("cut_ms".into(), opt_i(gap("cut")));
        row.insert("gone_ms".into(), opt_i(gap("gone")));
        row.insert("open".into(), json!(seen.t("open")));
        row.insert(
            "asked".into(),
            jf(round_to(ords.iter().filter(|o| !never_placed(o.state())).map(|o| o.f("shares")).sum(), 4)),
        );
        row.insert("bought".into(), jf(round_to(ords.iter().map(|o| o.f("filled")).sum(), 4)));
        // (RULE_PRESEND_MS: the orders sent before the offer showed, and those of them that bought nothing — dropped)
        row.insert("presend_sent".into(), json!(r.i("presend_sent")));
        row.insert("presend_gone".into(), json!(r.i("presend_gone")));
        // (how long Predict's word of those took from each one's leaving, ms: their count, median and longest)
        if let Some(told) = r.get("presend_told").filter(|t| t.is_array()) {
            row.insert("presend_told".into(), told.clone());
            // (slow by the median: said so in the line, and on the page)
            if told.get(1).and_then(Value::as_i64).is_some_and(|middle| middle >= crate::taker::PRESEND_SLOW_MS) {
                row.insert("presend_slow".into(), json!(true));
            }
            // (where that wait went, by Predict's own stamps: in words, for the line and the page alike)
            let split = record_split(r);
            if !split.is_empty() {
                row.insert("presend_split".into(), json!(split));
            }
        }
        let mut out_orders = vec![];
        for o in &ords {
            let mut x = Obj::new();
            x.insert("shares".into(), jf(o.f("shares")));
            x.insert("filled".into(), jf(o.f("filled")));
            x.insert("paper".into(), json!(o.t("paper")));
            x.insert("presend".into(), json!(o.t("presend")));
            x.insert("seen".into(), o.get("seen").cloned().unwrap_or(Value::Null));
            x.insert("fresh".into(), o.get("fresh").cloned().unwrap_or(Value::Null));
            x.insert("state".into(), o.get("state").cloned().unwrap_or(Value::Null));
            x.insert("error".into(), json!(if never_placed(o.state()) { o.s("error") } else { String::new() }));
            let both = |a: &str, b: &str| o.t(a) && o.t(b);
            x.insert("after".into(), opt_i(if o.t("sent_wall") && shown != 0 { Some(o.i("sent_wall") - shown) } else { None }));
            // (a pre-sent order with no offer's time to set it against: how far past the quarter-hour — the makers' moment — it left)
            x.insert(
                "quarter".into(),
                opt_i(if o.t("presend") && o.t("sent_wall") && shown == 0 {
                    Some(o.i("sent_wall").rem_euclid(900_000))
                } else {
                    None
                }),
            );
            // (sent on a book from the offer's first showing: only such an order measures how quick we were)
            x.insert("first".into(), json!(shown != 0 && (0..=FIRST_BOOK_MS).contains(&(o.i("book_ts") - shown))));
            x.insert(
                "lag".into(),
                opt_i(if both("book_ts", "seen_wall") { Some(o.i("seen_wall") - o.i("book_ts")) } else { None }),
            );
            if o.sv("via") == "rest" {
                x.insert("rest".into(), json!(true)); // (a REST read brought the book, no push had it yet)
            }
            x.insert(
                "own".into(),
                opt_i(if both("sent_wall", "seen_wall") { Some(o.i("sent_wall") - o.i("seen_wall")) } else { None }),
            );
            // (held back with its book in hand: the window's shares were on pre-sent orders, and it left when Predict's word of
            // one freed them — that wait is Predict's, not the taker's; the look that word set off is timed from it)
            let freed = Some(o.i("freed_wall")).filter(|f| both("freed_wall", "seen_wall") && *f >= o.i("seen_wall"));
            if let Some(f) = freed {
                x.insert("held".into(), json!(f - o.i("seen_wall")));
            }
            let woken = freed.unwrap_or(o.i("seen_wall"));
            x.insert(
                "wake".into(),
                opt_i(if both("look_wall", "seen_wall") && o.i("look_wall") >= woken { Some(o.i("look_wall") - woken) } else { None }),
            );
            x.insert(
                "prep".into(),
                opt_i(if both("signed_wall", "look_wall") {
                    Some(o.i("signed_wall") - o.i("look_wall").max(o.i("seen_wall")))
                } else {
                    None
                }),
            );
            x.insert(
                "out".into(),
                opt_i(if both("sent_wall", "signed_wall") { Some(o.i("sent_wall") - o.i("signed_wall")) } else { None }),
            );
            x.insert("presigned".into(), json!(o.t("presigned")));
            if follow || hedge {
                // (what it went out on: the premium — the mark price over the index —, the expected lead, and when — from the start)
                for k in ["premium", "edge"] {
                    x.insert(k.into(), o.get(k).cloned().unwrap_or(Value::Null));
                }
                // (``at``: when it was decided, on the taker's clock — the window's start's)
                x.insert("from_start".into(), opt_i(if o.t("at") { Some(o.i("at") - start_ms) } else { None }));
                // (sent on Binance's push: from its arrival; else on its seconds coming or a book — no push of Predict's to time it by)
                x.insert("index".into(), opt_i(if both("index_wall", "sent_wall") { Some(o.i("sent_wall") - o.i("index_wall")) } else { None }));
            }
            x.insert("open_wait".into(), o.get("open_wait").cloned().unwrap_or(Value::Null));
            x.insert("open_reads".into(), o.get("open_reads").cloned().unwrap_or(Value::Null));
            x.insert(
                "trip".into(),
                opt_i(if both("answered_wall", "sent_wall") { Some(o.i("answered_wall") - o.i("sent_wall")) } else { None }),
            );
            x.insert("closed".into(), closed_by_predict(o));
            x.insert("queued".into(), o.get("queued_ms").cloned().unwrap_or(Value::Null));
            x.insert("connect".into(), o.get("connect_ms").cloned().unwrap_or(Value::Null));
            x.insert(
                "reply".into(),
                opt_i(if both("answered_wall", "wrote_wall") { Some(o.i("answered_wall") - o.i("wrote_wall")) } else { None }),
            );
            out_orders.push(Value::Object(x));
        }
        row.insert("orders".into(), Value::Array(out_orders));
        rows.push(row);
    }
    rows
}

fn sec(ms: i64) -> String {
    format!("{:.2} 秒", ms as f64 / 1000.0)
}

/// A stretch of time in the unit that reads best: 秒, 分钟, 小时.
pub fn ago(ms: i64) -> String {
    if ms < 60_000 {
        sec(ms)
    } else if ms < 3_600_000 {
        format!("{} 分钟", g(round_to(ms as f64 / 60_000.0, 1)))
    } else {
        format!("{} 小时", g(round_to(ms as f64 / 3_600_000.0, 1)))
    }
}

/// Predict closed this order itself, short of its shares, and never withdrawn by us (an unfilled rest is withdrawn only at a
/// follow, from FILL_READ_MS after the answer): the status it gave then — "?" for a record from before it was kept; Null
/// otherwise. The usual cause: the other side was this account's own resting order, and self-trade prevention cancels the
/// taker.
pub fn closed_by_predict(o: &Obj) -> Value {
    let done = matches!(o.state(), "final" | "closing");
    // (a pre-sent order is a MARKET one: its rest cancelled by Predict when its wait is over is its way, not a self-trade)
    if o.t("paper") || o.t("presend") || !done || o.t("removed") || !o.t("id") || o.t("error") || o.f("filled") >= o.f("shares") - DUST {
        return Value::Null;
    }
    json!(if o.t("closed_as") { o.s("closed_as") } else { "?".to_string() })
}

/// An order held back with its book in hand until Predict's word of a pre-sent order left it shares: what that wait is called.
pub const HELD_FOR: &str = "等预发单的结果";

/// Where a pre-sent order's wait for Predict's word went, by Predict's own stamps of the order — when it took it
/// (``taken``) and when it decided (``decided``; its clock's ms, either not stated: None) —, the order having left at
/// ``left`` and the word come at ``arrived`` (this side's clock's ms): from the leaving to the deciding and from there to the
/// coming — the two only when the stamps lie within the wait, the taking's not before the leaving either (two clocks that
/// go together: Predict's a few tens of ms off this side's, and the parts would say what no order did — taken before it
/// left, told before it was decided; a wait past PRESEND_TOLD_MOST_MS is no measure at all) —, and from the taking to the
/// deciding, by Predict's clock alone.
pub fn word_parts(left: i64, arrived: i64, taken: Option<i64>, decided: Option<i64>) -> (Option<(i64, i64)>, Option<i64>) {
    let most = crate::taker::PRESEND_TOLD_MOST_MS;
    let Some(decided) = decided else { return (None, None) };
    let together = left <= decided && decided <= arrived && arrived - left <= most && taken.is_none_or(|at| left <= at);
    (together.then(|| (decided - left, arrived - decided)), taken.map(|at| decided - at).filter(|ms| (0..=most).contains(ms)))
}

/// The rest of a wait of ``took`` (this side's clock) beside Predict's own time on the order (``bump``, its clock: word_parts):
/// the order's way there and the word's way back together — each a difference on one clock, so that how far the two clocks
/// are apart is not in it. None without that time, or with one longer than the wait itself (no measure of it).
pub fn rest_of(took: i64, bump: Option<i64>) -> Option<i64> {
    bump.map(|own| took - own).filter(|ms| (0..=crate::taker::PRESEND_TOLD_MOST_MS).contains(ms))
}

/// word_parts() in words, as a line's own breakdown reads ("" with neither): the two waits that make up the whole, the
/// one by Predict's clock alone inside the first — or by itself, the clocks not going together: then with the ``rest`` of
/// the wait (rest_of(): both ways together), where there is one. Beside Predict's own time the market's speed bump
/// (``set``, ms: predict::speed_bump), where it states one: what that time is at the least.
pub fn split_text(pair: Option<(f64, f64)>, bump: Option<f64>, rest: Option<f64>, set: Option<i64>) -> String {
    let own = bump.map(|ms| format!("收下→出结果 {} ms", g(ms)));
    let beside = |before: &str, after: &str| match set.filter(|ms| *ms > 0 && bump.is_some()) {
        Some(ms) => format!("{before}减速带 {ms} ms{after}"),
        None => String::new(),
    };
    match (pair, own) {
        (Some((up_to, way)), Some(own)) => {
            format!("发出→Predict 出结果 {} ms（{own}{}）、出结果→送到 {} ms", g(up_to), beside("，", ""), g(way))
        }
        (Some((up_to, way)), None) => format!("发出→Predict 出结果 {} ms、出结果→送到 {} ms", g(up_to), g(way)),
        (None, Some(own)) => {
            let rest = rest.map(|ms| format!("、其余 {} ms 在去和回的路上", g(ms))).unwrap_or_default();
            format!("Predict {own}{}{rest}", beside("（", "）"))
        }
        (None, None) => String::new(),
    }
}

/// What the medians are called before a breakdown of several orders' waits: each wait's own, so they do not add up.
pub const EACH_MIDDLE: &str = "各段中位：";

/// A record's pre-sent orders' waits broken down (its presend_parts and presend_bump: counts and medians — the latter's
/// third figure the rest of the wait's, where any was a measure — and its market's speed_bump), as split_text() says it —
/// "" for a record that has neither (one from before they were kept, or whose events stated no time).
pub fn record_split(rec: &Obj) -> String {
    let nums = |name: &str| -> Vec<i64> { rec.arr(name).iter().filter_map(Value::as_i64).collect() };
    let pair = match nums("presend_parts")[..] {
        [n, up_to, way] if n > 0 && up_to >= 0 && way >= 0 => Some((up_to as f64, way as f64)),
        _ => None,
    };
    let (bump, rest) = match nums("presend_bump")[..] {
        [n, bump] if n > 0 && bump >= 0 => (Some(bump as f64), None),
        [n, bump, rest] if n > 0 && bump >= 0 => (Some(bump as f64), Some(rest as f64).filter(|ms| *ms >= 0.0)),
        _ => (None, None),
    };
    split_text(pair, bump, rest, Some(rec.i("speed_bump")))
}

/// The pre-sent orders' words in a race's line: how long Predict's word that one met nothing took from its leaving, by the
/// median — and, PRESEND_SLOW_MS or more, that it was slow and what that does ("" for a record that has none). From the
/// leaving to the coming: Predict's speed bump and the way there and back are both in it, and the line says which it counts
/// — and, where Predict's stamps of its words were kept, where that wait went (the row's presend_split).
fn told_text(row: &Obj) -> String {
    let told: Vec<i64> = row.arr("presend_told").iter().filter_map(Value::as_i64).collect();
    let [n, middle, longest] = told[..] else { return String::new() };
    if n <= 0 {
        return String::new();
    }
    let split = if row.t("presend_split") { format!("［{EACH_MIDDLE}{}］", row.s("presend_split")) } else { String::new() };
    if !row.t("presend_slow") {
        return format!("，撤单消息中位 {middle} ms{split}");
    }
    format!(
        "，撤单消息中位 {middle} ms、最长 {longest} ms{split} ⚠️ 慢（从发出到收到，平时约 {} ms）：消息到之前每张预发单都占着份数和额度，发得稀",
        crate::taker::PRESEND_FLIGHT_MS
    )
}

/// A race's line (races()): race_body(), and the morning's pre-break premium where the row has it (the break's first window).
pub fn race_text(row: &Obj) -> String {
    let mut text = race_body(row);
    if let Some(p) = row.of("preopen") {
        text += &format!("｜休市前 5 分钟溢价 {p:+.1} 基点（{}）", preopen_note(p).0);
    }
    text
}

fn race_body(row: &Obj) -> String {
    let mut text = format!("{} {}：", bj(row.i("start_ms"), true), row.s("name"));
    let open = row.t("open");
    if row.t("follow") {
        // (no makers' ladder to time: the side was the premium's, each order says what it went out on)
        text += "按币安 CLUSDT 标记价相对指数的溢价选边";
    } else if row.t("hedge") {
        text += "上一个 15 分钟跌了，开场前后买跌";
    } else if row.t("offer_at") {
        text += &format!("≤{}¢ 的卖单 {} 出现", row.i("cents"), bj_clock(row.i("offer_at")));
        if let Some(lead) = row.of("lead_min") {
            text += &format!("（开场前 {} 分钟）", g(lead));
        }
        text += &format!("，最多 {} 份；", g(row.f("peak")));
        let cut = row.get("cut_ms").and_then(Value::as_i64);
        let gone = row.get("gone_ms").and_then(Value::as_i64);
        let mut parts: Vec<String> = vec![];
        if let Some(c) = cut {
            parts.push(format!("{}后开始被吃", sec(c)));
        }
        if let Some(gm) = gone {
            parts.push(format!("{}后被吃光", sec(gm)));
        } else if cut.is_some() {
            parts.push(if open { "还没吃光".into() } else { "到开场前没吃光".into() });
        }
        let joined = parts.join("、");
        text += &if joined.is_empty() {
            (if open { "还没有被吃" } else { "到开场前没人吃" }).to_string()
        } else {
            joined
        };
    } else {
        // (no book ever showed an offer at the price. With pre-sent orders out — the taker was there, looking — that is told
        // as it was: theirs bought it before any book showed it, or none came that a book showed)
        let price = if row.i("cents") > 0 {
            format!("≤{}¢ 的卖单", row.i("cents"))
        } else {
            "规则价以内的卖单".to_string()
        };
        let pre_bought = row.arr("orders").iter().filter_map(Value::as_object).any(|o| o.t("presend") && o.f("filled") > DUST);
        text += &if pre_bought {
            format!("{price}没在盘口上露面就被吃光了（预发单抢在盘口显示之前买到）")
        } else if row.i("presend_sent") > 0 {
            format!("盘口上没出现过{price}（没人挂，或没露面就被别人吃光了）")
        } else {
            "卖单出现的时刻没有记到（重启前的，或没看到规则价以内的卖单）".to_string()
        };
    }
    let ords: Vec<&Obj> = row.arr("orders").iter().filter_map(Value::as_object).collect();
    let (sent, gone) = (row.i("presend_sent"), row.i("presend_gone"));
    let presend = if sent > 0 {
        format!(
            "；预发 {sent} 张{}{}",
            if gone > 0 { format!("，{gone} 张没碰到卖单（Predict 撤了，没花钱）") } else { String::new() },
            told_text(row)
        )
    } else {
        String::new()
    };
    if ords.is_empty() {
        return text + if sent > 0 { &presend } else { "；没下单" } + if open { "（这一场还在看）" } else { "" };
    }
    let (bought, asked) = (row.f("bought"), row.f("asked"));
    text += "；";
    if ords.iter().all(|o| o.t("paper")) {
        text += "只记录 ";
    }
    text += &if bought > DUST {
        format!("买到 {}/{} 份", g(bought), g(asked))
    } else if asked > DUST {
        format!("下了 {} 份，没买到", g(asked))
    } else {
        "单没下成".to_string()
    };
    text += &presend;
    for (i, o) in ords.iter().enumerate() {
        let i = i + 1;
        if o.t("paper") {
            continue;
        }
        if never_placed(o.state()) {
            text += &format!("｜第 {i} 张 要 {}：没下成", g(o.f("shares")));
            if o.t("error") {
                text += &format!("（{}）", o.s("error"));
            }
            continue;
        }
        let num = |k: &str| o.get(k).and_then(Value::as_i64);
        let mut parts: Vec<String> = vec![];
        if let Some(at) = num("from_start") {
            let lean = match (o.of("premium"), o.of("edge")) {
                (Some(p), Some(e)) => format!("（溢价 {p:+.1} 基点、预期领先 {e:.1} 基点）"),
                _ => String::new(),
            };
            parts.push(if at < 0 {
                format!("开场前 {}发出{lean}", sec(-at))
            } else {
                format!("开场后 {}发出{lean}", sec(at))
            });
        }
        if let (Some(a), true) = (num("after"), o.t("presend")) {
            parts.push(if a < 0 { format!("卖单出现前 {} ms 就发出了", -a) } else { format!("卖单出现后 {a} ms 发出") });
        } else if let Some(q) = num("quarter") {
            parts.push(format!("整刻钟后 {}发出", sec(q)));
        } else if let Some(a) = num("after") {
            parts.push(if o.t("first") {
                format!("出现后 {a} ms 发出")
            } else {
                format!("首次出现 {}后才发出（跟的是后来的盘口）", ago(a))
            });
        }
        // (a follow rule's order goes out on Binance's premium: set off by Binance's push — timed from it —, by Predict's (its book
        // timed as any order's), or on a look of its own seconds — then the book's delays say nothing of it)
        let follow = o.contains_key("from_start");
        let by_book = !follow || (num("index").is_none() && o.t("fresh"));
        if follow {
            if let Some(ms) = num("index") {
                parts.push(format!("币安指数到达→发出 {ms} ms"));
            } else if !by_book {
                parts.push("定时检查时下的（不是盘口或币安推送一到就下）".into());
            }
        }
        if let (Some(l), true) = (num("lag"), by_book) {
            parts.push(if o.t("rest") { format!("REST 读到 {l} ms") } else { format!("推送 {l} ms") });
        }
        if let (Some(own), true) = (num("own"), by_book) {
            // (held back for a pre-sent order's fate: said as that — the taker began at once when the word came)
            let wake = if num("held").is_some() { "消息到→开始处理" } else { "到达→开始处理" };
            let mut split: Vec<String> = [(HELD_FOR, "held"), (wake, "wake"), ("处理→签好", "prep"), ("签好→发出", "out")]
                .iter()
                .filter_map(|(name, key)| num(key).map(|v| format!("{name} {v} ms")))
                .collect();
            if o.t("presigned") {
                split.push("预先签好".into());
            }
            if !o.none("open_wait") {
                split.push(format!(
                    "卖单先到、等撮合开启 {} ms（读了 {} 次状态）",
                    o.get("open_wait").map(crate::util::py_str).unwrap_or_default(),
                    o.i("open_reads")
                ));
            }
            let mut piece = format!("到达→发出 {own} ms");
            if !split.is_empty() {
                piece += &format!("［{}］", split.join("、"));
            }
            if o.is_false("fresh") {
                piece += "（不是盘口一到就下的）";
            }
            parts.push(piece);
        }
        if let Some(t) = num("trip") {
            let mut piece = format!("往返 {t} ms");
            if let Some(r) = num("reply") {
                // (where it went: waiting for the key's budget and a slot, a connection, Predict's own answer)
                let link = if o.t("connect") {
                    format!("新建连接 {} ms", g(o.f("connect").round()))
                } else {
                    "复用连接".to_string()
                };
                piece += &format!("［排队 {} ms、{link}、写出→应答 {r} ms］", g(o.f("queued").round()));
            }
            parts.push(piece);
        }
        if let Some(status) = o.get("closed").and_then(Value::as_str) {
            parts.push(format!(
                "Predict 当场就撤了这张单{}，不是我们撤的——多半是对面正是这个账户自己的挂单（比如 huice 的预挂），\
                 自成交保护撤掉吃单的一方",
                if status == "?" { String::new() } else { format!("（它记的状态 {status}）") }
            ));
        }
        text += &format!("｜第 {i} 张{} 要 {} 成交 {}", if o.t("presend") { "（预发）" } else { "" }, g(o.f("shares")), g(o.f("filled")));
        if o.t("seen") {
            text += &format!("（当时盘口上 {} 份）", g(o.f("seen")));
        }
        if !parts.is_empty() {
            text += &format!("：{}", parts.join("、"));
        }
    }
    text
}

pub fn race_summary(rows: &[Obj]) -> String {
    let mut marks: Vec<f64> =
        rows.iter().filter(|r| r.t("stamped")).map(|r| (r.i("offer_at") % 900_000) as f64 / 1000.0).collect();
    let mut cuts: Vec<f64> = rows
        .iter()
        .filter(|r| r.t("stamped"))
        .filter_map(|r| r.get("cut_ms").and_then(Value::as_i64))
        .map(|c| c as f64 / 1000.0)
        .collect();
    let mut ours: Vec<f64> = rows
        .iter()
        .flat_map(|r| r.arr("orders").iter().filter_map(Value::as_object))
        // (only an order sent on a book from the offer's first showing is set against the fastest hand: one that went out on a
        // later book — the offer back again, matching opened hours on — says nothing of how quick we were; nor one held back,
        // that book in hand, until Predict's word of a pre-sent order left it shares — ``held`` —: it left on that word)
        .filter(|o| o.t("first") && !o.is_false("fresh") && !o.contains_key("held"))
        .filter_map(|o| o.get("after").and_then(Value::as_i64))
        .map(|a| a as f64)
        .collect();
    let mut parts = vec![];
    let lo = |xs: &[f64]| xs.iter().copied().fold(f64::INFINITY, f64::min);
    let hi = |xs: &[f64]| xs.iter().copied().fold(f64::NEG_INFINITY, f64::max);
    if !marks.is_empty() {
        let (a, b) = (lo(&marks), hi(&marks));
        let n = marks.len();
        parts.push(format!("卖单出现在整刻钟后 中位 {:.2} 秒（{a:.2}～{b:.2}，{n} 场）", median(&mut marks).unwrap_or(0.0)));
    }
    if !cuts.is_empty() {
        let a = lo(&cuts);
        parts.push(format!("最快的人在出现后 中位 {:.2} 秒下手（最快 {a:.2}）", median(&mut cuts).unwrap_or(0.0)));
    }
    if !ours.is_empty() {
        let a = lo(&ours);
        parts.push(format!(
            "我们的单在出现后 中位 {:.0} ms 发出（最快 {a:.0}），再加半个往返才到",
            median(&mut ours).unwrap_or(0.0)
        ));
    }
    parts.join("；")
}

/// A follow rule's first choice in a window, in words: when, which side, that side's lowest offer then against the price it would
/// pay — "开场前 117 秒第一次选涨，涨当时最低 54¢，高于 53¢". None: it never chose.
pub fn chose_text(rec: &Obj) -> Option<String> {
    let c = rec.obj("lean")?.obj("chose")?;
    let when = around_start(c.i("at"));
    let w = word_of(&c.s("side"));
    let offer = match c.of("best") {
        Some(p) if p <= c.f("limit") + 1e-9 => format!("，{w}当时最低 {}¢", g(round_to(p * 100.0, 1))),
        Some(p) => format!("，{w}当时最低 {}¢，高于 {}¢", g(round_to(p * 100.0, 1)), g(round_to(c.f("limit") * 100.0, 1))),
        None => format!("，当时没人卖{w}"),
    };
    Some(format!("{when}第一次选{w}{offer}"))
}

/// A moment by its distance from a window's start (ms, negative before it): "开场前 291 秒", "开场后 83 秒".
fn around_start(at: i64) -> String {
    if at < 0 { format!("开场前 {} 秒", (-at + 999) / 1000) } else { format!("开场后 {} 秒", at / 1000) }
}

/// One thing that kept a follow rule's window from an order, in words: an entry of its review's "missed" (Taker::note_miss) —
/// its kind and the kind's own numbers, a price too high with the cheapest offer met (``low``: over the entries of its side
/// and price, missed_text); "" for a kind not known here.
fn miss_word(e: &Obj, low: Option<f64>) -> String {
    let side = word_of(&e.s("side"));
    let cents = e.i("cents");
    let usd = |k: &str| crate::util::comma(e.f(k), 2);
    let money = crate::util::money;
    match e.s("kind").as_str() {
        "price" => match low {
            Some(low) => format!("{side}高于 {cents}¢（最低到过 {}¢）", g(round_to(low * 100.0, 1))),
            None => format!("没人卖{side}"),
        },
        "crumb" => format!("≤{cents}¢ 的{side}只有 {} 份，不够一张最小订单", g(round_to(e.f("shares"), 3))),
        "stop" => {
            // (the day's loss line by the worst case: the settled result, less all that is not settled, against the line)
            let settled = if e.f("pnl").abs() >= 0.005 { format!("已结算 {}、", money(e.f("pnl"))) } else { String::new() };
            let (left, line) = (e.f("left"), money(e.f("floor")));
            let room = if left >= 0.005 {
                format!("离 {line} 只剩 ${}", usd("left"))
            } else if left > -0.005 {
                format!("已到 {line}")
            } else {
                format!("已超过 {line}")
            };
            format!("停机线拦住（{settled}没结算的 ${} 按全亏算，{room}）", usd("open"))
        }
        "cap" => format!("到了每天上限（今天已花 ${}，上限 ${}）", usd("spent"), g(e.f("cap"))),
        "money" => format!("USDT 不够（可用 ${}）", usd("usd")),
        "closed" => format!("撮合还没开启（Predict 状态 {}）", e.s("status")),
        "other" => "反方向的单还没撤完".into(),
        "noside" => format!("不再选边（{}）", e.s("why")),
        "blocked" => e.s("why"),
        _ => String::new(),
    }
}

/// How many of the things that kept a window from buying its review line names (missed_text): the first ones met.
pub const MISSED_SHOWN: usize = 4;

/// Why a follow rule's window bought nothing, in words: what kept its looks from an order (its review's "missed":
/// Taker::note_miss) and its orders that came to nothing — in the order they were met, the first as it is, each later one
/// with the moment it was first met (orders always with theirs); MISSED_SHOWN of them at the most. One kind is said once,
/// met before the start and in the course both (a price too high: once a side and price, with the cheapest offer of them
/// all; an offer under the least order: once a side; a refusal or a look with no side: once a wording), and a look with no
/// side in the course — the premium pointing nowhere there is the usual — only when nothing else is told. None with nothing
/// told: a window of an earlier version, or one no look of which got that far.
pub fn missed_text(rec: &Obj) -> Option<String> {
    let start = rec.i("start_ms");
    // (when — ms from the start —, the words, an order's — a moment of its own —, a look with no side in the course)
    let mut items: Vec<(i64, String, bool, bool)> = vec![];
    let entries: Vec<&Obj> = match rec.obj("lean") {
        Some(lean) => lean.arr("missed").iter().filter_map(Value::as_object).collect(),
        None => vec![],
    };
    let mut told: Vec<String> = vec![];
    for e in &entries {
        let kind = e.s("kind");
        let same_price = |x: &&&Obj| x.s("kind") == "price" && x.s("side") == e.s("side") && x.i("cents") == e.i("cents");
        let name = match kind.as_str() {
            "price" => format!("price {} {}", e.s("side"), e.i("cents")),
            "crumb" => format!("crumb {}", e.s("side")),
            "blocked" | "noside" => format!("{kind} {}", e.s("why")),
            _ => kind.clone(),
        };
        if told.contains(&name) {
            continue;
        }
        told.push(name);
        let low = if kind == "price" {
            entries.iter().filter(same_price).filter_map(|x| x.of("low").or(x.of("best"))).reduce(f64::min)
        } else {
            None
        };
        let word = miss_word(e, low);
        if !word.is_empty() {
            items.push((e.i("at"), word, false, kind == "noside" && e.t("live")));
        }
    }
    let dead: Vec<&Obj> = orders(rec).filter(|o| !o.t("paper") && o.f("filled") <= DUST).collect();
    let mut group = |list: Vec<&Obj>, one: &dyn Fn(&str, &Obj) -> String, many: &dyn Fn(usize, &str, &Obj) -> String| {
        let Some(first) = list.first() else { return };
        // (an order with no time of its own — a record of an earlier version — is told last, with no moment)
        let at = list.iter().filter(|o| o.t("at")).map(|o| o.i("at") - start).min();
        let shares = g(round_to(list.iter().map(|o| o.f("shares")).sum::<f64>(), 3));
        let (words, since) = if list.len() == 1 { (one(&shares, first), "") } else { (many(list.len(), &shares, first), "起") };
        let moment = at.map(|at| format!("{}{since}", around_start(at))).unwrap_or_default();
        items.push((at.unwrap_or(i64::MAX), format!("{moment}{words}"), true, false));
    };
    let gone = "卖单已被别人吃掉或撤走";
    let error = |o: &Obj| if o.t("error") { format!("（{}）", o.s("error")) } else { String::new() };
    // (over with nothing matched: final — or closed by Predict's word, its late fills still waited for (LATE_FILL_MS))
    let over = |o: &&Obj| !never_placed(o.state()) && (is_final(o.state()) || o.t("closed_as"));
    group(
        dead.iter().copied().filter(over).collect(),
        &|shares, _| format!("下了 {shares} 份没成交（{gone}）"),
        &|count, shares, _| format!("下了 {count} 张共 {shares} 份，都没成交（{gone}）"),
    );
    group(
        dead.iter().copied().filter(|o| never_placed(o.state())).collect(),
        &|shares, o| format!("{shares} 份的单没下成{}", error(o)),
        &|count, shares, o| format!("{count} 张共 {shares} 份的单没下成{}", error(o)),
    );
    group(
        dead.iter().copied().filter(|o| !never_placed(o.state()) && !over(o)).collect(),
        &|shares, _| format!("下了 {shares} 份，还没有结果"),
        &|count, shares, _| format!("下了 {count} 张共 {shares} 份，还没有结果"),
    );
    if items.iter().any(|item| !item.3) {
        items.retain(|item| !item.3);
    }
    if items.is_empty() {
        return None;
    }
    items.sort_by_key(|item| item.0); // (stable: two of one moment stay as they were met)
    let more = items.len().saturating_sub(MISSED_SHOWN);
    let said: Vec<String> = items
        .iter()
        .take(MISSED_SHOWN)
        .enumerate()
        .map(|(i, (at, word, order, _))| if *order || i == 0 { word.clone() } else { format!("{}时{word}", around_start(*at)) })
        .collect();
    Some(said.join("；") + &if more > 0 { format!("；…（还有 {more} 项）") } else { String::new() })
}

/// A follow rule's window as its review tells it (Taker::follow_marks, note_choice, the settlement), one line: what Binance's
/// premium said 5 minutes, 2 minutes and 15 seconds before the start (its premium, the side by the threshold), the first side
/// it chose and the cheapest offer of that side then, what was bought, how it settled — and for a window that bought nothing,
/// whether the side chosen (or leaned to at the last mark) won.
pub fn follow_review(rec: &Obj) -> String {
    let empty = Obj::new();
    let lean = rec.obj("lean").unwrap_or(&empty);
    let marks: Vec<&Obj> = lean.arr("marks").iter().filter_map(Value::as_object).collect();
    let mark = |before: i64| marks.iter().copied().find(|m| m.i("before") == before);
    let mut parts = vec![];
    for (before, label) in [(300_000, "前 5 分钟"), (120_000, "前 2 分钟"), (15_000, "前 15 秒")] {
        parts.push(match mark(before) {
            None => format!("{label} 没记到"),
            Some(m) if m.t("why") => format!("{label} 没算（{}）", m.s("why")),
            Some(m) => {
                let side = m.s("side");
                format!("{label} 溢价 {:+.1}→{}", m.f("premium"), if side.is_empty() { "不买".to_string() } else { format!("买{}", word_of(&side)) })
            }
        });
    }
    let mut text = format!("{}：{}", bj(rec.i("start_ms"), true), parts.join("、"));
    let when_of = around_start;
    let chose = lean.obj("chose");
    let bought = filled(rec);
    // (nothing bought: what kept it from buying, as its looks and its orders told it)
    let missed = if bought > DUST { None } else { missed_text(rec) };
    match (chose_text(rec), &missed) {
        (Some(said), _) => text += &format!("｜{said}"),
        // (no side chosen because nothing could be ordered at all — the looks ended before the premium was judged)
        (None, Some(why)) => text += &format!("｜{}：{why}", if orders(rec).next().is_some() { "没买到" } else { "没下单" }),
        (None, None) => text += "｜一直没到门槛，没选边",
    }
    if bought > DUST {
        // (what was bought, order by order: the side the window kept — not always the one it chose first — when each went out,
        // in the course or not, and the lead it expected then)
        let side = rec.s("side");
        let start = rec.i("start_ms");
        let each: Vec<String> = orders(rec)
            .filter(|o| o.f("filled") > DUST)
            .map(|o| {
                let when = if o.t("at") { when_of(o.i("at") - start) } else { String::new() };
                let lead = o.of("edge").map(|e| format!("（预期领先 {e:.1} 基点）")).unwrap_or_default();
                format!(
                    "{when}{}{}{} 份 @{:.1}¢{lead}",
                    if o.t("live") { "（盘中）" } else { "" },
                    if !when.is_empty() && !o.t("live") { " " } else { "" },
                    g(round_to(o.f("filled"), 3)),
                    order_avg(o) * 100.0
                )
            })
            .collect();
        let turned = chose.is_some_and(|c| c.s("side") != side);
        text += &format!("｜实际买{}{}：{}", word_of(&side), if turned { "（和第一次选的相反）" } else { "" }, each.join("、"));
        if each.len() > 1 {
            text += &format!("，共 {} 份 均价 {:.1}¢", g(round_to(bought, 3)), avg_price(rec) * 100.0);
        }
    } else if chose.is_some() {
        text += &match &missed {
            Some(why) => format!("｜没买到：{why}"),
            None => "｜没买到".to_string(),
        };
    }
    let result = rec.s("result");
    if result.is_empty() {
        return text + "｜结果待定";
    }
    text += &format!("｜结果{}", match result.as_str() {
        "up" => "涨",
        "down" => "跌",
        _ => "平",
    });
    if bought > DUST && !rec.none("pnl") {
        text += &format!("，{}", crate::util::money(rec.f("pnl")));
    } else if result != "split" {
        if let Some(c) = chose {
            text += if c.s("side") == result { "（买了会赢）" } else { "（买了会输）" };
        } else if let Some(m) = mark(15_000).filter(|m| m.t("toward")) {
            let toward = m.s("toward");
            text += &format!("（前 15 秒偏{}，{}）", word_of(&toward), if toward == result { "方向对" } else { "方向错" });
        }
    }
    text
}

/// What an opening rule's windows since ``since_ms`` came to (their records' "opening": Taker::note_opening), by the threshold
/// and the price in force now: how many were read at the start ("read"), how many had the premium ("go") and of those settled
/// how many ended on the rule's side ("go_told", "go_right") — the same of the ones that had it not ("rest_told",
/// "rest_right") —, and what the book had for those that did: with an offer at the price ("offered"), its cheapest offer's
/// middle ("best"), the most shares at the price at once on the average ("depth"), when it was first seen (the middle, ms after
/// the start: "offer"); the windows bought ("bought").
pub fn opening_stats(recs: &impl Rows, rule: &Rule, mode: &str, since_ms: i64, bps: f64, cents: i64) -> Obj {
    let mine: Vec<(&Obj, &Obj, f64)> = recs
        .rows()
        .filter(|r| r.sv("rule") == rule.key && r.sv("mode") == mode && r.i("start_ms") >= since_ms)
        .filter_map(|r| r.obj("opening").and_then(|o| o.of("premium").map(|p| (r, o, p))))
        .collect();
    let told = |go: bool| -> (usize, usize) {
        let done: Vec<&Obj> =
            mine.iter().filter(|(r, _, p)| (*p >= bps) == go && !r.sv("result").is_empty()).map(|(r, _, _)| *r).collect();
        (done.len(), done.iter().filter(|r| r.sv("result") == rule.side).count())
    };
    let go: Vec<&(&Obj, &Obj, f64)> = mine.iter().filter(|(_, _, p)| *p >= bps).collect();
    let most = cents as f64 / 100.0 + 1e-9;
    let offered: Vec<&Obj> = go.iter().map(|(_, o, _)| *o).filter(|o| o.of("best").is_some_and(|b| b <= most)).collect();
    let ((go_told, go_right), (rest_told, rest_right)) = (told(true), told(false));
    let mut out = Obj::new();
    for (name, n) in [
        ("read", mine.len()),
        ("go", go.len()),
        ("go_told", go_told),
        ("go_right", go_right),
        ("rest_told", rest_told),
        ("rest_right", rest_right),
        ("offered", offered.len()),
        ("bought", mine.iter().filter(|(r, _, _)| filled(r) > DUST).count()),
    ] {
        out.insert(name.into(), json!(n));
    }
    out.insert("best".into(), mid(go.iter().filter_map(|(_, o, _)| o.of("best")).collect()));
    out.insert("offer".into(), mid(offered.iter().filter_map(|o| o.of("offer")).collect()));
    let depth: Vec<f64> = offered.iter().map(|o| o.f("depth")).collect();
    out.insert("depth".into(), if depth.is_empty() { Value::Null } else { jf(round_to(depth.iter().sum::<f64>() / depth.len() as f64, 1)) });
    out
}

/// opening_stats() said: "看了 12 场，5 场开场时溢价 ≥7 基点（已出结果 4 场，涨 4 场），其中 3 场盘口有 ≤75¢ 的（…），买到 3 场；…".
pub fn opening_text(s: &Obj, word: &str, bps: f64, cents: i64) -> String {
    if s.i("read") == 0 {
        return String::new();
    }
    let told = |n: i64, right: i64| {
        if n == 0 { "还没出结果".to_string() } else { format!("已出结果 {n} 场，{word} {right} 场（{:.0}%）", 100.0 * right as f64 / n as f64) }
    };
    let mut text = format!("看了 {} 场，{} 场开场时溢价 ≥{} 基点", s.i("read"), s.i("go"), g(bps));
    if s.i("go") > 0 {
        text += &format!("（{}）；其中 {} 场盘口有 ≤{cents}¢ 的", told(s.i("go_told"), s.i("go_right")), s.i("offered"));
        let mut book: Vec<String> = vec![];
        if let Some(depth) = s.of("depth") {
            book.push(format!("一次最多平均 {} 份", g(depth)));
        }
        if let Some(offer) = s.of("offer") {
            book.push(format!("首次看到在开场后 {:.1} 秒（中位）", offer / 1000.0));
        }
        if !book.is_empty() {
            text += &format!("（{}）", book.join("、"));
        }
        if let Some(best) = s.of("best") {
            text += &format!("，最低卖价中位 {:.0}¢", best * 100.0);
        }
        text += &format!("，买到 {} 场", s.i("bought"));
    }
    if s.i("rest_told") > 0 {
        text += &format!("；溢价不够的{}", told(s.i("rest_told"), s.i("rest_right")));
    }
    text
}

/// A record's fills bought in the window's course (盘中): (shares, what they cost, their P&L — None until settled).
pub fn course_part(rec: &Obj) -> (f64, f64, Option<f64>) {
    let ords: Vec<&Obj> = orders(rec).filter(|o| o.t("live")).collect();
    let shares: f64 = ords.iter().map(|o| o.f("filled")).sum();
    let spent: f64 = ords.iter().map(|o| order_cost(o)).sum();
    let Some(pay) = pay_of(rec) else { return (shares, spent, None) };
    let kept: f64 = ords.iter().map(|o| order_net(o)).sum();
    (shares, spent, Some(kept * pay - spent))
}

pub fn course_stats(recs: &impl Rows, rule: &str, mode: &str, since_ms: i64) -> Obj {
    let rows: Vec<(f64, f64, Option<f64>)> = recs
        .rows()
        .filter(|r| r.sv("rule") == rule && r.sv("mode") == mode && r.i("start_ms") >= since_ms)
        .map(course_part)
        .filter(|x| x.0 > DUST)
        .collect();
    let done: Vec<f64> = rows.iter().filter_map(|x| x.2).collect();
    let mut out = Obj::new();
    out.insert("windows".into(), json!(rows.len()));
    out.insert("shares".into(), jf(round_to(rows.iter().map(|x| x.0).sum(), 4)));
    out.insert("cost".into(), jf(round_to(rows.iter().map(|x| x.1).sum(), 4)));
    out.insert("settled".into(), json!(done.len()));
    out.insert("wins".into(), json!(done.iter().filter(|x| **x > DUST).count()));
    out.insert("losses".into(), json!(done.iter().filter(|x| **x < -DUST).count()));
    out.insert("pnl".into(), jf(round_to(done.iter().sum(), 4)));
    out
}

fn mid_i(xs: Vec<i64>) -> Value {
    let mut xs = xs;
    crate::util::median_json(&mut xs)
}

/// The real orders against the clock since ``since_ms``, None for none.
pub fn speed_stats(recs: &impl Rows, since_ms: i64) -> Option<Obj> {
    let rows: Vec<&Obj> = recs
        .rows()
        .filter(|r| r.sv("mode") == "on" && r.i("start_ms") >= since_ms)
        .flat_map(orders)
        .filter(|o| o.t("sent_wall"))
        .collect();
    if rows.is_empty() {
        return None;
    }
    let marked = rows.iter().any(|o| o.has("fresh"));
    // (one held back until a pre-sent order's fate left it shares — freed_wall — left on that word, not on its book's coming)
    let quick: Vec<&Obj> = if marked {
        rows.iter().copied().filter(|o| o.t("fresh") && !o.t("freed_wall")).collect()
    } else {
        rows.clone()
    };
    let seen = |rest: bool| -> Vec<i64> {
        rows.iter()
            .filter(|o| o.t("book_ts") && o.t("seen_wall") && (o.sv("via") == "rest") == rest)
            .map(|o| o.i("seen_wall") - o.i("book_ts"))
            .collect()
    };
    let (lag, rest) = (seen(false), seen(true));
    let own: Vec<i64> = quick.iter().filter(|o| o.t("seen_wall")).map(|o| o.i("sent_wall") - o.i("seen_wall")).collect();
    let wake: Vec<i64> =
        quick.iter().filter(|o| o.t("seen_wall") && o.t("look_wall")).map(|o| o.i("look_wall") - o.i("seen_wall")).collect();
    let trip: Vec<i64> = rows.iter().filter(|o| o.t("answered_wall")).map(|o| o.i("answered_wall") - o.i("sent_wall")).collect();
    let mut best = json!({
        "lag": lag.iter().min().copied(), "own": own.iter().min().copied(), "trip": trip.iter().min().copied(),
    });
    let mut out = Obj::new();
    out.insert("orders".into(), json!(rows.len()));
    out.insert("filled".into(), json!(rows.iter().filter(|o| o.f("filled") > DUST).count()));
    out.insert("lag".into(), mid_i(lag));
    let timed = own.len();
    out.insert("own".into(), mid_i(own));
    out.insert("trip".into(), mid_i(trip));
    out.insert("wake".into(), mid_i(wake));
    out.insert("timed".into(), json!(timed));
    if !rest.is_empty() {
        // (the orders whose offer a REST read brought first: their book's age when read, apart from the pushes')
        best["rest"] = json!(rest.iter().min().copied());
        out.insert("rest_orders".into(), json!(rest.len()));
        out.insert("rest".into(), mid_i(rest));
    }
    out.insert("best".into(), best);
    Some(out)
}

pub fn course_speed(recs: &Recs, since_ms: i64) -> Option<Obj> {
    let took: Vec<i64> = recs
        .values()
        .filter(|r| r.s("mode") == "on" && r.i("start_ms") >= since_ms)
        .flat_map(orders)
        .filter(|o| o.t("live") && o.t("index_wall") && o.t("sent_wall"))
        .map(|o| o.i("sent_wall") - o.i("index_wall"))
        .collect();
    if took.is_empty() {
        return None;
    }
    let best = *took.iter().min().unwrap_or(&0);
    let n = took.len();
    Some(crate::obj! {"orders" => n, "own" => mid_i(took), "best" => best})
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::clock::et_wall_ms;
    use crate::util::Date;

    fn d(s: &str) -> Decimal {
        Decimal::from_str(s).unwrap()
    }

    #[test]
    fn book() {
        let bids = vec![(d("0.42"), d("100")), (d("0.40"), d("50"))];
        let asks = vec![(d("0.60"), d("10")), (d("0.58"), d("20"))];
        let down = offered(&bids, &asks, "down", d("0.58"));
        assert_eq!(down, vec![(d("0.58"), d("100"))]); // 1 − 0.42 exactly at the limit
        let up = offered(&bids, &asks, "up", d("0.60"));
        assert_eq!(up, vec![(d("0.58"), d("20")), (d("0.60"), d("10"))]);
        assert_eq!(without(&up, d("25")), vec![(d("0.60"), d("5"))]);
        assert_eq!(walk(&up, d("30")).round_dp(6), d("0.586667"));
    }

    #[test]
    fn a_follow_rule_s_side_is_where_the_index_is_expected_to_end() {
        // before the start the premium alone: Up, Down, or nothing between ±bps (the bound itself counts)
        assert_eq!(follow_edges(6.0, None), (6.0, -6.0));
        assert_eq!(follow_side(follow_edges(6.0, None), 5.0), "up");
        assert_eq!(follow_side(follow_edges(-6.0, None), 5.0), "down");
        assert_eq!(follow_side(follow_edges(4.9, None), 5.0), "");
        assert_eq!(follow_side(follow_edges(5.0, None), 5.0), "up");
        assert_eq!(follow_side(follow_edges(-5.0, None), 5.0), "down");
        // in the course: where it stands, plus the part of the premium it creeps through in the minutes left
        let pull = |left: f64| 1.0 - (-left / FOLLOW_PULL_MIN).exp();
        let (up, down) = follow_edges(6.0, Some((1.0, -1.0, 10.0)));
        assert!((up - (1.0 + 6.0 * pull(10.0))).abs() < 1e-12 && (down - (-1.0 - 6.0 * pull(10.0))).abs() < 1e-12);
        assert_eq!(follow_side((up, down), 5.0), "");
        assert_eq!(follow_side((up, down), 2.0), "up");
        // 8 below the start with a premium of +10 and 13 minutes left: the creep back is not enough — Down by 4.6
        let (up, down) = follow_edges(10.0, Some((-8.0, 8.0, 13.0)));
        assert!((down - 4.576).abs() < 0.01, "{down}");
        assert_eq!(follow_side((up, down), 4.0), "down");
        assert_eq!(follow_side((up, down), 5.0), "");
        // at the end nothing is left to creep: where it stands (minutes past the end count as none)
        assert_eq!(follow_edges(10.0, Some((2.0, -2.0, -1.0))), (2.0, -2.0));
        assert_eq!(word_of("up"), "涨");
        assert_eq!(word_of("down"), "跌");
        let oil = rule_of("oil_shut").unwrap();
        assert!(oil.follow && oil.in_play());
        assert!(RULES.iter().filter(|r| r.key != "oil_shut").all(|r| !r.follow));
    }

    #[test]
    fn rule_windows() {
        let gold_shut = rule_of("gold_shut").unwrap();
        // Wednesday 2026-11-18: 17:00, 17:15, 17:30, 17:45 New York
        let day = Date::ymd(2026, 11, 18);
        let got = windows(gold_shut, et_wall_ms(day, 0, 0), et_wall_ms(day.add(1), 0, 0));
        assert_eq!(got, vec![et_wall_ms(day, 17, 0), et_wall_ms(day, 17, 15), et_wall_ms(day, 17, 30), et_wall_ms(day, 17, 45)]);
        let open = rule_of("gold_open").unwrap();
        assert_eq!(windows(open, et_wall_ms(day, 0, 0), et_wall_ms(day.add(1), 0, 0)), vec![et_wall_ms(day, 18, 0)]);
        // Thanksgiving 2026-11-26 is an early halt: no reopen window that evening (the stretch shut is not the hour's break)
        let thanks = Date::ymd(2026, 11, 26);
        assert!(windows(open, et_wall_ms(thanks, 0, 0), et_wall_ms(thanks.add(1), 0, 0)).is_empty());
        assert!(fee_share(0.58, 200) > 0.0);
    }

    /// A holiday's evening — CME shut since noon, or through the next session — has no window of the break's rules; its key still
    /// names its rule (a record of one bought before), and every ordinary evening keeps its four.
    #[test]
    fn a_holiday_evening_is_left_out_of_the_break_s_windows() {
        let day_of = |d: Date| (et_wall_ms(d, 0, 0), et_wall_ms(d.add(1), 0, 0));
        let keys = ["gold_shut", "oil_shut", "gold_hedge", "gold_start"];
        let quarters = |key: &str| if key == "gold_hedge" { 3 } else { 4 };
        // Christmas Eve (an early halt, the next day without a session), Thanksgiving, New Year's Eve, Presidents' Day (a
        // Monday); Maundy Thursday (no session the day after) — and an ordinary evening beside each
        for (y, m, d, beside) in
            [(2026, 12, 24, -1), (2026, 11, 26, -1), (2026, 12, 31, -1), (2027, 2, 15, 1), (2027, 3, 25, -1)]
        {
            let day = Date::ymd(y, m, d);
            for key in keys {
                let rule = rule_of(key).unwrap();
                let (from, to) = day_of(day);
                assert!(windows(rule, from, to).is_empty(), "{key} {day:?}");
                let left_out = holiday_windows(rule, from, to);
                assert_eq!(left_out.len(), quarters(key), "{key} {day:?}");
                assert!(left_out.iter().all(|t| !hour_break(*t) && rule.matches(*t)));
                assert_eq!(rule_for_key(&track_key(rule, left_out[0])).map(|r| r.key), Some(key));
                let (from, to) = day_of(day.add(beside));
                assert_eq!(windows(rule, from, to).len(), quarters(key), "{key} the evening beside {day:?}");
                assert!(holiday_windows(rule, from, to).is_empty());
            }
        }
        // the other rules' windows have a calendar of their own: none left out here
        for rule in RULES.iter().filter(|r| !keys.contains(&r.key)) {
            let (from, to) = (et_wall_ms(Date::ymd(2026, 12, 20), 0, 0), et_wall_ms(Date::ymd(2027, 1, 5), 0, 0));
            assert!(holiday_windows(rule, from, to).is_empty(), "{}", rule.key);
        }
        // in words, for the rules in use only: gold's and oil's evening on one line, each evening one
        let env = |pairs: &[(&str, &str)]| pairs.iter().map(|(k, v)| (k.to_string(), v.to_string())).collect();
        let on = [("RULE_TAKER", "on"), ("RULE_OIL_SHUT_CENTS", "53"), ("RULE_GOLD_START", "off")];
        let on = RuleSettings::parse(&env(&on), None).unwrap();
        let (from, to) = (et_wall_ms(Date::ymd(2026, 12, 23), 0, 0), et_wall_ms(Date::ymd(2026, 12, 25), 0, 0));
        let said = |s: &RuleSettings, from: i64, to: i64| holiday_text(&holiday_evenings(s, from, to));
        assert_eq!(said(&on, from, to), "12-25 06:00–07:00（黄金休市 4 档、原油休市 4 档）");
        // (the evening named whole however little of it the stretch asked of reaches)
        let six = et_wall_ms(Date::ymd(2026, 12, 24), 17, 0);
        assert_eq!(said(&on, from, six + 1), "12-25 06:00–07:00（黄金休市 4 档、原油休市 4 档）");
        assert_eq!(holiday_evenings(&on, six + 40 * 60_000, to), vec![(six, vec!["黄金休市 4 档", "原油休市 4 档"])]);
        assert_eq!(
            said(&on, from, et_wall_ms(Date::ymd(2027, 1, 1), 0, 0)),
            "12-25 06:00–07:00（黄金休市 4 档、原油休市 4 档）；01-01 06:00–07:00（黄金休市 4 档、原油休市 4 档）"
        );
        assert_eq!(said(&on, from, et_wall_ms(Date::ymd(2026, 12, 24), 0, 0)), "");
        let off = RuleSettings::parse(&env(&[("RULE_TAKER", "on"), ("RULE_GOLD", "off"), ("RULE_OIL", "off")]), None).unwrap();
        assert_eq!(said(&off, from, to), "");
        // (one that buys only after the start is in use too)
        let opening = RuleSettings::parse(&env(&[("RULE_TAKER", "on"), ("RULE_GOLD_SHUT_CENTS", "0"), ("RULE_OIL", "off")]), None).unwrap();
        assert_eq!(said(&opening, from, to), "12-25 06:00–07:00（黄金休市开场溢价）");
    }
}

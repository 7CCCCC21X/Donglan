//! /peers: other accounts' public fills (Predict's match events, RULE_PEERS) set beside this account's own, window by window
//! of the gold and oil rules — who bought which side, when, at what price, and what it came to. Reads alone: no order, and
//! nothing of the accounts beyond what Predict's public API states of any account's fills.
use crate::cards::{CL, XAU};
use crate::predict::{named_up, wei_units};
use crate::rules::{RULES, Recs, avg_price, filled, market_name, orders, rid, windows, word_of};
use crate::util::{BEIJING_MS, DAY_MS, DUST, Date, Obj, Py, bj, bj_clock, g, money, py_str, round_to, stamp_ms};
use crate::wallet::Protocol;
use serde_json::{Value, json};
use std::collections::{BTreeMap, HashMap, HashSet};

/// What an account did with one side of one window.
#[derive(Clone, Copy, Debug, Default, PartialEq)]
pub struct Leg {
    /// shares bought (before Predict's fee), what they cost
    pub bought: f64,
    pub cost: f64,
    /// shares sold, what they brought
    pub sold: f64,
    pub proceeds: f64,
    /// Predict's fee taken in shares
    pub fee_shares: f64,
}

impl Leg {
    /// The shares held at the end (negative: more sold than bought — from a set it had split, 1 USDT for one of each side).
    fn net(&self) -> f64 {
        self.bought - self.fee_shares - self.sold
    }
}

/// One account's fills in one window.
#[derive(Clone, Copy, Debug, Default, PartialEq)]
pub struct Fills {
    pub up: Leg,
    pub down: Leg,
    /// Predict's fee in USDT: out of what sales brought, and on top of what buys cost (the second protocol's)
    pub fee_usd: f64,
    pub fee_on_top: f64,
    /// its first buy: when Predict executed it
    pub first_ms: i64,
    /// shares bought by orders of its own resting on the book (as the maker)
    pub resting: f64,
    /// fills that did not read (no side, no amount, no price): the sums are short of them
    pub unread: usize,
}

impl Fills {
    pub fn bought(&self) -> f64 {
        self.up.bought + self.down.bought
    }

    /// What its buys took of the balance, a fee on top of them with it (as rules::cost counts this account's own).
    pub fn spent(&self) -> f64 {
        self.up.cost + self.down.cost + self.fee_on_top
    }

    /// The window's outcome for it ("up", "down", "split"): None while there is no result.
    pub fn pnl(&self, result: &str) -> Option<f64> {
        let (up, down) = match result {
            "up" => (1.0, 0.0),
            "down" => (0.0, 1.0),
            "split" => (0.5, 0.5),
            _ => return None,
        };
        let cash = self.up.proceeds + self.down.proceeds - self.spent() - self.fee_usd;
        Some(self.up.net() * up + self.down.net() * down + cash)
    }
}

/// An account's fills read so far: by the market's slug, and what the markets said of their results.
#[derive(Clone, Debug, Default)]
pub struct Account {
    pub name: String,
    pub address: String,
    pub fills: BTreeMap<String, Fills>,
    /// the reading ended early (an error, too many pages): only what was executed after this moment is in (0: all of it is)
    pub cut_ms: i64,
    /// why it did, in words
    pub why: String,
    /// its fills on Predict's second protocol in markets not known here (named()): in no window
    pub unnamed: usize,
    seen: HashSet<String>,
}

/// The windows' markets on the second protocol, by their ids: each its slug and its outcomes' ids, Up's and Down's.
pub type Markets = HashMap<String, (String, [String; 2])>;

/// A window's market as Predict lists it, noted for named(); nothing of one on the first protocol (its events name
/// themselves), or whose two outcomes cannot be told apart.
pub fn note_market(markets: &mut Markets, slug: &str, market: &Obj) {
    if crate::predict::protocol_of(market) != Some(Protocol::Predict) {
        return;
    }
    let info = crate::predict::parse_market(market, 0);
    let of = |side: &str| {
        let (outcome, assumed) = crate::predict::outcome_for_side(side, &info.outcomes);
        outcome.filter(|_| assumed.is_empty()).map(|o| o.token)
    };
    if let (Some(up), Some(down)) = (of("up"), of("down")) {
        markets.insert(info.market_id, (slug.to_string(), [up, down]));
    }
}

/// Match events of the second protocol put as the first's put theirs, for Account::add: there an event names its market by its
/// id alone, a party its outcome by the outcome's id and its way as "side". An event of a market not among ``markets`` is left
/// without one (add() passes it over); how many those are comes back.
pub fn named(events: &mut [Value], markets: &Markets) -> usize {
    let mut others = 0;
    for event in events.iter_mut().filter_map(Value::as_object_mut) {
        let Some((slug, ids)) = event.get("marketId").and_then(|id| markets.get(&py_str(id))) else {
            others += 1;
            continue;
        };
        event.insert("market".into(), json!({"categorySlug": slug}));
        let party = |p: &mut Value| {
            let Some(p) = p.as_object_mut() else { return };
            let id = p.s("positionId");
            let name = ids.iter().position(|x| *x == id).map(|i| ["Up", "Down"][i]).unwrap_or("");
            p.insert("outcome".into(), json!({"name": name}));
            p.insert("quoteType".into(), json!(p.s("side")));
        };
        if let Some(taker) = event.get_mut("taker") {
            party(taker);
        }
        if let Some(Value::Array(makers)) = event.get_mut("makers") {
            makers.iter_mut().for_each(party);
        }
    }
    others
}

impl Account {
    pub fn new(name: &str, address: &str) -> Account {
        Account { name: name.into(), address: address.to_lowercase(), ..Default::default() }
    }

    /// Match events (a page of PredictApi::account_matches) added: every fill of this account's in them — as the taker, or as a
    /// maker — under its market's slug; the same event twice (at two pages' edge) counts once. The results the markets state
    /// go into ``results``. The oldest event's moment comes back (0: none of them has one).
    pub fn add(&mut self, rows: &[Value], results: &mut HashMap<String, String>) -> i64 {
        let text = |v: Option<&Value>| v.map(py_str).unwrap_or_default();
        let mut oldest = 0;
        for event in rows.iter().filter_map(Value::as_object) {
            let at = stamp_ms(&event.s("executedAt")).unwrap_or(0);
            if at > 0 && (oldest == 0 || at < oldest) {
                oldest = at;
            }
            let taker = event.obj("taker").map(|t| t.s("hash")).unwrap_or_default();
            let key = [
                event.s("transactionHash"),
                event.s("settlementId"),
                event.s("executedAt"),
                taker,
                event.s("amountFilled"),
                event.s("priceExecuted"),
            ];
            if !self.seen.insert(key.join("|")) {
                continue;
            }
            let Some(market) = event.obj("market") else { continue };
            let slug = market.s("categorySlug");
            if slug.is_empty() {
                continue;
            }
            if let Some(result) = crate::predict::window_result(market) {
                results.entry(slug.clone()).or_insert_with(|| result.to_string());
            }
            let parties = event.get("taker").map(|t| (t, false)).into_iter().chain(event.arr("makers").iter().map(|m| (m, true)));
            for (party, resting) in parties {
                let Some(party) = party.as_object().filter(|p| p.s("signer").trim().to_lowercase() == self.address) else { continue };
                let fills = self.fills.entry(slug.clone()).or_default();
                let outcome = party.obj("outcome").map(|o| o.s("name").trim().to_lowercase()).unwrap_or_default();
                // (its side by the outcome's name, read as a market's two names are)
                let up = named_up(&[outcome, String::new()]).map(|up| up == 0);
                let (shares, price) = (wei_units(party.get("amount")), wei_units(party.get("price")));
                let buys = match party.s("quoteType").trim().to_lowercase().as_str() {
                    "bid" => Some(true),
                    "ask" => Some(false),
                    _ => None,
                };
                let (Some(up), Some(shares), Some(price), Some(buys)) = (up, shares, price, buys) else {
                    fills.unread += 1;
                    continue;
                };
                let fee = party.obj("fee");
                let paid = fee.and_then(|f| wei_units(f.get("amount"))).unwrap_or(0.0);
                let in_usd = fee.is_some_and(|f| text(f.get("type")).trim().to_uppercase() == "COLLATERAL");
                if in_usd && buys {
                    fills.fee_on_top += paid;
                } else if in_usd {
                    fills.fee_usd += paid;
                }
                let leg = if up { &mut fills.up } else { &mut fills.down };
                if !in_usd {
                    leg.fee_shares += paid;
                }
                if buys {
                    leg.bought += shares;
                    leg.cost += shares * price;
                    if resting {
                        fills.resting += shares;
                    }
                    if at > 0 && (fills.first_ms == 0 || at < fills.first_ms) {
                        fills.first_ms = at;
                    }
                } else {
                    leg.sold += shares;
                    leg.proceeds += shares * price;
                }
            }
        }
        oldest
    }
}

/// The most days /peers looks back over.
pub const DAYS_MOST: i64 = 30;

/// /peers' words: the days asked for — (the first day's start and the end of the last, a title, whether several days) — from
/// nothing (today, Beijing's), 昨天, a date (12-22 or 2026-12-22) or a number of days (7: the last seven, today's among them).
pub fn span_of(args: &str, now_ms: i64) -> Result<((i64, i64), String, bool), String> {
    let today = crate::util::wall(now_ms, BEIJING_MS).0;
    let day = |d: Date| (d.0 * DAY_MS - BEIJING_MS, (d.0 + 1) * DAY_MS - BEIJING_MS);
    let word = args.trim().to_lowercase();
    let one = |d: Date, name: &str| Ok((day(d), name.to_string(), false));
    match word.as_str() {
        "" | "今天" | "today" => return one(today, &format!("今天（{}）", &today.to_string()[5..])),
        "昨天" | "yesterday" => return one(today.add(-1), &format!("昨天（{}）", &today.add(-1).to_string()[5..])),
        _ => {}
    }
    if let Ok(n) = word.trim_end_matches('天').parse::<i64>() {
        if !(1..=DAYS_MOST).contains(&n) {
            return Err(format!("❌ 天数是 1～{DAYS_MOST}"));
        }
        return Ok(((day(today.add(1 - n)).0, day(today).1), format!("近 {n} 天"), n > 1));
    }
    let named = Date::parse(&word).or_else(|| {
        // (a day without its year: the latest one not after today)
        let this = Date::parse(&format!("{}-{word}", &today.to_string()[..4]))?;
        if this > today { Date::parse(&format!("{}-{word}", today.parts().0 - 1)) } else { Some(this) }
    });
    match named {
        Some(d) if d <= today => one(d, &d.to_string()[5..]),
        Some(_) => Err("❌ 这一天还没到".into()),
        None => Err("用法：/peers（今天）｜/peers 昨天｜/peers 12-22（某一天）｜/peers 7（近 7 天合计）".into()),
    }
}

/// A window of the rules' markets that /peers sets out.
#[derive(Clone, Debug, PartialEq)]
pub struct Row {
    pub slug: String,
    pub start: i64,
    pub name: &'static str,
    pub market: &'static str,
}

/// The gold and oil rules' windows starting in [from, to), each market's window once, in order.
pub fn rows(from_ms: i64, to_ms: i64) -> Vec<Row> {
    let mut out: Vec<Row> = vec![];
    for rule in RULES.iter().filter(|r| !r.stock() && r.suffix().is_empty()) {
        for start in windows(rule, from_ms, to_ms) {
            let slug = rule.spec().slug_of(start);
            if !out.iter().any(|r| r.slug == slug) {
                out.push(Row { slug, start, name: rule.name, market: rule.market });
            }
        }
    }
    out.sort_by(|a, b| (a.start, a.market).cmp(&(b.start, b.market)));
    out
}

/// The gold or oil window a slug names: (its market, its start); None for another market's.
fn window_of(slug: &str) -> Option<(&'static str, i64)> {
    [("gold", &XAU), ("oil", &CL)].into_iter().find_map(|(market, card)| card.start_of(slug).map(|start| (market, start)))
}

/// A moment against a window's start: "开场前 4 分 49 秒"; far from it in minutes, "开场前 299.9 分钟".
fn when(at: i64, start: i64) -> String {
    let off = start - at;
    let said = |ms: i64| {
        let s = ms as f64 / 1000.0;
        if s >= 1200.0 {
            format!("{:.1} 分钟", s / 60.0)
        } else if s >= 60.0 {
            format!("{} 分 {} 秒", ms / 60_000, ms / 1000 % 60)
        } else {
            format!("{s:.0} 秒")
        }
    };
    if off >= 0 { format!("开场前 {}", said(off)) } else { format!("开场后 {}", said(-off)) }
}

fn result_word(result: &str) -> &'static str {
    match result {
        "up" => "涨",
        "down" => "跌",
        "split" => "平",
        _ => "",
    }
}

fn shares(n: f64) -> String {
    g(round_to(n, 1))
}

/// One account's line in a window: what it bought, its average, its first fill, and what it came to.
fn fills_text(f: &Fills, start: i64, result: &str) -> String {
    let leg = |l: &Leg, word: &str| (l.bought > DUST).then(|| format!("买{word} {} 份 {:.1}¢", shares(l.bought), l.cost / l.bought * 100.0));
    let mut parts: Vec<String> = [leg(&f.up, "涨"), leg(&f.down, "跌")].into_iter().flatten().collect();
    let sold = f.up.sold + f.down.sold;
    if sold > DUST {
        parts.push(format!("卖出 {} 份", shares(sold)));
    }
    let mut text = parts.join("、");
    if f.first_ms > 0 {
        text += &format!("，{}（{}）", bj_clock(f.first_ms), when(f.first_ms, start));
    }
    if f.bought() > DUST && f.resting / f.bought() > 0.5 {
        text += "，挂单买的";
    }
    if let Some(p) = f.pnl(result) {
        text += &format!(" → {}", money(p));
    }
    if f.unread > 0 {
        text += &format!("（有 {} 笔没读懂，没算）", f.unread);
    }
    text
}

/// This account's record of a window: the real one, or the paper one where only that bought (or is there at all).
fn own_rec<'a>(recs: &'a Recs, slug: &str) -> Option<&'a Obj> {
    let (real, paper) = (recs.get(&rid(slug, "on")), recs.get(&rid(slug, "paper")));
    let bought = |r: &&Obj| filled(r) > DUST;
    real.filter(bought).or(paper.filter(bought)).or(real).or(paper)
}

/// This account's other records on a window's market that bought — those of the rules followed there under keys of their own
/// (rules::track_key: 黄金休市跌后买跌, 黄金休市开场溢价) —, each with its rule's name.
fn beside<'a>(recs: &'a Recs, slug: &str) -> Vec<(&'static str, &'a Obj)> {
    let apart = RULES.iter().filter(|r| !r.suffix().is_empty());
    let found = apart.filter_map(|r| own_rec(recs, &format!("{slug}{}", r.suffix())).map(|rec| (r.name, rec)));
    found.filter(|(_, rec)| filled(rec) > DUST).collect()
}

/// This account's line in a window, by its record: bought, or why not.
pub fn own_text(rec: Option<&Obj>, row: &Row) -> String {
    let Some(rec) = rec else { return "没做（没设价，或那时服务没在看）".into() };
    let got = filled(rec);
    if got > DUST {
        let first = orders(rec).filter(|o| o.f("filled") > DUST).map(|o| o.i("at")).filter(|at| *at > 0).min().unwrap_or(0);
        let mut text = format!("买{} {} 份 {:.1}¢", word_of(&rec.s("side")), shares(got), avg_price(rec) * 100.0);
        if first > 0 {
            text += &format!("，{}（{}）", bj_clock(first), when(first, row.start));
        }
        if rec.s("mode") == "paper" {
            text += "（只记录）";
        }
        if !rec.none("pnl") {
            text += &format!(" → {}", money(rec.f("pnl")));
        }
        return text;
    }
    if rec.obj("lean").is_some() {
        // (a follow rule's window: the side it chose, and what kept it from buying — as its review tells it)
        return match (crate::rules::chose_text(rec), crate::rules::missed_text(rec)) {
            (Some(chose), Some(why)) => format!("没买到（{chose}）：{why}"),
            (Some(chose), None) => format!("没买到（{chose}）"),
            (None, Some(why)) => format!("没下单：{why}"),
            (None, None) => "没买（溢价一直没到门槛，没选边）".into(),
        };
    }
    let Some(seen) = rec.obj("seen") else { return "没买到".into() };
    if seen.f("offer_max") > 0.0 {
        return format!("没买到（≤{}¢ 的卖单最多 {} 份，被别人先吃了）", seen.i("cents"), shares(seen.f("offer_max")));
    }
    match seen.of("best") {
        Some(best) => format!("没买到（没出现过 ≤{}¢ 的卖单，最低 {}¢）", seen.i("cents"), g(round_to(best * 100.0, 1))),
        None => "没买到（没看到卖单）".into(),
    }
}

/// The totals of an account over the windows: (windows bought, won, lost, spent, P&L of the settled ones, first fills' offsets).
#[derive(Default)]
struct Sum {
    windows: usize,
    won: usize,
    lost: usize,
    spent: f64,
    pnl: f64,
    offsets: Vec<i64>,
}

impl Sum {
    fn add(&mut self, spent: f64, pnl: Option<f64>, offset: Option<i64>) {
        self.windows += 1;
        self.spent += spent;
        if let Some(p) = pnl {
            self.pnl += p;
            self.won += usize::from(p > DUST);
            self.lost += usize::from(p < -DUST);
        }
        self.offsets.extend(offset);
    }

    fn text(&self) -> String {
        if self.windows == 0 {
            return "没买".into();
        }
        let mut offsets = self.offsets.clone();
        offsets.sort_unstable();
        let mid = offsets.get(offsets.len() / 2).map(|off| format!("，第一笔中位在{}", when(*off, 0))).unwrap_or_default();
        format!("{} 场，赢 {} 输 {}，花 ${:.2}，盈亏 {}{mid}", self.windows, self.won, self.lost, self.spent, money(self.pnl))
    }
}

/// The comparison in words: every account's totals over the windows of ``rows`` (those starting in ``span``) — by rule too when
/// ``brief`` (several days) —, else the windows one by one, this account's record (``recs``) beside them. ``results``: the
/// windows' results by slug.
pub fn text(
    title: &str,
    span: (i64, i64),
    rows: &[Row],
    recs: &Recs,
    accounts: &[Account],
    results: &HashMap<String, String>,
    brief: bool,
) -> String {
    let result = |row: &Row| -> String {
        let own = own_rec(recs, &row.slug).map(|r| r.s("result")).filter(|r| !r.is_empty());
        own.or_else(|| results.get(&row.slug).cloned()).unwrap_or_default()
    };
    // (the totals: what was really bought, by whichever of this account's rules on the window's market)
    let first_own = |r: &Obj| orders(r).filter(|o| o.f("filled") > DUST).map(|o| o.i("at")).filter(|at| *at > 0).min();
    let own = |row: &Row| -> Option<(f64, Option<f64>, Option<i64>)> {
        let base = recs.get(&rid(&row.slug, "on")).filter(|r| filled(r) > DUST);
        let others = beside(recs, &row.slug).into_iter().map(|(_, rec)| rec).filter(|r| r.sv("mode") == "on");
        let all: Vec<&Obj> = base.into_iter().chain(others).collect();
        let settled = !all.iter().any(|r| r.none("pnl"));
        let first = all.iter().filter_map(|r| first_own(r)).min().map(|at| at - row.start);
        let spent = all.iter().map(|r| crate::rules::cost(r)).sum();
        (!all.is_empty()).then(|| (spent, settled.then(|| all.iter().map(|r| r.f("pnl")).sum()), first))
    };
    let mut lines = vec![format!("👥 {title}：和名单里 {} 个账户的公开成交对比（时间都是北京时间）", accounts.len())];
    // (the rules' names in order, for the totals by rule)
    let mut names: Vec<&'static str> = vec![];
    for row in rows {
        if !names.contains(&row.name) {
            names.push(row.name);
        }
    }
    let sums = |fills: &dyn Fn(&Row) -> Option<(f64, Option<f64>, Option<i64>)>| -> (Sum, Vec<(&'static str, Sum)>) {
        let (mut all, mut by) = (Sum::default(), vec![]);
        for name in &names {
            let mut one = Sum::default();
            for (spent, pnl, offset) in rows.iter().filter(|r| r.name == *name).filter_map(fills) {
                one.add(spent, pnl, offset);
                all.add(spent, pnl, offset);
            }
            if one.windows > 0 {
                by.push((*name, one));
            }
        }
        (all, by)
    };
    let mut told = |who: &str, all: &Sum, by: &[(&'static str, Sum)], note: String| {
        lines.push(format!("· {who}：{}{note}", all.text()));
        if brief {
            lines.extend(by.iter().map(|(name, sum)| format!("    {name}：{}", sum.text())));
        }
    };
    let (all, by) = sums(&own);
    told("我们", &all, &by, String::new());
    for a in accounts {
        let of = |row: &Row| a.fills.get(&row.slug).filter(|f| f.bought() > DUST);
        let (all, by) = sums(&|row| of(row).map(|f| (f.spent(), f.pnl(&result(row)), (f.first_ms > 0).then(|| f.first_ms - row.start))));
        let mut note = String::new();
        if a.cut_ms > 0 || !a.why.is_empty() {
            let since = if a.cut_ms > 0 { format!("只读到 {} 以后的成交", bj(a.cut_ms, true)) } else { "成交没读到".to_string() };
            note = format!("（⚠️ {since}：{}）", a.why);
        }
        if a.unnamed > 0 {
            note += &format!("（另有 {} 笔在新协议的别的市场上，没算）", a.unnamed);
        }
        told(&a.name, &all, &by, note);
    }
    // (their gold and oil outside the rules' windows: where else they trade)
    for a in accounts {
        let others: Vec<(&'static str, i64)> = a
            .fills
            .iter()
            .filter(|(slug, f)| f.bought() > DUST && !rows.iter().any(|r| r.slug == **slug))
            .filter_map(|(slug, _)| window_of(slug))
            .filter(|(_, start)| span.0 <= *start && *start < span.1)
            .collect();
        if !others.is_empty() {
            let mut some: Vec<String> = others.iter().rev().take(6).map(|(m, at)| format!("{} {}", market_name(m), bj(*at, true))).collect();
            some.reverse();
            lines.push(format!(
                "· {} 还买了规则以外的黄金/原油 {} 场{}{}",
                a.name,
                others.len(),
                if others.len() > some.len() { "，最近的：" } else { "：" },
                some.join("、")
            ));
        }
    }
    if brief {
        return lines.join("\n");
    }
    let mut idle: Vec<String> = vec![];
    for row in rows {
        let theirs: Vec<(&Account, &Fills)> =
            accounts.iter().filter_map(|a| a.fills.get(&row.slug).filter(|f| f.bought() + f.up.sold + f.down.sold > DUST).map(|f| (a, f))).collect();
        let also = beside(recs, &row.slug);
        if theirs.is_empty() && also.is_empty() && own_rec(recs, &row.slug).is_none_or(|r| filled(r) <= DUST) {
            idle.push(format!("{} {}", bj(row.start, false), row.name));
            continue;
        }
        let result = result(row);
        lines.push(String::new());
        lines.push(format!(
            "{} {}｜{}",
            bj(row.start, false),
            row.name,
            if result.is_empty() { "还没结果".to_string() } else { format!("结果{}", result_word(&result)) }
        ));
        lines.push(format!("· 我们：{}", own_text(own_rec(recs, &row.slug), row)));
        lines.extend(also.iter().map(|(name, rec)| format!("· 我们（{name}）：{}", own_text(Some(rec), row))));
        lines.extend(theirs.iter().map(|(a, f)| format!("· {}：{}", a.name, fills_text(f, row.start, &result))));
    }
    if !idle.is_empty() {
        lines.push(String::new());
        lines.push(format!("都没买的场次：{}", idle.join("、")));
    }
    lines.join("\n")
}

//! A recorded window looked at afterwards (record.rs wrote it): ruletaker replay [场次] [--at 时:分[:秒]] [--all] [--raw].
//!
//! No word: the recordings, the newest first. A window — its slug, or its start in Beijing time as the status prints it
//! ("12-04 06:45", "06:45"; 黄金 / 原油 beside it when both have that start): its timeline around the makers' moment (from
//! BEFORE_MS before it to AFTER_MS after; --at: around that Beijing time of the recording's day; --all: all of it) — each
//! change of the offers within the rule's price, who brought it and when (Predict's own time of the book, and its arrival
//! here), each other source's first sight of the same book, and this taker's orders, answers, fills and cancels between
//! them. With nothing within the price, the cheapest offer there is told instead, each time its price changes: a ladder
//! whose cheap rungs went before any book showed them is seen by the rungs left. The pre-sent orders (RULE_PRESEND_MS) that
//! bought nothing are told a run at a time — how many, how far apart, how long Predict took to answer and to say so —, the
//! others (one that met an offer, one refused, one whose fate is not told yet) line by line. --raw: the recorded lines of
//! that stretch as they are (for a closer look elsewhere).
//!
//! The same for a chat (Telegram's /replay: run_chat): the listing names each recording by a command to tap
//! (/replay_1209_0630_gold), neither --all nor --raw is sent, a recording past CHAT_MAX_BYTES is left to the command line, and
//! the text is cut at CHAT_CHARS.
use crate::rules::{EACH_MIDDLE, Level, offered, rest_of, split_text, word_parts};
use crate::util::{BEIJING_MS, bj, bj_clock, g, median, wall};
use rust_decimal::Decimal;
use serde_json::Value;
use std::collections::{HashMap, HashSet};
use std::path::{Path, PathBuf};
use std::str::FromStr;

pub const BEFORE_MS: i64 = 10_000;
pub const AFTER_MS: i64 = 120_000;
/// A timeline longer than this is cut (--all prints it whole).
pub const MAX_LINES: usize = 300;
/// What a chat is sent of a replay at the most (characters: about eight Telegram messages), cut at a line's end.
pub const CHAT_CHARS: usize = 30_000;
/// A recording larger than this is not read for a chat (the service's own memory holds it while it is): the command line's.
pub const CHAT_MAX_BYTES: u64 = 64 * 1024 * 1024;
/// The lines of one millisecond, in the order they are told.
const RANKS: [&str; 10] = ["window", "book", "seen", "order", "answer", "matched", "gone", "status", "price", "cancel"];

#[derive(Default, Clone)]
pub struct Opts {
    pub all: bool,
    pub raw: bool,
    /// the stretch's middle (wall ms) instead of the makers' moment
    pub at: Option<i64>,
    /// for a chat: what to do about a cut timeline is said in the chat's own words
    pub chat: bool,
}

fn int(v: &Value, key: &str) -> i64 {
    v.get(key).and_then(|x| x.as_i64().or_else(|| x.as_f64().map(|f| f as i64))).unwrap_or(0)
}

fn num(v: &Value, key: &str) -> f64 {
    v.get(key).and_then(Value::as_f64).unwrap_or(0.0)
}

fn text(v: &Value, key: &str) -> String {
    v.get(key).and_then(Value::as_str).unwrap_or("").to_string()
}

/// A fate's line's stamp of Predict's own (``key`` "taken", "decided": its clock's ms); None where the line has none.
fn stamp_at(v: &Value, key: &str) -> Option<i64> {
    Some(int(v, key)).filter(|at| *at > 0)
}

/// A wait broken down (rules::word_parts, and the ``rest`` of it beside Predict's own time: rules::rest_of), as a line says
/// it after the wait itself: in the line's own brackets, ``head`` before it ("" with nothing to say) — the market's speed
/// bump (``set``: the window's line's, 0 with none) beside Predict's own time.
fn split_note(head: &str, pair: Option<(f64, f64)>, bump: Option<f64>, rest: Option<f64>, set: i64) -> String {
    let split = split_text(pair, bump, rest, Some(set));
    if split.is_empty() { split } else { format!("［{head}{split}］") }
}

fn side_of(v: &Value, key: &str) -> Vec<Level> {
    let mut out = vec![];
    for row in v.get(key).and_then(Value::as_array).map(Vec::as_slice).unwrap_or(&[]) {
        let cell = |i: usize| row.get(i).and_then(Value::as_str).and_then(|s| Decimal::from_str(s).ok());
        if let (Some(p), Some(q)) = (cell(0), cell(1)) {
            out.push((p, q));
        }
    }
    out
}

fn plain_dec(d: Decimal) -> String {
    d.normalize().to_string()
}

fn cents(p: Decimal) -> String {
    plain_dec(p * Decimal::from(100))
}

fn ms_of(delta: i64) -> String {
    format!("{}{} ms", if delta < 0 { "-" } else { "+" }, delta.abs())
}

/// Who brought a book, as a column (six wide on a screen: 推送 counts two a character).
fn source(src: &str) -> String {
    match src.strip_prefix("ws").and_then(|n| n.parse::<i64>().ok()) {
        Some(n) => format!("推送{} ", n + 1),
        None if src == "rest" => "REST  ".into(),
        None => format!("{src} "),
    }
}

/// A book as the sources name it: Predict's own time of it, else (none stated) its version.
fn book_key(l: &Value) -> (i64, i64) {
    if int(l, "ts") > 0 { (int(l, "ts"), 0) } else { (0, int(l, "ver")) }
}

/// The window's line in force (the last one at or before ``until``; the first one when none is that early).
fn head_at(lines: &[Value], until: i64) -> Value {
    let heads: Vec<&Value> = lines.iter().filter(|l| text(l, "e") == "window").collect();
    heads.iter().rev().find(|h| int(h, "t") <= until).or(heads.first()).map(|h| (*h).clone()).unwrap_or(Value::Null)
}

/// The stretch looked at: (from, to, its middle) — the whole recording with ``all`` or with no moment to go by.
fn stretch(lines: &[Value], opts: &Opts) -> (i64, i64, i64) {
    let first = lines.iter().map(|l| int(l, "t")).filter(|t| *t > 0).min().unwrap_or(0);
    let last = lines.iter().map(|l| int(l, "t")).max().unwrap_or(0);
    let head = head_at(lines, last);
    // (a follow rule's window — on Binance's premium — has no makers' moment: looked at around its own first order, else two
    // minutes before its start)
    let moment = if head.get("follow").and_then(Value::as_bool) == Some(true) {
        lines.iter().filter(|l| text(l, "e") == "order").map(|l| int(l, "t")).min().unwrap_or(int(&head, "start") - 120_000)
    } else {
        int(&head, "moment")
    };
    let middle = opts.at.unwrap_or(moment);
    if opts.all || middle <= 0 {
        return (first, last, if middle > 0 { middle } else { first });
    }
    (middle - BEFORE_MS, middle + AFTER_MS, middle)
}

/// The recorded lines of the stretch, as they were written (``texts``: each line beside what it parses to).
pub fn raw(texts: &[(String, Value)], opts: &Opts) -> String {
    let lines: Vec<Value> = texts.iter().map(|(_, v)| v.clone()).collect();
    let (from, to, _) = stretch(&lines, opts);
    let mut out = String::new();
    for (written, l) in texts {
        let t = int(l, "t");
        if text(l, "e") == "window" || (from <= t && t <= to) {
            out.push_str(written);
            out.push('\n');
        }
    }
    out
}

/// What a recording says of one pre-sent order (RULE_PRESEND_MS) — all of the recording, not the stretch looked at alone.
struct Pre {
    /// its number among the window's
    n: i64,
    /// its bytes handed to the network (this side's clock)
    sent: i64,
    /// Predict's answer to it this long after (ms)
    trip: Option<i64>,
    /// "nothing on offer" told this long after it left (ms; a recording of a version before this line was kept has none)
    told: Option<i64>,
    /// where that wait went, by Predict's own stamps of the order (rules::word_parts): up to its deciding and from there to
    /// the word's coming; and from its taking the order to its deciding, by its clock alone (a recording of a version
    /// before the stamps were kept, or events that stated no time: neither)
    pair: Option<(i64, i64)>,
    bump: Option<i64>,
    /// the rest of the wait beside that time of Predict's own: the two ways together (rules::rest_of)
    rest: Option<i64>,
    /// known to have bought nothing, and nothing else said of it: a run of such is one line
    plain: bool,
}

/// The pre-sent orders of a recording, by hash. One bought nothing when Predict said so ("gone": nothing on offer); in a
/// recording that tells no order's fate (a version before those lines were kept) when Predict took it and no fill of it is
/// told. One whose fate the recording does not tell — still on its way when it is read — is not said to have met nothing.
fn presends(lines: &[Value]) -> HashMap<String, Pre> {
    let mut out: HashMap<String, Pre> = HashMap::new();
    for l in lines {
        if text(l, "e") == "order" && int(l, "presend") > 0 && !text(l, "hash").is_empty() {
            let (n, sent) = (int(l, "presend"), int(l, "t"));
            out.insert(text(l, "hash"), Pre { n, sent, trip: None, told: None, pair: None, bump: None, rest: None, plain: true });
        }
    }
    let fated = lines.iter().any(|l| matches!(text(l, "e").as_str(), "matched" | "gone"));
    let mut taken: HashSet<String> = HashSet::new();
    for l in lines {
        let hash = text(l, "hash");
        let Some(p) = out.get_mut(&hash) else { continue };
        match text(l, "e").as_str() {
            "order" => {}
            "answer" if text(l, "state") == "open" => {
                if int(l, "sent_wall") > 0 {
                    p.trip = Some(int(l, "t") - int(l, "sent_wall"));
                }
                taken.insert(hash);
            }
            "gone" if matches!(text(l, "reason").as_str(), "" | "noMarketMatch") => {
                p.told = Some(int(l, "t") - p.sent);
                (p.pair, p.bump) = word_parts(p.sent, int(l, "t"), stamp_at(l, "taken"), stamp_at(l, "decided"));
                p.rest = rest_of(int(l, "t") - p.sent, p.bump);
            }
            _ => p.plain = false,
        }
    }
    for (hash, p) in out.iter_mut() {
        p.plain = p.plain && (p.told.is_some() || (!fated && taken.contains(hash)));
    }
    out
}

/// A run of pre-sent orders that bought nothing (their "order" lines, in the order they left), as one line (``set``: the
/// market's speed bump, 0 with none).
fn folded(run: &[&Value], pre: &HashMap<String, Pre>, zero: i64, set: i64) -> String {
    let at = format!("{:>9}", ms_of(int(run[0], "t") - zero));
    let what = |l: &Value| format!("{} 份 ≤{}¢", g(num(l, "shares")), g(num(l, "limit") * 100.0));
    let of = |pick: fn(&Pre) -> Option<i64>| -> Vec<f64> {
        run.iter().filter_map(|l| pre.get(&text(l, "hash")).and_then(pick)).map(|x| x as f64).collect()
    };
    let (mut trips, mut tolds) = (of(|p| p.trip), of(|p| p.told));
    // (where the waits went: each part's own median — a run of one: its own)
    let (mut up_to, mut ways) = (of(|p| p.pair.map(|x| x.0)), of(|p| p.pair.map(|x| x.1)));
    let (mut bumps, mut rests) = (of(|p| p.bump), of(|p| p.rest));
    let split = split_note(
        if run.len() == 1 { "" } else { EACH_MIDDLE },
        median(&mut up_to).zip(median(&mut ways)),
        median(&mut bumps),
        median(&mut rests),
        set,
    );
    if run.len() == 1 {
        let mut notes: Vec<String> = vec![];
        if let Some(t) = trips.first() {
            notes.push(format!("往返 {} ms", g(*t)));
        }
        if let Some(t) = tolds.first() {
            notes.push(format!("Predict 撤单的消息 {} ms 后到{split}", g(*t)));
        }
        let notes = if notes.is_empty() { String::new() } else { format!("（{}）", notes.join("，")) };
        return format!("{at}  我们  预发第 {} 张（{}）：没碰到卖单{notes}", int(run[0], "presend"), what(run[0]));
    }
    let last = run[run.len() - 1];
    let each = if run.iter().all(|l| what(l) == what(run[0])) { format!("，每张 {}", what(run[0])) } else { String::new() };
    let mut gaps: Vec<f64> = run.windows(2).map(|w| (int(w[1], "t") - int(w[0], "t")) as f64).collect();
    let longest = gaps.iter().copied().fold(0.0, f64::max);
    let mut out = format!(
        "{at}  我们  预发第 {}–{} 张（{} 张{each}）：都没碰到卖单｜最后一张 {} 发出，间隔中位 {} ms、最长 {} ms",
        int(run[0], "presend"),
        int(last, "presend"),
        run.len(),
        ms_of(int(last, "t") - zero),
        g(median(&mut gaps).unwrap_or(0.0)),
        g(longest),
    );
    if let Some(m) = median(&mut trips) {
        out += &format!("｜往返中位 {} ms", g(m));
    }
    if let Some(m) = median(&mut tolds) {
        out += &format!("｜Predict 撤单的消息中位 {} ms 后到{split}", g(m));
    }
    out
}

/// A recorded window's timeline (see the module's head).
pub fn timeline(lines: &[Value], opts: &Opts) -> String {
    if lines.is_empty() {
        return "这份录制是空的\n".into();
    }
    let (from, to, middle) = stretch(lines, opts);
    let head = head_at(lines, from.max(middle));
    let follow = head.get("follow").and_then(Value::as_bool) == Some(true);
    let side = if text(&head, "side") == "down" { "down" } else { "up" };
    let limit_cents = int(&head, "limit");
    let limit = Decimal::from(limit_cents) / Decimal::from(100);
    // (the market's speed bump, where its line states one: beside Predict's own time on a pre-sent order)
    let set = int(&head, "bump");
    let mut within: Vec<&Value> = lines.iter().filter(|l| from <= int(l, "t") && int(l, "t") <= to).collect();
    // (told in the order of this side's clock; within a millisecond: the book, who else had it, then what we did on it)
    let rank = |l: &Value| RANKS.iter().position(|e| text(l, "e") == *e).unwrap_or(RANKS.len());
    within.sort_by_key(|l| (int(l, "t"), rank(l)));
    let offers = |l: &Value| offered(&side_of(l, "bids"), &side_of(l, "asks"), side, limit);
    // the first offers within the price: everything is told from Predict's own time of that book
    let first_offer = within.iter().find(|l| text(l, "e") == "book" && !offers(l).is_empty());
    let zero = match first_offer {
        Some(l) if int(l, "ts") > 0 => int(l, "ts"),
        Some(l) => int(l, "t"),
        None => middle,
    };
    let mut out = String::new();
    let word = if side == "up" { "涨" } else { "跌" };
    if follow {
        // (the side the premium chose by then — none yet: the Up side's offers are told)
        let chosen = text(&head, "side");
        let live = int(&head, "live");
        out.push_str(&format!(
            "{}｜{}·按价差 {}（≤{limit_cents}¢{}）｜开场 {}\n",
            text(&head, "name"),
            text(&head, "rule_name"),
            if chosen.is_empty() { "还没选边，下面看的是涨".to_string() } else { format!("买{word}") },
            if live > 0 { format!("，盘中 ≤{live}¢") } else { String::new() },
            bj(int(&head, "start"), true),
        ));
    } else {
        out.push_str(&format!(
            "{}｜{} 买{word} ≤{limit_cents}¢｜对手挂单时刻 {}｜开场 {}\n",
            text(&head, "name"),
            text(&head, "rule_name"),
            if int(&head, "moment") > 0 {
                format!("{}:{:02}", bj(int(&head, "moment"), true), int(&head, "moment").rem_euclid(60_000) / 1000)
            } else {
                "没有".to_string()
            },
            bj(int(&head, "start"), true),
        ));
    }
    let mut body: Vec<String> = vec![];
    let (mut books, mut pushes, mut reads, mut moved, mut ours) = (0, 0, 0, 0, 0);
    let mut last_offers: Option<Vec<Level>> = None;
    // (the cheapest offer's price at the last book, told while nothing is within the rule's price)
    let mut last_low: Option<Option<Decimal>> = None;
    let mut shown: HashSet<(i64, i64)> = HashSet::new();
    let mut told: HashSet<(String, i64, i64)> = HashSet::new();
    let pre = presends(lines);
    // (the pre-sent orders that bought nothing since the last line told: theirs comes before the next one)
    let mut run: Vec<&Value> = vec![];
    for l in &within {
        let t = int(l, "t");
        let at = format!("{:>9}", ms_of(t - zero));
        let src = text(l, "src");
        let key = book_key(l);
        let stamp = if key.0 > 0 { ms_of(key.0 - zero) } else { "Predict 没给时间".to_string() };
        let known = pre.get(&text(l, "hash"));
        let plain = known.is_some_and(|p| p.plain);
        // (a pre-sent order's own lines: whose they are — its number among the window's —, and how long after it left its fate
        // came)
        let whose = known.map(|p| format!("预发第 {} 张", p.n)).unwrap_or_default();
        let nth = match int(l, "presend") {
            _ if !whose.is_empty() => whose.clone(),
            n if n > 0 => format!("预发第 {n} 张"),
            _ => "预发单".to_string(),
        };
        // (and where that wait went, by Predict's own stamps on the line)
        let since = if int(l, "sent_wall") > 0 {
            let (pair, bump) = word_parts(int(l, "sent_wall"), t, stamp_at(l, "taken"), stamp_at(l, "decided"));
            let (pair, rest) = (pair.map(|(up_to, way)| (up_to as f64, way as f64)), rest_of(t - int(l, "sent_wall"), bump));
            let split = split_note("", pair, bump.map(|ms| ms as f64), rest.map(|ms| ms as f64), set);
            format!("（发出后 {} ms 得知{split}）", t - int(l, "sent_wall"))
        } else {
            String::new()
        };
        let said: Option<String> = match text(l, "e").as_str() {
            "book" => {
                books += 1;
                if src == "rest" {
                    reads += 1;
                } else {
                    pushes += 1;
                }
                let now = offers(l);
                let low = offered(&side_of(l, "bids"), &side_of(l, "asks"), side, Decimal::ONE).first().copied();
                let same = last_offers.as_ref() == Some(&now);
                // (nothing within the price before or now: told again when the cheapest offer's price moved — with offers
                // within the price it moves only when they do)
                let low_same = last_low == Some(low.map(|x| x.0));
                last_low = Some(low.map(|x| x.0));
                if same && low_same {
                    None // (the book changed elsewhere: the offers within the price as they were)
                } else {
                    if !same {
                        moved += 1;
                    }
                    let total: Decimal = now.iter().map(|(_, q)| *q).sum();
                    let before: Option<Decimal> = last_offers.as_ref().map(|o| o.iter().map(|(_, q)| *q).sum());
                    let change = match before {
                        Some(b) if total > b => format!("（多 {}）", plain_dec(total - b)),
                        Some(b) if total < b => format!("（少 {}）", plain_dec(b - total)),
                        _ => String::new(),
                    };
                    let said = if now.is_empty() {
                        let cheapest = match low {
                            Some((p, q)) => format!("（最低的卖单 {}¢×{}）", cents(p), plain_dec(q)),
                            None => "（盘口上没有卖单）".to_string(),
                        };
                        format!("没有 ≤{limit_cents}¢ 的卖单{change}{cheapest}")
                    } else {
                        let levels: Vec<String> = now.iter().map(|(p, q)| format!("{}¢×{}", cents(*p), plain_dec(*q))).collect();
                        format!("卖 {}｜共 {} 份{change}", levels.join(" "), plain_dec(total))
                    };
                    let took =
                        if src == "rest" && int(l, "asked") > 0 { format!("，读取用了 {} ms", t - int(l, "asked")) } else { String::new() };
                    last_offers = Some(now);
                    shown.insert(key);
                    told.insert((src.clone(), key.0, key.1));
                    Some(format!("{at}  {}盘口 {stamp}{took}：{said}", source(&src)))
                }
            }
            "seen" => {
                if l.get("old").and_then(Value::as_bool) == Some(true) {
                    Some(format!("{at}  {}旧盘口（{stamp}），丢弃", source(&src)))
                } else if shown.contains(&key) && told.insert((src.clone(), key.0, key.1)) {
                    let took =
                        if src == "rest" && int(l, "asked") > 0 { format!("，读取用了 {} ms", t - int(l, "asked")) } else { String::new() };
                    Some(format!("{at}  {}同一份盘口（{stamp}{took}）", source(&src)))
                } else {
                    None
                }
            }
            "order" if plain => {
                ours += 1;
                run.push(l);
                None
            }
            "answer" | "gone" if plain => {
                ours += 1;
                None
            }
            "order" => {
                ours += 1;
                let mut notes: Vec<String> = vec![];
                if int(l, "presend") > 0 {
                    notes.push(format!("预发第 {} 张", int(l, "presend")));
                }
                if int(l, "seen_wall") > 0 {
                    // (held back until a pre-sent order's fate left it shares — freed_wall —: that wait is not the taker's)
                    let held = Some(int(l, "freed_wall") - int(l, "seen_wall")).filter(|ms| int(l, "freed_wall") > 0 && *ms >= 0);
                    notes.push(format!(
                        "看到盘口后 {} ms{}",
                        t - int(l, "seen_wall"),
                        held.map(|ms| format!("，其中{} {ms} ms", crate::rules::HELD_FOR)).unwrap_or_default()
                    ));
                }
                if text(l, "via") == "rest" {
                    notes.push("REST 先看到".into());
                }
                if l.get("presigned").and_then(Value::as_bool) == Some(true) {
                    notes.push("预先签好".into());
                }
                if l.get("live").and_then(Value::as_bool) == Some(true) {
                    notes.push("盘中".into());
                }
                let notes = if notes.is_empty() { String::new() } else { format!("（{}）", notes.join("；")) };
                Some(format!("{at}  我们  发单：{} 份 ≤{}¢{notes}", g(num(l, "shares")), g(num(l, "limit") * 100.0)))
            }
            "answer" => {
                ours += 1;
                let state = match text(l, "state").as_str() {
                    "open" => "已接受".to_string(),
                    "rejected" => "被拒".to_string(),
                    "not_sent" => "没发出".to_string(),
                    "unknown" => "结果未知".to_string(),
                    other => other.to_string(),
                };
                let trip = if int(l, "sent_wall") > 0 { format!("（往返 {} ms）", t - int(l, "sent_wall")) } else { String::new() };
                let id = if text(l, "id").is_empty() { String::new() } else { format!("，订单号 {}", text(l, "id")) };
                let error = if text(l, "error").is_empty() { String::new() } else { format!("：{}", text(l, "error")) };
                Some(format!("{at}  我们  {whose}应答：{state}{trip}{id}{error}"))
            }
            "matched" => {
                ours += 1;
                Some(format!("{at}  我们  {nth}碰到卖单：Predict 计划成交 {} 份{since}", g(num(l, "planned"))))
            }
            "gone" => {
                ours += 1;
                let why = match text(l, "reason").as_str() {
                    "" | "noMarketMatch" => "没碰到卖单，Predict 撤了".to_string(),
                    reason => format!("Predict 没接（{reason}）"),
                };
                Some(format!("{at}  我们  {nth}没买到：{why}{since}"))
            }
            "status" => {
                ours += 1;
                let avg = if num(l, "avg") > 0.0 { format!("，均价 {}¢", g(num(l, "avg") * 100.0)) } else { String::new() };
                Some(format!("{at}  我们  {whose}订单状态：{}，成交 {} 份{avg}", text(l, "status"), g(num(l, "filled"))))
            }
            "price" => {
                ours += 1;
                // (in shares; on Predict's second protocol in USDT)
                let fee = match (num(l, "fee"), num(l, "fee_usdt")) {
                    (shares, _) if shares > 0.0 => format!("，手续费 {} 份", g(shares)),
                    (_, usd) if usd > 0.0 => format!("，手续费 ${}", g(crate::util::round_to(usd, 4))),
                    _ => String::new(),
                };
                Some(format!(
                    "{at}  我们  {whose}成交价：均价 {}¢ × {} 份{fee}（Predict 的成交记录）",
                    g(num(l, "avg") * 100.0),
                    g(num(l, "filled"))
                ))
            }
            "cancel" => {
                ours += 1;
                Some(format!("{at}  我们  {whose}撤单：第 {} 次请求", int(l, "removes").max(1)))
            }
            _ => None,
        };
        if let Some(said) = said {
            if !run.is_empty() {
                body.push(folded(&run, &pre, zero, set));
                run.clear();
            }
            body.push(said);
        }
    }
    if !run.is_empty() {
        body.push(folded(&run, &pre, zero, set));
    }
    out.push_str(&format!(
        "这一段 {}–{}（北京时间）：盘口变化 {books} 次（推送 {pushes}、REST {reads}），其中 ≤{limit_cents}¢ 的卖单变了 {moved} 次；我们的订单事件 {ours} 条\n",
        bj_clock(from),
        bj_clock(to),
    ));
    out.push_str(&match first_offer {
        Some(_) => format!("≤{limit_cents}¢ 的卖单首次出现在 {}（Predict 的时间戳）；下面最左一列是这边的时钟离它多久\n", bj_clock(zero)),
        None => format!("这一段没有 ≤{limit_cents}¢ 的卖单；下面最左一列从 {} 算起\n", bj_clock(zero)),
    });
    let more = if opts.all { 0 } else { body.len().saturating_sub(MAX_LINES) };
    for line in body.iter().take(if opts.all { body.len() } else { MAX_LINES }) {
        out.push_str(line);
        out.push('\n');
    }
    if more > 0 && opts.chat {
        out.push_str(&format!("……还有 {more} 行（加 --at 时:分:秒 看后面那一段；全部在 Cloud Shell 里看：bash deploy/gcp/rt.sh replay 场次 --all）\n"));
    } else if more > 0 {
        out.push_str(&format!("……还有 {more} 行（加 --all 看全部，--raw 导出原始记录）\n"));
    }
    out
}

// --- the files -----------------------------------------------------------------------------------------------------------
/// A recording: its file, the window's line it begins with, its size.
pub struct Found {
    pub path: PathBuf,
    pub stem: String,
    pub head: Value,
    pub bytes: u64,
}

/// A recording's first line (the window's), whatever the rest of the file holds.
fn first_line(path: &Path) -> Value {
    use std::io::BufRead;
    let Ok(file) = std::fs::File::open(path) else { return Value::Null };
    let mut line = vec![];
    let _ = std::io::BufReader::new(file).read_until(b'\n', &mut line);
    serde_json::from_str(&String::from_utf8_lossy(&line)).unwrap_or(Value::Null)
}

/// The recordings of a folder, the latest window first.
pub fn recordings(dir: &Path) -> Vec<Found> {
    let mut out = vec![];
    for entry in std::fs::read_dir(dir).into_iter().flatten().flatten() {
        let path = entry.path();
        if path.extension().and_then(|x| x.to_str()) != Some("jsonl") {
            continue;
        }
        let stem = path.file_stem().and_then(|s| s.to_str()).unwrap_or("").to_string();
        let bytes = entry.metadata().map(|m| m.len()).unwrap_or(0);
        out.push(Found { head: first_line(&path), path, stem, bytes });
    }
    out.sort_by(|a, b| (int(&b.head, "start"), &b.stem).cmp(&(int(&a.head, "start"), &a.stem)));
    out
}

/// A recording's lines, each as written beside what it parses to (a line cut short — a stop, a full disk — is left out, and
/// the line written onto its end with it: never the others, even one cut in the middle of a character).
pub fn read_text(path: &Path) -> Vec<(String, Value)> {
    let all = std::fs::read(path).unwrap_or_default();
    let all = String::from_utf8_lossy(&all);
    all.lines()
        .filter_map(|l| serde_json::from_str::<Value>(l).ok().filter(Value::is_object).map(|v| (l.to_string(), v)))
        .collect()
}

/// … as parsed only, line by line (the text neither kept nor read whole: a timeline needs only what the lines say, and a
/// recording's lines take a few times their size once parsed). The same lines as read_text: a line ends at its '\n', and a
/// character cut short there is one no other line shares.
pub fn read(path: &Path) -> Vec<Value> {
    use std::io::BufRead;
    let Ok(file) = std::fs::File::open(path) else {
        return Vec::new();
    };
    std::io::BufReader::new(file)
        .split(b'\n')
        .map_while(Result::ok)
        .filter_map(|l| serde_json::from_str::<Value>(&String::from_utf8_lossy(&l)).ok().filter(Value::is_object))
        .collect()
}

/// The first and the last time a recording's lines carry.
fn span<'a>(lines: impl Iterator<Item = &'a Value> + Clone) -> (i64, i64) {
    let first = lines.clone().map(|v| int(v, "t")).filter(|t| *t > 0).min().unwrap_or(0);
    let last = lines.map(|v| int(v, "t")).max().unwrap_or(0);
    (first, last)
}

/// A recording as a command to tap in a chat (Telegram makes a link of /replay_1209_0630_gold): its start in Beijing time,
/// its market when the rule names one; "" for a recording with no start to go by.
pub fn tap_of(head: &Value) -> String {
    let start = int(head, "start");
    if start <= 0 {
        return String::new();
    }
    let (day, h, m, _, _) = wall(start, BEIJING_MS);
    let (_, mo, dd) = day.parts();
    let rule = text(head, "rule");
    let market = ["gold", "oil"].iter().find(|w| rule.starts_with(**w)).map(|w| format!("_{w}")).unwrap_or_default();
    format!("/replay_{mo:02}{dd:02}_{h:02}{m:02}{market}")
}

/// /replay's words from a tapped command (tap_of): "/replay_1209_0630_gold" -> "12-09 06:30 gold"; a lone four digits are
/// the start's time; anything else is passed on for pick() to say it does not know.
pub fn tapped(command: &str) -> String {
    let rest = command.strip_prefix("/replay").unwrap_or(command);
    let parts: Vec<&str> = rest.split('_').filter(|p| !p.is_empty()).collect();
    let four = |p: &str| p.len() == 4 && p.bytes().all(|b| b.is_ascii_digit());
    let cut = |p: &str, sep: char| format!("{}{sep}{}", &p[..2], &p[2..]);
    let digits: Vec<&str> = parts.iter().copied().filter(|p| four(p)).collect();
    let mut words: Vec<String> = match digits.as_slice() {
        [date, clock] => vec![cut(date, '-'), cut(clock, ':')],
        [clock] => vec![cut(clock, ':')],
        _ => digits.iter().map(|p| p.to_string()).collect(),
    };
    words.extend(parts.iter().filter(|p| !four(p)).map(|p| p.to_string()));
    words.join(" ")
}

/// A text for a chat: whole lines up to ``limit`` characters, and what to do about the rest.
pub fn for_chat(text: &str, limit: usize) -> String {
    if text.chars().count() <= limit {
        return text.to_string();
    }
    let lines: Vec<&str> = text.split_inclusive('\n').collect();
    let (mut out, mut used, mut kept) = (String::new(), 0usize, 0usize);
    for line in &lines {
        let n = line.chars().count();
        if used + n > limit {
            break;
        }
        out.push_str(line);
        used += n;
        kept += 1;
    }
    out + &format!(
        "……太长，后面 {} 行没发（加 --at 时:分:秒 看后面那一段；全部在 Cloud Shell 里看：bash deploy/gcp/rt.sh replay）\n",
        lines.len() - kept
    )
}

/// The listing: a line a recording (``chat``: each with its command to tap instead of its file's name).
pub fn listing(found: &[Found], chat: bool) -> String {
    if found.is_empty() {
        return "还没有录制（RULE_RECORD=on 时，服务找到市场后开始录）\n".into();
    }
    let mut out = String::from(if chat {
        "录制的场次（最新的在前）：点一场右边的命令看它的回放，或发 /replay 12-04 06:45 黄金\n"
    } else {
        "录制的场次（最新的在前；复盘：bash deploy/gcp/rt.sh replay 场次，例：rt.sh replay 12-04 06:45 黄金）\n"
    });
    for f in found.iter().take(60) {
        let start = int(&f.head, "start");
        let when = if start > 0 { bj(start, true) } else { "?".into() };
        if chat {
            // (one with no start to name it by: its file's name, which /replay takes too)
            let tap = Some(tap_of(&f.head)).filter(|t| !t.is_empty()).unwrap_or_else(|| f.stem.clone());
            out.push_str(&format!("  {when}  {}  {} KB  {tap}\n", text(&f.head, "rule_name"), f.bytes.div_ceil(1024)));
            continue;
        }
        out.push_str(&format!(
            "  {when}  {}  {}  {} KB  {}\n",
            text(&f.head, "name"),
            text(&f.head, "rule_name"),
            f.bytes.div_ceil(1024),
            f.stem,
        ));
    }
    if found.len() > 60 {
        out.push_str(&format!("  ……还有 {} 场\n", found.len() - 60));
    }
    out
}

fn clock_of(word: &str) -> Option<(u32, u32, u32)> {
    let parts: Vec<&str> = word.split(':').collect();
    if !(2..=3).contains(&parts.len()) || !parts.iter().all(|p| !p.is_empty() && p.len() <= 2 && p.bytes().all(|b| b.is_ascii_digit())) {
        return None;
    }
    let n: Vec<u32> = parts.iter().map(|p| p.parse().unwrap_or(99)).collect();
    let (h, m, s) = (n[0], n[1], if n.len() == 3 { n[2] } else { 0 });
    (h < 24 && m < 60 && s < 60).then_some((h, m, s))
}

fn date_of(word: &str) -> Option<(u32, u32)> {
    let (m, d) = word.split_once('-')?;
    let ok = |p: &str| !p.is_empty() && p.len() <= 2 && p.bytes().all(|b| b.is_ascii_digit());
    if !ok(m) || !ok(d) {
        return None;
    }
    let (m, d) = (m.parse().ok()?, d.parse().ok()?);
    ((1..=12).contains(&m) && (1..=31).contains(&d)).then_some((m, d))
}

/// The recordings ``words`` name: a slug; or a start in Beijing time (月-日 时:分, or 时:分 alone: the latest such window),
/// with 黄金 / 原油 (gold / oil) to tell two markets of one start apart.
pub fn pick<'a>(found: &'a [Found], words: &[String]) -> Result<Vec<&'a Found>, String> {
    if let Some(f) = words.iter().find_map(|w| found.iter().find(|f| f.stem == *w)) {
        return Ok(vec![f]);
    }
    let (mut date, mut clock, mut market) = (None, None, "");
    for w in words {
        let lower = w.to_lowercase();
        if let Some(c) = clock_of(w) {
            clock = Some(c);
        } else if let Some(d) = date_of(w) {
            date = Some(d);
        } else if ["黄金", "gold", "xau"].contains(&lower.as_str()) {
            market = "gold";
        } else if ["原油", "oil", "cl"].contains(&lower.as_str()) {
            market = "oil";
        } else {
            return Err(format!("不认识“{w}”：写场次的开场时间（例：12-04 06:45 黄金），或录制列表里最右边那一串"));
        }
    }
    let Some((h, m, _)) = clock else { return Err("要写开场时间（例：12-04 06:45），不写就列出所有录制".into()) };
    let matching: Vec<&Found> = found
        .iter()
        .filter(|f| {
            let start = int(&f.head, "start");
            let (day, sh, sm, _, _) = wall(start, BEIJING_MS);
            let (_, mo, dd) = day.parts();
            start > 0
                && (sh, sm) == (h, m)
                && date.is_none_or(|d| d == (mo, dd))
                && (market.is_empty() || text(&f.head, "rule").starts_with(market))
        })
        .collect();
    // (no date: the latest window of that time — every market of it)
    let latest = matching.iter().map(|f| int(&f.head, "start")).max().unwrap_or(0);
    let out: Vec<&Found> = matching.into_iter().filter(|f| date.is_some() || int(&f.head, "start") == latest).collect();
    if out.is_empty() { Err("没有这一场的录制（不写场次可以列出所有录制）".into()) } else { Ok(out) }
}

/// ``--at`` as an instant: that Beijing time on the day that puts its stretch within the recording (``first`` to ``last``: its
/// lines' own times) — the Beijing day of the makers' moment (else of the start), the one before or the one after (a window
/// past midnight: its makers' moment the evening before); the nearest to that moment when the recording has it on two of
/// them, or on none.
pub fn at_of(head: &Value, clock: (u32, u32, u32), first: i64, last: i64) -> i64 {
    let base = if int(head, "moment") > 0 { int(head, "moment") } else { int(head, "start") };
    let day_start = (base + BEIJING_MS).div_euclid(86_400_000) * 86_400_000 - BEIJING_MS;
    let of_day = (clock.0 as i64 * 3600 + clock.1 as i64 * 60 + clock.2 as i64) * 1000;
    let days = [-1i64, 0, 1].map(|d| day_start + d * 86_400_000 + of_day);
    let within: Vec<i64> = days.iter().copied().filter(|t| first - AFTER_MS <= *t && *t <= last + BEFORE_MS).collect();
    let among = if within.is_empty() { days.to_vec() } else { within };
    among.into_iter().min_by_key(|t| ((t - base).abs(), *t)).unwrap_or(day_start + of_day)
}

/// The command: (exit code, what it prints).
pub fn run(dir: Option<&Path>, args: &[String]) -> (i32, String) {
    run_as(dir, args, false)
}

/// The command for a chat (Telegram's /replay): what it answers, see the module's head.
pub fn run_chat(dir: Option<&Path>, args: &[String]) -> String {
    for_chat(&run_as(dir, args, true).1, CHAT_CHARS)
}

/// run(), for the command line or (``chat``) for a chat.
pub fn run_as(dir: Option<&Path>, args: &[String], chat: bool) -> (i32, String) {
    let Some(dir) = dir else { return (1, "这份设置的记录库在内存里，没有录制\n".into()) };
    let mut opts = Opts { chat, ..Default::default() };
    let mut words: Vec<String> = vec![];
    let mut at: Option<(u32, u32, u32)> = None;
    let mut i = 0;
    while i < args.len() {
        match args[i].as_str() {
            "--all" => opts.all = true,
            "--raw" => opts.raw = true,
            "--at" => {
                i += 1;
                match args.get(i).and_then(|w| clock_of(w)) {
                    Some(c) => at = Some(c),
                    None => return (2, "--at 后面写北京时间，例：--at 05:14:40\n".into()),
                }
            }
            w => words.push(w.to_string()),
        }
        i += 1;
    }
    if chat && (opts.all || opts.raw) {
        return (2, "聊天里不发 --all / --raw（太长）：在 Cloud Shell 里用 bash deploy/gcp/rt.sh replay 场次 --all\n".into());
    }
    let found = recordings(dir);
    if words.is_empty() {
        return (0, listing(&found, chat));
    }
    let picked = match pick(&found, &words) {
        Ok(p) => p,
        Err(e) => return (1, format!("{e}\n")),
    };
    if let Some(big) = picked.iter().find(|f| chat && f.bytes > CHAT_MAX_BYTES) {
        return (
            1,
            format!(
                "这一场的录制有 {} MB，太大，不在聊天里读：在 Cloud Shell 里看（bash deploy/gcp/rt.sh replay {}）\n",
                big.bytes / (1024 * 1024),
                big.stem
            ),
        );
    }
    let mut out = String::new();
    for (n, f) in picked.iter().enumerate() {
        let mut o = opts.clone();
        if opts.raw {
            let texts = read_text(&f.path);
            let (first, last) = span(texts.iter().map(|(_, v)| v));
            o.at = at.map(|c| at_of(&f.head, c, first, last));
            out.push_str(&raw(&texts, &o));
        } else {
            let lines = read(&f.path);
            let (first, last) = span(lines.iter());
            o.at = at.map(|c| at_of(&f.head, c, first, last));
            if n > 0 {
                out.push('\n');
            }
            out.push_str(&timeline(&lines, &o));
        }
    }
    (0, out)
}

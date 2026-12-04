//! A recorded window looked at afterwards (record.rs wrote it): ruletaker replay [场次] [--at 时:分[:秒]] [--all] [--raw].
//!
//! No word: the recordings, the newest first. A window — its slug, or its start in Beijing time as the status prints it
//! ("12-04 06:45", "06:45"; 黄金 / 原油 beside it when both have that start): its timeline around the makers' moment (from
//! BEFORE_MS before it to AFTER_MS after; --at: around that Beijing time of the recording's day; --all: all of it) — each
//! change of the offers within the rule's price, who brought it and when (Predict's own time of the book, and its arrival
//! here), each other source's first sight of the same book, and this taker's orders, answers, fills and cancels between
//! them. --raw: the recorded lines of that stretch as they are (for a closer look elsewhere).
use crate::rules::{Level, offered};
use crate::util::{BEIJING_MS, bj, bj_clock, g, wall};
use rust_decimal::Decimal;
use serde_json::Value;
use std::collections::HashSet;
use std::path::{Path, PathBuf};
use std::str::FromStr;

pub const BEFORE_MS: i64 = 10_000;
pub const AFTER_MS: i64 = 120_000;
/// A timeline longer than this is cut (--all prints it whole).
pub const MAX_LINES: usize = 300;

#[derive(Default, Clone)]
pub struct Opts {
    pub all: bool,
    pub raw: bool,
    /// the stretch's middle (wall ms) instead of the makers' moment
    pub at: Option<i64>,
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

fn plain(d: Decimal) -> String {
    d.normalize().to_string()
}

fn cents(p: Decimal) -> String {
    plain(p * Decimal::from(100))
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
    let moment = int(&head_at(lines, last), "moment");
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

/// A recorded window's timeline (see the module's head).
pub fn timeline(lines: &[Value], opts: &Opts) -> String {
    if lines.is_empty() {
        return "这份录制是空的\n".into();
    }
    let (from, to, middle) = stretch(lines, opts);
    let head = head_at(lines, from.max(middle));
    let side = if text(&head, "side") == "down" { "down" } else { "up" };
    let limit_cents = int(&head, "limit");
    let limit = Decimal::from(limit_cents) / Decimal::from(100);
    let mut within: Vec<&Value> = lines.iter().filter(|l| from <= int(l, "t") && int(l, "t") <= to).collect();
    // (told in the order of this side's clock; within a millisecond: the book, who else had it, then what we did on it)
    let rank = |l: &Value| ["window", "book", "seen", "order", "answer", "status", "price", "cancel"].iter().position(|e| text(l, "e") == *e).unwrap_or(9);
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
    let mut body: Vec<String> = vec![];
    let (mut books, mut pushes, mut reads, mut moved, mut ours) = (0, 0, 0, 0, 0);
    let mut last_offers: Option<Vec<Level>> = None;
    let mut shown: HashSet<(i64, i64)> = HashSet::new();
    let mut told: HashSet<(String, i64, i64)> = HashSet::new();
    for l in &within {
        let t = int(l, "t");
        let at = format!("{:>9}", ms_of(t - zero));
        let src = text(l, "src");
        let key = book_key(l);
        let stamp = if key.0 > 0 { ms_of(key.0 - zero) } else { "Predict 没给时间".to_string() };
        match text(l, "e").as_str() {
            "book" => {
                books += 1;
                if src == "rest" {
                    reads += 1;
                } else {
                    pushes += 1;
                }
                let now = offers(l);
                if last_offers.as_ref() == Some(&now) {
                    continue; // (the book changed elsewhere: the offers within the price as they were)
                }
                moved += 1;
                let total: Decimal = now.iter().map(|(_, q)| *q).sum();
                let before: Option<Decimal> = last_offers.as_ref().map(|o| o.iter().map(|(_, q)| *q).sum());
                let change = match before {
                    Some(b) if total > b => format!("（多 {}）", plain(total - b)),
                    Some(b) if total < b => format!("（少 {}）", plain(b - total)),
                    _ => String::new(),
                };
                let said = if now.is_empty() {
                    format!("没有 ≤{limit_cents}¢ 的卖单{change}")
                } else {
                    let levels: Vec<String> = now.iter().map(|(p, q)| format!("{}¢×{}", cents(*p), plain(*q))).collect();
                    format!("卖 {}｜共 {} 份{change}", levels.join(" "), plain(total))
                };
                let took = if src == "rest" && int(l, "asked") > 0 { format!("，读取用了 {} ms", t - int(l, "asked")) } else { String::new() };
                body.push(format!("{at}  {}盘口 {stamp}{took}：{said}", source(&src)));
                last_offers = Some(now);
                shown.insert(key);
                told.insert((src, key.0, key.1));
            }
            "seen" => {
                if l.get("old").and_then(Value::as_bool) == Some(true) {
                    body.push(format!("{at}  {}旧盘口（{stamp}），丢弃", source(&src)));
                } else if shown.contains(&key) && told.insert((src.clone(), key.0, key.1)) {
                    let took =
                        if src == "rest" && int(l, "asked") > 0 { format!("，读取用了 {} ms", t - int(l, "asked")) } else { String::new() };
                    body.push(format!("{at}  {}同一份盘口（{stamp}{took}）", source(&src)));
                }
            }
            "order" => {
                ours += 1;
                let mut notes: Vec<String> = vec![];
                if int(l, "presend") > 0 {
                    notes.push(format!("预发第 {} 张", int(l, "presend")));
                }
                if int(l, "seen_wall") > 0 {
                    notes.push(format!("看到盘口后 {} ms", t - int(l, "seen_wall")));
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
                body.push(format!("{at}  我们  发单：{} 份 ≤{}¢{notes}", g(num(l, "shares")), g(num(l, "limit") * 100.0)));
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
                body.push(format!("{at}  我们  应答：{state}{trip}{id}{error}"));
            }
            "status" => {
                ours += 1;
                let avg = if num(l, "avg") > 0.0 { format!("，均价 {}¢", g(num(l, "avg") * 100.0)) } else { String::new() };
                body.push(format!("{at}  我们  订单状态：{}，成交 {} 份{avg}", text(l, "status"), g(num(l, "filled"))));
            }
            "price" => {
                ours += 1;
                let fee = if num(l, "fee") > 0.0 { format!("，手续费 {} 份", g(num(l, "fee"))) } else { String::new() };
                body.push(format!(
                    "{at}  我们  成交价：均价 {}¢ × {} 份{fee}（Predict 的成交记录）",
                    g(num(l, "avg") * 100.0),
                    g(num(l, "filled"))
                ));
            }
            "cancel" => {
                ours += 1;
                body.push(format!("{at}  我们  撤单：第 {} 次请求", int(l, "removes").max(1)));
            }
            _ => {}
        }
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
    if more > 0 {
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
    all.lines().filter_map(|l| serde_json::from_str::<Value>(l).ok().filter(Value::is_object).map(|v| (l.to_string(), v))).collect()
}

pub fn read(path: &Path) -> Vec<Value> {
    read_text(path).into_iter().map(|(_, v)| v).collect()
}

/// The listing: a line a recording.
pub fn listing(found: &[Found]) -> String {
    if found.is_empty() {
        return "还没有录制（RULE_RECORD=on 时，服务找到市场后开始录）\n".into();
    }
    let mut out = String::from("录制的场次（最新的在前；复盘：bash deploy/gcp/rt.sh replay 场次，例：rt.sh replay 12-04 06:45 黄金）\n");
    for f in found.iter().take(60) {
        let start = int(&f.head, "start");
        out.push_str(&format!(
            "  {}  {}  {}  {} KB  {}\n",
            if start > 0 { bj(start, true) } else { "?".into() },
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
    let Some(dir) = dir else { return (1, "这份设置的记录库在内存里，没有录制\n".into()) };
    let mut opts = Opts::default();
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
    let found = recordings(dir);
    if words.is_empty() {
        return (0, listing(&found));
    }
    let picked = match pick(&found, &words) {
        Ok(p) => p,
        Err(e) => return (1, format!("{e}\n")),
    };
    let mut out = String::new();
    for (n, f) in picked.iter().enumerate() {
        let texts = read_text(&f.path);
        let mut o = opts.clone();
        let first = texts.iter().map(|(_, v)| int(v, "t")).filter(|t| *t > 0).min().unwrap_or(0);
        let last = texts.iter().map(|(_, v)| int(v, "t")).max().unwrap_or(0);
        o.at = at.map(|c| at_of(&f.head, c, first, last));
        if opts.raw {
            out.push_str(&raw(&texts, &o));
        } else {
            if n > 0 {
                out.push('\n');
            }
            let lines: Vec<Value> = texts.into_iter().map(|(_, v)| v).collect();
            out.push_str(&timeline(&lines, &o));
        }
    }
    (0, out)
}

//! The small live trial (/trial, rt.sh trial): what Predict does with the orders a taker would send ahead of the makers — a
//! MARKET buy that finds nothing within its price (is it taken, how long does it live, does it ever rest), ten of them 50 ms
//! apart (how many are taken, with what the others are refused, with and without the balance held for the ones on their way),
//! and, asked for, one real purchase of about a dollar (what a market order pays, and when). Every order is a dollar; the ones
//! that must not match are a cent a share on a book whose best ask is ten cents or more. What it finds is facts for the
//! operator to send back: no hash, no id, no address in it.
use super::control::SPEED_CLEAR_MS;
use super::look::{Placed, sent_or_not};
use super::*;
use crate::predict::outcome_for_side;
use crate::predict::{FINAL_STATUSES, Gate, MarketInfo, Pacer, book_up_first, delay_fields, order_execution, order_hash_of};
use crate::predict::{parse_market, wei_units};
use crate::stream::WalletFeed;
use crate::util::{bj, brief_error, g, py_str, stamp_ms, truthy};
use crate::wallet::{MAX_SALT, Protocol, build_order, keccak, limit_amounts, market_body, to_wei};

pub const TRIAL_NAME: &str = "小单实测";
pub const TRIAL_USAGE: &str = "用法：/trial（发约 21 张 $1 的市价买单，每张最高 1¢，不会成交，约半分钟）｜/trial buy（另外真实买入约 $1 的涨）｜/trial last（再看一遍上一次的结果）";
/// the orders that must find nothing: a MARKET buy of Up at a cent a share, a dollar's worth (Predict's least)
pub const TRIAL_CENT: f64 = 0.01;
pub const TRIAL_SHARES: f64 = 100.0;
/// … on a book whose best ask is this far up at least, with this much of the window left
pub const TRIAL_MIN_ASK: f64 = 0.10;
pub const TRIAL_MIN_LEFT_MS: i64 = 3 * 60_000;
/// the USDT at hand it takes: one order's dollar; the purchase's dollar and a little
pub const TRIAL_USD: f64 = 1.0;
pub const TRIAL_BUY_USD: f64 = 1.02;
/// signed to expire this long after (Predict's least: two minutes)
pub const TRIAL_EXPIRY_S: i64 = 300;
/// one order's word read by its hash this long after it was handed over (ms) — the first as soon as its answer is here —
/// until the word is final
pub const TRIAL_READS_MS: [i64; 10] = [0, 200, 260, 320, 400, 500, 700, 1000, 1600, 2500];
/// a step's orders asked about for the last time this long after the last of them (ms)
pub const TRIAL_SETTLE_MS: i64 = 1500;
pub const TRIAL_BURST: usize = 10;
pub const TRIAL_GAP_MS: i64 = 50;
/// the real purchase: capped this many cents above the best ask, at TRIAL_TOP_CENTS at the most
pub const TRIAL_OVER_CENTS: i64 = 2;
pub const TRIAL_TOP_CENTS: i64 = 99;
/// its match records read this many times at the most, this far apart (ms)
pub const TRIAL_MATCH_READS: usize = 6;
pub const TRIAL_MATCH_GAP_MS: i64 = 1500;
/// the key's budget waited for before a step, at the most (s)
pub const TRIAL_BUDGET_WAIT_S: f64 = 20.0;
/// the wallet's events waited for (subscribed) before the first order, at the most (s; the taker's ``feed_wait_s``)
pub const TRIAL_FEED_WAIT_S: f64 = 3.0;
/// the events that say what became of an order Predict took
pub const TRIAL_OUTCOMES: [&str; 5] =
    ["orderNotAccepted", "orderMarketMatchPlan", "orderCancelled", "orderTransactionSubmitted", "orderExpired"];

/// The trial's clock: ms since it began. A test's is the taker's own (a wait moves it on, nothing sleeps); the real one is
/// monotonic.
pub struct Pace {
    clock: Option<Rc<Cell<i64>>>,
    wall0: i64,
    mono0: f64,
}

impl Pace {
    pub fn new(clock: Option<Rc<Cell<i64>>>) -> Pace {
        let wall0 = clock.as_ref().map(|c| c.get()).unwrap_or_else(now_ms);
        Pace { clock, wall0, mono0: mono() }
    }

    pub fn ms(&self) -> i64 {
        match &self.clock {
            Some(c) => c.get() - self.wall0,
            None => ((mono() - self.mono0) * 1000.0 + 0.5) as i64,
        }
    }

    /// The wall clock (ms) at ``ms`` of the trial.
    pub fn wall(&self, ms: i64) -> i64 {
        self.wall0 + ms
    }

    pub async fn until(&self, ms: i64) {
        match &self.clock {
            Some(c) => {
                if c.get() - self.wall0 < ms {
                    c.set(self.wall0 + ms);
                }
                tokio::task::yield_now().await;
            }
            None => {
                let left = ms - self.ms();
                if left > 0 {
                    crate::sync::sleep(left as f64 / 1000.0).await;
                }
            }
        }
    }
}

/// Predict's own words for the report: an address or a hash in them ("0x" and eight hex digits or more) shown as "0x…".
pub fn scrub(text: &str) -> String {
    let chars: Vec<char> = text.chars().collect();
    let mut out = String::with_capacity(text.len());
    let mut i = 0;
    while i < chars.len() {
        if chars[i] == '0' && i + 1 < chars.len() && (chars[i + 1] == 'x' || chars[i + 1] == 'X') {
            let mut j = i + 2;
            while j < chars.len() && chars[j].is_ascii_hexdigit() {
                j += 1;
            }
            if j - (i + 2) >= 8 {
                out.push_str("0x…");
                i = j;
                continue;
            }
        }
        out.push(chars[i]);
        i += 1;
    }
    out
}

/// A word of Predict's that is shown as it stands only when it is a plain name (letters, digits, "_", 40 at the most): "?"
/// for anything else.
pub fn plain(word: &str) -> String {
    if !word.is_empty() && word.len() <= 40 && word.bytes().all(|b| b.is_ascii_alphanumeric() || b == b'_') {
        word.to_string()
    } else {
        "?".into()
    }
}

/// A record's field names — "amount,id,order{hash,salt},status" — sorted, one level into its objects, the plain names alone,
/// 300 characters at the most.
pub fn field_names(row: &Obj) -> String {
    let names = |o: &Obj| -> Vec<String> {
        let mut keys: Vec<String> = o.keys().filter(|k| plain(k) != "?").cloned().collect();
        keys.sort();
        keys
    };
    let mut out = vec![];
    for key in names(row) {
        match row.get(&key).and_then(Value::as_object) {
            Some(inner) => out.push(format!("{key}{{{}}}", names(inner).join(","))),
            None => out.push(key),
        }
    }
    brief_error(&out.join(","), 300)
}

/// What an event says beyond its type, in a few words: why an order was not taken or was cancelled, a market order's plan,
/// a settlement's fill and fee.
pub fn event_note(data: &Value) -> String {
    let shares = |v: Option<&Value>| wei_units(v).map(g);
    match data.sv("type") {
        "orderNotAccepted" | "orderCancelled" => {
            if data.t("reason") {
                plain(&data.s("reason"))
            } else {
                String::new()
            }
        }
        "orderMarketMatchPlan" => match (shares(data.get("plannedFill")), shares(data.get("remainderCancelled"))) {
            (Some(planned), Some(cancelled)) => format!("计划成交 {planned} 份，取消 {cancelled} 份"),
            _ => String::new(),
        },
        "orderTransactionSubmitted" | "orderTransactionSuccess" | "orderTransactionFailed" => {
            let fill = data.get("fill").cloned().unwrap_or(Value::Null);
            let mut note = match (shares(fill.get("executedSizeWei")), wei_units(fill.get("executedPriceWei"))) {
                (Some(size), Some(price)) => format!("{size} 份 × {}¢", g(price * 100.0)),
                _ => String::new(),
            };
            let fee = data.get("fee").cloned().unwrap_or(Value::Null);
            if let Some(amount) = shares(fee.get("amountWei")) {
                let unit = if fee.sv("type") == "SHARES" { "份" } else { "USDT" };
                note += &format!("{}手续费 {amount} {unit}", if note.is_empty() { "" } else { "，" });
            }
            note
        }
        _ => String::new(),
    }
}

/// The events of one order (by its hash, or its id) out of the feed's, as the report shows them: each with its type, its
/// note, when it arrived and when Predict stamped it — both in ms after the order was handed over (``sent_wall``).
pub fn events_of(events: &[(i64, Value)], hash: &str, id: &str, sent_wall: i64) -> Vec<Value> {
    let mut out = vec![];
    for (arrived, data) in events {
        let its = data.s("orderHash").to_lowercase();
        let same = (!hash.is_empty() && its == hash) || (!id.is_empty() && data.s("orderId") == id);
        if !same {
            continue;
        }
        out.push(json!({"type": plain(data.sv("type")), "note": event_note(data), "at": arrived - sent_wall,
                        "ts": stamp_of(data).map(|t| t - sent_wall)}));
    }
    out
}

/// Predict's own stamp on one of the wallet's events (its clock's ms); None when it states none.
pub fn stamp_of(data: &Value) -> Option<i64> {
    data.get("timestamp").filter(|v| truthy(v)).map(crate::util::as_i64).filter(|t| *t > 0)
}

/// From Predict taking an order to its saying what became of it, by its own stamps (ms): None without both.
pub fn bump_of(events: &[Value]) -> Option<i64> {
    let taken = events.iter().find(|e| e.sv("type") == "orderAccepted").and_then(|e| e.get("ts")).and_then(Value::as_i64)?;
    let after = events.iter().find(|e| TRIAL_OUTCOMES.contains(&e.sv("type"))).and_then(|e| e.get("ts")).and_then(Value::as_i64)?;
    Some(after - taken)
}

/// Whether an order is over as far as Predict has said: its last word read is a final one, or an event of its says what
/// became of it (not taken after all, matched, cancelled, expired) — it is not waiting on the book.
pub fn over(order: &impl Py) -> bool {
    FINAL_STATUSES.contains(&order.sv("final")) || order.arr("events").iter().any(|e| TRIAL_OUTCOMES.contains(&e.sv("type")))
}

/// The middle one of some numbers (the lower of the two middle ones); 0 of none.
pub fn middle(xs: &[i64]) -> i64 {
    let mut sorted = xs.to_vec();
    sorted.sort();
    if sorted.is_empty() { 0 } else { sorted[(sorted.len() - 1) / 2] }
}

/// (a name, how many) in the order the names first came.
fn counted(names: impl Iterator<Item = String>) -> Vec<(String, usize)> {
    let mut out: Vec<(String, usize)> = vec![];
    for name in names {
        match out.iter_mut().find(|(n, _)| *n == name) {
            Some(entry) => entry.1 += 1,
            None => out.push((name, 1)),
        }
    }
    out
}

fn event_name(e: &Value) -> String {
    if e.sv("note").is_empty() { e.sv("type").to_string() } else { format!("{}（{}）", e.sv("type"), e.sv("note")) }
}

fn order_line(o: &Value) -> String {
    match o.sv("result") {
        "ok" => format!(
            "Predict 收下了（往返 {} ms，排队 {} ms，{}）{}",
            o.i("ms"),
            o.i("queued"),
            if o.none("connect") { "复用连接".to_string() } else { format!("新建连接 {} ms", o.i("connect")) },
            if o.sv("limits").is_empty() { String::new() } else { format!("｜额度 {}", o.sv("limits")) }
        ),
        "refused" => format!(
            "被拒绝（往返 {} ms）：{}｜{}",
            o.i("ms"),
            if o.sv("code").is_empty() { "没有代码" } else { o.sv("code") },
            o.sv("error")
        ),
        "not_sent" => format!("没发出：{}", o.sv("error")),
        _ => format!("应答没收到（{} ms）：{}——按哈希核对", o.i("ms"), o.sv("error")),
    }
}

fn locked_line(o: &Value) -> Option<String> {
    if !o.none("locked") {
        return Some(format!("Predict 写的锁定到：发单后 {} ms（含两边时钟的差）", o.i("locked")));
    }
    if o.sv("locked_raw").is_empty() { None } else { Some(format!("Predict 写的锁定到：{}（这个时间读不懂）", o.sv("locked_raw"))) }
}

fn reads_line(reads: &[Value]) -> String {
    if reads.is_empty() {
        return "按哈希查：没查".into();
    }
    let each: Vec<String> = reads
        .iter()
        .map(|r| {
            let extra = if !r.sv("error").is_empty() {
                format!("（{}）", r.sv("error"))
            } else if r.f("filled") > 0.0 {
                format!("（成交 {} 份）", g(r.f("filled")))
            } else {
                String::new()
            };
            format!("+{} {}{extra}", r.i("at"), r.sv("status"))
        })
        .collect();
    format!("按哈希查：{}", each.join("｜"))
}

fn list_line(l: &Value) -> String {
    if !l.sv("error").is_empty() {
        return format!("订单列表：+{} ms 读“{}”失败：{}", l.i("at"), l.sv("status"), l.sv("error"));
    }
    format!(
        "订单列表：+{} ms “{}”里{}（共 {} 张，往返 {} ms）",
        l.i("at"),
        l.sv("status"),
        if l.t("found") { format!("有这张单，第 {} 个", l.i("index") + 1) } else { "没有这张单".to_string() },
        l.i("count"),
        l.i("ms")
    )
}

fn events_line(events: &[Value]) -> String {
    if events.is_empty() {
        return "事件：没收到".into();
    }
    let mut each: Vec<String> = events
        .iter()
        .map(|e| {
            let stamp = if e.none("ts") { String::new() } else { format!("（Predict 的钟 +{}）", e.i("ts")) };
            format!("{} +{}{stamp}", event_name(e), e.i("at"))
        })
        .collect();
    if let Some(bump) = bump_of(events) {
        each.push(format!("从收下到出结果 {bump} ms（Predict 的钟）"));
    }
    format!("事件：{}", each.join("｜"))
}

fn one_lines(step: &Value, out: &mut Vec<String>) {
    let order = step.arr("orders").first().cloned().unwrap_or(Value::Null);
    out.push(format!("发单：{}", order_line(&order)));
    if !matches!(order.sv("result"), "ok" | "lost") {
        return;
    }
    out.extend(locked_line(&order));
    out.push(reads_line(step.arr("reads")));
    for l in step.arr("lists") {
        out.push(list_line(l));
    }
    if !step.sv("fields").is_empty() {
        out.push(format!("订单记录的字段：{}", step.sv("fields")));
    }
    out.push(events_line(order.arr("events")));
}

fn burst_lines(step: &Value, out: &mut Vec<String>) {
    let orders = step.arr("orders");
    let count = |what: &str| orders.iter().filter(|o| o.sv("result") == what).count();
    let marks: String = orders
        .iter()
        .map(|o| match o.sv("result") {
            "ok" => "✅",
            "refused" => "❌",
            "not_sent" => "⛔",
            _ => "❓",
        })
        .collect();
    out.push(format!(
        "结果：收下 {}、拒绝 {}、没发出 {}、应答没收到 {}｜逐张：{marks}",
        count("ok"),
        count("refused"),
        count("not_sent"),
        count("lost")
    ));
    let refused: Vec<&Value> = orders.iter().filter(|o| o.sv("result") == "refused").collect();
    if !refused.is_empty() {
        let said: Vec<String> = counted(refused.iter().map(|o| o.sv("code").to_string()))
            .into_iter()
            .map(|(code, n)| {
                let first = refused.iter().find(|o| o.sv("code") == code).map(|o| o.sv("error")).unwrap_or("");
                format!("{} ×{n}（{first}）", if code.is_empty() { "没有代码" } else { &code })
            })
            .collect();
        out.push(format!("拒绝的说法：{}", said.join("；")));
    }
    for (what, word) in [("not_sent", "没发出"), ("lost", "应答没收到")] {
        let said: Vec<String> = counted(orders.iter().filter(|o| o.sv("result") == what).map(|o| o.sv("error").to_string()))
            .into_iter()
            .map(|(error, n)| format!("{error} ×{n}"))
            .collect();
        if !said.is_empty() {
            out.push(format!("{word}：{}", said.join("；")));
        }
    }
    let sent: Vec<i64> = orders.iter().map(|o| o.i("sent")).collect();
    let gaps: Vec<i64> = sent.windows(2).map(|w| w[1] - w[0]).collect();
    let answered: Vec<&Value> = orders.iter().filter(|o| matches!(o.sv("result"), "ok" | "refused")).collect();
    let trips: Vec<i64> = answered.iter().map(|o| o.i("ms")).collect();
    let most = |xs: &[i64]| xs.iter().copied().max().unwrap_or(0);
    let mut pace = vec![];
    if !gaps.is_empty() {
        pace.push(format!("发单间隔：中位 {} ms（最长 {}）", middle(&gaps), most(&gaps)));
    }
    if !trips.is_empty() {
        pace.push(format!("往返：中位 {} ms（最长 {}）", middle(&trips), most(&trips)));
    }
    let queued: Vec<i64> = orders.iter().map(|o| o.i("queued")).collect();
    pace.push(format!("排队：最长 {} ms", most(&queued)));
    pace.push(format!("新建连接 {} 次", orders.iter().filter(|o| !o.none("connect")).count()));
    out.push(pace.join("｜"));
    let taken: Vec<&Value> = orders.iter().filter(|o| matches!(o.sv("result"), "ok" | "lost")).collect();
    if !taken.is_empty() {
        let finals: Vec<String> = counted(taken.iter().map(|o| o.sv("final").to_string()))
            .into_iter()
            .map(|(status, n)| format!("{} ×{n}", if status.is_empty() { "没读到" } else { &status }))
            .collect();
        out.push(format!("最终状态（最后一张发出 {TRIAL_SETTLE_MS} ms 后按哈希查）：{}", finals.join("、")));
        let events: Vec<&Value> = taken.iter().flat_map(|o| o.arr("events").iter()).collect();
        if events.is_empty() {
            out.push("事件：没收到".into());
        } else {
            let kinds: Vec<String> =
                counted(events.iter().map(|e| event_name(e))).into_iter().map(|(name, n)| format!("{name} ×{n}")).collect();
            let bumps: Vec<i64> = taken.iter().filter_map(|o| bump_of(o.arr("events"))).collect();
            let span = if bumps.is_empty() {
                String::new()
            } else {
                format!(
                    "｜从收下到出结果：中位 {} ms（最短 {}，最长 {}；Predict 的钟）",
                    middle(&bumps),
                    bumps.iter().copied().min().unwrap_or(0),
                    most(&bumps)
                )
            };
            out.push(format!("事件：{}{span}", kinds.join("、")));
        }
    }
    let limits: Vec<&str> = orders.iter().map(|o| o.sv("limits")).filter(|l| !l.is_empty()).collect();
    if let (Some(first), Some(last)) = (limits.first(), limits.last()) {
        out.push(format!("额度：第一张的应答 {first}｜最后一张的应答 {last}"));
    }
}

fn buy_lines(step: &Value, out: &mut Vec<String>) {
    if !step.sv("error").is_empty() {
        out.push(format!("没做：{}", step.sv("error")));
        return;
    }
    one_lines(step, out);
    let order = step.arr("orders").first().cloned().unwrap_or(Value::Null);
    if !matches!(order.sv("result"), "ok" | "lost") {
        return;
    }
    match step.obj("exec") {
        Some(exec) if exec.f("shares") > 0.0 => {
            let mut fee = vec![];
            if exec.f("fee_shares") > 0.0 {
                fee.push(format!("{} 份", g(exec.f("fee_shares"))));
            }
            if exec.f("fee_usdt") > 0.0 {
                fee.push(format!("{} USDT", g(exec.f("fee_usdt"))));
            }
            out.push(format!(
                "成交记录（第 {} 次读到，发单后 +{} ms）：{} 份，均价 {}¢（上限 {}¢），花了 ${:.4}，手续费 {}",
                step.i("exec_reads"),
                step.i("exec_at"),
                g(exec.f("shares")),
                g(exec.f("value") / exec.f("shares") * 100.0),
                g(step.f("cap")),
                exec.f("value"),
                if fee.is_empty() { "0".to_string() } else { fee.join(" + ") }
            ));
        }
        _ if !step.sv("exec_error").is_empty() => {
            out.push(format!("成交记录：读了 {} 次没读到（最后一次失败：{}）", step.i("exec_reads"), step.sv("exec_error")))
        }
        _ if step.i("exec_reads") > 0 => out.push(format!("成交记录：读了 {} 次还没有这张单的成交", step.i("exec_reads"))),
        _ => out.push("成交记录：没读（这张单没有成交的迹象）".into()),
    }
}

/// A step's first order (the only one of a step that sends one).
fn first_order(step: &Value) -> Value {
    step.arr("orders").first().cloned().unwrap_or(Value::Null)
}

fn conclusions(found: &Value, out: &mut Vec<String>) {
    let steps = found.arr("steps");
    let step = |kind: &str, skip: bool| steps.iter().find(|s| s.sv("kind") == kind && s.t("skip") == skip);
    if let Some(one) = step("one", false) {
        let order = first_order(one);
        let status = order.sv("final");
        out.push(match order.sv("result") {
            "refused" => format!(
                "❌ Predict 不收“找不到卖单的市价单”（{}）：预发单不能照这个做法",
                if order.sv("code").is_empty() { "没有代码" } else { order.sv("code") }
            ),
            "not_sent" => "⚠️ 单张这一步没测成：单没发出".to_string(),
            _ if order.f("filled") > 0.0 || status == "FILLED" => "⚠️ 1¢ 的测试单成交了：到 Predict 网站看一下这张单".to_string(),
            _ if over(&order) => {
                let read = one.arr("reads").iter().find(|r| FINAL_STATUSES.contains(&r.sv("status")));
                let said = order.arr("events").iter().find(|e| TRIAL_OUTCOMES.contains(&e.sv("type")));
                let when = match (bump_of(order.arr("events")), read, said) {
                    (Some(bump), _, _) => format!("收下后 {bump} ms（Predict 的钟）出结果"),
                    (None, Some(read), _) => format!("发单后 +{} ms 查到已经是 {}", read.i("at"), read.sv("status")),
                    (None, None, Some(event)) => format!("事件 {} 说它结束了", event.sv("type")),
                    (None, None, None) => format!("最后是 {status}"),
                };
                format!("✅ 找不到卖单的市价单：Predict 收下，{when}，不会挂在盘口上")
            }
            _ => format!(
                "❌ 市价单过了 {} ms 还没有结果（{}）：它本该在减速带之后自动取消，到 Predict 网站的订单里看一下",
                TRIAL_READS_MS[TRIAL_READS_MS.len() - 1],
                if status.is_empty() { "没读到" } else { status }
            ),
        });
    }
    let taken = |s: &Value| format!("{}/{}", s.arr("orders").iter().filter(|o| o.sv("result") == "ok").count(), s.arr("orders").len());
    match (step("burst", false), step("burst", true)) {
        (Some(b), Some(c)) => {
            out.push(format!("连发：默认余额检查收下 {} 张；跳过在途单的余额占用收下 {} 张", taken(b), taken(c)))
        }
        (Some(b), None) => out.push(format!("连发：默认余额检查收下 {} 张", taken(b))),
        _ => {}
    }
    if !steps.is_empty() {
        let events: usize = steps.iter().flat_map(|s| s.arr("orders").iter()).map(|o| o.arr("events").len()).sum();
        out.push(if found.sv("feed") != "ok" {
            format!("账户事件推送：没用上（{}）", found.sv("feed"))
        } else if events == 0 {
            "账户事件推送：订阅上了，但这些单一条事件也没收到".to_string()
        } else {
            format!("账户事件推送：能用，这些单共收到 {events} 条")
        });
    }
    if let Some(buy) = step("buy", false) {
        let order = first_order(buy);
        out.push(match buy.obj("exec") {
            Some(exec) if exec.f("shares") > 0.0 => {
                let avg = exec.f("value") / exec.f("shares") * 100.0;
                format!(
                    "真实买入：成交 {} 份，均价 {}¢，上限 {}¢——{}",
                    g(exec.f("shares")),
                    g(avg),
                    g(buy.f("cap")),
                    if avg < buy.f("cap") - 1e-9 { "按卖单自己的价成交，不是按上限" } else { "按上限成交" }
                )
            }
            _ if !buy.sv("error").is_empty() => "真实买入：没做".to_string(),
            _ if order.sv("result") == "refused" => format!(
                "真实买入：Predict 没收（{}）",
                if order.sv("code").is_empty() { "没有代码" } else { order.sv("code") }
            ),
            _ => {
                let settled = order.arr("events").iter().find(|e| e.sv("type").starts_with("orderTransaction") && !e.sv("note").is_empty());
                match settled {
                    Some(event) => format!("真实买入：成交记录没读到；事件里是 {}（上限 {}¢）", event.sv("note"), g(buy.f("cap"))),
                    None => format!(
                        "真实买入：没读到成交（最后状态 {}）",
                        if order.sv("final").is_empty() { "没读到" } else { order.sv("final") }
                    ),
                }
            }
        });
    }
}

/// The trial's report out of what it found (``found``: the record kept under trial:<at>).
pub fn trial_report(found: &Value) -> Vec<String> {
    let market = found.get("market").cloned().unwrap_or(Value::Null);
    let left = market.i("left_s");
    let bump: Vec<String> = market.arr("bump").iter().map(py_str).collect();
    let mut out = vec![
        format!(
            "🧪 {TRIAL_NAME} {}（版本 {}）：{}（市场 {}），这一场还剩 {} 分 {} 秒",
            bj(found.i("at"), true),
            found.sv("version"),
            market.sv("name"),
            market.sv("id"),
            left / 60,
            left % 60
        ),
        format!(
            "盘口（涨）：{}、最低卖价 {}¢｜减速带：{}｜可用余额 ${:.2}",
            if market.none("bid") { "没有买单".to_string() } else { format!("最高买价 {}¢", g(market.f("bid"))) },
            g(market.f("ask")),
            if bump.is_empty() { "这个市场没写".to_string() } else { bump.join("、") },
            market.f("usd")
        ),
        if found.sv("feed") == "ok" {
            "账户事件推送：已订阅".to_string()
        } else {
            format!("账户事件推送：没用上（{}），下面的“事件”都是空的", found.sv("feed"))
        },
        format!(
            "测试单：市价买涨，最高 {}¢ × {} 份（${}），卖价远高于它，不会成交",
            g(TRIAL_CENT * 100.0),
            g(TRIAL_SHARES),
            g(TRIAL_CENT * TRIAL_SHARES)
        ),
    ];
    for step in found.arr("steps") {
        match step.sv("kind") {
            "one" => {
                out.push("【A】单张".into());
                one_lines(step, &mut out);
            }
            "burst" => {
                out.push(format!(
                    "【{}】连发 {} 张，每 {TRIAL_GAP_MS} ms 一张（余额检查：{}）",
                    if step.t("skip") { "C" } else { "B" },
                    step.arr("orders").len(),
                    if step.t("skip") { "跳过在途单的占用" } else { "默认" }
                ));
                burst_lines(step, &mut out);
            }
            _ => {
                out.push(if step.sv("error").is_empty() {
                    format!(
                        "【D】真实买入：市价买涨，最高 {}¢ × {} 份（最多 ${:.2}），当时最低卖价 {}¢",
                        g(step.f("cap")),
                        g(step.f("shares")),
                        step.f("cap") * step.f("shares") / 100.0,
                        g(step.f("ask"))
                    )
                } else {
                    "【D】真实买入".to_string()
                });
                buy_lines(step, &mut out);
            }
        }
        if !step.sv("withdrawn").is_empty() {
            out.push(format!("⚠️ {}", step.sv("withdrawn")));
        }
    }
    if !found.sv("stopped").is_empty() {
        out.push(format!("⛔ 后面的步骤没做：{}", found.sv("stopped")));
    }
    out.push("结论".into());
    conclusions(found, &mut out);
    out.push("把上面整段发给我".into());
    out
}

/// What a read of one order by its hash says.
pub struct Word {
    /// its status as Predict names it; "查不到" when Predict knows nothing of it, "失败" when the read failed
    pub status: String,
    pub filled: f64,
    pub error: String,
    pub fields: String,
    pub id: String,
}

struct Ctx {
    me: Me,
    api: Rc<PredictApi>,
    wallet: Rc<Wallet>,
    pace: Rc<Pace>,
    feed: Rc<WalletFeed>,
    info: MarketInfo,
    token: String,
    at: i64,
    /// the orders signed so far (each its own salt)
    signed: Cell<u64>,
}

impl Ctx {
    /// A MARKET buy of ``shares`` at ``price`` a share at the most, signed: (its request's bytes, its hash).
    fn order(&self, price: f64, shares: f64, skip: bool) -> Result<(Rc<Vec<u8>>, String), String> {
        let amounts = limit_amounts(true, to_wei(price), to_wei(shares))?;
        let n = self.signed.get();
        self.signed.set(n + 1);
        let seed = keccak(format!("trial|{}|{n}", self.at).as_bytes());
        let salt = u64::from_be_bytes([seed[0], seed[1], seed[2], seed[3], seed[4], seed[5], seed[6], seed[7]]) % MAX_SALT;
        let expires = self.pace.wall(self.pace.ms()) / 1000 + TRIAL_EXPIRY_S;
        let (exchange, bps) = (self.info.exchange(), self.info.fee_bps);
        let order = build_order(&self.wallet, exchange, &self.token, amounts.maker, amounts.taker, bps, expires, salt);
        let (digest, signature) = self.wallet.sign_order(&order)?;
        // (its hash as the wallet gives it: "0x" and hex digits in small letters — what Predict's reads and events are matched by)
        Ok((Rc::new(market_body(&order, &signature, &digest, amounts.price_per_share, skip)), digest))
    }

    /// The events of one order so far.
    fn events(&self, order: &Obj) -> Value {
        json!(events_of(&self.feed.events.borrow(), order.sv("hash"), order.sv("id"), self.pace.wall(order.i("sent"))))
    }
}

/// One order out, and what came back: when it was handed over (ms of the trial), its round trip, its wait and its
/// connection, Predict's answer — taken ("ok"), refused, never sent, or not known ("lost": Predict may hold it).
async fn send(me: &Me, api: &PredictApi, protocol: Protocol, pace: &Pace, body: Rc<Vec<u8>>, hash: &str) -> Obj {
    // (judged again right before its bytes leave, as a rule order is: the switch, the pause, the stop)
    let gate: Gate = {
        let weak = Rc::downgrade(me);
        Rc::new(move || match weak.upgrade() {
            Some(me) => {
                me.try_borrow().map(|t| t.test_gate_for(TRIAL_NAME, "/trial")).unwrap_or_else(|_| "内部状态正忙，测试单不发了".into())
            }
            None => "服务正在停止，不再发单".into(),
        })
    };
    let sent = pace.ms();
    let answer = api.create_order(protocol, body, Some(gate)).await;
    let mut order = crate::obj! {
        "sent" => sent, "ms" => pace.ms() - sent, "hash" => hash, "id" => "", "queued" => 0, "connect" => Value::Null,
        "code" => "", "error" => "", "locked" => Value::Null, "locked_raw" => "", "limits" => "", "final" => "",
        "filled" => jf(0.0), "events" => json!([]),
    };
    match answer {
        Ok(created) => {
            order.insert("result".into(), json!("ok"));
            order.insert("id".into(), json!(created.order_id));
            order.insert("queued".into(), json!((created.queued_ms + 0.5) as i64));
            order.insert("connect".into(), json!(created.connect_ms.map(|ms| (ms + 0.5) as i64)));
            order.insert("limits".into(), json!(brief_error(&scrub(&created.limits), 120)));
            match stamp_ms(&created.removal_locked) {
                Some(at) => order.insert("locked".into(), json!(at - pace.wall(sent))),
                None => order.insert("locked_raw".into(), json!(brief_error(&scrub(&created.removal_locked), 40))),
            };
        }
        Err(e) => {
            let result = match sent_or_not(&e) {
                Placed::NotSent => "not_sent",
                Placed::Refused => "refused",
                Placed::Maybe => "lost",
            };
            order.insert("result".into(), json!(result));
            order.insert("code".into(), json!(e.code.clone()));
            order.insert("error".into(), json!(brief_error(&scrub(&clean(&e)), 160)));
        }
    }
    order
}

pub async fn word(api: &PredictApi, protocol: Protocol, hash: &str) -> Word {
    let mut word = Word { status: "查不到".into(), filled: 0.0, error: String::new(), fields: String::new(), id: String::new() };
    match api.order(protocol, "", hash).await {
        Ok(Some(row)) => {
            word.status = plain(&row.s("status").to_uppercase());
            word.filled = wei_units(row.get("amountFilled")).unwrap_or(0.0);
            word.fields = field_names(&row);
            word.id = row.get("id").filter(|v| truthy(v)).map(py_str).unwrap_or_default();
        }
        Ok(None) => {}
        Err(e) => {
            word.status = "失败".into();
            word.error = brief_error(&scrub(&clean(&e)), 60);
        }
    }
    word
}

/// One read of the account's orders of a status: is this order among them, where, of how many.
async fn listed(ctx: &Ctx, status: &str, order: &Obj) -> Value {
    let began = ctx.pace.ms();
    let answer = ctx.api.orders_list(ctx.info.protocol, status).await;
    let at = ctx.pace.ms();
    let mut out = crate::obj! {"at" => at - order.i("sent"), "status" => status, "ms" => at - began, "found" => false,
                               "index" => 0, "count" => 0, "error" => ""};
    match answer {
        Ok(rows) => {
            out.insert("count".into(), json!(rows.len()));
            if let Some(i) = rows.iter().position(|row| order_hash_of(&Value::Object(row.clone())) == order.sv("hash")) {
                out.insert("found".into(), json!(true));
                out.insert("index".into(), json!(i));
            }
        }
        Err(e) => {
            out.insert("error".into(), json!(brief_error(&scrub(&clean(&e)), 60)));
        }
    }
    Value::Object(out)
}

/// The key's budget waited for (a full burst in hand) before a step, ``at_most_s`` at the most: the step's orders and reads
/// then go out when it means them to, not when the pace lets them.
pub async fn budget_wait(api: &PredictApi, at_most_s: f64) {
    let began = mono();
    loop {
        let wait = {
            let mut p = api.pacer.borrow_mut();
            if p.per_min <= 0.0 {
                return;
            }
            p.refill();
            if p.tokens >= Pacer::BURST - 0.01 {
                return;
            }
            (Pacer::BURST - p.tokens) * 60.0 / p.per_min
        };
        let left = at_most_s - (mono() - began);
        if left <= 0.0 {
            return;
        }
        crate::sync::sleep(wait.min(left)).await;
    }
}

/// A read's word written onto the order — its status as its last word ("查不到" is one: Predict knows nothing of it), and when
/// Predict knows the order its fills and its id: whether it did.
pub fn read_into(order: &mut Obj, w: &Word) -> bool {
    if !w.error.is_empty() {
        return false;
    }
    order.insert("final".into(), json!(w.status));
    if w.status == "查不到" {
        return false;
    }
    order.insert("filled".into(), jf(w.filled));
    if order.sv("id").is_empty() {
        order.insert("id".into(), json!(w.id));
    }
    true
}

/// One order followed by its hash at TRIAL_READS_MS after it was handed over, until its word is final: the reads, and the
/// order's last word written onto it. With ``lists``, the account's open orders read once while it waits, and those of its
/// final word once it has one.
async fn follow(ctx: &Ctx, order: &mut Obj, lists: bool) -> (Vec<Value>, Vec<Value>, String) {
    let sent = order.i("sent");
    let (mut reads, mut list, mut fields) = (vec![], vec![], String::new());
    for (k, at) in TRIAL_READS_MS.iter().enumerate() {
        ctx.pace.until(sent + at).await;
        let w = word(&ctx.api, ctx.info.protocol, order.sv("hash")).await;
        reads.push(json!({"at": ctx.pace.ms() - sent, "status": w.status, "filled": jf(w.filled), "error": w.error}));
        if read_into(order, &w) {
            fields = w.fields;
        }
        if FINAL_STATUSES.contains(&order.sv("final")) {
            break;
        }
        if lists && k == 0 {
            list.push(listed(ctx, "OPEN", order).await);
        }
    }
    ctx.pace.until(sent + TRIAL_SETTLE_MS).await;
    let last = order.sv("final").to_string();
    // (the second protocol lists no order that closed without a fill)
    let listed_there = ctx.info.protocol == Protocol::Legacy || last == "FILLED";
    if lists && listed_there && FINAL_STATUSES.contains(&last.as_str()) {
        list.push(listed(ctx, &last, order).await);
    }
    (reads, list, fields)
}

/// The orders of a step not known to be over once the step is over (a market order never rests: there should be none),
/// withdrawn: what was done ("" when there was nothing to do), and whether any may still be on the book — one that was
/// withdrawn (it did rest), one the cancel's answer does not name, one with no id to withdraw it by. An order Predict says
/// there is nothing to withdraw of is not on the book.
async fn withdraw_open(ctx: &Ctx, orders: &[Obj]) -> (String, bool) {
    let open: Vec<&Obj> = orders.iter().filter(|o| matches!(o.sv("result"), "ok" | "lost") && !over(*o)).collect();
    if open.is_empty() {
        return (String::new(), false);
    }
    let ids: Vec<String> = open.iter().map(|o| o.s("id")).filter(|id| !id.is_empty()).collect();
    let head = format!("{} 张过了该取消的时间还没有结果", open.len());
    let tail = format!("没撤掉的签的是 {TRIAL_EXPIRY_S} 秒后过期");
    if ids.is_empty() {
        return (format!("{head}：没有订单号，撤不了（{tail}）"), true);
    }
    let nameless = open.len() - ids.len();
    let more = if nameless > 0 { format!("，另有 {nameless} 张没有订单号") } else { String::new() };
    match ctx.api.remove_orders(ctx.info.protocol, &ids).await {
        Ok((gone, noop)) => {
            let removed = ids.iter().filter(|id| gone.contains(id)).count();
            let nothing = ids.iter().filter(|id| !gone.contains(id) && noop.contains(id)).count();
            let unnamed = ids.len() - removed - nothing;
            (
                format!(
                    "{head}：去撤 {} 张，真撤掉 {removed} 张、Predict 说没有可撤的 {nothing} 张、没提到 {unnamed} 张{more}（{tail}）",
                    ids.len()
                ),
                removed > 0 || unnamed > 0 || nameless > 0,
            )
        }
        Err(e) => (format!("{head}：撤单失败，{}{more}（{tail}）", brief_error(&scrub(&clean(&e)), 60)), true),
    }
}

/// Whether a cent order took anything (it must not): its word, its fills, an event of a match.
pub fn matched(order: &Obj) -> bool {
    order.sv("final") == "FILLED"
        || order.f("filled") > 0.0
        || order
            .arr("events")
            .iter()
            .any(|e| e.sv("type").starts_with("orderTransaction") || e.sv("type") == "orderMarketMatchPlan")
}

/// Why a step stopped: its order could not be made.
fn unmade(e: String) -> String {
    format!("测试单做不出来（{e}）")
}

/// Why ten cent orders must not go now ("" when they may): the book read again, as before the first — a market that fell to
/// a cent since (half a minute is enough in a crash) would fill every one of them.
async fn book_moved(ctx: &Ctx) -> String {
    match ctx.api.orderbook(&ctx.info.market_id).await {
        Ok((_, asks)) => match asks.first().map(|l| crate::rules::dec_f64(l.0)) {
            Some(ask) if ask >= TRIAL_MIN_ASK => String::new(),
            Some(ask) => format!("盘口变了：涨的最低卖价降到 {}¢，离 {}¢ 的测试单太近", g(ask * 100.0), g(TRIAL_CENT * 100.0)),
            None => "盘口变了：上面没有卖单了".into(),
        },
        Err(e) => format!("发测试单前读不到盘口（{}）", brief_error(&scrub(&clean(&e)), 60)),
    }
}

/// Step A: one cent order, followed.
async fn step_one(ctx: &Ctx) -> Result<Obj, String> {
    budget_wait(&ctx.api, TRIAL_BUDGET_WAIT_S).await;
    let (body, hash) = ctx.order(TRIAL_CENT, TRIAL_SHARES, false).map_err(unmade)?;
    let mut order = send(&ctx.me, &ctx.api, ctx.info.protocol, &ctx.pace, body, &hash).await;
    let mut step = crate::obj! {"kind" => "one", "skip" => false, "reads" => json!([]), "lists" => json!([]), "fields" => "",
    "withdrawn" => "", "resting" => false};
    if matches!(order.sv("result"), "ok" | "lost") {
        let (reads, lists, fields) = follow(ctx, &mut order, true).await;
        order.insert("events".into(), ctx.events(&order));
        step.insert("reads".into(), json!(reads));
        step.insert("lists".into(), json!(lists));
        step.insert("fields".into(), json!(fields));
        let (withdrawn, resting) = withdraw_open(ctx, std::slice::from_ref(&order)).await;
        step.insert("withdrawn".into(), json!(withdrawn));
        step.insert("resting".into(), json!(resting));
    }
    step.insert("orders".into(), json!([order]));
    Ok(step)
}

/// Steps B and C: TRIAL_BURST cent orders TRIAL_GAP_MS apart, each its own request as it falls due; their last word read
/// TRIAL_SETTLE_MS after the last of them.
async fn step_burst(ctx: &Ctx, skip: bool) -> Result<Obj, String> {
    budget_wait(&ctx.api, TRIAL_BUDGET_WAIT_S).await;
    let moved = book_moved(ctx).await;
    if !moved.is_empty() {
        return Err(moved);
    }
    let begin = ctx.pace.ms();
    let slots: Rc<RefCell<Vec<Option<Obj>>>> = Rc::new(RefCell::new(vec![None; TRIAL_BURST]));
    let mut tasks = vec![];
    for k in 0..TRIAL_BURST {
        ctx.pace.until(begin + k as i64 * TRIAL_GAP_MS).await;
        let (body, hash) = ctx.order(TRIAL_CENT, TRIAL_SHARES, skip).map_err(unmade)?;
        let (me, api, pace, slots) = (ctx.me.clone(), ctx.api.clone(), ctx.pace.clone(), slots.clone());
        let protocol = ctx.info.protocol;
        tasks.extend(crate::sync::start_now(async move {
            let order = send(&me, &api, protocol, &pace, body, &hash).await;
            slots.borrow_mut()[k] = Some(order);
        }));
    }
    for task in tasks {
        let _ = task.await;
    }
    let mut orders: Vec<Obj> = slots.borrow_mut().drain(..).flatten().collect();
    let last = orders.iter().map(|o| o.i("sent")).max().unwrap_or(begin);
    ctx.pace.until(last + TRIAL_SETTLE_MS).await;
    for order in orders.iter_mut() {
        if !matches!(order.sv("result"), "ok" | "lost") {
            continue;
        }
        let w = word(&ctx.api, ctx.info.protocol, order.sv("hash")).await;
        read_into(order, &w);
        let events = ctx.events(order);
        order.insert("events".into(), events);
    }
    let (withdrawn, resting) = withdraw_open(ctx, &orders).await;
    Ok(crate::obj! {"kind" => "burst", "skip" => skip, "orders" => json!(orders), "withdrawn" => withdrawn, "resting" => resting})
}

/// Step D: one real purchase of about a dollar — a MARKET buy capped a little above the best ask — followed, and the price
/// it was executed at read from Predict's match records.
async fn step_buy(ctx: &Ctx) -> Result<Obj, String> {
    budget_wait(&ctx.api, TRIAL_BUDGET_WAIT_S).await;
    let mut step = crate::obj! {"kind" => "buy", "skip" => false, "error" => "", "reads" => json!([]), "lists" => json!([]),
                                "fields" => "", "withdrawn" => "", "resting" => false, "orders" => json!([]), "exec" => Value::Null,
                                "exec_reads" => 0, "exec_at" => Value::Null, "exec_error" => ""};
    let asks = match ctx.api.orderbook(&ctx.info.market_id).await {
        Ok((_, asks)) => asks,
        Err(e) => {
            step.insert("error".into(), json!(format!("读不到盘口（{}）", brief_error(&scrub(&clean(&e)), 60))));
            return Ok(step);
        }
    };
    let Some(ask) = asks.first().map(|l| (crate::rules::dec_f64(l.0) * 100.0 + 0.5) as i64) else {
        step.insert("error".into(), json!("盘口上没有卖单"));
        return Ok(step);
    };
    let cap = (ask + TRIAL_OVER_CENTS).min(TRIAL_TOP_CENTS);
    // (the fewest hundredths of a share that cost a dollar at the cap: Predict's least order)
    let hundredths = (10_000 + cap - 1) / cap;
    let shares = hundredths as f64 / 100.0;
    step.insert("cap".into(), json!(cap));
    step.insert("ask".into(), json!(ask));
    step.insert("shares".into(), jf(shares));
    let (body, hash) = ctx.order(cap as f64 / 100.0, shares, false).map_err(unmade)?;
    let mut order = send(&ctx.me, &ctx.api, ctx.info.protocol, &ctx.pace, body, &hash).await;
    if matches!(order.sv("result"), "ok" | "lost") {
        let (reads, _, fields) = follow(ctx, &mut order, false).await;
        order.insert("events".into(), ctx.events(&order));
        step.insert("reads".into(), json!(reads));
        step.insert("fields".into(), json!(fields));
        if matched(&order) {
            let mut at = ctx.pace.ms();
            for k in 0..TRIAL_MATCH_READS {
                if k > 0 {
                    at += TRIAL_MATCH_GAP_MS;
                    ctx.pace.until(at).await;
                }
                step.insert("exec_reads".into(), json!(k + 1));
                // (a read that failed is one read made, said with why: the next one is waited for)
                let rows = match ctx.api.matches(ctx.info.protocol, std::slice::from_ref(&hash)).await {
                    Ok((rows, _)) => {
                        step.insert("exec_error".into(), json!(""));
                        rows
                    }
                    Err(e) => {
                        step.insert("exec_error".into(), json!(brief_error(&scrub(&clean(&e)), 60)));
                        vec![]
                    }
                };
                let exec = order_execution(&rows, &hash);
                if exec.shares > 0.0 {
                    step.insert(
                        "exec".into(),
                        json!({"shares": jf(exec.shares), "value": jf(exec.value), "fee_shares": jf(exec.fee_shares),
                               "fee_usdt": jf(exec.fee_usdt)}),
                    );
                    step.insert("exec_at".into(), json!(ctx.pace.ms() - order.i("sent")));
                    break;
                }
            }
            // (the later events — its settlement — are in by now)
            order.insert("events".into(), ctx.events(&order));
        }
        let (withdrawn, resting) = withdraw_open(ctx, std::slice::from_ref(&order)).await;
        step.insert("withdrawn".into(), json!(withdrawn));
        step.insert("resting".into(), json!(resting));
    }
    step.insert("orders".into(), json!([order]));
    Ok(step)
}

/// The last trial's report once more (its record is kept KEEP_DAYS days) — for a result that never arrived: the connection it
/// was asked over was cut on the way. It reads and sends nothing: told whatever the taker is doing. A trial cut short (the
/// service stopped in the middle of it) kept no report: what it had found by then is told, and that it was cut short.
fn last_trial(me: &Me) -> String {
    let t = me.borrow();
    if t.trialing {
        return format!("⏳ {TRIAL_NAME}正在进行，等它的结果");
    }
    let Some((_, found)) = t.store.items("trial:").max_by_key(|(key, v)| (v.i("at"), (*key).clone())) else {
        return format!("还没有做过{TRIAL_NAME}（结果保留 {KEEP_DAYS} 天）：发 /trial 做一次");
    };
    let mut lines: Vec<String> = found.arr("lines").iter().map(py_str).collect();
    if lines.is_empty() {
        lines = trial_report(found);
        lines.push("⚠️ 这一次没做完就中断了（服务中途停了或重启了）：上面是当时已经查到的部分".into());
    }
    lines.join("\n")
}

/// /trial, /trial buy, /trial last. Never in a race or within SPEED_CLEAR_MS of one (the key's budget and the balance are the
/// race's); one at a time, and not beside the order test or the speed test.
pub async fn trial(me: &Me, args: &str) -> String {
    let buy = match args.trim().to_lowercase().as_str() {
        "" => false,
        "buy" => true,
        "last" => return last_trial(me),
        _ => return TRIAL_USAGE.into(),
    };
    {
        let t = me.borrow();
        if let Some(ms) = t.busy_in(t.now()).filter(|ms| *ms < SPEED_CLEAR_MS) {
            return if ms <= 0 {
                format!("⏳ 正在抢单时段：不做{TRIAL_NAME}（它要用这把 Key 的额度和账户的余额），过了再发 /trial")
            } else {
                format!(
                    "⏳ {} 分钟后就是抢单时段：不做{TRIAL_NAME}（它要用这把 Key 的额度和账户的余额），过了再发 /trial",
                    ms / 60_000 + 1
                )
            };
        }
        if t.stop.is_set() {
            return format!("⏳ 服务正在停止：不做{TRIAL_NAME}");
        }
        let left = t.api.key_cooling(0).max(t.cooling());
        if left > 0.0 {
            return format!("⏳ 这把 Key 正在限流冷却（还要 {} 秒）：不做{TRIAL_NAME}，过了再发 /trial", left as u64 + 1);
        }
        if t.testing {
            return format!("⏳ 挂单测试正在进行：等它做完再发 /trial（{TRIAL_NAME}这次没做）");
        }
        if t.speeding {
            return format!("⏳ 测速正在进行：等它做完再发 /trial（{TRIAL_NAME}这次没做）");
        }
    }
    if std::mem::replace(&mut me.borrow_mut().trialing, true) {
        return format!("⏳ {TRIAL_NAME}正在进行，等它的结果（同一时间只做一次）");
    }
    let _done = TrialUnderWay(me.clone());
    run_trial(me, buy).await
}

/// The wallet's events, let go of however the trial ends.
struct FeedOpen(Rc<WalletFeed>);

impl Drop for FeedOpen {
    fn drop(&mut self) {
        self.0.close();
    }
}

/// The trial's mark, taken off however it ends.
struct TrialUnderWay(Me);

impl Drop for TrialUnderWay {
    fn drop(&mut self) {
        if let Ok(mut t) = self.0.try_borrow_mut() {
            t.trialing = false;
        }
    }
}

async fn run_trial(me: &Me, buy: bool) -> String {
    let (now, wallet, api, stream, fee, clock, feed_wait) = {
        let t = me.borrow();
        (t.now(), t.wallet.clone(), t.api.clone(), t.stream.clone(), t.config.fee_bps, t.clock.clone(), t.feed_wait_s)
    };
    let Some(wallet) = wallet else { return format!("❌ 没有设置 PREDICT_PRIVATE_KEY，做不了{TRIAL_NAME}") };
    // its orders are real ones: the deploy's hard switch and the pause hold them as they hold every order
    let why = me.borrow().test_gate_for(TRIAL_NAME, "/trial");
    if !why.is_empty() {
        return format!("❌ {TRIAL_NAME}没做：{why}");
    }
    let left = 900_000 - now % 900_000;
    if left < TRIAL_MIN_LEFT_MS {
        return format!(
            "⏳ 这一场 BTC 15 分钟只剩 {} 秒：{TRIAL_NAME}要在一场里做完，下一场开始后再发 /trial",
            left / 1000
        );
    }
    if let Err(e) = api.ensure_auth().await {
        return format!("❌ Predict 登录失败：{}", clean(&e));
    }
    let slug = format!("btc-updown-15m-{}", (now - now % 900_000) / 1000);
    let mut market = match api.category_market(&slug).await {
        Ok(Some(found)) => found,
        Ok(None) => return "❌ 找不到正在进行的 BTC 15 分钟市场，稍后再发 /trial".into(),
        Err(e) => return format!("❌ 读不到 BTC 15 分钟市场：{}", clean(&e)),
    };
    if crate::predict::protocol_of(&market).is_none() {
        return format!("❌ {TRIAL_NAME}没做：BTC 15 分钟{UNKNOWN_PROTOCOL}");
    }
    match api.market(&market.s("id"), false).await {
        Ok(details) => {
            for (k, v) in details {
                market.insert(k, v);
            }
        }
        Err(e) => return format!("❌ 读不到这个市场的详情：{}", clean(&e)),
    }
    if market.s("tradingStatus").to_uppercase() != "OPEN" {
        return format!("❌ 这个市场的撮合没开启（{}），稍后再发 /trial", plain(&market.s("tradingStatus")));
    }
    // (the book read below is quoted for the first outcome: Up's only when Up is listed first)
    if !book_up_first(&market) {
        return format!("❌ 这个市场把“跌”列在第一个结果：盘口方向未确认，不做{TRIAL_NAME}");
    }
    let info = parse_market(&market, fee);
    let (outcome, assumed) = outcome_for_side("up", &info.outcomes);
    let (Some(outcome), true) = (outcome, assumed.is_empty()) else {
        return "❌ 认不出这个市场里“涨”的代币".into();
    };
    let (bids, asks) = match api.orderbook(&info.market_id).await {
        Ok(book) => book,
        Err(e) => return format!("❌ 读不到盘口：{}", clean(&e)),
    };
    let Some(ask) = asks.first().map(|l| crate::rules::dec_f64(l.0)) else {
        return "❌ 盘口上没有卖单：等有卖单时再发 /trial".into();
    };
    if ask < TRIAL_MIN_ASK {
        return format!(
            "❌ 涨的最低卖价只有 {}¢：{}¢ 的测试单离它太近，下一场再发 /trial",
            g(ask * 100.0),
            g(TRIAL_CENT * 100.0)
        );
    }
    let need = info.most(if buy { TRIAL_BUY_USD } else { TRIAL_USD });
    if info.protocol == Protocol::Predict {
        // (its exchange is approved for once, by hand: not yet, and every order would be refused for that alone)
        let read = super::flow::read_allowance(me, info.exchange()).await;
        if read.is_ok_and(|(_, amount)| amount < to_wei(need)) {
            return format!("❌ {TRIAL_NAME}没做：{}", super::look::approval_word(info.exchange()));
        }
    }
    // (the balance is kept read while trading is on; paper and off read none: read now, an old one again)
    let stale = {
        let t = me.borrow();
        t.settings.mode != "on" && (t.usdt.is_none() || super::flow::balance_due(&t, t.now(), BALANCE_IDLE_MS))
    };
    if stale {
        super::flow::refresh_balance(me).await;
    }
    let usd = match me.borrow().usd(None) {
        Some(usd) => usd,
        None => return "❌ 还没读到账户余额，稍后再发 /trial".into(),
    };
    if usd < need {
        return format!("❌ 可用余额 ${usd:.2}：{TRIAL_NAME}至少要 ${need:.2}（每张测试单 $1）");
    }
    let feed = stream.wallet_feed(&api.jwt.borrow());
    // (however the trial ends: the connection of its events is never left open)
    let open = FeedOpen(feed.clone());
    feed.ready(feed_wait).await;
    let pace = Rc::new(Pace::new(clock));
    let name = if market.t("question") {
        market.s("question")
    } else if market.t("title") {
        market.s("title")
    } else {
        slug.clone()
    };
    let at = pace.wall(0);
    let ctx = Ctx {
        me: me.clone(),
        api: api.clone(),
        wallet,
        pace: pace.clone(),
        feed: feed.clone(),
        info,
        token: outcome.token.clone(),
        at,
        signed: Cell::new(0),
    };
    let feed_state = feed.state.borrow().clone();
    let mut found = crate::obj! {
        "at" => at, "version" => super::control::version(), "buy" => buy, "stopped" => "",
        "feed" => if feed_state.is_empty() { format!("{} 秒内没订阅上", g(feed_wait)) } else { brief_error(&scrub(&feed_state), 80) },
        "market" => json!({
            "name": brief_error(&scrub(&name), 80), "id": plain(&ctx.info.market_id), "left_s": (900_000 - at % 900_000) / 1000,
            "bid": bids.first().map(|l| jf(crate::rules::dec_f64(l.0) * 100.0)), "ask": jf(ask * 100.0),
            "bump": delay_fields(&market).iter().map(|f| brief_error(&scrub(f), 60)).collect::<Vec<_>>(), "usd": jf(usd),
        }),
    };
    let mut steps: Vec<Value> = vec![];
    let key = format!("trial:{at}");
    let mut stopped = String::new();
    let plan: &[&str] = if buy { &["one", "burst", "skip", "buy"] } else { &["one", "burst", "skip"] };
    for (k, what) in plan.iter().enumerate() {
        let step = match *what {
            "one" => step_one(&ctx).await,
            "burst" => step_burst(&ctx, false).await,
            "skip" => step_burst(&ctx, true).await,
            _ => step_buy(&ctx).await,
        };
        let mut step = match step {
            Ok(step) => step,
            Err(e) => {
                stopped = e;
                break;
            }
        };
        if ctx.info.protocol == Protocol::Predict {
            let cap = if step.sv("kind") == "buy" { step.f("cap") / 100.0 } else { TRIAL_CENT };
            step.insert("most".into(), jf(ctx.info.most(cap))); // (what a share may cost with Predict's fee on top)
        }
        let orders: Vec<Obj> = step.arr("orders").iter().filter_map(|o| o.as_object().cloned()).collect();
        let one = step.sv("kind") == "one";
        let resting = step.t("resting");
        steps.push(Value::Object(step));
        // (what is found so far is on the disk before the next step: a stop in between loses none of it)
        found.insert("steps".into(), json!(steps));
        me.borrow_mut().keep_test(&key, &found);
        if k + 1 == plan.len() {
            break; // (nothing is left to do: nothing to stop)
        }
        if orders.iter().any(matched) {
            // (a cent order's: the purchase is the last step)
            stopped = format!("{}¢ 的测试单成交了", g(TRIAL_CENT * 100.0));
        } else if resting {
            stopped = "有测试单可能还挂在盘口上".into();
        } else if one && orders.iter().any(|o| o.sv("result") != "ok") {
            stopped = match orders.first().map(|o| o.sv("result")).unwrap_or("") {
                "refused" => "单张这一步 Predict 没有收下",
                "not_sent" => "单张这一步的单没发出",
                _ => "单张这一步的应答没收到",
            }
            .into();
        } else {
            let why = me.borrow().test_gate_for(TRIAL_NAME, "/trial");
            if !why.is_empty() {
                stopped = why;
            }
        }
        if !stopped.is_empty() {
            break;
        }
    }
    drop(open);
    if steps.iter().any(|s| s.arr("orders").iter().filter_map(Value::as_object).any(matched)) {
        me.borrow_mut().balance_ms = 0; // (the balance read again at once: the trial spent some of it)
    }
    found.insert("steps".into(), json!(steps));
    found.insert("stopped".into(), json!(stopped));
    let lines = trial_report(&Value::Object(found.clone()));
    found.insert("lines".into(), json!(lines));
    me.borrow_mut().keep_test(&key, &found);
    lines.join("\n")
}

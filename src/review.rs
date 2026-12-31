//! The review page's numbers (复盘): each rule's totals, the real and the paper apart, what the watches saw, what was bought in
//! the windows' course, the races, the orders against the clock, the last windows, the result day by day with its running
//! total, and the records as CSV.
use crate::clock::day_spans_text;
use crate::config::RuleSettings;
use crate::rules::{
    RULES, Recs, Rows, avg_price, cost, course_part, course_stats, filled, live_price_of, live_rule, market_name, name_in_force,
    order_cost, order_fee, order_net, order_protocol, orders, races_first, rule_of, speed_stats, watch_stats,
};
use crate::util::{DAY_MS, DUST, Obj, Py, bj, day_of, jf, py_str, round_to};
use crate::wallet::Protocol;
use serde_json::{Value, json};
use std::borrow::Cow;
use std::collections::{BTreeMap, HashMap};

pub fn since_of(now_ms: i64, days: i64) -> i64 {
    if days != 0 { now_ms - days * DAY_MS } else { 0 }
}

/// Everything the review page shows for the last ``days`` days (0 = all), the windows counted by their start. Worked out where
/// the orders go out: the records are looked through by reference, each rule's own ones only for its rows.
pub fn review(recs: &Recs, settings: &RuleSettings, now_ms: i64, days: i64) -> Value {
    let since = since_of(now_ms, days);
    let mine: Vec<&Obj> = recs.values().filter(|r| r.i("start_ms") >= since).collect();
    let mut by_rule: HashMap<(&str, &str), Vec<&Obj>> = HashMap::new();
    let mut stocks: Vec<&Obj> = vec![];
    for &r in &mine {
        by_rule.entry((r.sv("rule"), r.sv("mode"))).or_default().push(r);
        if r.sv("rule").starts_with("stock_") {
            stocks.push(r);
        }
    }
    let mut rows = vec![];
    // (the US stock rules after the others, the twelve symbols' windows together)
    for rule in RULES.iter().filter(|r| !r.stock()) {
        // (the mode the rule buys in now — as Taker::mode_of has it —: its row is there with nothing bought yet. A service
        // that only records, or is off, has no "real orders" row of a rule that bought nothing)
        let mode_now = if settings.mode == "on" && settings.paper_rule(rule.key) { "paper" } else { settings.mode.as_str() };
        // (a follow rule buys either side: a row for each — the page shows a row's side —, the records of the one side in it)
        let sides: &[&str] = if rule.follow { &["up", "down"] } else { &[rule.side] };
        for mode in ["on", "paper"] {
            for &side in sides {
                let own = by_rule.get(&(rule.key, mode)).map(Vec::as_slice).unwrap_or(&[]);
                let own: Vec<&Obj> = own.iter().copied().filter(|r| !rule.follow || r.sv("side") == side).collect();
                let bought: Vec<&Obj> = own.iter().copied().filter(|r| filled(r) > DUST).collect();
                let stats = watch_stats(&own, rule.key, mode, since, settings.top_price(rule.key));
                if bought.is_empty()
                    && stats.i("watched") == 0
                    && (mode != mode_now || !(live_rule(settings, rule) || live_price_of(settings, rule) != 0))
                {
                    continue;
                }
                rows.push(rule_row(
                    json!({
                        "rule": rule.key, "name": name_in_force(settings, rule, now_ms), "side": side, "market": rule.market,
                        "cents": if live_rule(settings, rule) { settings.top_price(rule.key) } else { 0 }, "when": rule.when,
                        "live_cents": live_price_of(settings, rule), "course": Value::Object(course_stats(&own, rule.key, mode, since)),
                        "mode": mode, "watch": Value::Object(stats),
                    }),
                    &bought,
                ));
            }
        }
    }
    let stock = &settings.stock;
    for mode in ["on", "paper"] {
        for side in ["up", "down"] {
            let ours = |r: &&Obj| r.sv("mode") == mode && r.sv("side") == side && filled(r) > DUST;
            let bought: Vec<&Obj> = stocks.iter().copied().filter(ours).collect();
            if bought.is_empty() {
                continue;
            }
            rows.push(rule_row(
                json!({
                    "rule": "stock", "name": "美股 15 分钟", "side": side, "market": "stock",
                    "cents": if stock.mode != "off" && stock.takes(side) { stock.cents } else { 0 },
                    "when": format!("只做{}；{}", stock.hours_text(), crate::rules::STOCK_WHEN),
                    "live_cents": 0, "course": Value::Object(course_stats(&mine, "stock", mode, since)),
                    "mode": mode, "watch": Value::Object(watch_stats(&mine, "stock", mode, since, 0)),
                }),
                &bought,
            ));
        }
    }
    let mut last: Vec<&Obj> = mine.iter().copied().filter(|r| filled(r) > DUST).collect();
    last.sort_by_key(|r| -r.i("start_ms"));
    last.truncate(100);
    let mut race_rows: Vec<Value> = races_first(&mine, "on", since, 80).into_iter().map(Value::Object).collect();
    race_rows.extend(races_first(&mine, "paper", since, 40).into_iter().map(Value::Object));
    let markets: serde_json::Map<String, Value> = ["gold", "oil"]
        .iter()
        .map(|m| (m.to_string(), json!({"on": settings.on(m), "shares": settings.shares_of(m), "name": market_name(m)})))
        .collect();
    json!({
        "mode": settings.mode, "days": days, "since_ms": since, "markets": markets,
        "max_day_usd": jf(settings.max_day_usd), "fast": day_spans_text(&settings.fast), "lead_minutes": settings.lead_minutes,
        "totals": {"on": totals(&mine, "on"), "paper": totals(&mine, "paper")},
        "rules": rows, "speed": speed_stats(&mine, since).map(Value::Object).unwrap_or(Value::Null),
        "races": race_rows,
        "daily": {"on": daily(&mine, "on"), "paper": daily(&mine, "paper")},
        "recent": last.iter().map(|r| json!({
            "slug": r.get("slug"), "rule": r.get("rule"), "name": rule_of(&r.s("rule")).unwrap_or(&RULES[0]).name,
            "window": r.get("name"), "start_ms": r.get("start_ms"), "side": r.get("side"), "mode": r.get("mode"),
            "shares": jf(round_to(filled(r), 4)), "avg": jf(round_to(avg_price(r), 4)), "cost": jf(round_to(cost(r), 4)),
            "live": jf(round_to(course_part(r).0, 4)), "result": r.s("result"), "pnl": r.get("pnl").cloned().unwrap_or(Value::Null),
        })).collect::<Vec<_>>(),
    })
}

/// A rule's row with what the windows ``bought`` in it came to.
fn rule_row(mut row: Value, bought: &[&Obj]) -> Value {
    let done: Vec<&Obj> = bought.iter().copied().filter(|r| !r.none("pnl")).collect();
    row["windows"] = json!(bought.len());
    row["shares"] = jf(round_to(bought.iter().map(|r| filled(r)).sum(), 4));
    row["cost"] = jf(round_to(bought.iter().map(|r| cost(r)).sum(), 4));
    row["settled"] = json!(done.len());
    row["wins"] = json!(done.iter().filter(|r| r.f("pnl") > DUST).count());
    row["losses"] = json!(done.iter().filter(|r| r.f("pnl") < -DUST).count());
    row["pnl"] = jf(round_to(done.iter().map(|r| r.f("pnl")).sum(), 4));
    row["open"] = json!(bought.len() - done.len());
    row
}

/// One mode's windows bought, shares, cost, settled P&L, wins and losses, and the windows still to settle.
pub fn totals(recs: &impl Rows, mode: &str) -> Value {
    let bought: Vec<&Obj> = recs.rows().filter(|r| r.sv("mode") == mode && filled(r) > DUST).collect();
    let done: Vec<&Obj> = bought.iter().copied().filter(|r| !r.none("pnl")).collect();
    let spent: f64 = done.iter().map(|r| cost(r)).sum();
    let pnl: f64 = done.iter().map(|r| r.f("pnl")).sum();
    json!({
        "windows": bought.len(), "shares": jf(round_to(bought.iter().map(|r| filled(r)).sum(), 4)),
        "cost": jf(round_to(bought.iter().map(|r| cost(r)).sum(), 4)), "settled": done.len(),
        "wins": done.iter().filter(|r| r.f("pnl") > DUST).count(), "losses": done.iter().filter(|r| r.f("pnl") < -DUST).count(),
        "pnl": jf(round_to(pnl, 4)), "roi": if spent > DUST { jf(round_to(pnl / spent, 4)) } else { Value::Null },
        "open": bought.len() - done.len(),
    })
}

/// The settled windows day by day (the Beijing date of their start), the oldest first, with the running total.
pub fn daily(recs: &impl Rows, mode: &str) -> Value {
    #[derive(Default)]
    struct Day {
        windows: i64,
        wins: i64,
        losses: i64,
        shares: f64,
        cost: f64,
        pnl: f64,
    }
    let mut days: BTreeMap<String, Day> = BTreeMap::new();
    for r in recs.rows() {
        if r.sv("mode") != mode || filled(r) <= DUST || r.none("pnl") {
            continue;
        }
        let d = days.entry(day_of(r.i("start_ms"))).or_default();
        let pnl = r.f("pnl");
        d.windows += 1;
        d.wins += (pnl > DUST) as i64;
        d.losses += (pnl < -DUST) as i64;
        d.shares += filled(r);
        d.cost += cost(r);
        d.pnl += pnl;
    }
    let mut run = 0.0;
    Value::Array(
        days.into_iter()
            .map(|(day, d)| {
                run += d.pnl;
                json!({"day": day, "windows": d.windows, "wins": d.wins, "losses": d.losses, "shares": jf(round_to(d.shares, 4)),
                       "cost": jf(round_to(d.cost, 4)), "pnl": jf(round_to(d.pnl, 4)), "cum": jf(round_to(run, 4))})
            })
            .collect(),
    )
}

/// A record's word for a cell (Py::s), copied only where it is no string.
fn word<'a>(o: &'a Obj, key: &str) -> Cow<'a, str> {
    match o.get(key) {
        Some(Value::String(text)) => Cow::Borrowed(text),
        Some(v) if crate::util::truthy(v) => Cow::Owned(py_str(v)),
        _ => Cow::Borrowed(""),
    }
}

/// An order's filled shares as the export writes them: the figure kept — and one kept a digit off its decimals as those
/// decimals (58.99999999999999 for 59, 40.699999999999996 for 40.7: what the floats made of Predict's figure before
/// 2026-12-24, predict::order_fill; the record itself is left as it is). Only a figure the floats' own error could have
/// moved (theirs is two parts in 10^16 at the most: twice that is allowed) from one of six decimal places at the most, and
/// under a hundred thousand shares, where a float still tells such a figure from its neighbours: any other is written as
/// it stands.
fn filled_word(o: &Obj) -> Cow<'_, str> {
    let x = o.f("filled");
    if x.is_finite() && x.abs() < 1e5 {
        let near = (x * 1e6).round() / 1e6;
        if near != x && (near - x).abs() <= 4.0 * f64::EPSILON * x.abs() {
            return Cow::Owned(py_str(&jf(near)));
        }
    }
    word(o, "filled")
}

/// util::g() of ``x`` rounded to four places: under a hundred — six figures at the most — the rounding alone writes it.
fn four_places(x: f64) -> String {
    if x.abs() >= 99.9999 || !x.is_finite() {
        return crate::util::g(round_to(x, 4));
    }
    let mut text = format!("{x:.4}");
    let kept = text.trim_end_matches('0').trim_end_matches('.').len();
    text.truncate(kept);
    text
}

/// Every order of every window, one line each (the paper ones too), for a spreadsheet.
pub fn records_csv(recs: &Recs) -> String {
    csv_of(recs, usize::MAX)
}

/// The CSV's columns up to the window's P&L: those the Python version writes too. The ones after them — what each order's
/// fills cost, whichever protocol it was placed on; how much of its wait was for a pre-sent order's fate — are this
/// version's alone, and come last: a column keeps its place.
#[cfg(test)]
pub const CSV_SHARED: usize = 19;

/// records_csv(), the first ``columns`` columns of it.
pub fn csv_of(recs: &Recs, columns: usize) -> String {
    let mut out = String::new();
    // (each cell straight into the file's text: it is made on the thread the orders go out on)
    let mut row = |cells: &[Cow<str>]| {
        for (i, cell) in cells.iter().take(columns).enumerate() {
            if i > 0 {
                out.push(',');
            }
            if cell.contains([',', '"', '\n', '\r']) {
                out.push('"');
                out.push_str(&cell.replace('"', "\"\""));
                out.push('"');
            } else {
                out.push_str(cell);
            }
        }
        out.push_str("\r\n");
    };
    row(&[
        "开场（北京）",
        "场次",
        "规则",
        "模式",
        "买",
        "订单哈希",
        "状态",
        "限价",
        "份数",
        "成交",
        "均价",
        "手续费 bps",
        "盘中",
        "下单时刻（北京）",
        "推送延迟 ms",
        "到达→发出 ms",
        "往返 ms",
        "结果",
        "这一场盈亏",
        "协议",
        "手续费（份）",
        "手续费 USDT",
        "成交额 USDT",
        "实际花费 USDT",
        "到手份数",
        "成交价已核对",
        "其中等预发单的结果 ms",
    ]
    .map(Cow::Borrowed));
    let mut all: Vec<&Obj> = recs.values().collect();
    all.sort_by_key(|r| r.i("start_ms"));
    for r in all {
        let start = bj(r.i("start_ms"), true);
        let name = if r.t("name") { word(r, "name") } else { word(r, "slug") };
        let rule = rule_of(r.sv("rule")).map_or_else(|| word(r, "rule"), |x| Cow::Borrowed(x.name));
        let mode = if r.sv("mode") == "on" { "真实" } else { "只记录" };
        let side = if r.sv("side") == "up" { "涨" } else { "跌" };
        let list: Vec<&Obj> = orders(r).collect();
        // the window's P&L once, on its first order with a fill (else its first): the column summed counts each window once
        let carrier = list.iter().position(|o| o.f("filled") > crate::util::DUST).unwrap_or(0);
        for (i, o) in list.into_iter().enumerate() {
            let blank = Cow::Borrowed("");
            let pair = |a: &str, b: &str| if o.t(a) && o.t(b) { (o.i(a) - o.i(b)).to_string().into() } else { Cow::Borrowed("") };
            // (of its fills: the first protocol takes its fee out of the shares, the second in USDT on top of the price)
            let took = o.f("filled") > DUST;
            let of_fills = |x: f64| if took { four_places(x).into() } else { Cow::Borrowed("") };
            let (net, fee, cost) = if took { (order_net(o), order_fee(o), order_cost(o)) } else { (0.0, 0.0, 0.0) };
            row(&[
                Cow::Borrowed(start.as_str()),
                Cow::Borrowed(name.as_ref()),
                Cow::Borrowed(rule.as_ref()),
                mode.into(),
                side.into(),
                word(o, "hash"),
                word(o, "state"),
                word(o, "limit"),
                word(o, "shares"),
                if o.t("filled") { filled_word(o) } else { "0".into() },
                word(o, "avg"),
                if o.none("fee_bps") { blank.clone() } else { py_str(&o["fee_bps"]).into() },
                if o.t("live") { "是".into() } else { blank.clone() },
                if o.t("at") { bj(o.i("at"), true).into() } else { blank.clone() },
                pair("seen_wall", "book_ts"),
                pair("sent_wall", "seen_wall"),
                pair("answered_wall", "sent_wall"),
                word(r, "result"),
                if i != carrier || r.none("pnl") { blank.clone() } else { py_str(&r["pnl"]).into() },
                if order_protocol(o) == Protocol::Predict { "新协议".into() } else { "旧协议".into() },
                of_fills(o.f("filled") - net),
                of_fills(fee),
                of_fills(cost - fee),
                of_fills(cost),
                of_fills(net),
                // (by Predict's match events, which alone say what the fills cost: nothing to check of one recorded only)
                if !took || o.t("paper") { blank.clone() } else { if o.is_true("avg_stated") { "是" } else { "否" }.into() },
                // (of "到达→发出 ms": held back, its book in hand, until Predict's word of a pre-sent order left it shares)
                if o.t("freed_wall") && o.i("freed_wall") >= o.i("seen_wall") { pair("freed_wall", "seen_wall") } else { blank },
            ]);
        }
    }
    out
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn days_and_csv() {
        let mut recs = Recs::new();
        let rec: Obj = serde_json::from_value(json!({"slug": "xau-updown-15m-1", "rule": "gold_shut", "mode": "on", "side": "up",
            "name": "黄金 15分涨跌 06:00–06:15", "start_ms": 1_763_500_000_000i64, "pnl": 4.5, "result": "up",
            "orders": [{"hash": "0xab", "state": "final", "shares": 10.0, "filled": 10.0, "limit": 0.55, "avg": 0.55, "fee_bps": 200,
                        "at": 1_763_499_000_000i64, "book_ts": 100, "seen_wall": 150, "sent_wall": 152, "answered_wall": 180}]})).unwrap();
        recs.insert("xau-updown-15m-1".into(), rec);
        let d = daily(&recs, "on");
        assert_eq!(d[0]["windows"], 1);
        assert_eq!(d[0]["cum"], 4.5);
        let t = totals(&recs, "on");
        assert_eq!(t["wins"], 1);
        let csv = records_csv(&recs);
        assert!(csv.contains(",0xab,final,0.55,10.0,10.0,0.55,200,,"), "{csv}");
        // (its last cell: no wait for a pre-sent order's fate — empty)
        assert!(csv.contains(",50,2,28,up,4.5,旧协议,0.1636,0,5.5,5.5,9.8364,否,\r\n"), "{csv}");
        // a window of three orders (one never sent, two filled): its P&L on one line — the column summed counts it once
        let rec: Obj = serde_json::from_value(json!({"slug": "w2", "rule": "gold_shut", "mode": "on", "side": "up",
            "start_ms": 1_763_600_000_000i64, "pnl": 10.5, "result": "up",
            "orders": [{"hash": "0x1", "state": "not_sent", "shares": 50.0, "limit": 0.58},
                       {"hash": "0x2", "state": "final", "shares": 20.0, "filled": 20.0, "limit": 0.58, "avg": 0.55},
                       {"hash": "0x3", "state": "final", "shares": 30.0, "filled": 30.0, "limit": 0.58, "avg": 0.56}]})).unwrap();
        recs.insert("w2".into(), rec);
        let csv = records_csv(&recs);
        let heads: Vec<&str> = csv.split("\r\n").next().unwrap().split(',').collect();
        assert_eq!(heads.iter().position(|h| *h == "这一场盈亏"), Some(CSV_SHARED - 1));
        let cells: Vec<Vec<&str>> = csv.split("\r\n").filter(|l| l.contains(",w2,")).map(|l| l.split(',').collect()).collect();
        let pnl: Vec<&str> = cells.iter().map(|c| c[CSV_SHARED - 1]).collect();
        assert_eq!(pnl, vec!["", "10.5", ""], "{csv}");
        assert!(cells.iter().all(|c| c.len() == heads.len()), "{csv}");
    }

    /// A word with a comma, a quote or a line's end in it stays one cell; an order's own words that are none stay empty.
    #[test]
    fn a_word_the_csv_would_split_is_quoted() {
        let mut recs = Recs::new();
        for (k, (name, cell)) in [("gold, 06:15", "\"gold, 06:15\""), ("the \"last\"", "\"the \"\"last\"\"\""), ("a\nb", "\"a\nb\""), ("a\rb", "\"a\rb\""), ("黄金", "黄金")]
            .into_iter()
            .enumerate()
        {
            recs.clear();
            let rec = json!({"slug": format!("w{k}"), "name": name, "rule": "no_such_rule", "mode": "paper", "side": "down", "start_ms": 1_763_500_000_000i64,
                "orders": [{"hash": Value::Null, "state": "open", "limit": "0.58", "shares": 40, "live": true}]});
            recs.insert(format!("w{k}"), rec.as_object().cloned().unwrap());
            let csv = records_csv(&recs);
            let want = format!(",{cell},no_such_rule,只记录,跌,,open,0.58,40,0,,,是,,,,,,,旧协议,,,,,,,\r\n");
            assert!(csv.ends_with(&want), "{csv}");
        }
    }

    /// The short way of writing a number of four places is the long one's, on both sides of the line between them too.
    #[test]
    fn a_number_of_four_places_is_written_as_g_writes_it() {
        let same = |x: f64| assert_eq!(four_places(x), crate::util::g(round_to(x, 4)), "{x}");
        for k in 0..60_000i64 {
            same(k as f64 * 0.00305);
            same(-k as f64 * 0.0017);
            same(k as f64 / 16.0 + 0.00005);
            same(k as f64 * 1e-7);
        }
        for x in [0.0, -0.0, -1e-9, 99.99985, 99.9999, 99.99995, 100.0, 100.00005, 1234.56789, 999_999.95, 1.5e9, f64::NAN, f64::INFINITY] {
            same(x);
        }
        assert_eq!([four_places(40.0), four_places(0.1), four_places(33.33334), four_places(337.4452)], ["40", "0.1", "33.3333", "337.445"]);
    }

    /// What an order cost, on either protocol: the fee where each takes it, the shares held, whether Predict's match events have
    /// confirmed the price.
    #[test]
    fn the_csv_says_what_each_order_cost_on_its_own_protocol() {
        let order = |hash: &str, extra: Value| {
            let mut o = json!({"hash": hash, "state": "final", "shares": 100.0, "filled": 100.0, "limit": 0.6, "avg": 0.5, "fee_bps": 200});
            for (k, v) in extra.as_object().unwrap() {
                o[k] = v.clone();
            }
            o
        };
        let mut recs = Recs::new();
        let rec: Obj = serde_json::from_value(json!({"slug": "w", "rule": "gold_shut", "mode": "on", "side": "up", "start_ms": 1_763_500_000_000i64,
            "orders": [
                order("0xold", json!({"avg_stated": true, "fee": 1.9})),
                order("0xnew", json!({"protocol": Protocol::Predict.name(), "fee_exp": 1, "avg_stated": true, "fee_usdt": 0.47})),
                order("0xrate", json!({"protocol": Protocol::Predict.name(), "fee_exp": 1})),
                order("0xnone", json!({"filled": 0.0, "avg": 0.0, "protocol": Protocol::Predict.name()})),
                order("0xpaper", json!({"paper": true}))]})).unwrap();
        recs.insert("w".into(), rec);
        let csv = records_csv(&recs);
        let of = |hash: &str| -> Vec<String> {
            let line = csv.split("\r\n").find(|l| l.contains(hash)).unwrap();
            line.split(',').skip(CSV_SHARED).map(str::to_string).collect()
        };
        assert_eq!(of("0xold"), ["旧协议", "1.9", "0", "50", "50", "98.1", "是", ""], "{csv}");
        assert_eq!(of("0xnew"), ["新协议", "0", "0.47", "50", "50.47", "100", "是", ""], "{csv}");
        // (its match events not read yet: the rate's, 0.02 × 0.5 × 0.5 a share)
        assert_eq!(of("0xrate"), ["新协议", "0", "0.5", "50", "50.5", "100", "否", ""], "{csv}");
        assert_eq!(of("0xnone"), ["新协议", "", "", "", "", "", "", ""], "{csv}");
        assert_eq!(of("0xpaper"), ["旧协议", "2", "0", "50", "50", "98", "", ""], "{csv}");
    }

    /// An order held back, its book in hand, until Predict's word of a pre-sent order left it shares: the CSV's "到达→发出 ms"
    /// is the whole of its wait as ever, and its last column says how much of that was for the word — empty for an order
    /// that waited for none (no stamp, or one older than its book: a word that came before the book is no wait of it).
    #[test]
    fn the_csv_says_how_long_an_order_waited_for_a_pre_sent_order_s_fate() {
        let order = |hash: &str, extra: Value| {
            let mut o = json!({"hash": hash, "state": "final", "shares": 10.0, "filled": 10.0, "limit": 0.6, "avg": 0.5, "fee_bps": 200,
                               "book_ts": 900, "seen_wall": 1_000, "sent_wall": 2_040, "answered_wall": 2_100});
            for (k, v) in extra.as_object().unwrap() {
                o[k] = v.clone();
            }
            o
        };
        let mut recs = Recs::new();
        let rec: Obj = serde_json::from_value(json!({"slug": "w", "rule": "gold_shut", "mode": "on", "side": "up", "start_ms": 1_763_500_000_000i64,
            "orders": [
                order("0xheld", json!({"freed_wall": 2_026})),
                order("0xsame", json!({"freed_wall": 1_000})),
                order("0xplain", json!({})),
                order("0xolder", json!({"freed_wall": 999})),
                order("0xbookless", json!({"freed_wall": 2_026, "seen_wall": 0}))]})).unwrap();
        recs.insert("w".into(), rec);
        let csv = records_csv(&recs);
        let heads: Vec<&str> = csv.split("\r\n").next().unwrap().split(',').collect();
        assert_eq!((heads.len(), heads[15], heads[heads.len() - 1]), (27, "到达→发出 ms", "其中等预发单的结果 ms"), "{heads:?}");
        let of = |hash: &str| -> (String, String) {
            let cells: Vec<&str> = csv.split("\r\n").find(|l| l.contains(hash)).unwrap().split(',').collect();
            assert_eq!(cells.len(), heads.len(), "{cells:?}");
            (cells[15].to_string(), cells[cells.len() - 1].to_string())
        };
        assert_eq!(of("0xheld"), ("1040".to_string(), "1026".to_string()), "{csv}");
        assert_eq!(of("0xsame"), ("1040".to_string(), "0".to_string()), "{csv}");
        assert_eq!(of("0xplain"), ("1040".to_string(), String::new()), "{csv}");
        assert_eq!(of("0xolder"), ("1040".to_string(), String::new()), "{csv}");
        assert_eq!(of("0xbookless"), (String::new(), String::new()), "{csv}");
        // (the columns the Python version writes too: as they were, the new one after them all)
        assert_eq!(csv_of(&recs, CSV_SHARED).split("\r\n").next().unwrap().split(',').count(), CSV_SHARED);
    }

    /// Records kept before 2026-12-24 hold fills a digit off Predict's figure (the floats that worked them out): the export
    /// writes the figure meant, the record untouched — and any other figure as it stands.
    #[test]
    fn the_csv_writes_a_fill_kept_a_digit_off_as_the_figure_it_was() {
        let cases: [(&str, f64, f64, &str); 17] = [
            ("0xa", 59.0, 58.99999999999999, "59.0"),
            ("0xb", 118.0, 117.99999999999999, "118.0"),
            ("0xc", 110.0, 109.99999999999999, "110.0"),
            ("0xd", 150.0, 40.699999999999996, "40.7"),
            ("0xe", 500.0, 15.100000000000001, "15.1"),
            ("0xf", 150.0, 55.819300000000005, "55.8193"),
            ("0x10", 391.412, 391.4119999999999, "391.412"),
            // (three of the float's last steps off: within what the floats' sums could do)
            ("0x16", 59.0, 58.99999999999998, "59.0"),
            // figures as they are: whole, short, of more places than six, further off than the floats put one (by much, by
            // a hair), a fee's six places, one too large for a float to tell six places from seven
            ("0x11", 20.0, 20.0, "20.0"),
            ("0x12", 300.0, 264.661, "264.661"),
            ("0x13", 50.0, 12.345678901234, "12.345678901234"),
            ("0x14", 59.0, 58.9999999999, "58.9999999999"),
            ("0x15", 59.0, 58.99999999999993, "58.99999999999993"),
            ("0x17", 1.0, 0.649664, "0.649664"),
            ("0x18", 2e9, 1000000000.1234567, "1000000000.1234567"),
            ("0x19", 2e5, 99999.1234567, "99999.1234567"),
            // (two parts in 10^16 from a figure of nine places: of six it is none)
            ("0x1a", 2e5, 99999.12345678905, "99999.12345678905"),
        ];
        let list: Vec<Value> = cases
            .iter()
            .map(|(hash, shares, filled, _)| {
                json!({"hash": hash, "state": "final", "shares": shares, "filled": filled, "limit": 0.6, "avg": 0.5, "fee_bps": 200})
            })
            .collect();
        let rec: Obj = serde_json::from_value(
            json!({"slug": "w", "rule": "gold_shut", "mode": "on", "side": "up", "start_ms": 1_763_500_000_000i64, "orders": list}),
        )
        .unwrap();
        let mut recs = Recs::new();
        recs.insert("w".into(), rec);
        let csv = records_csv(&recs);
        let heads: Vec<&str> = csv.split("\r\n").next().unwrap().split(',').collect();
        assert_eq!(heads[9], "成交", "{heads:?}");
        for (hash, _, filled, want) in cases {
            let line = csv.split("\r\n").find(|l| l.split(',').nth(5) == Some(hash)).unwrap();
            assert_eq!(line.split(',').nth(9), Some(want), "{filled}: {line}");
        }
        // the record as it was
        assert_eq!(orders(&recs["w"]).next().unwrap().f("filled"), 58.99999999999999);
        // nothing filled, or no figure: as before
        let o: Obj = serde_json::from_value(json!({"filled": 0.0})).unwrap();
        assert_eq!(filled_word(&o), "");
    }
}

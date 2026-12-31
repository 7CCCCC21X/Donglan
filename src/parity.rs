//! Checks against vectors the Python version made (tests/vectors): the same windows, CME stretches, title checks, signatures,
//! amounts and parsers, byte for byte.
#![cfg(test)]
use crate::cards::{XAU, window_title_text};
use crate::clock::cme_shuts;
use crate::rules::{RULES, holiday_windows, windows};
use serde_json::Value;

/// How many rows each table of the vectors holds: a loop over the rows of a file cut short, or written anew with fewer cases,
/// passes without a word.
const ROWS: [(&str, &[(&str, usize)]); 11] = [
    ("windows.json", &[("windows", 8), ("shuts", 28), ("titles", 27), ("names", 3)]),
    ("wallet.json", &[("wallets", 6), ("amounts", 36), ("to_wei", 13)]),
    ("settings.json", &[("rules", 21), ("config", 29), ("base", 18), ("settle", 3)]),
    ("review.json", &[("recs", 66), ("race_texts", 31)]),
    (
        "replay.json",
        &[("sets", 10), ("cases", 16), ("found", 5), ("taps", 8), ("tapped", 18), ("for_chat", 13), ("picks", 15), ("ats", 9)],
    ),
    ("executions.json", &[("wei", 37), ("executions", 76), ("books", 82), ("orders", 13), ("records", 9)]),
    ("presend.json", &[("runs", 22), ("units", 33)]),
    ("presend-rust.json", &[("runs", 22), ("units", 33)]),
    ("trial.json", &[("runs", 28), ("gates", 26), ("lasts", 7), ("reports", 19), ("units", 120)]),
    ("trial-rust.json", &[("runs", 31), ("gates", 28), ("lasts", 7), ("reports", 19), ("units", 120)]),
    ("predict-rust.json", &[("wallets", 4), ("fees", 45), ("holds", 45)]),
];

fn rows(table: &Value) -> usize {
    table.as_array().map(Vec::len).or_else(|| table.as_object().map(|o| o.len())).unwrap_or(0)
}

pub fn vectors(name: &str) -> Value {
    let path = format!("{}/tests/vectors/{name}", env!("CARGO_MANIFEST_DIR"));
    let v: Value = serde_json::from_str(&std::fs::read_to_string(&path).unwrap_or_else(|e| panic!("{path}: {e}"))).unwrap();
    for (table, n) in ROWS.iter().filter(|(file, _)| *file == name).flat_map(|(_, tables)| *tables) {
        assert_eq!(rows(&v[*table]), *n, "{name}: the rows of {table} (ROWS says how many it is made with)");
    }
    v
}

#[test]
fn windows_match_python() {
    let v = vectors("windows.json");
    let (from, to) = (v["from"].as_i64().unwrap(), v["to"].as_i64().unwrap());
    // CME's holiday evenings of the two years, Monday to Thursday (the calendar's days: DEFAULT_CME_EARLY, DEFAULT_CME_CLOSED)
    let holiday_evenings = (from.div_euclid(crate::util::DAY_MS)..to.div_euclid(crate::util::DAY_MS))
        .map(|d| crate::clock::et_wall_ms(crate::util::Date(d), 17, 0))
        .filter(|t| crate::rules::daily_break(*t) && !crate::rules::hour_break(*t))
        .count();
    // (a momentum rule and an opening one are this version's alone: the frozen Python version has neither — their windows are
    // checked on their own)
    let shared: Vec<_> = RULES.iter().filter(|r| r.suffix().is_empty() && !r.stock()).collect();
    assert_eq!(shared.len(), rows(&v["windows"]), "a rule of the Python version's is checked by none here");
    for rule in shared {
        let want: Vec<i64> = v["windows"][rule.key].as_array().unwrap().iter().map(|x| x.as_i64().unwrap()).collect();
        // (the holiday evenings' of the break rules: this version leaves them out — the rest is the same, window by window)
        let left_out = holiday_windows(rule, from, to);
        let mut all = windows(rule, from, to);
        all.extend(&left_out);
        all.sort();
        assert_eq!(all, want, "{}", rule.key);
        let evenings = if rule.key.ends_with("_shut") { 4 * holiday_evenings } else { 0 };
        assert_eq!(left_out.len(), evenings, "{}", rule.key);
    }
    let shuts: Vec<(i64, i64)> =
        v["shuts"].as_array().unwrap().iter().map(|p| (p[0].as_i64().unwrap(), p[1].as_i64().unwrap())).collect();
    assert_eq!(cme_shuts(from, from + 40 * 86_400_000), shuts);
    for row in v["titles"].as_array().unwrap() {
        assert_eq!(window_title_text(row[0].as_str().unwrap(), row[1].as_i64().unwrap()), row[2].as_str().unwrap(), "{row}");
    }
    for row in v["names"].as_array().unwrap() {
        assert_eq!(XAU.name_of(row[0].as_i64().unwrap()), row[1].as_str().unwrap());
    }
}

#[test]
fn signatures_match_python() {
    use crate::wallet::{Wallet, build_order, exchange_key, limit_amounts, order_body, to_wei};
    let v = vectors("wallet.json");
    for w in v["wallets"].as_array().unwrap() {
        let wallet =
            Wallet::new(w["key"].as_str().unwrap(), w["chain"].as_i64().unwrap(), w["account"].as_str().unwrap()).unwrap();
        assert_eq!(wallet.signer, w["signer"].as_str().unwrap());
        assert_eq!(wallet.maker, w["maker"].as_str().unwrap());
        assert_eq!(wallet.sign_text(w["message"].as_str().unwrap()), w["text_sig"].as_str().unwrap());
        for o in w["orders"].as_array().unwrap() {
            let a = limit_amounts(true, to_wei(o["price"].as_f64().unwrap()), to_wei(o["shares"].as_f64().unwrap())).unwrap();
            assert_eq!(a.maker.to_string(), o["maker"].as_str().unwrap());
            assert_eq!(a.taker.to_string(), o["taker"].as_str().unwrap());
            assert_eq!(a.price_per_share.to_string(), o["pps"].as_str().unwrap());
            let order = build_order(
                &wallet,
                exchange_key(o["neg"].as_bool().unwrap(), o["yb"].as_bool().unwrap()),
                o["token"].as_str().unwrap(),
                a.maker,
                a.taker,
                o["fee"].as_i64().unwrap(),
                o["exp"].as_i64().unwrap(),
                o["salt"].as_u64().unwrap(),
            );
            let (hash, sig) = wallet.sign_order(&order).unwrap();
            assert_eq!(hash, o["digest"].as_str().unwrap());
            assert_eq!(sig, o["sig"].as_str().unwrap());
            let body = order_body(&order, &sig, &hash, a.price_per_share);
            assert_eq!(String::from_utf8(body).unwrap(), o["body"].as_str().unwrap());
        }
    }
    for row in v["amounts"].as_array().unwrap() {
        let got = limit_amounts(true, to_wei(row["price"].as_f64().unwrap()), to_wei(row["qty"].as_f64().unwrap()));
        match (got, row["res"].get("error")) {
            (Err(e), Some(want)) => assert_eq!(e, want.as_str().unwrap()),
            (Ok(a), None) => {
                assert_eq!(a.maker.to_string(), row["res"]["maker"].as_str().unwrap(), "{row}");
                assert_eq!(a.taker.to_string(), row["res"]["taker"].as_str().unwrap(), "{row}");
                assert_eq!(a.amount.to_string(), row["res"]["amount"].as_str().unwrap(), "{row}");
                assert_eq!(a.price_per_share.to_string(), row["res"]["price_per_share"].as_str().unwrap(), "{row}");
            }
            (got, want) => panic!("{row}: {got:?} vs {want:?}"),
        }
    }
    for row in v["to_wei"].as_array().unwrap() {
        assert_eq!(to_wei(row[0].as_f64().unwrap()).to_string(), row[1].as_str().unwrap(), "{row}");
    }
}

/// Predict's second protocol (this version's alone: the Python version has none): its orders signed by another implementation of
/// EIP-712 (eth-account), the bodies its documentation asks for, its fee and what a buy must have at hand worked out in
/// decimals.
#[test]
fn the_second_protocol_s_orders_and_fees_are_what_others_make_them() {
    use crate::wallet::{PREDICT_EXCHANGE, Protocol, Wallet, build_order, limit_amounts, market_body, order_body, to_wei};
    let v = vectors("predict-rust.json");
    // (a Predict account's signature names its validator: here in the letters of its checksum)
    let hex_of = |text: &Value| Value::String(text.as_str().unwrap().to_lowercase());
    let mut signed = 0;
    for w in v["wallets"].as_array().unwrap() {
        let wallet =
            Wallet::new(w["key"].as_str().unwrap(), w["chain"].as_i64().unwrap(), w["account"].as_str().unwrap()).unwrap();
        assert_eq!(wallet.maker, w["maker"].as_str().unwrap());
        for o in w["orders"].as_array().unwrap() {
            let a = limit_amounts(true, to_wei(o["price"].as_f64().unwrap()), to_wei(o["shares"].as_f64().unwrap())).unwrap();
            let salt: u64 = o["salt"].as_str().unwrap().parse().unwrap();
            let (position, exp) = (o["position"].as_str().unwrap(), o["exp"].as_i64().unwrap());
            let order = build_order(&wallet, PREDICT_EXCHANGE, position, a.maker, a.taker, 200, exp, salt);
            let (hash, sig) = wallet.sign_order(&order).unwrap();
            assert_eq!((hash.as_str(), sig.to_lowercase().as_str()), (o["hash"].as_str().unwrap(), o["sig"].as_str().unwrap()), "{o}");
            for (name, raw) in [
                ("gtd", order_body(&order, &sig, &hash, a.price_per_share)),
                ("ioc", market_body(&order, &sig, &hash, a.price_per_share, false)),
                ("ioc_skip", market_body(&order, &sig, &hash, a.price_per_share, true)),
            ] {
                let mut body = serde_json::from_slice::<Value>(&raw).unwrap();
                body["order"]["signature"] = hex_of(&body["order"]["signature"]);
                assert_eq!(body, o[name], "{name}");
            }
            signed += 1;
        }
    }
    assert_eq!(signed, 16);
    let n = |row: &Value, i: usize| row[i].as_f64().unwrap();
    for row in v["fees"].as_array().unwrap() {
        let got = crate::rules::fee_on_top(n(row, 0), row[1].as_i64().unwrap(), row[2].as_i64().unwrap()) * n(row, 3);
        assert!((got - n(row, 4)).abs() < 1e-9, "{row}: {got}");
    }
    for row in v["holds"].as_array().unwrap() {
        // (never less than Predict asks for, and more by the fee's part under the price at the most)
        let (price, bps, shares) = (n(row, 0), row[1].as_i64().unwrap(), n(row, 3));
        let got = crate::predict::most_of(Protocol::Predict, price * shares, bps);
        let over = got - n(row, 4);
        assert!((-1e-9..=bps as f64 / 10_000.0 * price * shares + 1e-9).contains(&over), "{row}: {got}");
    }
}

#[test]
fn settings_match_python() {
    use crate::config::{Config, Env, RuleSettings};
    let v = vectors("settings.json");
    let env_of =
        |e: &Value| -> Env { e.as_object().unwrap().iter().map(|(k, v)| (k.clone(), v.as_str().unwrap().to_string())).collect() };
    for case in v["rules"].as_array().unwrap() {
        let got = RuleSettings::parse(&env_of(&case["env"]), None);
        match (got, case.get("error")) {
            (Err(e), Some(want)) => {
                // (Python's own wording for an int() that fails is its own; every message of the service's is the same)
                if !want.as_str().unwrap().starts_with("invalid literal") {
                    assert_eq!(e, want.as_str().unwrap(), "{}", case["env"]);
                }
            }
            (Ok(s), None) => {
                let ok = &case["ok"];
                assert_eq!(s.mode, ok["mode"].as_str().unwrap(), "{}", case["env"]);
                for (k, c) in ok["cents"].as_object().unwrap() {
                    assert_eq!(s.price(k), c.as_i64().unwrap(), "{} {k}", case["env"]);
                }
                let markets: Vec<String> = s.markets.iter().cloned().collect();
                let want: Vec<String> =
                    ok["markets"].as_array().unwrap().iter().map(|m| m.as_str().unwrap().to_string()).collect();
                assert_eq!(markets, want, "{}", case["env"]);
                for (k, n) in ok["shares"].as_object().unwrap() {
                    assert_eq!(s.shares_of(k), n.as_i64().unwrap(), "{}", case["env"]);
                }
                assert_eq!(s.max_day_usd, ok["max_day"].as_f64().unwrap());
                let fast: Vec<Vec<i64>> = s.fast.iter().map(|(a, b)| vec![*a as i64, *b as i64]).collect();
                let want: Vec<Vec<i64>> = ok["fast"]
                    .as_array()
                    .unwrap()
                    .iter()
                    .map(|p| p.as_array().unwrap().iter().map(|x| x.as_i64().unwrap()).collect())
                    .collect();
                assert_eq!(fast, want, "{}", case["env"]);
                for (k, c) in ok["live"].as_object().unwrap() {
                    assert_eq!(s.live_price(k), c.as_i64().unwrap(), "{}", case["env"]);
                }
                assert_eq!(s.lead_minutes, ok["lead"].as_i64().unwrap());
            }
            (got, want) => panic!("{}: {got:?} vs {want:?}", case["env"]),
        }
    }
    for case in v["config"].as_array().unwrap() {
        let got = Config::from_env(&env_of(&case["env"]));
        match (got, case.get("error")) {
            (Err(e), Some(want)) => {
                let want = want.as_str().unwrap();
                if !want.starts_with("invalid literal") && !want.contains("could not convert") {
                    assert_eq!(e, want, "{}", case["env"]);
                }
            }
            (Ok(c), None) => {
                assert_eq!(c.own_key, case["ok"]["own_key"].as_bool().unwrap());
                assert_eq!(c.api_key, case["ok"]["api_key"].as_str().unwrap());
                if let Some(want) = case["ok"].get("presend") {
                    // (RULE_PRESEND_MS, RULE_PRESEND_FROM_S, RULE_PRESEND_UNTIL_S, RULE_PRESEND_PART)
                    let p = &c.rules.presend;
                    let got = serde_json::json!([p.ms, p.from_s, p.until_s, p.part]);
                    same(&got, want, "presend").unwrap_or_else(|e| panic!("{}: {e}", case["env"]));
                }
            }
            (got, want) => panic!("{}: {:?} vs {want:?}", case["env"], got.map(|c| c.api_key)),
        }
    }
    let base = env_of(&v["base"]);
    // (the pre-sent orders' settings, the oil break rule's on Binance's premium — its windows' own seconds with them —, gold's
    // in-play judge and the gold break windows' own prices are this version's alone on the console: the frozen Python version's
    // base has none)
    let mine: Env = crate::console::current(&RuleSettings::parse(&Env::new(), None).unwrap(), 0.0)
        .into_iter()
        .filter(|(k, _)| {
            !k.starts_with("RULE_PRESEND_")
                && !k.starts_with("RULE_GOLD_SHUT_17")
                && !k.starts_with("RULE_OIL_SHUT_17")
                && !k.starts_with("RULE_GOLD_HEDGE_")
                && !k.starts_with("RULE_GOLD_START")
                && k != "RULE_PAPER_RULES"
                && k != "RULE_PEERS"
                && k != "RULE_NOTIFY"
                && !k.starts_with("CME_")
                && !k.starts_with("RULE_STOCK")
                && ![
                    "RULE_OIL_SHUT_LIVE_CENTS",
                    "RULE_OIL_SHUT_BPS",
                    "RULE_OIL_SHUT_LIVE_BPS",
                    "RULE_OIL_SHUT_MID_BPS",
                    "RULE_OIL_SHUT_FROM_S",
                    "RULE_INDEX_HOLD_S",
                    "RULE_GOLD_LIVE_JUDGE",
                    "RULE_GOLD_LIVE_BPS",
                    "RULE_GOLD_LIVE_MID_BPS",
                ]
                .contains(&k.as_str())
        })
        .collect();
    assert_eq!(mine, base);
    for case in v["settle"].as_array().unwrap() {
        let saved: crate::console::Saved =
            case["saved"].as_object().unwrap().iter().map(|(k, v)| (k.clone(), v.as_str().unwrap().to_string())).collect();
        let (s, _, keep, dropped) = crate::console::settle_saved(&base, &saved, "paper").unwrap();
        let want_keep: crate::console::Saved =
            case["keep"].as_object().unwrap().iter().map(|(k, v)| (k.clone(), v.as_str().unwrap().to_string())).collect();
        assert_eq!(keep, want_keep);
        let want_dropped: Vec<String> =
            case["dropped"].as_array().unwrap().iter().map(|d| d.as_str().unwrap().to_string()).collect();
        assert_eq!(dropped, want_dropped);
        assert_eq!(s.price("gold_shut"), case["gold_shut"].as_i64().unwrap());
        assert_eq!(s.shares_of("gold"), case["gold_shares"].as_i64().unwrap());
    }
}

/// Two JSON values the same, numbers within a hair (an int and a float of one value alike).
fn same(a: &Value, b: &Value, path: &str) -> Result<(), String> {
    match (a, b) {
        (Value::Number(x), Value::Number(y)) => {
            let (x, y) = (x.as_f64().unwrap(), y.as_f64().unwrap());
            if (x - y).abs() <= 1e-9 * x.abs().max(y.abs()).max(1.0) { Ok(()) } else { Err(format!("{path}: {x} vs {y}")) }
        }
        (Value::Object(x), Value::Object(y)) => {
            let mut kx: Vec<&String> = x.keys().collect();
            let mut ky: Vec<&String> = y.keys().collect();
            kx.sort();
            ky.sort();
            if kx != ky {
                return Err(format!("{path}: keys {kx:?} vs {ky:?}"));
            }
            for (k, v) in x {
                same(v, &y[k], &format!("{path}.{k}"))?;
            }
            Ok(())
        }
        (Value::Array(x), Value::Array(y)) => {
            if x.len() != y.len() {
                return Err(format!("{path}: {} items vs {}", x.len(), y.len()));
            }
            for (i, (p, q)) in x.iter().zip(y).enumerate() {
                same(p, q, &format!("{path}[{i}]"))?;
            }
            Ok(())
        }
        _ if a == b => Ok(()),
        _ => Err(format!("{path}: {a} vs {b}")),
    }
}

#[test]
fn review_matches_python() {
    use crate::config::{Env, RuleSettings};
    let v = vectors("review.json");
    let now = v["now"].as_i64().unwrap();
    let recs: crate::rules::Recs =
        v["recs"].as_object().unwrap().iter().map(|(k, r)| (k.clone(), r.as_object().unwrap().clone())).collect();
    // (黄金休市开场溢价 is this version's alone: the frozen Python version has no such rule to list)
    let env = [("RULE_TAKER", "on"), ("RULE_GOLD_SHUT_LIVE_CENTS", "80"), ("RULE_MAX_DAY_USD", "300"), ("RULE_GOLD_START", "off")];
    let env: Env = env
        .iter()
        .map(|(k, v)| (k.to_string(), v.to_string()))
        .collect();
    let settings = RuleSettings::parse(&env, None).unwrap();
    for (days, key) in [(30, "review30"), (0, "review0")] {
        let mut got = crate::review::review(&recs, &settings, now, days);
        // (the watch's bought-against-missed counts are this version's alone: the frozen Python version's vector has none)
        if let Some(rules) = got.get_mut("rules").and_then(|r| r.as_array_mut()) {
            for rule in rules {
                if let Some(watch) = rule.get_mut("watch").and_then(|w| w.as_object_mut()) {
                    for k in ["bought_told", "bought_right", "missed_told", "missed_right"] {
                        watch.remove(k);
                    }
                }
            }
        }
        if let Err(e) = same(&got, &v[key], key) {
            panic!("{e}");
        }
    }
    let rows = crate::rules::races(&recs, "on", now - 30 * 86_400_000);
    let texts: Vec<String> = rows.iter().map(crate::rules::race_text).collect();
    let want: Vec<String> = v["race_texts"].as_array().unwrap().iter().map(|t| t.as_str().unwrap().to_string()).collect();
    for (i, (a, b)) in texts.iter().zip(&want).enumerate() {
        assert_eq!(a, b, "race {i}");
    }
    assert_eq!(texts.len(), want.len());
    assert_eq!(crate::rules::race_summary(&rows), v["summary"].as_str().unwrap());
    // (the columns after the shared ones — what each order cost, by its protocol — are this version's alone)
    let csv = crate::review::csv_of(&recs, crate::review::CSV_SHARED);
    assert_eq!(csv.split("\r\n").count(), v["csv"].as_str().unwrap().split("\r\n").count(), "the csv's lines");
    for (i, (a, b)) in csv.split("\r\n").zip(v["csv"].as_str().unwrap().split("\r\n")).enumerate() {
        assert_eq!(a, b, "csv line {i}");
    }
}

#[test]
fn replay_matches_python() {
    use crate::replay::{Found, Opts, at_of, for_chat, listing, pick, raw, tap_of, tapped, timeline};
    let v = vectors("replay.json");
    for case in v["cases"].as_array().unwrap() {
        let lines: Vec<Value> = v["sets"][case["lines"].as_str().unwrap()].as_array().unwrap().clone();
        let opts = Opts {
            all: case["all"].as_bool().unwrap(),
            raw: false,
            at: case["at"].as_i64(),
            chat: case["chat"].as_bool().unwrap(),
        };
        assert_eq!(timeline(&lines, &opts), case["text"].as_str().unwrap(), "{}", case["name"]);
    }
    let texts: Vec<(String, Value)> =
        v["raw"]["texts"].as_array().unwrap().iter().map(|p| (p[0].as_str().unwrap().to_string(), p[1].clone())).collect();
    for case in v["raw"]["cases"].as_array().unwrap() {
        let opts = Opts { all: case["all"].as_bool().unwrap(), raw: true, at: case["at"].as_i64(), chat: false };
        assert_eq!(raw(&texts, &opts), case["text"].as_str().unwrap(), "{case}");
    }
    let found: Vec<Found> = v["found"]
        .as_array()
        .unwrap()
        .iter()
        .map(|f| Found {
            path: std::path::PathBuf::new(),
            stem: f["stem"].as_str().unwrap().to_string(),
            head: f["head"].clone(),
            bytes: f["bytes"].as_u64().unwrap(),
        })
        .collect();
    assert_eq!(listing(&found, false), v["listing"].as_str().unwrap());
    assert_eq!(listing(&[], false), v["listing_none"].as_str().unwrap());
    // for a chat: the listing with each recording's command to tap, that command read back to the words that pick it, a long
    // text cut at a line's end
    assert_eq!(listing(&found, true), v["listing_chat"].as_str().unwrap());
    assert_eq!(listing(&[], true), v["listing_chat_none"].as_str().unwrap());
    for case in v["taps"].as_array().unwrap() {
        let tap = tap_of(&case["head"]);
        assert_eq!(tap, case["tap"].as_str().unwrap(), "{case}");
        if let Some(back) = case["back"].as_array() {
            let words: Vec<String> = tapped(&tap).split_whitespace().map(str::to_string).collect();
            let stems: Vec<Value> = pick(&found, &words).unwrap().iter().map(|f| Value::from(f.stem.clone())).collect();
            assert_eq!(&stems, back, "{case}");
        }
    }
    for case in v["tapped"].as_array().unwrap() {
        assert_eq!(tapped(case["command"].as_str().unwrap()), case["words"].as_str().unwrap(), "{case}");
    }
    for case in v["for_chat"].as_array().unwrap() {
        let got = for_chat(case["text"].as_str().unwrap(), case["limit"].as_u64().unwrap() as usize);
        assert_eq!(got, case["out"].as_str().unwrap(), "{case}");
    }
    for case in v["picks"].as_array().unwrap() {
        let words: Vec<String> = case["words"].as_array().unwrap().iter().map(|w| w.as_str().unwrap().to_string()).collect();
        match pick(&found, &words) {
            Ok(got) => {
                let stems: Vec<&str> = got.iter().map(|f| f.stem.as_str()).collect();
                let want: Vec<&str> = case["stems"].as_array().unwrap_or_else(|| panic!("{case}: {stems:?}")).iter().map(|s| s.as_str().unwrap()).collect();
                assert_eq!(stems, want, "{case}");
            }
            Err(e) => assert_eq!(Some(e.as_str()), case["error"].as_str(), "{case}"),
        }
    }
    for case in v["ats"].as_array().unwrap() {
        let c: Vec<u32> = case["clock"].as_array().unwrap().iter().map(|x| x.as_u64().unwrap() as u32).collect();
        let (first, last) = (case["first"].as_i64().unwrap(), case["last"].as_i64().unwrap());
        assert_eq!(at_of(&case["head"], (c[0], c[1], c[2]), first, last), case["at"].as_i64().unwrap(), "{case}");
    }
}

/// Two JSON values the same to the last bit: every number the very f64, an object's keys in the same order.
fn exact(a: &Value, b: &Value, path: &str) -> Result<(), String> {
    match (a, b) {
        (Value::Number(x), Value::Number(y)) => {
            let (x, y) = (x.as_f64().unwrap(), y.as_f64().unwrap());
            if x == y { Ok(()) } else { Err(format!("{path}: {x:?} vs {y:?}")) }
        }
        (Value::Object(x), Value::Object(y)) => {
            let (kx, ky): (Vec<&String>, Vec<&String>) = (x.keys().collect(), y.keys().collect());
            if kx != ky {
                return Err(format!("{path}: keys {kx:?} vs {ky:?}"));
            }
            x.iter().try_for_each(|(k, v)| exact(v, &y[k], &format!("{path}.{k}")))
        }
        (Value::Array(x), Value::Array(y)) if x.len() == y.len() => {
            x.iter().zip(y).enumerate().try_for_each(|(i, (p, q))| exact(p, q, &format!("{path}[{i}]")))
        }
        _ if a == b => Ok(()),
        _ => Err(format!("{path}: {a} vs {b}")),
    }
}

/// The places where two JSON values are apart: (the path without its indices, the one, the other).
fn apart(a: &Value, b: &Value, path: &str, out: &mut Vec<(String, Value, Value)>) {
    match (a, b) {
        (Value::Object(x), Value::Object(y)) => {
            let mut keys: Vec<&String> = x.keys().chain(y.keys()).collect();
            keys.sort();
            keys.dedup();
            for k in keys {
                apart(x.get(k).unwrap_or(&Value::Null), y.get(k).unwrap_or(&Value::Null), &format!("{path}.{k}"), out);
            }
        }
        (Value::Array(x), Value::Array(y)) => {
            for i in 0..x.len().max(y.len()) {
                apart(x.get(i).unwrap_or(&Value::Null), y.get(i).unwrap_or(&Value::Null), &format!("{path}[]"), out);
            }
        }
        _ if a != b => out.push((path.to_string(), a.clone(), b.clone())),
        _ => {}
    }
}

/// The two vectors this version writes from what it does itself (presend-rust.json, trial-rust.json) hold it to nothing but
/// itself: here they are held against the ones the frozen Python version keeps to, of the same runs — apart in the places
/// named, and no others. One written anew after a change of behaviour nobody meant shows up as a place not on the list, or one too many.
#[test]
fn the_vectors_written_here_part_from_python_s_only_where_meant() {
    let places = |python: &str, own: &str| -> (Vec<(String, usize)>, Vec<(String, Value, Value)>) {
        let mut found = vec![];
        apart(&vectors(python), &vectors(own), "", &mut found);
        let mut counts: std::collections::BTreeMap<String, usize> = Default::default();
        found.iter().for_each(|(at, _, _)| *counts.entry(at.clone()).or_default() += 1);
        (counts.into_iter().collect(), found)
    };
    let named = |list: &[(&str, usize)]| -> Vec<(String, usize)> { list.iter().map(|(at, n)| (at.to_string(), *n)).collect() };
    let number = |v: &Value| v.as_i64().or_else(|| v.as_str().and_then(|s| s.parse().ok())).unwrap_or(i64::MIN);

    // the pre-sent orders: signed for five minutes, not for hours (and so another hash); one still there after its lock is
    // followed as a standing order is; the balance's word names the loss stop too
    let (counts, found) = places("presend.json", "presend-rust.json");
    assert_eq!(
        counts,
        named(&[
            (".runs[].snaps[].bodies[].expiration", 39),
            (".runs[].snaps[].bodies[].hash", 39),
            (".runs[].snaps[].orders[][]", 7),
            (".runs[].snaps[].word", 1),
        ])
    );
    for (at, python, own) in &found {
        assert!(!at.ends_with("expiration") || number(own) < number(python) - 4 * 3_600, "an expiry no earlier: {python} → {own}");
    }

    // the trial: the book read again before each burst (40 ms of its clock each time, and so its later orders' moments and
    // hashes); two more reasons not to begin; three more runs
    let (counts, found) = places("trial.json", "trial-rust.json");
    assert_eq!(
        counts,
        named(&[
            (".gates.down_first", 1),
            (".gates.loss_stopped", 1),
            (".reports[].found.steps[].orders[].hash", 15),
            (".reports[].found.steps[].orders[].sent", 270),
            (".runs[]", 3),
            (".runs[].found.steps[].orders[].hash", 21),
            (".runs[].found.steps[].orders[].sent", 327),
        ])
    );
    for (at, python, own) in &found {
        assert!(!at.ends_with("sent") || [40, 80].contains(&(number(own) - number(python))), "{at}: {python} → {own}");
    }
}

/// The fills' real prices (tests/vectors/executions.json, made by the Python version): a wei amount, an order's execution
/// out of match events and what its record takes from it — to the last bit; what the records then say of money.
#[test]
fn executions_match_python() {
    use crate::predict::{Execution, order_execution, wei_units};
    use crate::rules::{avg_price, book_execution, cost, course_part, filled, net, order_avg, order_net, pay_of, price_wanted, untold};
    use crate::util::{jf, jopt_f};
    use serde_json::json;
    let v = vectors("executions.json");
    for case in v["wei"].as_array().unwrap() {
        assert_eq!(wei_units(Some(&case[0])), case[1].as_f64(), "{}", case[0]);
    }
    assert_eq!(wei_units(None), None);
    let f = |x: &Value| x.as_f64().unwrap();
    let count = |x: &Value| x.as_u64().unwrap() as usize;
    let exec_of = |e: &Value| Execution {
        shares: f(&e["shares"]),
        value: f(&e["value"]),
        fee_shares: f(&e["fee_shares"]),
        fee_usdt: f(&e["fee_usdt"]),
        fills: count(&e["fills"]),
        unread: count(&e["unread"]),
    };
    let real = v["real"].as_array().unwrap();
    for case in v["executions"].as_array().unwrap() {
        // ("real": the events of the vector's own list, when it was made with one)
        let rows = case["rows"].as_array().unwrap_or(real);
        // (since the Python version froze: a fee named that does not read is no fee of 0 — the execution is short of it)
        let mut want = exec_of(&case["out"]);
        if ["a fee that does not read", "a fee that is no object"].contains(&case["name"].as_str().unwrap()) {
            want.unread += 1;
        }
        assert_eq!(order_execution(rows, case["hash"].as_str().unwrap()), want, "{}", case["name"]);
    }
    for case in v["books"].as_array().unwrap() {
        let mut o = case["order"].as_object().unwrap().clone();
        let stated = book_execution(&mut o, &exec_of(&case["exec"]));
        assert_eq!(stated, case["stated"].as_bool().unwrap(), "{}", case["name"]);
        if let Err(e) = exact(&Value::Object(o), &case["after"], "after") {
            panic!("{}: {e}", case["name"]);
        }
    }
    for case in v["orders"].as_array().unwrap() {
        let o = case["order"].as_object().unwrap();
        let got = json!({"net": jf(order_net(o)), "wanted": price_wanted(o), "untold": jf(untold(o)), "avg": jf(order_avg(o))});
        let want = json!({"net": case["net"], "wanted": case["wanted"], "untold": case["untold"], "avg": case["avg"]});
        if let Err(e) = exact(&got, &want, "order") {
            panic!("{}: {e}", case["name"]);
        }
    }
    for case in v["records"].as_array().unwrap() {
        let rec = case["rec"].as_object().unwrap();
        let (shares, spent, pnl) = course_part(rec);
        let got = json!({"pay": jopt_f(pay_of(rec)), "net": jf(net(rec)), "cost": jf(cost(rec)), "filled": jf(filled(rec)),
                         "avg": jf(avg_price(rec)), "course": [jf(shares), jf(spent), jopt_f(pnl)]});
        let want = json!({"pay": case["pay"], "net": case["net"], "cost": case["cost"], "filled": case["filled"], "avg": case["avg"],
                          "course": case["course"]});
        // (sums of several orders: within a hair — Python's sum() carries its rounding along, a plain sum does not)
        if let Err(e) = same(&got, &want, "record") {
            panic!("{}: {e}", case["name"]);
        }
    }
}

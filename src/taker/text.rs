//! What it says: the status (/status, /rules — the same layout as huice's), the lines of the control page.
use super::*;
use crate::clock::day_spans_text;
use crate::rules::{
    RACES_SHOWN, RULES, avg_price, cost, course_part, course_speed, course_stats, filled, lead_note, market_name, open_cost,
    race_summary, race_text, races, watch_stats,
};
use crate::util::{DUST, bj, comma, g, median};

/// The push when no market is watched: no connection then, by design (the stream connects for the markets of the windows
/// followed) — said as such, never as a fault.
pub const STREAM_IDLE: &str = "待命（现在没有要盯的市场，下一场的市场出来后自动连上）";
/// The quiet an update wants ahead of it: its build and its tests on the machine, and the restart at their end (ms).
pub const RESTART_QUIET_MS: i64 = 20 * 60_000;

/// How a pre-sent order's wait broken down reads (rules::split_text): which of its parts being long says what. Predict's
/// own time is its speed bump at the least — how long it holds every order that takes before deciding (the market's
/// speedBump.delayMs: 250 ms on the gold markets, written beside it where the market states it) — and a millisecond or two
/// (the trials, by Predict's stamps: 151 ms on a market with 150); the stamps are Predict's clock, this side's beside them —
/// the two apart, the wait is not broken into its way there and its way back (rules::word_parts), and the line says how
/// much of it was neither Predict's own time (rules::rest_of).
pub const SPLIT_HOW: &str = "方括号里是这段等待拆开的各段（按 Predict 消息上的时间戳）：“收下→出结果”正常和减速带差不多长，\
                             长出很多是 Predict 自己出结果慢；“出结果→送到”长是消息送过来慢；两边的钟对不上时不分去和回，\
                             只写其余多少在路上";

impl Taker {
    /// The real windows of the last day, and those to come, for whose pre-sent orders Predict's word came late — by its
    /// median PRESEND_SLOW_MS or more (their records' presend_told) —, the latest first (three named, the rest counted):
    /// what that did, for the status ("" with none). Each with where its wait went, where Predict's stamps of its words
    /// were kept (rules::record_split) — and then how to read that; with none of them broken down, where else to look.
    pub fn presend_slow_text(&self, now: i64) -> String {
        let mut slow: Vec<(i64, String, bool)> = self
            .recs
            .values()
            .filter(|r| r.sv("mode") == "on" && r.i("start_ms") >= now - DAY_MS)
            .filter_map(|r| {
                let middle = r.arr("presend_told").get(1).and_then(Value::as_i64).filter(|ms| *ms >= PRESEND_SLOW_MS)?;
                let name = crate::rules::rule_of(&r.s("rule")).map(|x| x.name.to_string()).unwrap_or_else(|| r.s("rule"));
                let split = crate::rules::record_split(r);
                let parts = if split.is_empty() { String::new() } else { format!("［{}{split}］", crate::rules::EACH_MIDDLE) };
                Some((r.i("start_ms"), format!("{} {name} 中位 {middle} ms{parts}", bj(r.i("start_ms"), true)), !split.is_empty()))
            })
            .collect();
        if slow.is_empty() {
            return String::new();
        }
        slow.sort_by_key(|(start, ..)| std::cmp::Reverse(*start));
        let all = slow.len();
        slow.truncate(3);
        let said: Vec<&str> = slow.iter().map(|(_, text, _)| text.as_str()).collect();
        let how = if slow.iter().any(|(.., split)| *split) {
            SPLIT_HOW
        } else {
            "那一场回放里“往返”正常就是 Predict 慢，往返也慢就是网络慢"
        };
        format!(
            "预发单：撤单消息来得慢（从发出到收到，平时约 {PRESEND_FLIGHT_MS} ms）——{}{}。消息到之前每张预发单都占着份数和额度，所以发得稀；\
             这种时候程序把它们匀开发，不再连发几张再干等。{how}",
            said.join("、"),
            if all > said.len() { format!(" 等 {all} 场") } else { String::new() }
        )
    }

    pub fn fast_line(&self, now: i64) -> String {
        let s = &self.settings;
        let lead = s.lead_minutes;
        let mut ahead: Vec<(i64, i64)> = self
            .track
            .values()
            .map(|w| {
                let b = w.borrow();
                (self.moment(&b), b.start)
            })
            .filter(|(at, _)| *at != 0 && now - at < SPRINT_MS)
            .collect();
        ahead.sort();
        let moment = if lead != 0 {
            format!(
                "｜对手提前 {lead} 分钟挂单的时刻前后也每秒检查（RULE_LEAD_MINUTES）{}",
                ahead
                    .first()
                    .map(|(at, start)| format!("，下一个 {}（{} 的场）", bj(*at, false), bj(*start, false)))
                    .unwrap_or_default()
            )
        } else {
            String::new()
        };
        let (mut text, wait) = if s.fast.is_empty() {
            ("每秒检查时段：关（RULE_FAST_HOURS=off）".to_string(), None)
        } else {
            (format!("每秒检查时段（北京时间）：{}", day_spans_text(&s.fast)), s.fast_in(now))
        };
        if self.fast {
            let listed = self.track.values().filter(|w| w.borrow().market.is_some()).count();
            let mut lags = self.stream.lags_ms();
            let mut trips: Vec<f64> = self.verify_ms.iter().map(|x| *x as f64).collect();
            let (lag, trip) = (median(&mut lags), median(&mut trips));
            let in_course = self.track.values().any(|w| self.phase(&w.borrow(), now) == "live" || self.follow_ahead(&w.borrow(), now));
            let snipe = match self.snipe_every() {
                Some(every) => format!(
                    "；对手挂单时刻后 {}～{} 秒每 {:.0} ms 读一次（RULE_SNIPE_MS，已读 {} 次{}）",
                    SNIPE_FROM_MS as f64 / 1000.0,
                    SNIPE_UNTIL_MS / 1000,
                    every * 1000.0,
                    self.snipes,
                    match self.snipe_held() {
                        "" => String::new(),
                        why => format!("，{why}"),
                    }
                ),
                None => String::new(),
            };
            text += &format!(
                "｜进行中{}：每秒看 {listed} 场（已看 {} 次）；{}{}；REST 核对 {} 次{}{}{}{}{snipe}",
                if in_course { "（有场次在盘中）" } else { "" },
                self.fast_looks,
                if self.stream.alive() { "推送正常" } else { "推送断开，靠 REST 轮流读" },
                lag.map(|l| format!("，推送延迟中位 {l:.0} ms")).unwrap_or_default(),
                self.verifies,
                if self.verify_diffs != 0 {
                    format!("，{} 次发现推送没送到的变化", self.verify_diffs)
                } else {
                    String::new()
                },
                trip.map(|t| format!("，一次往返中位 {t:.0} ms")).unwrap_or_default(),
                if self.status_reads != 0 {
                    format!("；等撮合开启时读状态 {} 次", self.status_reads)
                } else {
                    String::new()
                },
                if self.verify_error.is_empty() {
                    String::new()
                } else {
                    format!("；核对读取失败：{}", self.verify_error)
                }
            );
        } else if let Some(wait) = wait {
            text += &format!(
                "｜下一次 {} 开始{}",
                bj(now + wait, false),
                if wait <= WARM_MS {
                    "，正在准备（登录、授权额度、撮合状态、推送订阅）"
                } else {
                    "，提前 1 分钟准备"
                }
            );
        } else {
            text += "：推送一有变化就看，另外每 30 秒读一次、开场前 15 分钟每 2 秒";
        }
        text + &moment + &self.presend_text()
    }

    pub fn first_plan(&self, now: i64) -> String {
        let s = &self.settings;
        let mut moments: std::collections::BTreeSet<i64> = std::collections::BTreeSet::new();
        let mut spans: Vec<[i64; 2]> = vec![];
        let mut windows: Vec<W> = self.track.values().cloned().collect();
        windows.sort_by_key(|w| w.borrow().start);
        for w in &windows {
            let b = w.borrow();
            let rule = b.rule();
            let (at, end) = (self.moment(&b), b.end());
            if at != 0 && now < at + QUIET_AFTER_MS && s.price_at(rule.key, b.start) > 0 {
                moments.insert(at);
            }
            if self.live_cents(rule) > 0 && now < end - LIVE_STOP_MS {
                match spans.last_mut() {
                    Some(last) if last[1] >= b.start => last[1] = last[1].max(end),
                    _ => spans.push([b.start, end]),
                }
            }
        }
        let told = |items: Vec<(i64, String)>| -> String {
            let mut out = vec![];
            let mut day = day_of(now);
            for (at, text) in items {
                let prefix = if day_of(at) != day { bj(at, true).chars().take(6).collect::<String>() } else { String::new() };
                out.push(format!("{prefix}{text}"));
                day = day_of(at);
            }
            out.join("、")
        };
        let mut parts = vec![];
        if !moments.is_empty() {
            let shown: Vec<i64> = moments.iter().take(8).copied().collect();
            parts.push(format!(
                "盘前抢单时刻 {}{}",
                told(shown.iter().map(|at| (*at, bj(*at, false))).collect()),
                if moments.len() > shown.len() { format!(" 等 {} 个", moments.len()) } else { String::new() }
            ));
        }
        if !spans.is_empty() {
            let whole = (if self.planned_ms != 0 { self.planned_ms } else { now }) + HORIZON_MS;
            let shown: Vec<(i64, String)> = spans
                .iter()
                .take(4)
                .map(|[a, b]| {
                    (
                        *a,
                        if *b < whole {
                            format!("{}–{}", bj(*a, false), bj(*b, false))
                        } else {
                            format!("{} 起", bj(*a, false))
                        },
                    )
                })
                .collect();
            parts.push(format!(
                "盘中 {}{}",
                told(shown),
                if spans.len() > 4 { format!(" 等 {} 段", spans.len()) } else { String::new() }
            ));
        }
        if parts.is_empty() { String::new() } else { format!("接下来一天：{}", parts.join("；")) }
    }

    /// How the process itself is doing: the loop's delay, the signing, the orders signed beforehand.
    pub fn speed_text(&self) -> String {
        let mut lags: Vec<f64> = self.loop_lags.iter().copied().collect();
        let mut parts = vec!["独立进程（Rust，盘口一到当场处理、当场发单）".to_string()];
        if !lags.is_empty() {
            let top = lags.iter().copied().fold(0.0, f64::max);
            parts.push(format!("主循环延迟近 1 分钟中位 {:.1} ms、最长 {top:.0} ms", median(&mut lags).unwrap_or(0.0)));
        }
        parts.push("签名：原生 secp256k1（Rust）".into());
        if self.presigned != 0 || self.presign_hits != 0 {
            parts.push(format!("预先签好 {} 张，下单时用上 {} 张", self.presigned, self.presign_hits));
        }
        if self.first_ticks != 0 {
            parts.push(format!("推送当场处理 {} 次", self.first_ticks));
        }
        let (agreed, opened, wire, inflated) = self.stream.compression();
        if opened > 0 {
            parts.push(format!(
                "推送压缩：{agreed}/{opened} 条连接已协商{}",
                if wire > 0 && inflated > 0 {
                    format!("，盘口压到原来的 {:.0}%", wire as f64 * 100.0 / inflated as f64)
                } else {
                    String::new()
                }
            ));
        }
        if let Some((firsts, behind, copies)) = self.stream.hedge() {
            let each: Vec<String> = firsts.iter().map(u64::to_string).collect();
            parts.push(format!(
                "推送 {} 条连接：各自先到 {} 次{}",
                firsts.len(),
                each.join("/"),
                behind
                    .map(|b| format!("，同一份盘口后到的比先到的晚 中位 {b:.1} ms（{copies} 次；这就是多开连接省下的）"))
                    .unwrap_or_default()
            ));
        }
        if self.index_looks != 0 || self.index_late != 0 {
            parts.push(format!(
                "盘中由指数带来的检查 {} 次{}",
                self.index_looks,
                if self.index_late != 0 {
                    format!("（另有 {} 次指数到达时已超过 {} 秒）", self.index_late, g(INDEX_FRESH_MS as f64 / 1000.0))
                } else {
                    String::new()
                }
            ));
        }
        format!("速度：{}", parts.join("｜"))
    }

    pub fn net_line(&self) -> String {
        let host = self.api.host.clone();
        let net = crate::http::http().net_of(&host);
        let trips: Vec<(String, f64)> = self.api.trips.borrow().iter().cloned().collect();
        let mut reads: Vec<f64> = trips.iter().filter(|(m, _)| m == "GET").map(|(_, ms)| *ms).collect();
        let mut writes: Vec<f64> = trips.iter().filter(|(m, _)| m != "GET").map(|(_, ms)| *ms).collect();
        let spread = |xs: &mut Vec<f64>| {
            let low = xs.iter().copied().fold(f64::INFINITY, f64::min);
            format!("中位 {:.0} ms（最快 {low:.0}）", median(xs).unwrap_or(0.0))
        };
        let mut connect: Vec<f64> = net.connect.iter().copied().collect();
        let mut parts = vec![format!("服务在 {}", if self.region.is_empty() { "未知区域" } else { &self.region })];
        if !connect.is_empty() {
            parts.push(format!("到 {host} 新建连接 {}（TCP+TLS，2～3 个来回）", spread(&mut connect)));
        }
        if !net.edge.is_empty() {
            parts.push(format!("入口 {}", net.edge));
        }
        if self.api.keys.len() > 1 {
            parts.push(format!(
                "API Key 在用第 {} 把（共 {} 把，被限流就换下一把，主用的冷却完就换回来）",
                self.api.active.get() + 1,
                self.api.keys.len()
            ));
        }
        // (how near Predict is: by the fastest read — a large list's takes long wherever it is asked for)
        let nearest = reads.iter().copied().fold(f64::INFINITY, f64::min);
        if !reads.is_empty() {
            parts.push(format!("读一次 {}", spread(&mut reads)));
        }
        if !writes.is_empty() {
            parts.push(format!("下单 / 撤单一次 {}", spread(&mut writes)));
        }
        if reads.is_empty() && writes.is_empty() && connect.is_empty() {
            return "网络：还没有请求".into();
        }
        let hint = if nearest.is_finite() && nearest >= 60.0 {
            "｜最快的一次读取也超过 60 ms：这个区域离 Predict 的服务器不近，可以用 ruletaker latency 在别的区域量一下"
        } else {
            ""
        };
        format!("网络（不含排队）：{}{hint}", parts.join("｜"))
    }

    pub fn speed_line(&self, now: i64) -> String {
        let Some(sp) = self.speed_30d(now) else { return String::new() };
        let best = sp.get("best").cloned().unwrap_or(Value::Null);
        let ms = |key: &str| -> String {
            match sp.get(key).and_then(Value::as_f64) {
                None => "—".into(),
                Some(v) => format!(
                    "{v:.0} ms{}",
                    best.get(key).and_then(Value::as_f64).map(|b| format!("（最快 {b:.0}）")).unwrap_or_default()
                ),
            }
        };
        let cs = course_speed(&self.recs, now - 30 * DAY_MS);
        format!(
            "下单速度（近 30 天真实订单 {} 张，{} 张有成交）：盘口变化→推送到达 中位 {}{}、到达→发出 {}{}、发出→应答 {}{}",
            sp.i("orders"),
            sp.i("filled"),
            ms("lag"),
            if sp.i("rest_orders") > 0 {
                format!("（REST 先看到的 {} 张：盘口变化→读到 中位 {}）", sp.i("rest_orders"), ms("rest"))
            } else {
                String::new()
            },
            ms("own"),
            sp.get("wake").and_then(Value::as_f64).map(|w| format!("［其中到达→开始处理 {w:.0} ms］")).unwrap_or_default(),
            ms("trip"),
            cs.map(|c| format!(
                "｜盘中由指数带来的 {} 张：指数到达→发出 中位 {:.0} ms（最快 {:.0}）",
                c.i("orders"),
                c.get("own").and_then(Value::as_f64).unwrap_or(0.0),
                c.get("best").and_then(Value::as_f64).unwrap_or(0.0)
            ))
            .unwrap_or_default()
        )
    }

    pub fn account_line(&self) -> String {
        let Some(wallet) = &self.wallet else {
            return "账户：没有设置 PREDICT_PRIVATE_KEY（只能 off / paper）".into();
        };
        let bal = match self.usdt {
            Some(u) => format!("USDT {}", comma(from_wei(u), 2)),
            None => format!("USDT 未读到（{}）", if self.balance_error.is_empty() { "尚未读取" } else { &self.balance_error }),
        };
        let bnb = self.bnb.map(|b| format!("｜BNB {:.4}", from_wei(b))).unwrap_or_default();
        let maker = &wallet.maker;
        let open = open_cost(self.recs.open().into_iter().map(|(_, r)| r));
        format!(
            "账户：{} {}…{}｜{bal}{bnb}｜{}{}{}",
            wallet.kind(),
            &maker[..6.min(maker.len())],
            &maker[maker.len().saturating_sub(4)..],
            if self.api.usable() { "已登录" } else { "未登录" },
            if self.settings.mode == "on" && !self.ready() {
                format!("｜未就绪：{}", self.not_ready_why())
            } else {
                String::new()
            },
            if open > 0.0 { format!("｜在途和未结算 ${}", comma(open, 2)) } else { String::new() }
        ) + &self
            .claims
            .as_ref()
            .filter(|(_, found)| found.usd >= super::watch::CLAIM_LEAST_USD)
            .map(|(_, found)| format!("｜没领取的赢单{}约 ${}", if found.more { "至少" } else { "" }, comma(found.usd, 2)))
            .unwrap_or_default()
    }

    /// When a rule next begins to buy, its name, its window's start: at the makers' moment (RULE_LEAD_MINUTES; without one the
    /// start itself stands for it: the book is watched all along), in its own seconds before the start, or in the course. A
    /// rule that records only beside real ones, and the US stocks' — one every quarter hour —, only where nothing else is ahead.
    pub fn next_buy(&self, now: i64) -> Option<(i64, &'static str, i64)> {
        let s = &self.settings;
        let mut next: Option<(u8, i64, i64, &'static str)> = None;
        for w in self.track.values() {
            let Ok(b) = w.try_borrow() else { continue };
            let (rule, start) = (b.rule(), b.start);
            let before = if rule.stock() {
                start - s.stock.at_ms
            } else if rule.follow {
                self.follow_from(&b)
            } else if rule.momentum {
                start - HEDGE_FROM_MS
            } else {
                Some(self.moment(&b)).filter(|at| *at != 0).unwrap_or(start)
            };
            let ahead = Some(before).filter(|at| *at > now && s.price_at(rule.key, start) > 0);
            let course = Some(super::flow::course_of(rule, start).0).filter(|at| *at > now && self.live_cents(rule) > 0);
            for at in ahead.into_iter().chain(course) {
                let after = if rule.stock() { 2 } else { u8::from(self.mode_of(rule) != s.mode) };
                let one = (after, at, start, rule.name);
                if next.is_none_or(|best| one < best) {
                    next = Some(one);
                }
            }
        }
        next.map(|(_, at, start, name)| (at, name, start))
    }

    /// next_buy()'s rule, said to record only when it does beside real ones.
    fn next_name(&self, name: &str) -> String {
        let paper = RULES.iter().find(|r| r.name == name).is_some_and(|r| self.mode_of(r) != self.settings.mode);
        format!("{name}{}", if paper { "（只记录）" } else { "" })
    }

    /// The status's first lines, for a phone's first screen: whether it buys now, and when it next will; the day's money, and
    /// how far off the loss line is; whether all the orders hang on is well, and what went wrong last.
    pub fn verdict(&self, now: i64) -> Vec<String> {
        let s = &self.settings;
        let why = if s.mode == "on" { self.least_block() } else { String::new() };
        let mut buys = match s.mode.as_str() {
            "on" if why.is_empty() => "✅ 真实吃单，现在没有拦着的".to_string(),
            "on" => format!("⏸ 现在不下单：{why}"),
            "paper" => "🧪 只记录，不下真单".to_string(),
            _ => "⏹ 关着，一张单都不下".to_string(),
        };
        if s.mode == "off" {
            return vec![buys];
        }
        match self.next_buy(now) {
            Some((at, name, start)) if at == start => buys += &format!("｜下一场 {}：{}", bj(start, true), self.next_name(name)),
            Some((at, name, start)) => {
                buys += &format!("｜下一次出手 {}：{}（{} 开场）", bj(at, true), self.next_name(name), bj(start, false));
            }
            None if self.planned_ms != 0 => buys += "｜接下来一天没有要做的场次",
            None => {}
        }
        let today = day_of(now);
        let real = s.mode == "on";
        let settled = if real {
            self.today_pnl()
        } else {
            self.recs.values().filter(|r| r.sv("mode") == "paper" && r.sv("settled_day") == today).map(|r| r.f("pnl")).sum()
        };
        let mut money_line =
            format!("今天{}：已结算 {}，花了 ${}", if real { "" } else { "（只记录）" }, money(settled), comma(self.spent_today(now, &s.mode), 2));
        if real {
            let open = self.open_risk(None);
            if open > 0.0 {
                money_line += &format!("，没结算的 ${}", comma(open, 2));
            }
            money_line += &match (self.loss_floor(), self.risk_left(None)) {
                (Some(floor), _) if !self.loss_stop_why().is_empty() => format!("｜停机线 {}：今天已停机，/resume 解除", money(floor)),
                (Some(floor), Some(left)) => {
                    format!("｜停机线 {}，没结算的全算亏还差 ${}", money(floor), comma(left.max(0.0), 2))
                }
                _ => "｜没设日亏损停机线".to_string(),
            };
            let (stuck, usd) = self.stuck();
            if !stuck.is_empty() {
                let name = |key: &String| self.recs.get(key).map(|r| r.s("name")).filter(|n| !n.is_empty()).unwrap_or_else(|| key.clone());
                let names: Vec<String> = stuck.iter().take(3).map(name).collect();
                money_line += &format!(
                    "｜⚠️ {} 场一直没结算（{}{}），成本 ${}{}：到 Predict 网站核对过，发 /resume 就不再算进来",
                    stuck.len(),
                    names.join("、"),
                    if stuck.len() > names.len() { "…" } else { "" },
                    comma(usd, 2),
                    if self.loss_cap != 0.0 { "，每天都占着停机额度" } else { "" }
                );
            }
        }
        // (what stops every order is the first line's already)
        let told = |name: &str| match name {
            "数据库" => why.starts_with("记录写不进数据库"),
            "登录和账户" => why.starts_with("真实交易未就绪"),
            "API Key" => why.starts_with("Predict 接口限流冷却中"),
            _ => false,
        };
        let wrong: Vec<String> = self.troubles_now(now).into_iter().filter(|(name, _)| !told(name)).map(|(_, text)| text).collect();
        let mut health = if !wrong.is_empty() {
            format!("⚠️ {}", wrong.join("；"))
        } else if real && why.is_empty() {
            "✅ 登录、推送、行情、余额、时钟都正常".to_string()
        } else {
            "推送、行情、时钟都正常".to_string()
        };
        if crate::util::replaced(&self.exe) {
            health += "｜新版本已装好、还没换上（现在是旧版本在跑）：空闲时运行 bash deploy/gcp/rt.sh restart";
        }
        if !self.error.is_empty() {
            let at = self.errors.back().map(|(at, _)| format!("（{}）", bj(*at, true))).unwrap_or_default();
            health += &format!("｜最近问题{at}：{}", self.error);
        }
        vec![buys, money_line, health]
    }

    /// The status: its verdict() first, then everything in detail.
    pub fn status(&self) -> String {
        let now = self.now();
        let s = &self.settings;
        let recs = &self.recs;
        // (an opening rule buys in the first minute alone: its own line says so)
        let in_course = RULES.iter().any(|r| !r.opening() && self.live_cents(r) > 0);
        let today = day_of(now);
        let mut head = format!(
            "规则吃单 {}（独立服务）：{}（RULE_TAKER={}{}）｜{}，盘口一有就买，到开场前 {} 秒",
            super::control::version(),
            mode_name(&s.mode),
            self.env_mode,
            if s.mode != self.env_mode { format!("，运行中调成 {}", s.mode) } else { String::new() },
            if in_course { "开场前吃" } else { "只在开场前吃" },
            STOP_MS / 1000
        );
        if in_course {
            head += &format!(
                "；设了盘中价格的规则开场后接着买（开场 {} 秒后到结束前 {} 秒，第 1 分钟最高按盘前的价格）",
                LIVE_START_MS / 1000,
                LIVE_STOP_MS / 1000
            );
        }
        let by_index = |r: &Rule| (r.follow || r.momentum) && crate::rules::live_rule(s, r) || r.opening() && self.live_cents(r) > 0;
        let by_index = RULES.iter().any(by_index);
        if s.index_hold_s > 0.0 && (in_course || by_index) {
            head += &format!(
                "；按币安行情下单的（原油按价差、黄金盘中、跌后买跌、开场溢价）同一个判断要连续 {} 秒才下单（RULE_INDEX_HOLD_S）",
                g(s.index_hold_s)
            );
        }
        if s.mode == "on" && !s.paper_rules.is_empty() {
            let names: Vec<&str> = s.paper_rules.iter().filter_map(|k| crate::rules::rule_of(k)).map(|r| r.name).collect();
            head += &format!("｜只记录不下单的规则（RULE_PAPER_RULES）：{}", names.join("、"));
        }
        if let (Some(left), Some(last)) = (self.calendar_left(now), self.cal_last) {
            if left <= super::CALENDAR_WARN_DAYS {
                head += &if left == 0 {
                    format!("｜⛔ CME 休市日历只排到 {last}，不再下单：{}", super::CALENDAR_ADD)
                } else {
                    format!("｜⚠️ CME 休市日历只排到 {last}（还剩 {left} 天）")
                };
            }
        }
        if s.max_day_usd != 0.0 {
            head += &format!(
                "｜每天最多花 ${}（今天已花 ${}）",
                g(s.max_day_usd),
                comma(self.spent_today(now, &s.mode), 2)
            );
        }
        if let Some(floor) = self.loss_floor() {
            let open = self.open_risk(None);
            head += &format!(
                "｜日亏损停机线 {}（今天已结算 {}{}{}）",
                money(floor),
                money(self.today_pnl()),
                if open > 0.0 {
                    format!("，没结算的 ${}，全亏的话 {}", comma(open, 2), money(self.today_pnl() - open))
                } else {
                    String::new()
                },
                if self.loss_stop_why().is_empty() { "" } else { "，今天已停机：/resume 解除" }
            );
        }
        let error = self.stream.error();
        head += &format!(
            "｜推送 {}",
            if self.stream.connected() {
                "已连接".to_string()
            } else if self.stream.wanted.borrow().is_empty() {
                // (no market to watch: no connection, by design — not a fault)
                STREAM_IDLE.to_string()
            } else {
                format!("未连接{}", if error.is_empty() { String::new() } else { format!("（{error}）") })
            }
        );
        if let (Some(index), true) = (&self.index, in_course || self.index_wanted()) {
            let e = index.error.borrow().clone();
            head += &format!(
                "｜币安指数 {}",
                if index.connected.get() {
                    "已连接".to_string()
                } else {
                    format!("未连接{}", if e.is_empty() { String::new() } else { format!("（{e}）") })
                }
            );
        }
        let mut lines = self.verdict(now);
        lines.extend([String::new(), head]);
        if let Some(trouble) = self.stream.compression_trouble() {
            lines.push(format!("⚠ {trouble}"));
        }
        if s.mode == "on" {
            let open = self.uncapped();
            if !open.is_empty() {
                lines.push(format!("⚠️ {open}"));
            }
        }
        lines.push(self.account_line());
        if s.mode != "off" {
            lines.push(self.fast_line(now));
            let pace = self.presend_pace_text();
            if !pace.is_empty() {
                lines.push(format!("⚠️ {pace}"));
            }
            let slow = self.presend_slow_text(now);
            if !slow.is_empty() {
                lines.push(format!("⚠️ {slow}"));
            }
            let plan = self.first_plan(now);
            if !plan.is_empty() {
                lines.push(plan);
            }
            // (the break windows of a holiday evening in the next two days: left out — rules::windows)
            let holiday = crate::rules::holiday_text(&crate::rules::holiday_evenings(s, now, now + 2 * DAY_MS));
            if !holiday.is_empty() {
                lines.push(format!("📅 CME 节假日的晚上，不买：{holiday}"));
            }
            lines.push(self.speed_text());
            let speed = self.speed_line(now);
            if !speed.is_empty() {
                lines.push(speed);
            }
            lines.push(self.net_line());
        }
        for market in ["gold", "oil"] {
            let name = market_name(market);
            lines.push(format!(
                "{name}：{}{}",
                if s.on(market) { "开" } else { "关" },
                if s.on(market) {
                    format!("｜每场最多 {} 份", g(s.shares_of(market) as f64))
                } else {
                    "（这个市场的规则都不做）".to_string()
                }
            ));
            if !s.on(market) {
                continue;
            }
            if market == "gold" {
                if let Some((day, bps)) = self.preopen_latest(now) {
                    lines.push(format!(
                        "· 休市前 {PREOPEN_MINUTES} 分钟溢价（币安标记价比指数，每分钟收盘的中位）：{} {bps:+.1} 基点，{}",
                        day.get(5..).unwrap_or(&day),
                        crate::rules::preopen_note(bps).1
                    ));
                }
            }
            for rule in RULES.iter().filter(|r| r.market == market) {
                // (the dearest window's: 黄金休市 4 档's may have their own, one of them at least bought before its start)
                let (cents, during) = (s.top_price(rule.key), self.live_cents(rule));
                if cents <= 0 && during <= 0 {
                    let why = if rule.opening() { "RULE_GOLD_START=off" } else { "价格设为 0" };
                    lines.push(format!("· {}：不做（{why}）", rule.name));
                    continue;
                }
                let nxt = self.track.values().filter(|w| w.borrow().rule == rule.key).min_by_key(|w| w.borrow().start);
                let st = if s.mode != "off" && cents > 0 {
                    Some(watch_stats(recs, rule.key, self.mode_of(rule), now - 30 * DAY_MS, cents))
                } else {
                    None
                };
                let cs =
                    if s.mode != "off" { Some(course_stats(recs, rule.key, self.mode_of(rule), now - 30 * DAY_MS)) } else { None };
                let mut line = if rule.follow {
                    let f = &s.follow;
                    format!(
                        "· {} 按币安 {} 价差买涨或跌 {}",
                        rule.name,
                        rule.spec().symbol,
                        if cents > 0 {
                            format!("≤{cents}¢（{}）", crate::rules::follow_from_text(f, now))
                        } else {
                            "盘前不买".into()
                        }
                    )
                } else if rule.opening() {
                    let o = &s.opening;
                    let mut line = format!(
                        "· {} 买{} ≤{during}¢{}：开场那一刻币安溢价（标记价比指数高多少）≥{} 基点，才在开场后 {} 秒内买",
                        rule.name,
                        rule.word(),
                        if self.mode_of(rule) == "paper" && s.mode == "on" { "（只记录）" } else { "" },
                        g(o.bps),
                        OPENING_UNTIL_MS / 1000
                    );
                    if o.shares > 0 {
                        line += &format!("｜每场最多 {} 份", o.shares);
                    }
                    let since = now - 30 * DAY_MS;
                    let seen = crate::rules::opening_stats(recs, rule, self.mode_of(rule), since, o.bps, during);
                    let seen = crate::rules::opening_text(&seen, rule.word(), o.bps, during);
                    if !seen.is_empty() {
                        line += &format!("｜近 30 天{seen}");
                    }
                    line
                } else {
                    let each = if rule.key == "gold_shut" { crate::rules::shut_each_text(s, now) } else { None };
                    format!(
                        "· {} 买{} {}",
                        rule.name,
                        rule.word(),
                        match each {
                            Some(each) => format!("每场单独设价（{each}）"),
                            None if cents > 0 && rule.momentum => format!(
                                "≤{cents}¢（开场前 {} 秒起，上一个 15 分钟已经跌了 {} 基点以上才买）",
                                HEDGE_FROM_MS / 1000,
                                g(HEDGE_MARGIN_BPS)
                            ),
                            None if cents > 0 => format!("≤{cents}¢"),
                            None => "盘前不买".into(),
                        }
                    )
                };
                if during > 0 && !rule.opening() {
                    // (a momentum rule's first: the premium judges gold's other rules in their course, never this one — as
                    // live_guard has it)
                    let note = if rule.momentum {
                        format!("开场后 {} 秒内，上一个 15 分钟收跌、指数没比起点高才买", HEDGE_UNTIL_MS / 1000)
                    } else if rule.market == "gold" && s.gold_live.by_premium() {
                        format!(
                            "按币安价差：已走的加上价差还会拉的，预期领先 ≥{} 基点才买，中性 {} 基点",
                            g(s.gold_live.bps),
                            g(s.gold_live.mid_bps)
                        )
                    } else if rule.follow {
                        format!("按已走的和价差算，预期领先 ≥{} 基点才买", g(s.follow.live_bps))
                    } else {
                        lead_note(rule)
                    };
                    line += &format!("｜盘中 ≤{during}¢（{note}）");
                }
                if rule.follow {
                    let f = &s.follow;
                    line += &format!(
                        "｜溢价（标记价比指数高多少）减去 {} 基点后 ≥{} 买涨、≤−{} 买跌，中间不买；开场后再加上指数已经走的；一场只买一边",
                        g(f.mid_bps),
                        g(f.bps),
                        g(f.bps)
                    );
                    if let Some(sum) = follow_summary(recs, rule.key, self.mode_of(rule), now - 30 * DAY_MS) {
                        line += &format!("｜近 30 天{sum}");
                    }
                }
                if rule.momentum && s.hedge_shares > 0 {
                    line += &format!("｜每场最多 {} 份", s.hedge_shares);
                }
                // (its last settled windows won less than their price needs: said where it is seen first)
                if let Some(f) = crate::rules::recent_form(recs, rule.key, crate::rules::FORM_WINDOWS).filter(|f| f.t("below")) {
                    line += &format!("｜⚠️ {}", crate::rules::form_text(&f));
                }
                line += &format!("：{}", rule.when);
                if let Some(w) = nxt {
                    let b = w.borrow();
                    line += &format!(
                        "｜{} {}{}",
                        if b.start <= now { "这一场" } else { "下一场" },
                        bj(b.start, true),
                        if b.word.is_empty() { String::new() } else { format!("：{}", b.word) }
                    );
                }
                if let Some(st) = st.filter(|st| st.i("watched") != 0) {
                    // (the windows offered at the price in force when each was watched: said so when that is not today's)
                    let (lo, hi) = (st.get("cents_lo").and_then(Value::as_i64), st.get("cents_hi").and_then(Value::as_i64));
                    let then = match (lo, hi) {
                        (Some(l), Some(h)) if l == h && l == cents => None,
                        (Some(l), Some(h)) if l == h => Some(format!("≤{l}¢（当时的规则价）")),
                        (Some(l), Some(h)) => Some(format!("≤{l}～{h}¢（当时的规则价）")),
                        _ => None,
                    };
                    line += &format!(
                        "｜近 30 天看了 {} 场，{} 场有 {}的卖单",
                        st.i("watched"),
                        st.i("offered"),
                        then.clone().unwrap_or_else(|| format!("≤{cents}¢ "))
                    );
                    if let Some(avg) = st.get("offer_avg").and_then(Value::as_f64).filter(|a| *a != 0.0) {
                        line += &format!("（平均 {} 份）", g(avg));
                    }
                    if then.is_some() {
                        if let Some(n) = st.get("best_in").and_then(Value::as_i64) {
                            line += &format!("，按现在的 ≤{cents}¢ 算有 {n} 场");
                        }
                    }
                    if let Some(best) = st.get("best_mid").and_then(Value::as_f64) {
                        line += &format!("，最低卖价中位 {:.0}¢", best * 100.0);
                    }
                    if let Some(lead) = st.get("open_lead").and_then(Value::as_f64) {
                        line += &format!("，撮合开启在开场前中位 {lead:.0} 秒");
                    }
                    if let Some(lead) = st.get("offer_lead").and_then(Value::as_f64) {
                        line += &format!("，卖单首次出现在开场前中位 {lead:.0} 分钟");
                    }
                    if st.i("lost") != 0 {
                        line += &format!(
                            "，{} 场的卖单没买到就没了（存活中位 {:.1} 秒）",
                            st.i("lost"),
                            st.get("life").and_then(Value::as_f64).unwrap_or(0.0) / 1000.0
                        );
                    }
                    if st.i("won") != 0 {
                        line += &format!(
                            "，买到的 {} 场从卖单出现到被吃掉中位 {:.1} 秒",
                            st.i("won"),
                            st.get("won_life").and_then(Value::as_f64).unwrap_or(0.0) / 1000.0
                        );
                    }
                    // (the offers got against the offers missed: did the others take the better ones?)
                    if st.i("missed_told") != 0 {
                        let rate = |right: i64, told: i64| if told > 0 { format!("{:.0}%", 100.0 * right as f64 / told as f64) } else { "—".into() };
                        line += &format!(
                            "；结算后：买到的 {} 场{} {}/{}（{}），没买到的 {} 场买了的话{} {}/{}（{}）",
                            st.i("bought_told"),
                            rule.word(),
                            st.i("bought_right"),
                            st.i("bought_told"),
                            rate(st.i("bought_right"), st.i("bought_told")),
                            st.i("missed_told"),
                            rule.word(),
                            st.i("missed_right"),
                            st.i("missed_told"),
                            rate(st.i("missed_right"), st.i("missed_told"))
                        );
                    }
                }
                if let Some(cs) = cs.filter(|cs| cs.i("windows") != 0) {
                    let shares = cs.f("shares");
                    line += &format!(
                        "｜盘中近 30 天买到 {} 场 {} 份（均价 {:.1}¢）",
                        cs.i("windows"),
                        g(shares),
                        if shares != 0.0 { cs.f("cost") / shares * 100.0 } else { 0.0 }
                    );
                    if cs.i("settled") != 0 {
                        line += &format!(
                            "，已结算 {} 场：赢 {} 输 {}，{}",
                            cs.i("settled"),
                            cs.i("wins"),
                            cs.i("losses"),
                            money(cs.f("pnl"))
                        );
                    }
                }
                lines.push(line);
            }
        }
        if s.mode != "off" && s.stock.mode != "off" {
            lines.extend(self.stock_status(now));
        }
        if s.mode != "off" {
            let mut all = races(recs, &s.mode, now - 30 * DAY_MS);
            if s.mode == "on" && !s.paper_rules.is_empty() {
                // (the rules that record only: their windows beside the real ones, newest first — each order says 只记录)
                all.extend(races(recs, "paper", now - 30 * DAY_MS).into_iter().filter(|r| s.paper_rule(&r.s("rule"))));
                all.sort_by_key(|r| std::cmp::Reverse(r.i("start_ms")));
            }
            // (the break's first window: the morning's pre-break premium beside it)
            for row in all.iter_mut() {
                let start = row.i("start_ms");
                if row.s("rule") == "gold_shut" && crate::config::shut_slot(start) == Some(0) {
                    if let Some(p) = self.preopen.get(&day_of(start)) {
                        row.insert("preopen".into(), json!(p.f("bps")));
                    }
                }
            }
            let rows: Vec<&Obj> = all.iter().take(RACES_SHOWN).collect();
            if !rows.is_empty() {
                lines.push(format!(
                    "抢单记录（最近 {} 场，北京时间；“开始被吃 / 被吃光”是卖单出现之后多久，按 Predict 盘口自己的时间戳）：",
                    rows.len()
                ));
                let summary = race_summary(&all);
                if !summary.is_empty() {
                    lines.push(format!("  近 30 天：{summary}"));
                }
                for row in rows {
                    lines.push(format!("  {}", race_text(row)));
                }
            }
        }
        if s.mode != "off" {
            // (the oil break rule on Binance's premium: its windows reviewed — bought or not —, in the mode the rule itself
            // runs in: one that only records beside real ones has its records under "paper")
            let own = |r: &Obj| crate::rules::rule_of(&r.s("rule")).map(|rule| self.mode_of(rule)).unwrap_or(s.mode.as_str());
            let mut reviewed: Vec<&Obj> = recs
                .values()
                .filter(|r| r.t("follow") && r.obj("lean").is_some() && r.i("start_ms") >= now - 7 * DAY_MS && r.s("mode") == own(r))
                .collect();
            reviewed.sort_by_key(|r| -r.i("start_ms"));
            reviewed.truncate(FOLLOW_REVIEW_SHOWN);
            if !reviewed.is_empty() {
                let recorded = s.mode == "on" && reviewed.iter().all(|r| r.s("mode") == "paper");
                lines.push(format!(
                    "原油按价差逐场{}（最近 {} 场，北京时间；溢价 = 标记价比指数高多少，基点）：",
                    if recorded { "（只记录，没真买）" } else { "" },
                    reviewed.len()
                ));
                for r in reviewed {
                    lines.push(format!("  {}", crate::rules::follow_review(r)));
                }
            }
        }
        for (mode, word) in [("on", "今天"), ("paper", "今天（只记录，没真买）")] {
            let mine: Vec<&Obj> =
                recs.values().filter(|r| r.s("mode") == mode && day_of(r.i("start_ms")) == today && filled(r) > DUST).collect();
            if mine.is_empty() {
                continue;
            }
            let done: Vec<&&Obj> = mine.iter().filter(|r| !r.none("pnl")).collect();
            lines.push(format!(
                "{word}：{} 场买到 {} 份，成本 ${}{}",
                mine.len(),
                g(mine.iter().map(|r| filled(r)).sum()),
                comma(mine.iter().map(|r| cost(r)).sum(), 2),
                if done.is_empty() {
                    String::new()
                } else {
                    format!("；已结算 {} 场 {}", done.len(), money(done.iter().map(|r| r.f("pnl")).sum()))
                }
            ));
        }
        // (gold's and oil's: a US stock window every quarter would push them out — the stock section counts its own)
        let mut last: Vec<&Obj> = recs.values().filter(|r| filled(r) > DUST && !r.s("rule").starts_with("stock_")).collect();
        last.sort_by_key(|r| -r.i("start_ms"));
        for r in last.into_iter().take(5) {
            let rule = rule_of(&r.s("rule")).unwrap_or(&RULES[0]);
            let live = course_part(r).0;
            lines.push(format!(
                "  {} {} 买{} {:.1}¢×{}{}{}{}",
                bj(r.i("start_ms"), true),
                rule.name,
                if r.s("side") == "up" { "涨" } else { "跌" },
                avg_price(r) * 100.0,
                g(filled(r)),
                if live > DUST { format!("（其中盘中 {} 份）", g(live)) } else { String::new() },
                if r.s("mode") == "paper" { "（只记录）" } else { "" },
                if r.none("pnl") { "（待结算）".to_string() } else { format!(" → {}", money(r.f("pnl"))) }
            ));
        }
        lines.join("\n")
    }

    pub fn summary(&self) -> Value {
        let now = self.now();
        let mut lags: Vec<f64> = self.loop_lags.iter().copied().collect();
        let mut windows: Vec<(i64, String, W)> =
            self.track.iter().map(|(s, w)| (w.borrow().start, s.clone(), w.clone())).collect();
        windows.sort_by_key(|x| x.0);
        json!({
            "version": super::control::version(), "mode": self.settings.mode, "env_mode": self.env_mode, "paused": self.paused,
            "blocked": if self.settings.mode == "on" { self.least_block() } else { String::new() }, "ready": self.ready(),
            "region": self.region, "usdt": self.usd(None).map(jf), "stream_connected": self.stream.connected(), "fast": self.fast,
            // (the day's orders are among the recent records alone; the day's P&L as the loss stop holds it)
            "records": self.recs.len(), "today_spent": jf(self.spent_today(now, &self.settings.mode)),
            "today_pnl": jf(self.today_pnl()),
            "speed_30d": self.speed_30d(now).map(Value::Object).unwrap_or(Value::Null),
            "loop_lag_ms": median(&mut lags).map(jf),
            "windows": windows.iter().take(20).map(|(start, slug, w)| {
                let b = w.borrow();
                json!({"slug": slug, "rule": b.rule, "start_ms": start, "market": b.market.as_ref().and_then(|m| m.get("id").cloned()), "word": b.word})
            }).collect::<Vec<_>>(),
            "error": self.error,
            // (for the deployment's commands: whether a restart now would come in the way of a race, and when it would not)
            "busy_in_s": self.busy_in(now).map(|ms| ms / 1000),
            "quiet_at": self.quiet_from(now, RESTART_QUIET_MS).map(|at| bj(at, true)),
            "next_buy": self.next_buy(now).map(|(at, name, _)| format!("{} {}", bj(at, true), self.next_name(name))),
        })
    }
}

/// A follow rule's windows bought since ``since_ms`` (the mode's own): how many, of each side, and the settled ones' result —
/// "买了 5 场（涨 2、跌 3），已结算 4 场：赢 3 输 1，+$12.30"; None with none.
pub fn follow_summary(recs: &crate::rules::Recs, rule: &str, mode: &str, since_ms: i64) -> Option<String> {
    let bought: Vec<&Obj> = recs
        .values()
        .filter(|r| r.s("rule") == rule && r.s("mode") == mode && r.i("start_ms") >= since_ms && r.t("follow"))
        .filter(|r| crate::rules::filled(r) > DUST)
        .collect();
    if bought.is_empty() {
        return None;
    }
    let ups = bought.iter().filter(|r| r.s("side") == "up").count();
    let done: Vec<f64> = bought.iter().filter(|r| !r.none("pnl")).map(|r| r.f("pnl")).collect();
    let mut text = format!("买了 {} 场（涨 {ups}、跌 {}）", bought.len(), bought.len() - ups);
    if !done.is_empty() {
        text += &format!(
            "，已结算 {} 场：赢 {} 输 {}，{}",
            done.len(),
            done.iter().filter(|p| **p > DUST).count(),
            done.iter().filter(|p| **p < -DUST).count(),
            money(done.iter().sum())
        );
    }
    Some(text)
}

//! The watch over the service itself: what keeps it from trading, told once it lasts — the sign-in, the pushes, the database,
//! every API key cooling, the balance, the wallet's events, an order whose fate stays unknown —, told again ahead of the next
//! windows while it still does, and its end told too; and the background tasks kept running: one that ended by itself is said
//! and started again.
use super::*;
use crate::rules::{RULES, live_rule};
use crate::sync::{running, spawn};
use crate::util::{bj, comma};
use crate::wallet::PREDICT_EXCHANGE;
use std::collections::BTreeMap;

/// How often the lasting failures are looked for (ms); how long one lasts before it is told — and with the taker needing
/// speed within TROUBLE_SOON_MS —; told again after this long, still there, ahead of such a stretch; and how long one must be
/// gone to be over (a push that comes back for seconds is no end of it).
pub const TROUBLES_EVERY_MS: i64 = 10_000;
pub const TROUBLE_MS: i64 = 5 * 60_000;
pub const TROUBLE_NEAR_MS: i64 = 60_000;
pub const TROUBLE_SOON_MS: i64 = 15 * 60_000;
pub const TROUBLE_AGAIN_MS: i64 = 30 * 60_000;
pub const TROUBLE_OVER_MS: i64 = 60_000;
/// An approval missing is the operator's to make, and nothing gets better for waiting: told again no sooner than this. Markets on
/// a protocol unknown here must be gone this long to be over: a US stock window is followed for minutes, a batch every quarter
/// hour.
pub const APPROVAL_AGAIN_MS: i64 = 3 * 3_600_000;
pub const MOVED_OVER_MS: i64 = 20 * 60_000;
/// A balance this old, with its reads failing, is a trouble (ms).
pub const BALANCE_OLD_MS: i64 = 10 * 60_000;
/// This machine's clock and Predict's this far apart (ms) is a trouble: every moment here — the makers', a window's stop — is
/// this machine's. The same step back between two turns is a clock set back (mind_clock).
pub const CLOCK_OFF_MS: i64 = 1_000;
/// The state database's daily copy: made at the first quiet moment — no window near for BACKUP_QUIET_MS — from BACKUP_HOUR
/// (Beijing) on, tried again BACKUP_AGAIN_MS after one that failed, BACKUP_KEEP days kept.
pub const BACKUP_HOUR: u32 = 8;
pub const BACKUP_QUIET_MS: i64 = 20 * 60_000;
pub const BACKUP_AGAIN_MS: i64 = 3_600_000;
pub const BACKUP_KEEP: usize = 7;
/// What the account won is looked for once a day, when the day's copy is made: what nobody claimed this long after its market
/// resolved (ms), told from this much on (USDT). The day it was told, kept over a restart.
pub const CLAIM_AFTER_MS: i64 = DAY_MS;
pub const CLAIM_LEAST_USD: f64 = 1.0;
pub const CLAIMS: &str = "control:claims";
/// A background task that ended is started again this long after its last start at the soonest (s), and said this often at the
/// most (s).
pub const SIDE_AGAIN_S: f64 = 5.0;
pub const SIDE_TOLD_S: f64 = 600.0;

/// A failure that lasts: since when, last seen when, told when (0: not yet), and in words.
#[derive(Clone, Debug, Default, PartialEq)]
pub struct Trouble {
    pub since: i64,
    pub last: i64,
    pub told: i64,
    pub text: String,
}

/// What the real orders one exchange settles come to (Taker::real_orders; none of its windows followed now: Taker::needs).
#[derive(Clone, Debug, PartialEq)]
pub struct RealOrders {
    /// the most one of them takes of the balance (USDT)
    pub usd: f64,
    pub names: Vec<&'static str>,
    pub windows: usize,
    pub first: i64,
}

fn each_once<'a>(names: impl Iterator<Item = &'a str>) -> String {
    let names: std::collections::BTreeSet<&str> = names.collect();
    names.into_iter().collect::<Vec<_>>().join("、")
}

impl Taker {
    /// What keeps this taker from trading, or from seeing, at ``now``: each failure's name and its words.
    pub fn troubles_now(&self, now: i64) -> Vec<(&'static str, String)> {
        let mut out = vec![];
        let real = self.settings.mode == "on";
        let error = self.store.error();
        if !error.is_empty() {
            out.push(("数据库", format!("记录写不进数据库（{error}），真实单一张都不下")));
        }
        if self.settings.mode == "off" {
            return out;
        }
        if real && self.journal.synced.failed.load(std::sync::atomic::Ordering::SeqCst) {
            out.push(("订单日志", "订单日志落不到磁盘上（磁盘满了或坏了？）：照常下单，但这时机器断电会找不回刚发出的单".into()));
        }
        if real && self.wallet.is_some() && !self.ready() {
            out.push(("登录和账户", format!("登录或账户核对没过（{}），真实单一张都不下", self.not_ready_why())));
        }
        if self.cooling() > 0.0 {
            out.push(("API Key", "所有 API Key 都在限流冷却，不看盘口也不下单".into()));
        }
        if let Some(moved) = self.moved_text() {
            out.push(("市场协议", moved));
        }
        let (second, first): (Vec<_>, Vec<_>) =
            self.approval_texts().into_iter().partition(|(exchange, _)| *exchange == PREDICT_EXCHANGE);
        for (name, short) in [("新协议授权", second), ("交易所授权", first)] {
            if !short.is_empty() {
                out.push((name, short.into_iter().map(|(_, text)| text).collect::<Vec<_>>().join("；")));
            }
        }
        if !self.by_market.is_empty() && !self.stream.connected() {
            let why = self.stream.error();
            let why = if why.is_empty() { String::new() } else { format!("（{why}）") };
            out.push(("盘口推送", format!("Predict 推送连不上{why}，只剩 REST 读盘口，会比别人慢")));
        }
        if let Some(off) = self.clock_word() {
            out.push(("时钟", format!("{off}。到点发单、到点停都按这台机器的时间算")));
        }
        if let Some(index) = self.index.as_ref().filter(|i| self.index_wanted() && !i.connected.get()) {
            let why = index.error.borrow().clone();
            let why = if why.is_empty() { String::new() } else { format!("（{why}）") };
            out.push(("币安行情", format!("币安推送连不上{why}，按价差的、盘中的规则可能不下单")));
        }
        if real && self.presend_feed_wanted(now) {
            if let Some(feed) = self.presend_feed.as_ref().filter(|f| !f.ok()) {
                let state = feed.state.borrow().clone();
                out.push(("钱包事件推送", format!("钱包事件推送没连上（{}），预发单一张都不发", if state.is_empty() { "连接中" } else { &state })));
            }
        }
        if real && !self.balance_error.is_empty() && now - self.balance_ms >= BALANCE_OLD_MS {
            let old = if self.balance_ms > 0 {
                format!("用的还是 {} 分钟前读到的余额", (now - self.balance_ms) / 60_000)
            } else {
                "一直没读到过，下单时不按余额限制份数".to_string()
            };
            out.push(("链上余额", format!("链上余额读不到（{}），{old}", self.balance_error)));
        }
        let lost: Vec<&Obj> = self
            .recs
            .open()
            .into_iter()
            .map(|(_, r)| r)
            .filter(|r| r.sv("mode") == "on" && rec_orders(r).any(|o| !o.t("paper") && o.state() == "unknown"))
            .collect();
        if let Some(first) = lost.first() {
            let name = if first.t("name") { first.s("name") } else { first.s("slug") };
            out.push((
                "查不到结果的单",
                format!("有 {} 场的单一直查不到下成没有（{name}{}），占着份数和额度", lost.len(), if lost.len() > 1 { " 等" } else { "" }),
            ));
        }
        out
    }

    /// The windows followed whose markets our orders cannot be sent to (on a protocol unknown here), in words — known a day
    /// ahead, when Predict lists them; None while there is none.
    pub fn moved_text(&self) -> Option<String> {
        let moved: Vec<(&'static str, i64)> = self
            .track
            .values()
            .filter_map(|w| w.try_borrow().ok().filter(|b| b.unknown_protocol && b.market.is_none()).map(|b| (b.rule().name, b.start)))
            .collect();
        let first = moved.iter().map(|(_, start)| *start).min()?;
        Some(format!(
            "Predict 把这些规则的市场放到了一种新协议上，这个版本不认识，到时一张都买不到：{}（{} 场，最早 {}）",
            each_once(moved.iter().map(|(name, _)| *name)),
            moved.len(),
            bj(first, true)
        ))
    }

    /// The real orders of the windows followed, by the exchange they go to (their markets found): the most one of them takes
    /// of the balance, whose they are, and the first window's start.
    pub fn real_orders(&self) -> BTreeMap<&'static str, RealOrders> {
        let mut out: BTreeMap<&'static str, RealOrders> = Default::default();
        for w in self.track.values() {
            let Ok(b) = w.try_borrow() else { continue };
            let rule = b.rule();
            let Some(market) = b.market.as_ref().filter(|_| self.mode_of(rule) == "on") else { continue };
            let info = crate::predict::parse_market(market, self.config.fee_bps);
            let cents = self.settings.top_price(rule.key).max(self.settings.live_price(rule.key));
            let usd = info.most(self.settings.shares_for(rule) as f64 * cents as f64 / 100.0);
            let of = out.entry(info.exchange()).or_insert(RealOrders { usd: 0.0, names: vec![], windows: 0, first: b.start });
            of.usd = of.usd.max(usd);
            of.names.push(rule.name);
            of.windows += 1;
            of.first = of.first.min(b.start);
        }
        out
    }

    /// What the exchanges are needed for: real_orders(), and of one that none of the windows followed now goes to what it was
    /// last needed for (``needed``), while a rule of that takes real orders still. A US stock window is followed for minutes
    /// only: between two batches its exchange wants the approval as much.
    pub fn needs(&self) -> BTreeMap<&'static str, RealOrders> {
        let now = self.real_orders();
        let real = |r: &Rule| self.mode_of(r) == "on" && (live_rule(&self.settings, r) || self.live_cents(r) > 0);
        let still = |name: &&'static str| {
            RULES.iter().any(|r| r.name == *name && real(r)) && !now.values().any(|orders| orders.names.contains(name))
        };
        let mut out = self.needed.clone();
        for orders in out.values_mut() {
            orders.windows = 0;
            orders.names.retain(still);
        }
        out.retain(|_, orders| !orders.names.is_empty());
        out.extend(now);
        out
    }

    /// The exchanges the account has not approved for as much USDT as an order of theirs takes (needs(); as last read — one not
    /// read yet is not among them), each in words: whose windows, the first, and what the operator is to do.
    pub fn approval_texts(&self) -> Vec<(&'static str, String)> {
        let short = |exchange: &str, usd: f64| self.allowance.get(exchange).is_some_and(|(_, a)| *a < crate::wallet::to_wei(usd));
        self.needs()
            .into_iter()
            .filter(|(exchange, orders)| short(exchange, orders.usd))
            .map(|(exchange, orders)| {
                let first = bj(orders.first, true);
                let when = if orders.windows > 0 { format!("{} 场，最早 {first}", orders.windows) } else { format!("最近一场 {first}") };
                let whose = each_once(orders.names.iter().copied());
                (exchange, format!("{}，到时一张都买不到：{whose}（{when}）", super::look::approval_word(exchange)))
            })
            .collect()
    }

    /// What is said once a failure that was told is gone: right again — or, of what only windows ask for, that none does any more.
    fn over_text(&self, name: &str, trouble: &Trouble) -> String {
        let lasted = lasted_text(trouble.last - trouble.since);
        let needed = |second: bool| self.needs().keys().any(|exchange| (*exchange == PREDICT_EXCHANGE) == second);
        match name {
            "市场协议" => format!("ℹ️ 规则吃单：现在盯着的场次里没有那种协议的市场了（持续了 {lasted}）"),
            "新协议授权" | "交易所授权" if !needed(name == "新协议授权") => {
                format!("ℹ️ 规则吃单：{name}还没做，但现在没有真实单要用到它，先不提醒了")
            }
            _ => format!("✅ 规则吃单：{name}恢复了（坏了 {lasted}）"),
        }
    }

    /// This machine's clock CLOCK_OFF_MS or more from Predict's, in words (BookStream::clock_off); None while it is not.
    pub fn clock_word(&self) -> Option<String> {
        let off = self.stream.clock_off().filter(|off| off.abs() >= CLOCK_OFF_MS)?;
        let s = off.abs() as f64 / 1000.0;
        Some(if off > 0 {
            format!("这台机器的时间比 Predict 快 {s:.1} 秒，或者推送都晚到这么久")
        } else {
            format!("这台机器的时间比 Predict 慢 {s:.1} 秒")
        })
    }

    /// The wall clock set back since the last turn by CLOCK_OFF_MS or more (against the clock that only goes on): what was to
    /// be done "so long after the last time" is due now — the orders being followed (a rest on the book to be withdrawn), the
    /// plan, the readiness, the balance, the windows' own reads —, not once the clock is again where it was.
    pub fn mind_clock(&mut self) {
        let (wall, steady) = (self.now(), mono());
        let (was_wall, was_steady) = std::mem::replace(&mut self.clock_seen, (wall, steady));
        let back = ((steady - was_steady) * 1000.0) as i64 - (wall - was_wall);
        if was_wall == 0 || wall >= was_wall || back < CLOCK_OFF_MS {
            return;
        }
        crate::warn!("规则吃单：这台机器的时间往回调了 {:.1} 秒，排着的事现在就做", back as f64 / 1000.0);
        self.note(&format!("这台机器的时间往回调了 {:.1} 秒", back as f64 / 1000.0));
        for at in [
            &mut self.planned_ms,
            &mut self.warm_ms,
            &mut self.ready_ms,
            &mut self.balance_ms,
            &mut self.balance_retry_ms,
            &mut self.holiday_next_ms,
        ] {
            if *at > wall {
                *at = 0;
            }
        }
        for w in self.track.values() {
            if let Ok(mut b) = w.try_borrow_mut() {
                let b = &mut *b;
                for at in [&mut b.look_ms, &mut b.probe_ms, &mut b.status_ms] {
                    if *at > wall {
                        *at = 0;
                    }
                }
            }
        }
        let keys: Vec<String> = self.recs.open().into_iter().map(|(key, _)| key.clone()).collect();
        for key in keys {
            let orders = self.recs.get_mut(&key).and_then(|r| r.get_mut("orders")).and_then(Value::as_array_mut);
            for o in orders.into_iter().flatten().filter_map(Value::as_object_mut) {
                if o.i("next_ms") > wall {
                    o.insert("next_ms".into(), json!(wall));
                }
            }
        }
    }

    /// The lasting failures looked for every TROUBLES_EVERY_MS: told, told again, told over (see above).
    pub fn watch_troubles(&mut self, now: i64) {
        if (now - self.troubles_ms).abs() < TROUBLES_EVERY_MS {
            return;
        }
        self.troubles_ms = now;
        self.needed = self.needs();
        let here = self.troubles_now(now);
        for (name, text) in here {
            let t = self.troubles.entry(name).or_insert_with(|| Trouble { since: now, ..Default::default() });
            t.last = now;
            t.text = text;
        }
        let near = self.busy_in(now).is_some_and(|left| left <= TROUBLE_SOON_MS);
        // (a push connection that is down now is tried again at once, not after minutes)
        self.stream.hurry.set(near);
        let mut said = vec![];
        let ended = self.stream.ended.get() + self.index.as_ref().map(|i| i.ended.get()).unwrap_or(0);
        if ended > self.ended_seen {
            self.ended_seen = ended;
            said.push(format!("🚨 规则吃单：推送连接的任务自己停了（累计 {ended} 次），已经重新启动；原因在日志里（rt.sh logs）"));
        }
        for (name, t) in self.troubles.iter_mut() {
            if t.last != now {
                continue;
            }
            let lasted = now - t.since;
            let due = if t.told == 0 {
                lasted >= if near { TROUBLE_NEAR_MS } else { TROUBLE_MS }
            } else {
                near && now - t.told >= if name.ends_with("授权") { APPROVAL_AGAIN_MS } else { TROUBLE_AGAIN_MS }
            };
            if due {
                let ahead = if near { "，马上就有场次" } else { "" };
                said.push(format!("🚨 规则吃单：{}。已经 {}{ahead}；会一直自动重试，好了再告诉你", t.text, lasted_text(lasted)));
                t.told = now;
                crate::warn!("规则吃单：{name} 的问题已经 {} 秒", lasted / 1000);
            }
        }
        // (gone for TROUBLE_OVER_MS: over — said when it was told)
        let gone = |name: &str| if name == "市场协议" { MOVED_OVER_MS } else { TROUBLE_OVER_MS };
        let over: Vec<&'static str> =
            self.troubles.iter().filter(|(name, t)| now - t.last >= gone(name)).map(|(name, _)| *name).collect();
        for name in over {
            if let Some(t) = self.troubles.shift_remove(name).filter(|t| t.told > 0) {
                said.push(self.over_text(name, &t));
            }
        }
        for text in said {
            self.alarm(&text);
        }
    }
}

/// The day's copy of the state database made, when it is time (see BACKUP_HOUR), on a thread of its own: the records, the
/// settings saved in the bot, the day's loss stop — a disk's or a database's mishap costs a day at the most.
pub fn back_up(me: &Me) {
    let (path, day) = {
        let mut t = me.borrow_mut();
        let now = t.now();
        let day = day_of(now);
        if t.backup_day == day || !t.store.persistent() || running(&t.backing_up) || now - t.backup_ms < BACKUP_AGAIN_MS {
            return;
        }
        let quiet = t.busy_in(now).is_none_or(|left| left >= BACKUP_QUIET_MS);
        if !quiet || crate::util::wall(now, crate::util::BEIJING_MS).1 < BACKUP_HOUR {
            return;
        }
        t.backup_ms = now;
        let path = t.store.path.clone();
        if crate::store::backups(&path).iter().any(|p| p.to_string_lossy().ends_with(&format!("-{day}.sqlite3"))) {
            t.backup_day = day; // (made before a restart)
            return;
        }
        (path, day)
    };
    let weak = Rc::downgrade(me);
    let task = spawn(async move {
        let on = day.clone();
        let made = tokio::task::spawn_blocking(move || crate::store::back_up(&path, &on, BACKUP_KEEP)).await;
        let Some(me) = weak.upgrade() else { return };
        let mut t = me.borrow_mut();
        match made.unwrap_or_else(|e| Err(format!("备份的线程出错：{e}"))) {
            Ok(_) => {
                t.backup_day = day;
                t.backup_error.clear();
            }
            Err(e) => {
                crate::warn!("规则吃单：数据库{e}");
                if t.backup_error.is_empty() {
                    t.alarm(&format!("⚠️ 规则吃单：今天的数据库备份没做成（{e}），每小时再试一次；交易不受影响"));
                }
                t.backup_error = e;
            }
        }
    });
    me.borrow_mut().backing_up = Some(task);
}

/// What the account has won and nobody claimed, looked for once a day at the quiet moment of the day's copy, and said when it is
/// there: a win stays shares until it is claimed on Predict's site, and buys nothing till then. A read that fails is tried again
/// an hour later; nothing of it holds the trading up.
pub fn mind_claims(me: &Me) {
    let (api, account, now, day) = {
        let mut t = me.borrow_mut();
        let now = t.now();
        let day = day_of(now);
        let read = t.claims.as_ref().is_some_and(|(on, _)| *on == day);
        if read || running(&t.claiming) || t.settings.mode != "on" || now - t.claims_ms < BACKUP_AGAIN_MS || t.cooling() > 0.0 {
            return;
        }
        let Some(account) = t.wallet.as_ref().map(|w| w.maker.clone()) else { return };
        let quiet = t.busy_in(now).is_none_or(|left| left >= BACKUP_QUIET_MS);
        if !quiet || crate::util::wall(now, crate::util::BEIJING_MS).1 < BACKUP_HOUR {
            return;
        }
        t.claims_ms = now;
        (t.api.clone(), account, now, day)
    };
    let weak = Rc::downgrade(me);
    let task = spawn(async move {
        let read = api.unclaimed(&account, now - CLAIM_AFTER_MS).await;
        let Some(me) = weak.upgrade() else { return };
        let mut t = me.borrow_mut();
        match read {
            Ok(found) => {
                if found.usd >= CLAIM_LEAST_USD && t.store.get_str(CLAIMS) != day {
                    t.store.put(CLAIMS, &json!(day));
                    let text = format!("💰 规则吃单：{}。领取之前这些钱不能用来下单", unclaimed_text(&found));
                    t.alarm(&text);
                }
                t.claims = Some((day, found));
            }
            Err(e) => crate::warn!("规则吃单：没领取的赢单读不到（{}），一小时后再试", clean_error(&e)),
        }
    });
    me.borrow_mut().claiming = Some(task);
}

/// What was won and not claimed, in words.
pub fn unclaimed_text(found: &crate::predict::Unclaimed) -> String {
    format!(
        "有 {}{} 场赢了的单结算一天多还没领取，{}约 ${}：看看自动领取的程序是不是停了，也可以到 Predict 网站的持仓页自己领",
        if found.more { "至少 " } else { "" },
        found.markets,
        if found.more { "至少" } else { "" },
        comma(found.usd, 2)
    )
}

fn lasted_text(ms: i64) -> String {
    if ms >= 3_600_000 {
        format!("{} 小时 {} 分钟", ms / 3_600_000, ms / 60_000 % 60)
    } else {
        format!("{} 分钟", (ms / 60_000).max(1))
    }
}

/// A background task of the service: what it does, in words, and how to start it again.
pub struct Side {
    pub name: &'static str,
    pub task: JoinHandle<()>,
    again: Box<dyn Fn() -> JoinHandle<()>>,
    /// how often it ended by itself; when it was last started, and last said to have ended (monotonic s)
    pub ends: u32,
    began: f64,
    told: f64,
}

impl Side {
    /// The task started, and kept for starting again.
    pub fn start<F: std::future::Future<Output = ()> + 'static>(name: &'static str, make: impl Fn() -> F + 'static) -> Side {
        let again: Box<dyn Fn() -> JoinHandle<()>> = Box::new(move || spawn(make()));
        Side { name, task: again(), again, ends: 0, began: mono(), told: f64::NEG_INFINITY }
    }

    /// (the tests': as if it had been started SIDE_AGAIN_S before)
    #[cfg(test)]
    pub fn aged(&mut self) {
        self.began -= SIDE_AGAIN_S;
    }
}

/// The background tasks looked over: none of them ends while the service runs — one that did (a panic) is said and started
/// again.
pub fn mind(me: &Me, side: &mut [Side]) {
    for s in side.iter_mut().filter(|s| s.task.is_finished()) {
        if mono() - s.began < SIDE_AGAIN_S || me.borrow().stop.is_set() {
            continue;
        }
        s.ends += 1;
        s.began = mono();
        s.task = (s.again)();
        let text = format!("🚨 规则吃单：后台任务“{}”自己停了（第 {} 次），已经重新启动；原因在日志里（rt.sh logs）", s.name, s.ends);
        if mono() - s.told >= SIDE_TOLD_S {
            s.told = mono();
            me.borrow().alarm(&text);
        } else {
            crate::warn!("{text}");
        }
    }
}

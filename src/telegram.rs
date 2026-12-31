//! Telegram: the fills, the results and the problems pushed to the chats (TELEGRAM_CHAT_ID), and — with TELEGRAM_COMMANDS=on —
//! the admin's commands (ADMIN_USER_ID): /menu（按钮菜单）, /status, /check（自检）, /test（挂单测试）, /pause, /resume, /mode,
//! /replay（回放）, /id. The menu's buttons run the same commands; the ones that start real orders (resume, live trading, the
//! order test) ask first, and a "yes" older than a minute is not taken. Why the bot may not answer is kept (getMe, a webhook,
//! the polling's failures, a command from someone not the admin) for the self-check, and logged when it changes.
//!
//! Sending needs no polling, so the token of the bot on Railway can carry the notifications; the commands poll for updates
//! (getUpdates), which only one process may do per token — they come through a bot of this service's own: TELEGRAM_COMMAND_TOKEN
//! (its replies go back through it), or TELEGRAM_BOT_TOKEN when that one is this service's alone. The command menu is
//! registered at the start (setMyCommands).
use crate::predict::{Req, Transport};
use crate::sync::{Event, sleep, spawn};
use crate::util::{Py, RemoteError, Res, clean_error, mono};
use futures_util::future::LocalBoxFuture;
use serde_json::{Value, json};
use std::cell::{Cell, RefCell};
use std::collections::VecDeque;
use std::rc::Rc;

pub const API: &str = "https://api.telegram.org";
pub const LIMIT: usize = 3900;
pub const CONFIRM_S: i64 = 60;
/// What was typed or tapped this long before it came here (the service stopped, Telegram out of reach) is not run any more.
pub const LATE_S: i64 = 60;
/// The most updates Telegram gives in one answer.
const UPDATES_MOST: usize = 100;
/// whoever is not the admin is answered (their /id, that the bot is the admin's) this far apart at the most, all of them
/// together (s): many never fill the queue the alarms wait in, nor hold them up
pub const STRANGER_GAP_S: f64 = 10.0;
/// the distinct users not the admin kept count of (since the start), for the self-check
pub const STRANGERS_KEPT: usize = 16;
/// The messages waiting at the most, and how long an alarm Telegram did not take waits for its next round (s)
pub const QUEUE_MOST: usize = 200;
pub const ALARM_RETRY_S: f64 = 15.0;
/// How long after one of the bot's two loops ended by a fault it is begun again — twice as long for each fault that came upon
/// the one before (the loop had not run LOOP_FINE times that long since), LOOP_DOUBLINGS times at most: 3 s … 192 s. A loop
/// that cannot run at all is tried now and then, not every three seconds for good.
pub const LOOP_RESTART_S: f64 = 3.0;
pub const LOOP_FINE: f64 = 20.0;
pub const LOOP_DOUBLINGS: u32 = 6;
pub const COMMANDS: [(&str, &str); 13] = [
    ("menu", "菜单：按钮操作（状态、自检、暂停、恢复、切换模式、挂单测试、设置、复盘、回放）"),
    ("settings", "设置：点一项改价格、份数、每天上限、停机线（/set 设置名 数值 改成任意值，一条消息可写几行）"),
    ("review", "复盘：近 30 天的场次、胜负、盈亏（/review 7、/review all）"),
    ("replay", "回放：录下的盘口——列出场次，点一场看它逐毫秒的经过（/replay 12-04 06:45）"),
    ("peers", "对比：和 RULE_PEERS 里的账户逐场比谁买了、什么时候、什么价（/peers 昨天、/peers 7）"),
    ("status", "状态（模式、下一场、抢单记录、今天的盈亏）"),
    ("rules", "同 /status（和 Railway 机器人的 /rules 一样的内容）"),
    ("check", "自检：登录、账户、余额、授权、下单接口、推送"),
    ("test", "挂单测试：挂一张约 $1 的低价单、查到、撤掉"),
    ("pause", "暂停开新单（挂着的单当场撤）"),
    ("resume", "恢复"),
    ("mode", "切换模式：/mode off | paper | on"),
    ("id", "查你的用户 ID 和这个聊天的 ID"),
];

pub type Handler = Rc<dyn Fn(String, String) -> LocalBoxFuture<'static, String>>;
pub type Chat = (i64, i64);
/// A message waiting to go: the chat, the text, the bot's token, its buttons.
#[derive(Clone, Debug)]
pub struct Outgoing {
    pub chat: Chat,
    pub text: String,
    /// the bot it goes through
    pub token: String,
    pub markup: Option<Value>,
    /// kept until Telegram takes it (Telegram::alarm), and how many rounds it failed so far
    pub alarm: bool,
    pub tries: u64,
}
/// The control page's settings (console::view): the groups and their fields, each with its value, presets and help.
pub type SettingsView = Rc<dyn Fn() -> Value>;

/// What a setting put to a value (None: back to the settings file's) lets the taker risk more than now, in words; [] when
/// nothing (console::loosened).
pub type Loosens = Rc<dyn Fn(&str, Option<&str>) -> Vec<String>>;

/// The settings' fields, every group's in turn.
fn fields(view: &Value) -> Vec<Value> {
    view.as_array()
        .map(|gs| gs.iter().flat_map(|g| g["fields"].as_array().cloned().unwrap_or_default()).collect())
        .unwrap_or_default()
}

/// The values a field's buttons offer (a choice's option, a number's or a text's preset).
fn preset_values(field: &Value) -> Vec<String> {
    field["presets"]
        .as_array()
        .map(|ps| {
            ps.iter()
                .map(|p| match p {
                    Value::Array(o) => o.first().map(crate::util::py_str).unwrap_or_default(),
                    other => crate::util::py_str(other),
                })
                .collect()
        })
        .unwrap_or_default()
}

/// How much of a value a button of the settings' list shows.
pub const BUTTON_VALUE_CHARS: usize = 24;

/// ``text`` within ``most`` characters: "…" for what is past them.
fn brief(text: &str, most: usize) -> String {
    if text.chars().count() <= most {
        return text.to_string();
    }
    format!("{}…", text.chars().take(most).collect::<String>())
}

/// A field's value as the control page shows it: a choice by its option's name, 0 as "不做" / "不限", with its unit.
fn shown(field: &Value, value: &str) -> String {
    if field.s("kind") == "choice" {
        let named = field["presets"]
            .as_array()
            .and_then(|ps| ps.iter().find(|p| p[0].as_str() == Some(value)).and_then(|p| p[1].as_str().map(String::from)));
        return named.unwrap_or_else(|| value.to_string());
    }
    if value.is_empty() {
        return "（空）".into();
    }
    let zero = field.s("zero");
    if value == "0" && !zero.is_empty() {
        return zero;
    }
    match field.s("unit").as_str() {
        "$" => format!("${value}"),
        "" => value.to_string(),
        "¢" => format!("{value}¢"),
        unit => format!("{value} {unit}"),
    }
}

/// The menu card's head (a line or two of what is in force) and the mode in force.
pub type MenuHead = Rc<dyn Fn() -> (String, String)>;

/// What a failure to reach the commands' bot usually means, and what to do.
pub fn hint(text: &str) -> &'static str {
    if ["401", "Unauthorized", "404", "Not Found"].iter().any(|w| text.contains(w)) {
        "（机器人 Token 不对：到 @BotFather 核对，再 bash deploy/gcp/rt.sh edit 改）"
    } else if text.contains("HTTP 409") || text.contains("Conflict") {
        "（另一个程序也在用这个机器人收消息——同一个 Token 只能一个程序收：给本服务单独建一个机器人）"
    } else if text.contains("chat not found") {
        "（还没在机器人的对话里按 Start，或 TELEGRAM_CHAT_ID 写错了）"
    } else if text.contains("blocked") || text.contains("Forbidden") {
        "（机器人被屏蔽了，或不在那个群里）"
    } else {
        ""
    }
}

/// The commands a button may run: those that send real orders, or let them go again, only after a "yes".
fn needs_yes(cmd: &str) -> bool {
    matches!(cmd, "/resume" | "/mode on" | "/test" | "/trial" | "/trial buy")
}

/// A typed command that needs the same "yes" (a command's name in a message is a link: one tap sends it), as needs_yes() names
/// it — whatever is written after a command that takes nothing. None: run at once.
fn asks_first(command: &str, args: &str) -> Option<&'static str> {
    let args = args.trim().to_lowercase();
    match (command, args.as_str()) {
        ("/resume", _) => Some("/resume"),
        ("/test", _) => Some("/test"),
        ("/mode", "on") => Some("/mode on"),
        ("/trial", "") => Some("/trial"),
        ("/trial", "buy") => Some("/trial buy"),
        _ => None,
    }
}

/// A command that only stops: run however late it comes — what was to stop while Telegram or the service could not be reached is
/// still to stop, and one too many costs a /resume. (The others, late, are told and not run.)
fn only_stops(command: &str, args: &str) -> bool {
    command == "/pause" || (command == "/mode" && matches!(args.trim().to_lowercase().as_str(), "off" | "paper"))
}

fn button_command(cmd: &str) -> bool {
    matches!(cmd, "/status" | "/check" | "/speed" | "/replay" | "/pause" | "/mode off" | "/mode paper") || needs_yes(cmd)
}

/// What is said at once for a command that takes a while (its answer comes later); "" for the others — and for a /trial that
/// sends nothing (the last one's result asked for again, a word it does not know): its answer is there at once.
fn under_way(command: &str, args: &str) -> &'static str {
    match command {
        "/check" => "🔎 自检中，结果几秒后发来…",
        "/test" => "🧪 挂单测试中（约 $1 的低价单，挂上就撤），结果几秒后发来…",
        "/speed" => "📶 测速中（只读，不下单，约 1 分钟），结果稍后发来…",
        "/peers" => "👥 正在读公开成交（只读，不下单），结果稍后发来…",
        "/trial" if !matches!(args.trim().to_lowercase().as_str(), "" | "buy") => "",
        "/trial" => "🧪 小单实测中（约 21 张 $1 的市价买单，每张最高 1¢，不会成交；/trial buy 另外真实买入约 $1），约半分钟后发来结果…",
        _ => "",
    }
}

/// "3 分钟前" of a time that many seconds ago.
fn ago(seconds: i64) -> String {
    match seconds {
        s if s < 120 => format!("{s} 秒前"),
        s if s < 7200 => format!("{} 分钟前", s / 60),
        s => format!("{} 小时前", s / 3600),
    }
}

/// The card asking for the "yes" (valid CONFIRM_S seconds).
pub fn confirm_card(cmd: &str, now_s: i64) -> (String, Value) {
    let (what, why) = match cmd {
        "/resume" => ("恢复开新单", "恢复后按现在的模式继续：真实吃单模式下会真实下单。"),
        "/mode on" => ("切到真实吃单", "盘口出现规则价以下的卖单就真实下单（不会高于设置文件的 RULE_TAKER）。"),
        "/test" => ("做一次挂单测试", "挂一张约 $1、远低于市价的真实买单，查到后马上撤掉。"),
        "/trial" => ("做小单实测", "发约 21 张 $1 的真实市价买单，每张最高 1¢，不会成交。"),
        "/trial buy" => ("做小单实测（带一次真实买入）", "发约 21 张不会成交的 $1 市价买单，另外真实买入约 $1。"),
        _ => ("执行这个操作", ""),
    };
    (
        format!("确定要{what}吗？\n{why}\n（{CONFIRM_S} 秒内点“确定”有效）"),
        json!({"inline_keyboard": [[{"text": "✅ 确定", "callback_data": format!("y:{now_s}:{cmd}")},
                                    {"text": "取消", "callback_data": "m:"}]]}),
    )
}

/// The card asking for the "yes" to a setting that lets more be risked (``what``, in words): ``data`` is the button's own that
/// was tapped ("s:KEY:VALUE", "r:KEY"), run by the yes as it stands.
fn loosen_card(data: &str, key: &str, what: &[String], now_s: i64) -> (String, Value) {
    let lines: Vec<String> = what.iter().map(|w| format!("· {w}")).collect();
    (
        format!("⚠️ 这样改会放宽：\n{}\n确定要改吗？\n（{CONFIRM_S} 秒内点“确定”有效；收紧的改动不用确认）", lines.join("\n")),
        json!({"inline_keyboard": [[{"text": "✅ 确定", "callback_data": format!("y:{now_s}:{data}")},
                                    {"text": "取消", "callback_data": format!("f:{key}")}]]}),
    )
}

/// A long text cut at line ends into messages of at most ``limit`` characters.
pub fn chunks(text: &str, limit: usize) -> Vec<String> {
    let mut out = vec![];
    let mut part = String::new();
    let mut part_len = 0usize;
    for line in text.split('\n') {
        let mut line: Vec<char> = line.chars().collect();
        while line.len() > limit {
            if !part.is_empty() {
                out.push(std::mem::take(&mut part));
                part_len = 0;
            }
            out.push(line[..limit].iter().collect());
            line = line[limit..].to_vec();
        }
        let line: String = line.iter().collect();
        let n = line.chars().count();
        // (a part begun with the line when there is none — never an empty one sent ahead of a line of the limit's length)
        if part.is_empty() {
            part = line;
            part_len = n;
        } else if part_len + n + 1 > limit {
            out.push(std::mem::replace(&mut part, line));
            part_len = n;
        } else {
            part.push('\n');
            part.push_str(&line);
            part_len += n + 1;
        }
    }
    if !part.is_empty() {
        out.push(part);
    }
    if out.is_empty() {
        out.push(String::new());
    }
    out
}

pub struct Telegram {
    pub token: String,
    pub admin: i64,
    pub commands: bool,
    pub cmd_token: String,
    pub chats: Vec<Chat>,
    pub handler: RefCell<Option<Handler>>,
    pub menu_head: RefCell<Option<MenuHead>>,
    pub settings_view: RefCell<Option<SettingsView>>,
    pub loosens: RefCell<Option<Loosens>>,
    pub enabled: bool,
    pub queue: RefCell<VecDeque<Outgoing>>,
    wake: Event,
    pub sent: Cell<u64>,
    pub failed: Cell<u64>,
    pub error: RefCell<String>,
    offset: Cell<i64>,
    pub stopping: Event,
    pub transport: Rc<dyn Transport>,
    pub base: String,
    /// The commands' bot as Telegram names it (getMe), once it answered.
    pub bot_name: RefCell<String>,
    /// The commands' last failure to be polled (getMe, getUpdates): "" while they come through.
    pub poll_error: RefCell<String>,
    /// A webhook set on the commands' bot (its host): another program takes its updates.
    pub webhook: RefCell<String>,
    /// The last command from someone not ADMIN_USER_ID (their user id, the command); whether the admin's own came since.
    pub stranger: RefCell<Option<(i64, String)>>,
    pub admin_seen: Cell<bool>,
    /// the users not the admin who sent a command since the start (STRANGERS_KEPT at the most), and when one was last answered
    /// (mono s)
    pub strangers: RefCell<std::collections::BTreeSet<i64>>,
    stranger_told: Cell<f64>,
    logged: RefCell<String>,
    /// How often one of the two loops (sending, taking commands) ended by a fault and was begun again, and how long after a
    /// fault that is (LOOP_RESTART_S).
    pub faults: Cell<u64>,
    pub restart_s: Cell<f64>,
    /// the confirm cards whose ✅ was pressed (chat, message, the card's own time and command): a card's yes runs its command
    /// once, however often it is tapped (the menu's message shows a new card, with its own time, for the next one)
    used_yes: RefCell<VecDeque<(i64, i64, String)>>,
    /// When this process began (unix seconds): a command dated before it — sent while the service was down, or the last one
    /// before a restart, its update not yet confirmed — is never run now.
    pub started_s: Cell<i64>,
}

impl Telegram {
    pub fn new(
        token: &str,
        chats: &[Chat],
        admin: i64,
        commands: bool,
        enabled: bool,
        command_token: &str,
        transport: Rc<dyn Transport>,
    ) -> Telegram {
        let chats: Vec<Chat> = if chats.is_empty() && admin != 0 { vec![(admin, 0)] } else { chats.to_vec() };
        Telegram {
            token: token.to_string(),
            admin,
            commands,
            cmd_token: if command_token.is_empty() { token.to_string() } else { command_token.to_string() },
            enabled: enabled && !token.is_empty() && !chats.is_empty(),
            chats,
            handler: RefCell::new(None),
            menu_head: RefCell::new(None),
            settings_view: RefCell::new(None),
            loosens: RefCell::new(None),
            queue: RefCell::new(VecDeque::new()),
            wake: Event::new(),
            sent: Cell::new(0),
            failed: Cell::new(0),
            error: RefCell::new(String::new()),
            offset: Cell::new(0),
            stopping: Event::new(),
            transport,
            base: API.to_string(),
            bot_name: RefCell::new(String::new()),
            poll_error: RefCell::new(String::new()),
            webhook: RefCell::new(String::new()),
            stranger: RefCell::new(None),
            admin_seen: Cell::new(false),
            strangers: RefCell::new(Default::default()),
            stranger_told: Cell::new(f64::NEG_INFINITY),
            logged: RefCell::new(String::new()),
            faults: Cell::new(0),
            restart_s: Cell::new(LOOP_RESTART_S),
            used_yes: RefCell::new(VecDeque::new()),
            started_s: Cell::new(crate::util::now_ms() / 1000),
        }
    }

    pub async fn call(&self, method: &str, payload: Value, timeout: f64, token: &str) -> Res<Value> {
        let token = if token.is_empty() { &self.token } else { token };
        let req = Req {
            url: format!("{}/bot{token}/{method}", self.base),
            payload: Some(Rc::new(serde_json::to_vec(&payload).unwrap_or_default())),
            timeout,
            headers: vec![],
            gate: None,
            trace: None,
        };
        let raw = self.transport.request(req).await?;
        let answer: Value = serde_json::from_slice(&raw).map_err(|_| RemoteError::new("接口未返回有效 JSON"))?;
        if !answer.is_object() || !answer.t("ok") {
            let said = if answer.is_object() {
                answer.get("description").map(crate::util::py_str).unwrap_or_else(|| "None".into())
            } else {
                answer.to_string()
            };
            return Err(RemoteError::new(format!("Telegram 拒绝：{said}")));
        }
        Ok(answer.get("result").cloned().unwrap_or(Value::Null))
    }

    /// Queued for the chats (the configured ones by default), through ``token``'s bot (the notifications' by default).
    pub fn send_to(&self, text: &str, chats: Option<&[Chat]>, token: &str) {
        self.enqueue(text, chats, token, false);
    }

    fn enqueue(&self, text: &str, chats: Option<&[Chat]>, token: &str, alarm: bool) {
        let token_used = if token.is_empty() { self.token.as_str() } else { token };
        let chats = chats.unwrap_or(&self.chats);
        if text.is_empty() || token_used.is_empty() || chats.is_empty() || (token.is_empty() && !self.enabled) {
            return;
        }
        for chat in chats {
            for part in chunks(text, LIMIT) {
                self.push(Outgoing { chat: *chat, text: part, token: token_used.to_string(), markup: None, alarm, tries: 0 });
            }
        }
    }

    /// One more message to go out. Past QUEUE_MOST the oldest that is no alarm makes way — an alarm only for another one.
    fn push(&self, message: Outgoing) {
        let mut queue = self.queue.borrow_mut();
        queue.push_back(message);
        while queue.len() > QUEUE_MOST {
            let at = queue.iter().position(|m| !m.alarm).unwrap_or(0);
            queue.remove(at);
        }
        drop(queue);
        self.wake.set();
    }

    pub fn send(&self, text: &str) {
        self.send_to(text, None, "");
    }

    /// send(), a message that must arrive: kept at the queue's head until Telegram takes it (send_one), however long it is
    /// not to be reached — nothing of it is lost but by the service ending.
    pub fn alarm(&self, text: &str) {
        self.enqueue(text, None, "", true);
    }

    /// To the notifications' chats but the admin's own, which has the bot's reply already.
    pub fn send_others(&self, text: &str) {
        let others: Vec<Chat> = self.chats.iter().filter(|(chat, _)| *chat != self.admin).copied().collect();
        self.enqueue(text, Some(&others), "", false);
    }

    /// An answer to a command: back through the bot the command came to.
    pub fn reply(&self, text: &str, chat: Chat) {
        let token = self.cmd_token.clone();
        self.send_to(text, Some(&[chat]), &token);
    }

    /// A card (a message with buttons) to a chat, through the commands' bot.
    pub fn send_card(&self, chat: Chat, card: (String, Value)) {
        if self.cmd_token.is_empty() {
            return;
        }
        self.push(Outgoing { chat, text: card.0, token: self.cmd_token.clone(), markup: Some(card.1), alarm: false, tries: 0 });
    }

    /// The menu: what is in force now, and a button for each thing the admin does most.
    pub fn menu_card(&self) -> (String, Value) {
        let head = self.menu_head.borrow().clone();
        let (head, mode) = head.map(|f| f()).unwrap_or_default();
        let tick = |m: &str, label: &str| if mode == m { format!("✅ {label}") } else { label.to_string() };
        let b = |text: String, data: &str| json!({"text": text, "callback_data": data});
        let keyboard = json!([
            [b("📊 状态".into(), "c:/status"), b("🔎 自检".into(), "c:/check")],
            [b("⏸ 暂停".into(), "c:/pause"), b("▶️ 恢复".into(), "c:/resume")],
            [
                b(tick("off", "关"), "c:/mode off"),
                b(tick("paper", "只记录"), "c:/mode paper"),
                b(tick("on", "真实吃单"), "c:/mode on")
            ],
            [b("⚙️ 设置".into(), "g:"), b("📈 复盘".into(), "v:30")],
            [b("🧪 挂单测试".into(), "c:/test"), b("📶 测速".into(), "c:/speed")],
            [b("🎞 回放".into(), "c:/replay"), b("🔄 刷新".into(), "m:")],
        ]);
        (format!("📋 规则吃单菜单\n{head}"), json!({"inline_keyboard": keyboard}))
    }

    fn view(&self) -> Value {
        let view = self.settings_view.borrow().clone();
        view.map(|f| f()).unwrap_or(Value::Null)
    }

    /// The settings: one button a field (its group, its name, its value); "•" marks a value saved here or on the page.
    pub fn settings_card(&self) -> (String, Value) {
        let view = self.view();
        let mut rows = vec![];
        for group in view.as_array().map(Vec::as_slice).unwrap_or(&[]) {
            for f in group["fields"].as_array().map(Vec::as_slice).unwrap_or(&[]) {
                let mark = if f.t("saved") { "• " } else { "" };
                // (a long value — a list of accounts — cut short here: the field's own card shows it whole)
                let value = brief(&shown(f, &f.s("value")), BUTTON_VALUE_CHARS);
                rows.push(json!([{"text": format!("{mark}{}·{}：{value}", group.s("group"), f.s("label")),
                                  "callback_data": format!("f:{}", f.s("key"))}]));
            }
        }
        rows.push(json!([{"text": "← 菜单", "callback_data": "m:"}]));
        (
            "⚙️ 设置：点一项看说明、换一个值（当场生效）。• = 在这里或网页上改过的（不是设置文件里的值）".into(),
            json!({"inline_keyboard": rows}),
        )
    }

    /// One field: its value, what it does, a button for each preset (the one in force ticked), back to the settings file's.
    pub fn field_card(&self, key: &str) -> Option<(String, Value)> {
        let field = fields(&self.view()).into_iter().find(|f| f.s("key") == key)?;
        let value = field.s("value");
        let buttons: Vec<Value> = preset_values(&field)
            .into_iter()
            .map(|v| {
                let label = shown(&field, &v);
                json!({"text": if v == value { format!("✅ {label}") } else { label }, "callback_data": format!("s:{key}:{v}")})
            })
            .collect();
        let mut rows: Vec<Value> = buttons.chunks(3).map(|c| Value::Array(c.to_vec())).collect();
        let mut last = vec![];
        if field.t("saved") {
            last.push(json!({"text": "恢复设置文件的值", "callback_data": format!("r:{key}")}));
        }
        last.push(json!({"text": "← 设置", "callback_data": "g:"}));
        rows.push(Value::Array(last));
        let text = format!(
            "⚙️ {}\n现在：{}（{}）\n{}\n别的数值：发 /set {key} 数值",
            field.s("label"),
            shown(&field, &value),
            if field.t("saved") { "在这里或网页上改过的" } else { "设置文件里的" },
            field.s("help")
        );
        Some((text, json!({"inline_keyboard": rows})))
    }

    /// The self-check's Telegram line: (fine, text) — not fine says what keeps the bot from answering, and what to do.
    pub fn health(&self) -> (bool, String) {
        if self.cmd_token.is_empty() && self.token.is_empty() {
            return (false, "Telegram：没设置机器人（不发通知、不收命令；要用的话见 README“Telegram：怎么绑定”）".into());
        }
        let failed = self.failed.get();
        let mut notes = if failed > 0 {
            let error = self.error.borrow().clone();
            format!("；通知发送失败 {failed} 次（{error}{}）", hint(&error))
        } else if self.sent.get() > 0 {
            format!("；已发 {} 条消息", self.sent.get())
        } else {
            String::new()
        };
        if self.faults.get() > 0 {
            notes += &format!("；收发消息的循环出过 {} 次程序错误（都自动重新开始了，原因见日志）", self.faults.get());
        }
        let bot = self.bot_name.borrow().clone();
        let bot = if bot.is_empty() { "（还没连上）".to_string() } else { bot };
        if !self.commands {
            return (
                false,
                format!(
                    "Telegram：TELEGRAM_COMMANDS 不是 on：机器人只发通知、不收命令（菜单、/status 都不会回）——bash deploy/gcp/rt.sh edit 改成 on{notes}"
                ),
            );
        }
        let webhook = self.webhook.borrow().clone();
        if !webhook.is_empty() {
            return (
                false,
                format!(
                    "Telegram：机器人 {bot} 设了 webhook（{webhook}）：别的程序在用这个 Token，本服务收不到命令——给本服务单独建一个机器人{notes}"
                ),
            );
        }
        let error = self.poll_error.borrow().clone();
        if !error.is_empty() {
            return (false, format!("Telegram：收不到命令：{error}{}{notes}", hint(&error)));
        }
        if self.bot_name.borrow().is_empty() {
            return (false, format!("Telegram：正在连接命令机器人（刚启动的话等几秒）{notes}"));
        }
        if self.admin == 0 {
            return (
                false,
                format!(
                    "Telegram：机器人 {bot} 在收命令，但 ADMIN_USER_ID 没填：除了 /id 都不回——给机器人发 /id，把回的用户 ID 填进 ADMIN_USER_ID（bash deploy/gcp/rt.sh edit）{notes}"
                ),
            );
        }
        if let Some((user, command)) = self.stranger.borrow().clone() {
            let many = self.strangers.borrow().len();
            if !self.admin_seen.get() && many > 1 {
                // (not one of them named: anyone may write to the bot, and the last of many is no more likely the admin)
                return (
                    false,
                    format!(
                        "Telegram：有 {many} 个不是 ADMIN_USER_ID（{}）的用户发过命令，管理员自己还没发过：给机器人发 /id，看回的用户 ID 和 ADMIN_USER_ID 是否一样（bash deploy/gcp/rt.sh edit 改）{notes}",
                        self.admin
                    ),
                );
            }
            if !self.admin_seen.get() {
                return (
                    false,
                    format!(
                        "Telegram：用户 {user} 发过 {command}，但 ADMIN_USER_ID 是 {}：要是 {user} 是你，把 ADMIN_USER_ID 改成 {user}（bash deploy/gcp/rt.sh edit）{notes}",
                        self.admin
                    ),
                );
            }
        }
        let fine = failed == 0 && self.faults.get() == 0;
        (fine, format!("Telegram：机器人 {bot} 在收命令（管理员 {}；发 /menu 出按钮菜单）{notes}", self.admin))
    }

    /// Whether someone not the admin may be answered now: STRANGER_GAP_S since the last of them was, whoever they were.
    fn stranger_may_be_told(&self) -> bool {
        let now = mono();
        if now - self.stranger_told.get() < STRANGER_GAP_S {
            return false;
        }
        self.stranger_told.set(now);
        true
    }

    /// The commands' polling failed: kept for the self-check, logged when it changed.
    fn poll_failed(&self, error: &RemoteError) {
        let text = clean_error(error);
        *self.error.borrow_mut() = text.clone();
        *self.poll_error.borrow_mut() = text.clone();
        if *self.logged.borrow() != text {
            crate::warn!("Telegram 收不到命令：{text}{}", hint(&text));
            *self.logged.borrow_mut() = text;
        }
    }

    async fn answer_button(&self, id: &str, text: &str) {
        let token = self.cmd_token.clone();
        let _ = self.call("answerCallbackQuery", json!({"callback_query_id": id, "text": text}), 10.0, &token).await;
    }

    async fn edit_card(&self, chat: i64, message_id: i64, card: (String, Value)) {
        let token = self.cmd_token.clone();
        let payload = json!({"chat_id": chat, "message_id": message_id, "text": card.0, "reply_markup": card.1});
        let Err(error) = self.call("editMessageText", payload, 15.0, &token).await else { return };
        if error.msg.contains("message is not modified") {
            return; // (the card shows that already: nothing to do)
        }
        // not changed for another reason — a message too old to change or deleted, a card Telegram does not take —: the tap
        // looked as if it did nothing. Said in the log; and a refused one is sent as a message of its own (a refusal of
        // that is counted and shown by the self-check)
        crate::warn!("Telegram 卡片没换成：{}", clean_error(&error));
        if error.msg.contains("Telegram 拒绝") || ((400..500).contains(&error.status()) && ![408, 429].contains(&error.status())) {
            self.send_card((chat, 0), card);
        }
    }

    pub fn stop(&self) {
        self.stopping.set();
    }

    pub async fn run(self: Rc<Self>) {
        let sender = spawn(Self::kept(self.clone(), "发消息", |me| Box::pin(Self::send_loop(me))));
        let takes = self.commands && !self.cmd_token.is_empty();
        let poller = takes.then(|| spawn(Self::kept(self.clone(), "收命令", |me| Box::pin(Self::poll_loop(me)))));
        self.stopping.wait().await;
        self.drain(5.0).await;
        sender.abort();
        if let Some(p) = poller {
            p.abort();
        }
    }

    /// One of the bot's two loops, kept at work. Nothing ends one before the service stops but a fault in it (a panic) — and
    /// that took the notices, or the commands, away for as long as the service ran, with nothing said: the loop is begun
    /// again restart_s on, the fault logged, counted (the self-check says so) and, the first time, told.
    async fn kept(self: Rc<Self>, name: &'static str, make: fn(Rc<Self>) -> LocalBoxFuture<'static, ()>) {
        use futures_util::FutureExt;
        let mut row = 0u32; // (the faults one upon the other before this one)
        while !self.stopping.is_set() {
            let began = mono();
            let ended = std::panic::AssertUnwindSafe(make(self.clone())).catch_unwind().await;
            if self.stopping.is_set() {
                return;
            }
            if mono() - began > LOOP_FINE * self.restart_s.get() {
                row = 0;
            }
            let wait = self.restart_s.get() * f64::from(1u32 << row.min(LOOP_DOUBLINGS));
            row += 1;
            self.faults.set(self.faults.get() + 1);
            let how = if ended.is_err() { "出错中断了（程序错误，原因在它上面那几行日志里）" } else { "意外结束了" };
            crate::warn!("Telegram {name}的循环{how}，{wait} 秒后重新开始");
            if self.faults.get() == 1 {
                // (once: were every message to end the loop, this one would too)
                self.alarm(&format!(
                    "⚠️ 规则吃单：Telegram {name}的循环{how}，已自动重新开始；当时那一条消息或命令可能丢了。吃单不受影响。再出现只写进日志（bash deploy/gcp/rt.sh logs）"
                ));
            }
            let _ = self.stopping.wait_for(wait).await;
        }
    }

    pub async fn drain(&self, seconds: f64) {
        let deadline = mono() + seconds;
        while !self.queue.borrow().is_empty() && mono() < deadline {
            self.send_one().await;
        }
    }

    pub async fn send_one(&self) {
        let Some(mut message) = self.queue.borrow_mut().pop_front() else { return };
        let (chat, thread) = message.chat;
        let token = message.token.clone();
        let mut payload = json!({"chat_id": chat, "text": message.text, "disable_web_page_preview": true});
        if thread != 0 {
            payload["message_thread_id"] = json!(thread);
        }
        if let Some(markup) = &message.markup {
            payload["reply_markup"] = markup.clone();
        }
        let mut refused = false;
        for attempt in 0..3u64 {
            match self.call("sendMessage", payload.clone(), 15.0, &token).await {
                Ok(_) => {
                    self.sent.set(self.sent.get() + 1);
                    return;
                }
                Err(error) => {
                    *self.error.borrow_mut() = clean_error(&error);
                    let wait = if error.retry_after > 0 { error.retry_after } else { 1 + attempt * 2 };
                    if (400..500).contains(&error.status()) && ![408, 429].contains(&error.status()) {
                        refused = true;
                        break; // (refused for good: a wrong chat, a bot not in the group)
                    }
                    sleep(wait.min(30) as f64).await;
                }
            }
        }
        if message.alarm && !refused {
            // (Telegram not to be reached: an alarm waits at the head for the next try, ALARM_RETRY_S on — counted failed once)
            message.tries += 1;
            if message.tries == 1 {
                self.failed.set(self.failed.get() + 1);
                crate::warn!("Telegram 警报没发出去，会一直重试：{}", self.error.borrow());
            }
            self.queue.borrow_mut().push_front(message);
            if !self.stopping.is_set() {
                let _ = self.stopping.wait_for(ALARM_RETRY_S).await;
            }
            return;
        }
        self.failed.set(self.failed.get() + 1);
        crate::warn!("Telegram 消息没发出去：{}", self.error.borrow());
    }

    async fn send_loop(self: Rc<Self>) {
        while !self.stopping.is_set() {
            if self.queue.borrow().is_empty() {
                self.wake.clear();
                let _ = self.wake.wait_for(30.0).await;
                continue;
            }
            self.send_one().await;
            sleep(0.35).await; // (Telegram: about one message a second a chat, thirty a second in all)
        }
    }

    async fn poll_loop(self: Rc<Self>) {
        let token = self.cmd_token.clone();
        // who the commands' bot is (a wrong token fails here), and whether another program took its updates (a webhook)
        while !self.stopping.is_set() {
            match self.call("getMe", json!({}), 15.0, &token).await {
                Ok(me) => {
                    *self.bot_name.borrow_mut() = format!("@{}", me.s("username"));
                    break;
                }
                Err(error) => {
                    self.poll_failed(&error);
                    sleep(30.0).await; // (a wrong token stays wrong: asked again now and then, not hammered)
                }
            }
        }
        if let Ok(info) = self.call("getWebhookInfo", json!({}), 15.0, &token).await {
            let url = info.s("url");
            if !url.is_empty() {
                let host = url.split("://").nth(1).unwrap_or(&url).split('/').next().unwrap_or("").to_string();
                crate::warn!(
                    "Telegram：命令机器人 {} 设了 webhook（{host}）：别的程序在用这个 Token，本服务收不到命令——给本服务单独建一个机器人",
                    self.bot_name.borrow()
                );
                *self.webhook.borrow_mut() = host;
            }
        }
        let menu: Vec<Value> = COMMANDS.iter().map(|(c, d)| json!({"command": c, "description": d})).collect();
        let _ = self.call("setMyCommands", json!({"commands": menu}), 15.0, &token).await;
        crate::info!(
            "Telegram 命令机器人 {} 开始收命令（{}）",
            self.bot_name.borrow(),
            if self.admin != 0 { format!("管理员 {}", self.admin) } else { "ADMIN_USER_ID 没填：只回 /id".into() }
        );
        let mut polled = f64::NEG_INFINITY; // (mono s: when the updates were last asked for and came)
        while !self.stopping.is_set() {
            // nothing taken in for LATE_S (the start, Telegram not to be reached): what waits there now was tapped before —
            // asked for at once (no long poll: a tap made while it waits is a new one) and no tap in it is run
            let behind = mono() - polled > LATE_S as f64;
            let wait = if behind { 0 } else { 25 };
            let updates = match self
                .call(
                    "getUpdates",
                    json!({"offset": self.offset.get(), "timeout": wait, "allowed_updates": ["message", "callback_query"]}),
                    35.0,
                    &token,
                )
                .await
            {
                Ok(u) => {
                    if !self.poll_error.borrow().is_empty() {
                        crate::info!("Telegram 收命令恢复正常");
                        self.poll_error.borrow_mut().clear();
                        self.logged.borrow_mut().clear();
                    }
                    u
                }
                Err(error) => {
                    self.poll_failed(&error);
                    sleep(if error.status() == 409 { 10.0 } else { 3.0 }).await; // 409: another process polls this token
                    continue;
                }
            };
            let updates = updates.as_array().map(Vec::as_slice).unwrap_or(&[]);
            let (late, now): (Vec<&Value>, Vec<&Value>) =
                updates.iter().partition(|u| behind && u.get("callback_query").is_some_and(Value::is_object));
            for update in updates {
                self.offset.set(self.offset.get().max(update.i("update_id") + 1));
            }
            self.late_taps(&late);
            for update in now {
                self.on_update(update);
            }
            if updates.len() < UPDATES_MOST {
                polled = mono(); // (a full batch: more of the old ones wait)
            }
        }
    }

    /// The admin's taps on buttons while the service took none in (stopped, Telegram out of reach): not run — what the button
    /// showed may no longer hold, and a tap that did nothing was often made again —, told once. But for those that only stop:
    /// the last of each is run, and told (the taps before it are the same wish).
    fn late_taps(self: &Rc<Self>, late: &[&Value]) {
        let own = |q: &&Value| self.admin != 0 && q.get("from").map(|f| f.i("id")).unwrap_or(0) == self.admin;
        let taps: Vec<&Value> = late.iter().filter_map(|u| u.get("callback_query")).filter(own).collect();
        let stop = |q: &Value| {
            let data = q.s("data");
            let (command, args) = data.strip_prefix("c:")?.split_once(' ').unwrap_or((&data[2..], ""));
            only_stops(command, args).then(|| (command.to_string(), args.to_string()))
        };
        let stops: Vec<Option<(String, String)>> = taps.iter().map(|q| stop(q)).collect();
        let mut told = false;
        for (i, query) in taps.iter().enumerate() {
            let (me, id) = (self.clone(), query.s("id"));
            let msg = query.get("message").cloned().unwrap_or_default();
            let chat = msg.get("chat").and_then(|c| c.get("id")).and_then(Value::as_i64).unwrap_or(self.admin);
            let chat = (chat, msg.i("message_thread_id"));
            if let Some((command, args)) = &stops[i] {
                if stops[i + 1..].iter().flatten().any(|(later, _)| later == command) {
                    spawn(async move { me.answer_button(&id, "").await });
                    continue;
                }
                let name = format!("{command} {args}");
                self.reply(
                    &format!("服务没在收消息时（重启、断网）点的 {} 现在照做：停下来的命令多晚都算", name.trim()),
                    chat,
                );
                self.on_button(query);
                continue;
            }
            spawn(async move { me.answer_button(&id, "服务刚才没在收消息，这一下没有执行：还要的话再点一次").await });
            if !told {
                told = true;
                self.reply("服务没在收消息时（重启、断网）点的按钮没有执行：还要的话再点一次", chat);
            }
        }
    }

    /// One update: /id answered to anyone (how the admin finds the number), the rest to the admin alone; a button's tap.
    pub fn on_update(self: &Rc<Self>, update: &Value) {
        if let Some(query) = update.get("callback_query").filter(|q| q.is_object()) {
            self.on_button(query);
            return;
        }
        let empty = json!({});
        let msg = update.get("message").filter(|m| m.is_object()).unwrap_or(&empty);
        let text = msg.s("text").trim().to_string();
        let chat = msg.get("chat").and_then(|c| c.get("id")).and_then(Value::as_i64);
        let thread = msg.i("message_thread_id");
        let user = msg.get("from").map(|f| f.i("id")).unwrap_or(0);
        let Some(chat) = chat else { return };
        if !text.starts_with('/') {
            return;
        }
        // (the command's word ends at the first space or line break: "/set\nKEY VALUE" is /set too)
        let (word, args) = text.split_once(char::is_whitespace).unwrap_or((&text, ""));
        let (command, to) = word.split_once('@').map_or((word, None), |(c, to)| (c, Some(to)));
        if let Some(to) = to {
            // "/pause@another_bot" in a group: that bot's command (huice's, say), never this one's
            let own = self.bot_name.borrow().trim_start_matches('@').to_lowercase();
            if !own.is_empty() && to.to_lowercase() != own {
                return;
            }
        }
        let command = command.to_lowercase();
        let date = msg.i("date");
        let admin = self.admin != 0 && user == self.admin;
        let age = (crate::util::now_ms() / 1000 - date).max(0);
        let before = date > 0 && date < self.started_s.get();
        let late = before || (date > 0 && age > LATE_S);
        let stops = admin && only_stops(&command, args); // (run however late)
        if before && !stops {
            // (sent before this process began: while the service was down, or the last before a restart — run at once then,
            // or not at all; told to the admin, who sends it again if still wanted)
            crate::info!("Telegram：用户 {user} 在服务启动前发的 {command} 不执行");
            if admin {
                self.reply(
                    &format!("服务启动前发的 {command} 没有执行（重启后不补做之前的命令）：还要的话再发一次"),
                    (chat, thread),
                );
            }
            return;
        }
        if admin && late && !stops {
            // (Telegram out of reach for a while: what was wanted then may not be now)
            crate::info!("Telegram：{age} 秒前发的 {command} 现在才收到，不执行");
            self.reply(&format!("{command} 是 {} 发的、现在才收到，没有执行：还要的话再发一次", ago(age)), (chat, thread));
            return;
        }
        if command == "/id" {
            if !admin && !self.stranger_may_be_told() {
                return;
            }
            let shown = if thread != 0 { format!("{chat}:{thread}") } else { chat.to_string() };
            self.reply(&format!("你的用户 ID：{user}\n这个聊天：{shown}"), (chat, thread));
            return;
        }
        if !admin {
            // someone not the admin: kept for the self-check; in a private chat told their own id (a wrong ADMIN_USER_ID found
            // at once, by whoever it is)
            crate::info!("Telegram：用户 {user} 发了 {command}，不是 ADMIN_USER_ID（{}），不理", self.admin);
            *self.stranger.borrow_mut() = Some((user, command.clone()));
            let mut strangers = self.strangers.borrow_mut();
            if strangers.len() < STRANGERS_KEPT {
                strangers.insert(user);
            }
            drop(strangers);
            if chat == user && self.stranger_may_be_told() {
                self.reply(
                    &format!("这个机器人只听管理员的命令。你的用户 ID 是 {user}：要是你就是管理员，把设置里的 ADMIN_USER_ID 改成它（bash deploy/gcp/rt.sh edit）"),
                    (chat, thread),
                );
            }
            return;
        }
        self.admin_seen.set(true);
        if command == "/menu" || command == "/start" {
            self.send_card((chat, thread), self.menu_card());
            return;
        }
        if command == "/settings" && self.settings_view.borrow().is_some() {
            self.send_card((chat, thread), self.settings_card());
            return;
        }
        if let Some(cmd) = asks_first(&command, args) {
            self.send_card((chat, thread), confirm_card(cmd, crate::util::now_ms() / 1000));
            return;
        }
        let Some(handler) = self.handler.borrow().clone() else { return };
        // each command in a task of its own: a self-check of a few seconds holds no other command (nor the polling) up
        let me = self.clone();
        let args = args.trim().to_string();
        if late {
            self.reply(&format!("{command} 是 {} 发的、现在才收到：停下来的命令多晚都照做", ago(age)), (chat, thread));
        }
        spawn(async move {
            let first = under_way(&command, &args);
            if !first.is_empty() {
                me.reply(first, (chat, thread));
            }
            let reply = handler(command, args).await;
            if !reply.is_empty() {
                me.reply(&reply, (chat, thread));
            }
        });
    }

    /// A tap on a menu button (the admin's alone): "c:" a command (one that starts real orders asks first), "y:<at>:" its
    /// "yes" (CONFIRM_S seconds), "m:" the menu again. The command's answer comes as a message; the card then shows what is
    /// in force.
    fn on_button(self: &Rc<Self>, query: &Value) {
        let id = query.s("id");
        let user = query.get("from").map(|f| f.i("id")).unwrap_or(0);
        let data = query.s("data");
        let empty = json!({});
        let msg = query.get("message").filter(|m| m.is_object()).unwrap_or(&empty);
        let chat = msg.get("chat").and_then(|c| c.get("id")).and_then(Value::as_i64).unwrap_or(0);
        let thread = msg.i("message_thread_id");
        let message_id = msg.i("message_id");
        let me = self.clone();
        spawn(async move {
            if me.admin == 0 || user != me.admin {
                me.answer_button(&id, "这个机器人只听管理员的").await;
                return;
            }
            me.admin_seen.set(true);
            let (kind, rest) = data.split_once(':').unwrap_or((data.as_str(), ""));
            // the settings and the review: a field's card, a preset saved (one of the field's own), back to the file's value
            match kind {
                "g" => {
                    me.answer_button(&id, "").await;
                    me.edit_card(chat, message_id, me.settings_card()).await;
                    return;
                }
                "f" => {
                    me.answer_button(&id, "").await;
                    let card = me.field_card(rest).unwrap_or_else(|| me.settings_card());
                    me.edit_card(chat, message_id, card).await;
                    return;
                }
                "s" | "r" => {
                    me.on_setting(&id, &data, (chat, thread), message_id, false).await;
                    return;
                }
                "v" => {
                    let days = if matches!(rest, "7" | "30" | "90" | "all") { rest } else { "30" };
                    me.answer_button(&id, "收到").await;
                    let handler = me.handler.borrow().clone();
                    if let Some(handler) = handler {
                        let reply = handler("/review".to_string(), days.to_string()).await;
                        if !reply.is_empty() {
                            me.reply(&reply, (chat, thread));
                        }
                    }
                    return;
                }
                _ => {}
            }
            let cmd = match kind {
                "c" if button_command(rest) && needs_yes(rest) => {
                    me.answer_button(&id, "").await;
                    me.edit_card(chat, message_id, confirm_card(rest, crate::util::now_ms() / 1000)).await;
                    return;
                }
                "c" if button_command(rest) => rest.to_string(),
                "y" => {
                    let (at, cmd) = rest.split_once(':').unwrap_or(("0", ""));
                    let age = crate::util::now_ms() / 1000 - at.parse::<i64>().unwrap_or(0);
                    let setting = cmd.starts_with("s:") || cmd.starts_with("r:");
                    if !(setting || button_command(cmd)) || !(0..=CONFIRM_S).contains(&age) {
                        me.answer_button(&id, "确认已过期，请重新点一次").await;
                        let field = cmd.split(':').nth(1).filter(|_| setting).and_then(|key| me.field_card(key));
                        me.edit_card(chat, message_id, field.unwrap_or_else(|| me.menu_card())).await;
                        return;
                    }
                    let card = (chat, message_id, rest.to_string());
                    let seen = {
                        let mut used = me.used_yes.borrow_mut();
                        let seen = used.contains(&card);
                        if !seen {
                            used.push_back(card);
                            while used.len() > 64 {
                                used.pop_front();
                            }
                        }
                        seen
                    };
                    if seen {
                        me.answer_button(&id, "已经确认过，正在执行或已执行完").await;
                        return;
                    }
                    if setting {
                        me.on_setting(&id, cmd, (chat, thread), message_id, true).await;
                        return;
                    }
                    cmd.to_string()
                }
                _ => {
                    me.answer_button(&id, "").await;
                    me.edit_card(chat, message_id, me.menu_card()).await;
                    return;
                }
            };
            let (command, args) = cmd.split_once(' ').unwrap_or((cmd.as_str(), ""));
            me.answer_button(&id, "收到").await;
            if kind == "y" {
                // the card's ✅ gone before the command runs (the menu back in its place; refreshed again when it is done)
                me.edit_card(chat, message_id, me.menu_card()).await;
            }
            let first = under_way(command, args);
            if !first.is_empty() {
                me.reply(first, (chat, thread));
            }
            let handler = me.handler.borrow().clone();
            if let Some(handler) = handler {
                let reply = handler(command.to_string(), args.to_string()).await;
                if !reply.is_empty() {
                    me.reply(&reply, (chat, thread));
                }
            }
            me.edit_card(chat, message_id, me.menu_card()).await;
        });
    }

    /// A field's button (``data``: "s:KEY:VALUE" one of its own presets, "r:KEY" back to the settings file's value): in force at
    /// once when it only tightens; one that lets more be risked asks first (loosen_card()), unless ``sure``: its yes was tapped.
    async fn on_setting(&self, id: &str, data: &str, chat: Chat, message_id: i64, sure: bool) {
        let (kind, rest) = data.split_once(':').unwrap_or((data, ""));
        let (key, value) = rest.split_once(':').unwrap_or((rest, ""));
        let field = fields(&self.view()).into_iter().find(|f| f.s("key") == key);
        let fine = match (&field, kind) {
            (Some(f), "s") => preset_values(f).iter().any(|v| v == value),
            (Some(f), "r") => f.t("saved"),
            _ => false,
        };
        if !fine {
            self.answer_button(id, "这个按钮已经过时，重新打开设置").await;
            self.edit_card(chat.0, message_id, self.settings_card()).await;
            return;
        }
        let loosens = self.loosens.borrow().clone();
        let looser = loosens.filter(|_| !sure).map(|f| f(key, (kind == "s").then_some(value))).unwrap_or_default();
        if !looser.is_empty() {
            self.answer_button(id, "").await;
            let card = loosen_card(data, key, &looser, crate::util::now_ms() / 1000);
            self.edit_card(chat.0, message_id, card).await;
            return;
        }
        self.answer_button(id, "收到").await;
        let (command, args) = if kind == "s" { ("/set", format!("{key} {value}")) } else { ("/reset", key.to_string()) };
        let handler = self.handler.borrow().clone();
        if let Some(handler) = handler {
            let reply = handler(command.to_string(), args).await;
            if !reply.is_empty() {
                self.reply(&reply, chat);
            }
        }
        let card = self.field_card(key).unwrap_or_else(|| self.settings_card());
        self.edit_card(chat.0, message_id, card).await;
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    struct Silent;
    impl Transport for Silent {
        fn request(&self, _req: Req) -> LocalBoxFuture<'_, Res<Vec<u8>>> {
            Box::pin(async { Err(RemoteError::new("no network")) })
        }
    }

    #[test]
    fn chunking() {
        let text = format!("{}\n{}\n{}", "a".repeat(10), "b".repeat(10), "c".repeat(25));
        assert_eq!(chunks(&text, 22), vec!["a".repeat(10) + "\n" + &"b".repeat(10), "c".repeat(22), "c".repeat(3)]);
        assert_eq!(chunks("", 10), vec![String::new()]);
        // a line of the limit's length: a part of its own, no empty one before it — first, after a long one cut, after others
        assert_eq!(chunks(&"d".repeat(10), 10), vec!["d".repeat(10)]);
        assert_eq!(chunks(&"e".repeat(20), 10), vec!["e".repeat(10), "e".repeat(10)]);
        assert_eq!(chunks(&format!("ab\n{}", "f".repeat(10)), 10), vec!["ab".to_string(), "f".repeat(10)]);
        assert!(chunks(&format!("{}\n{}\nx", "g".repeat(10), "h".repeat(25)), 10).iter().all(|c| !c.is_empty()));
        assert_eq!(chunks("x\ny", 10), vec!["x\ny".to_string()]);
    }

    #[test]
    fn the_trial_is_typed_and_says_at_once_that_it_is_under_way() {
        // (it sends real orders: never a button of the menu — typed, as the usage says)
        for args in ["", "buy", " BUY "] {
            assert!(under_way("/trial", args).starts_with("🧪 小单实测中"), "{args}");
        }
        // (nothing is under way when it only shows the last one's result again, or does not know the word)
        for args in ["last", " Last ", "sell", "buy now"] {
            assert_eq!(under_way("/trial", args), "", "{args}");
        }
        // (and asked about before it is run, typed or not: a command's name in a message is a link, one tap sends it)
        assert_eq!((asks_first("/trial", ""), asks_first("/trial", " BUY ")), (Some("/trial"), Some("/trial buy")));
        assert_eq!((asks_first("/trial", "last"), asks_first("/mode", "paper"), asks_first("/pause", "")), (None, None, None));
        assert!(!Telegram::new("", &[], 1, true, true, "x", Rc::new(Silent)).menu_card().1.to_string().contains("/trial"));
        // (the others say so whatever comes after them)
        assert!(under_way("/check", "x").starts_with("🔎") && under_way("/test", "last").starts_with("🧪 挂单测试中"));
        assert!(under_way("/speed", "last").starts_with("📶"));
        assert_eq!(under_way("/pause", ""), "");
    }

    #[test]
    fn the_replay_is_a_button_s_command_and_on_the_command_list() {
        // a button's command as any other that only reads: run at once, no "yes" asked, nothing said meanwhile
        assert!(button_command("/replay") && !needs_yes("/replay"));
        assert_eq!(under_way("/replay", ""), "");
        assert!(!button_command("/replay --all") && !button_command("/replay_1208_0600_gold"));
        let at = COMMANDS.iter().position(|(name, _)| *name == "review").unwrap();
        assert_eq!(COMMANDS[at + 1].0, "replay");
        assert!(COMMANDS[at + 1].1.contains("/replay 12-04 06:45"));
        // (Telegram's own limits)
        assert!(COMMANDS.iter().all(|(name, said)| name.chars().count() <= 32 && said.chars().count() <= 256));
    }
}

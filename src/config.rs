//! The service's settings, from the environment (an EnvironmentFile on the VM, or a .env file next to the code).
//!
//! The rule settings keep huice's names and limits (RULE_TAKER, RULE_*_CENTS, RULE_GOLD / RULE_OIL, RULE_*_SHARES,
//! RULE_MAX_DAY_USD, RULE_FAST_HOURS, RULE_LEAD_MINUTES, RULE_*_LIVE_CENTS), so the values set on Railway carry over as they are.
use crate::clock::{self, CmeDays, DEFAULT_CME_CLOSED, DEFAULT_CME_EARLY, Spans, day_spans, in_spans, spans_in};
use crate::util::g;
use std::collections::{BTreeSet, HashMap};

pub type Env = HashMap<String, String>;

pub const RULE_SETTING_KEYS: [(&str, &str); 9] = [
    ("gold_shut", "RULE_GOLD_SHUT_CENTS"),
    ("gold_open", "RULE_GOLD_OPEN_CENTS"),
    ("gold_0515", "RULE_GOLD_0515_CENTS"),
    ("gold_0500", "RULE_GOLD_0500_CENTS"),
    ("gold_1645", "RULE_GOLD_1645_CENTS"),
    ("oil_shut", "RULE_OIL_SHUT_CENTS"),
    ("oil_open", "RULE_OIL_OPEN_CENTS"),
    ("oil_0045", "RULE_OIL_0045_CENTS"),
    ("gold_hedge", "RULE_GOLD_HEDGE_CENTS"),
];
pub const RULE_DEFAULT_CENTS: [(&str, i64); 9] = [
    ("gold_shut", 58),
    ("gold_open", 50),
    ("gold_0515", 58),
    ("gold_0500", 0),
    ("gold_1645", 0),
    ("oil_shut", 0),
    ("oil_open", 50),
    ("oil_0045", 0),
    ("gold_hedge", 0),
];
/// 黄金休市 4 档's windows' own prices before their start (¢): New York 17:00, 17:15, 17:30, 17:45 — Beijing 06:00 … 06:45 in
/// winter, 05:00 … 05:45 in summer. Unset: RULE_GOLD_SHUT_CENTS's; 0: that window is not bought before its start (its course as
/// RULE_GOLD_SHUT_LIVE_CENTS says, its first minute held to this price: none then).
pub const SHUT_EACH_KEYS: [&str; 4] =
    ["RULE_GOLD_SHUT_1700_CENTS", "RULE_GOLD_SHUT_1715_CENTS", "RULE_GOLD_SHUT_1730_CENTS", "RULE_GOLD_SHUT_1745_CENTS"];

/// 原油休市 4 档's windows' own seconds before their start from which they buy: New York 17:00, 17:15, 17:30, 17:45 — Beijing
/// 06:00 … 06:45 in winter, 05:00 … 05:45 in summer. Unset: RULE_OIL_SHUT_FROM_S's.
pub const FOLLOW_FROM_KEYS: [&str; 4] =
    ["RULE_OIL_SHUT_1700_FROM_S", "RULE_OIL_SHUT_1715_FROM_S", "RULE_OIL_SHUT_1730_FROM_S", "RULE_OIL_SHUT_1745_FROM_S"];

/// Which of CME's break's quarter hours (New York 17:00 … 17:45) a window starting at ``start_ms`` is: 0 … 3; None for another.
pub fn shut_slot(start_ms: i64) -> Option<usize> {
    let (_, hour, minute) = clock::et_parts(start_ms);
    (hour == 17 && minute % 15 == 0).then_some((minute / 15) as usize)
}

pub const RULE_MARKET_KEYS: [(&str, &str, &str); 2] =
    [("gold", "RULE_GOLD", "RULE_GOLD_SHARES"), ("oil", "RULE_OIL", "RULE_OIL_SHARES")];
pub const RULE_LIVE_KEYS: [(&str, &str); 4] = [
    ("gold_shut", "RULE_GOLD_SHUT_LIVE_CENTS"),
    ("gold_open", "RULE_GOLD_OPEN_LIVE_CENTS"),
    ("oil_shut", "RULE_OIL_SHUT_LIVE_CENTS"),
    ("gold_hedge", "RULE_GOLD_HEDGE_LIVE_CENTS"),
];
pub const RULE_FAST_DEFAULT: &str = "01:00-07:00";

/// The settings read from the settings file alone; the control page's (console::groups) are the others: every name the
/// service knows (console::known) — one it does not is a slip of the pen that would change nothing.
pub const FILE_SETTINGS: [&str; 37] = [
    "ADMIN_USER_ID",
    "BINANCE_BASE_URL",
    "BINANCE_WS_URL",
    "BSC_RPC_URL",
    "LIVE_TRADING_ALLOWED",
    "LOG_LEVEL",
    "PREDICT_ACCOUNT",
    "PREDICT_API_KEY",
    "PREDICT_CHAIN_ID",
    "PREDICT_FEE_BPS",
    "PREDICT_PRIVATE_KEY",
    "PREDICT_RATE_PER_MIN",
    "RULE_API_KEY",
    "RULE_API_KEY_2",
    "RULE_API_KEY_3",
    "RULE_API_KEY_4",
    "RULE_API_KEY_5",
    "RULE_API_KEY_6",
    "RULE_API_KEY_7",
    "RULE_API_KEY_8",
    "RULE_API_KEY_9",
    "RULE_RECORD",
    "RULE_RECORD_DAYS",
    "RULE_REGION",
    "RULE_SHARES",
    "RULE_SNIPE_MS",
    "RULE_TAKER",
    "RULE_VERIFY_MS",
    "RULE_WS_CONNECTIONS",
    "STATE_DB",
    "STATUS_HOST",
    "STATUS_KEY",
    "STATUS_PORT",
    "TELEGRAM_BOT_TOKEN",
    "TELEGRAM_CHAT_ID",
    "TELEGRAM_COMMANDS",
    "TELEGRAM_COMMAND_TOKEN",
];

pub fn default_cents(key: &str) -> i64 {
    RULE_DEFAULT_CENTS.iter().find(|(k, _)| *k == key).map(|(_, c)| *c).unwrap_or(0)
}

/// KEY=VALUE lines (comments, blank lines and an optional ``export`` allowed; quotes around a value taken off). Values already
/// in ``into`` win (the process environment over the file). A file that cannot be read is an error, never an empty one.
pub fn load_env_file(path: &str, into: &mut Env) -> Result<(), String> {
    let text = std::fs::read_to_string(path).map_err(|e| format!("读不到设置文件 {path}（{e}）"))?;
    for line in text.trim_start_matches('\u{feff}').lines() {
        let line = line.trim();
        if line.is_empty() || line.starts_with('#') || !line.contains('=') {
            continue;
        }
        let line = line.strip_prefix("export ").unwrap_or(line);
        let (name, value) = line.split_once('=').unwrap_or((line, ""));
        let (name, mut value) = (name.trim().to_string(), value.trim().to_string());
        if value.contains('#') && !value.starts_with('\'') && !value.starts_with('"') {
            value = value.split(" #").next().unwrap_or("").trim().to_string();
        }
        let b = value.as_bytes();
        if b.len() >= 2 && b[0] == b[b.len() - 1] && (b[0] == b'\'' || b[0] == b'"') {
            value = value[1..value.len() - 1].to_string();
        }
        into.entry(name).or_insert(value);
    }
    Ok(())
}

/// The name the private key is kept under when it is kept encrypted on the VM (deploy/gcp/vm-key.sh, bash deploy/gcp/rt.sh key):
/// systemd decrypts it for the service alone (LoadCredentialEncrypted= in deploy/gcp/ruletaker.service) into a directory of
/// the service's own in memory — $CREDENTIALS_DIRECTORY, read by its user only, gone when it stops.
pub const KEY_CREDENTIAL: &str = "predict_private_key";

/// The name the other secrets are kept under, encrypted on the VM beside the private key (deploy/gcp/vm-key.sh): KEY=VALUE lines
/// of SECRET_SETTINGS, opened by systemd for the service the same way (LoadCredentialEncrypted=). The settings file there then
/// holds none of them.
pub const SECRETS_CREDENTIAL: &str = "ruletaker_secrets";

/// The settings that are secrets, beside PREDICT_PRIVATE_KEY: on the VM kept encrypted (SECRETS_CREDENTIAL), never in the
/// settings file. A value in the settings file still wins over the kept one (the next rt.sh edit / set / update keeps it instead).
pub const SECRET_SETTINGS: [&str; 14] = [
    "PREDICT_API_KEY",
    "RULE_API_KEY",
    "RULE_API_KEY_2",
    "RULE_API_KEY_3",
    "RULE_API_KEY_4",
    "RULE_API_KEY_5",
    "RULE_API_KEY_6",
    "RULE_API_KEY_7",
    "RULE_API_KEY_8",
    "RULE_API_KEY_9",
    "TELEGRAM_BOT_TOKEN",
    "TELEGRAM_COMMAND_TOKEN",
    "STATUS_KEY",
    "BSC_RPC_URL",
];

/// The kept secrets' text (SECRETS_CREDENTIAL): NAME=VALUE lines, SECRET_SETTINGS' names alone (anything else left out), empty
/// values left out.
pub fn secrets_of(text: &str) -> Vec<(String, String)> {
    let mut out: Vec<(String, String)> = vec![];
    for line in text.lines() {
        let Some((name, value)) = line.split_once('=') else { continue };
        let (name, value) = (name.trim(), value.trim());
        if SECRET_SETTINGS.contains(&name) && !value.is_empty() && !out.iter().any(|(n, _)| n == name) {
            out.push((name.to_string(), value.to_string()));
        }
    }
    out
}

/// What systemd handed the service: whether it runs with a credentials directory at all (the VM's unit gives it one), the
/// private key kept there ("" none), and the other secrets kept there (SECRET_SETTINGS' names). No Debug: never printed.
#[derive(Clone, Default)]
pub struct Stored {
    pub store: bool,
    pub key: String,
    pub secrets: Vec<(String, String)>,
}

impl Stored {
    /// From $CREDENTIALS_DIRECTORY (unset outside systemd).
    pub fn from_systemd() -> Result<Stored, String> {
        Stored::from_dir(std::env::var_os("CREDENTIALS_DIRECTORY"))
    }

    /// From a credentials directory (None: not run by systemd). A key that is there but cannot be read is an error, never
    /// "no key".
    pub fn from_dir(dir: Option<std::ffi::OsString>) -> Result<Stored, String> {
        let Some(dir) = dir.filter(|d| !d.is_empty()) else {
            return Ok(Stored::default());
        };
        let path = std::path::Path::new(&dir).join(KEY_CREDENTIAL);
        let key = match std::fs::read_to_string(&path) {
            Ok(text) => text.trim().to_string(),
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => String::new(),
            Err(e) => return Err(format!("读不到加密保存的私钥（{}：{e}）", path.display())),
        };
        let path = std::path::Path::new(&dir).join(SECRETS_CREDENTIAL);
        let secrets = match std::fs::read_to_string(&path) {
            Ok(text) => secrets_of(&text),
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => vec![],
            Err(e) => return Err(format!("读不到加密保存的设置（{}：{e}）", path.display())),
        };
        Ok(Stored { store: true, key, secrets })
    }
}

/// A private key as the wallet takes it: "0x" and 64 hex digits (the 0x may be left off); "" stays "" (none).
pub fn key_of(raw: &str) -> Option<String> {
    let k = raw.trim();
    if k.is_empty() {
        return Some(String::new());
    }
    let k = if k.starts_with("0x") { k.to_string() } else { format!("0x{k}") };
    (k.len() == 66 && k[2..].bytes().all(|c| c.is_ascii_hexdigit())).then_some(k)
}

fn get<'a>(e: &'a Env, name: &str, default: &'a str) -> &'a str {
    e.get(name).map(String::as_str).unwrap_or(default)
}

/// ``int(str(v).strip() or 0)``
fn int_of(name: &str, raw: &str) -> Result<i64, String> {
    let t = raw.trim();
    if t.is_empty() {
        return Ok(0);
    }
    t.replace('_', "").parse::<i64>().map_err(|_| format!("{name} 应为整数，现在是“{t}”"))
}

/// The pre-sent orders' settings (presend.rs), rule settings as the others are: the settings file's, or saved over it on the
/// console or by the bot's /set — in force at once.
#[derive(Clone, Debug, PartialEq)]
pub struct Presend {
    /// RULE_PRESEND_MS: the pre-sent orders' interval in a window's seconds around its makers' moment (ms; 0 = none): MARKET buys
    /// at the rule's price, sent before an offer shows, so one clears Predict's speed bump as the makers' ladder appears
    pub ms: f64,
    /// RULE_PRESEND_FROM_S / RULE_PRESEND_UNTIL_S: those seconds, after the makers' moment
    pub from_s: f64,
    pub until_s: f64,
    /// RULE_PRESEND_PART: each pre-sent order buys this part of the rule's shares (1/PART), so those that may all fill at once
    /// never come to more than the rule's shares — with RULE_PRESEND_SHARES set, the most on their way at once
    pub part: i64,
    /// RULE_PRESEND_SHARES: each pre-sent order's own shares (0: RULE_PRESEND_PART's part of the rule's, as above) — never more
    /// than the rule's shares, RULE_PRESEND_PART of them on their way at once at the most: several meeting one offer buy more
    /// than the rule's shares, RULE_PRESEND_OVER_SHARES more at the most; its own order (an offer seen) keeps to the rule's
    pub shares: i64,
    /// RULE_PRESEND_OVER_SHARES: how many shares past the rule's a window's pre-sent orders may come to, those on their way
    /// counted whole — with RULE_PRESEND_SHARES alone, the others never pass them. None (not set): as many again as the rule's
    pub over: Option<i64>,
    /// RULE_PRESEND_TAIL_S: past RULE_PRESEND_UNTIL_S the pre-sent orders go on, sparser, until this many seconds after the
    /// makers' moment (0 = they end at RULE_PRESEND_UNTIL_S): a maker late that day still meets an order waiting out its bump
    pub tail_s: f64,
    /// RULE_PRESEND_TAIL_MS: their interval then (ms) — within the speed bump's 250 ms one is always waiting
    pub tail_ms: f64,
    /// RULE_PRESEND_TAIL_SHARES: each one's shares then (0: as the dense ones'), never more than the rule's shares
    pub tail_shares: i64,
}

impl Default for Presend {
    fn default() -> Presend {
        Presend { ms: 0.0, from_s: 1.5, until_s: 10.5, part: 5, shares: 0, over: None, tail_s: 0.0, tail_ms: 200.0, tail_shares: 0 }
    }
}

/// 原油休市 4 档 follows Binance (RULE_OIL_SHUT_BPS, RULE_OIL_SHUT_MID_BPS, RULE_OIL_SHUT_FROM_S): in CME's daily break the
/// CLUSDT index Predict settles on no longer follows CME — it creeps toward the perpetual's price —, so the rule's side is the
/// one the index is headed: chosen from the perpetual's mark price over the index (the premium, in basis points: 1 = 0.01%)
/// less ``mid_bps`` (where the index stands still), from ``from_s`` seconds before the window's start and in its course
/// (rules::follow_edges). Up once the index is expected to end ``bps`` or more above the start, Down as far below, nothing
/// between — in the window's course ``live_bps`` (RULE_OIL_SHUT_LIVE_BPS): by then the index's own course since the start is
/// counted, which says more than the premium alone (CLUSDT 2026-05-11 … 12-16, a minute in: 2 basis points or more ahead 84%
/// right, 96% from 11-02 on, where 2 before the start is 74% / 75%). Rule settings as the others are: the settings file's,
/// or saved over it by the bot's /set — in force at once.
///
/// ``from_each``: a window's own seconds (FOLLOW_FROM_KEYS), None: ``from_s``. The premium says less the earlier it is read,
/// and not the same of each window (CLUSDT 2026-05-01 … 12-29, 132 evenings, the first minute past 5 basis points deciding;
/// from 5 / 8 / 15 minutes before: 17:00 74% / 73% / 72% right, 17:15 81% / 77% / 66%, 17:30 75% / 75% / 67%, 17:45 67% / 66% /
/// 58%) — while the makers' offers are taken by whoever looks first.
#[derive(Clone, Debug, PartialEq)]
pub struct Follow {
    pub bps: f64,
    pub live_bps: f64,
    pub mid_bps: f64,
    pub from_s: f64,
    pub from_each: [Option<f64>; 4],
}

impl Default for Follow {
    fn default() -> Follow {
        Follow { bps: 5.0, live_bps: 2.0, mid_bps: -1.0, from_s: 300.0, from_each: [None; 4] }
    }
}

/// How gold's rules judge their windows' course (盘中) before they buy there (RULE_GOLD_LIVE_JUDGE): "lead" — the index stands
/// ahead of the start on the rule's side by Rule.lead (as always); "premium" — Binance's premium, as the oil break rule judges
/// its course (rules::follow_edges, the rule's side): where the index stands against the start plus the part of the mark
/// price's premium over it (less ``mid_bps``, where gold's index stands still) it still creeps through by the end, ``bps`` or
/// more ahead on the rule's side. XAUUSDT 2026-05-08 … 12-14, the first minute that said so on: the shut windows' Up 96.7% by
/// "lead" (3.2 windows a day), 98.8% by "premium" at 3 basis points (1.4 a day); the reopen's Down 87.5% (0.9 a day) and 91.5%
/// (0.8 a day).
#[derive(Clone, Debug, PartialEq)]
pub struct GoldLive {
    pub judge: String,
    pub bps: f64,
    pub mid_bps: f64,
}

impl Default for GoldLive {
    fn default() -> GoldLive {
        GoldLive { judge: "lead".into(), bps: 3.0, mid_bps: 0.6 }
    }
}

impl GoldLive {
    pub fn parse(e: &Env) -> Result<GoldLive, String> {
        let judge = get(e, "RULE_GOLD_LIVE_JUDGE", "lead").trim().to_lowercase();
        let judge = if judge.is_empty() { "lead".to_string() } else { judge };
        if judge != "lead" && judge != "premium" {
            return Err(
                "RULE_GOLD_LIVE_JUDGE 只能是 lead（指数比起点领先才买，原来的）或 premium（按币安价差算预期领先，和原油一样）".into()
            );
        }
        let bps = bounded(e, "RULE_GOLD_LIVE_BPS", 3.0, 0.5, 100.0, false)?;
        let mid_bps = bounded(e, "RULE_GOLD_LIVE_MID_BPS", 0.6, -50.0, 50.0, false)?;
        Ok(GoldLive { judge, bps, mid_bps })
    }
    pub fn by_premium(&self) -> bool {
        self.judge == "premium"
    }
}

/// RULE_OIL_SHUT_FROM_S at the most (s): an hour before the start.
pub const FOLLOW_FROM_MAX_S: f64 = 3600.0;

impl Follow {
    pub fn parse(e: &Env) -> Result<Follow, String> {
        let bps = bounded(e, "RULE_OIL_SHUT_BPS", 5.0, 0.5, 100.0, false)?;
        let live_bps = bounded(e, "RULE_OIL_SHUT_LIVE_BPS", 2.0, 0.5, 100.0, false)?;
        let mid_bps = bounded(e, "RULE_OIL_SHUT_MID_BPS", -1.0, -50.0, 50.0, false)?;
        let from_s = bounded(e, "RULE_OIL_SHUT_FROM_S", 300.0, 20.0, FOLLOW_FROM_MAX_S, false)?;
        let mut from_each = [None; 4];
        for (slot, name) in FOLLOW_FROM_KEYS.iter().enumerate() {
            if !get(e, name, "").trim().is_empty() {
                from_each[slot] = Some(bounded(e, name, from_s, 20.0, FOLLOW_FROM_MAX_S, false)?);
            }
        }
        Ok(Follow { bps, live_bps, mid_bps, from_s, from_each })
    }
    /// How many seconds before its start the window starting at ``start_ms`` begins to buy: its own (FOLLOW_FROM_KEYS) when
    /// set, else RULE_OIL_SHUT_FROM_S's.
    pub fn from_at(&self, start_ms: i64) -> f64 {
        shut_slot(start_ms).and_then(|slot| self.from_each[slot]).unwrap_or(self.from_s)
    }
    /// The four windows' seconds in force (New York 17:00 … 17:45).
    pub fn from_all(&self) -> [f64; 4] {
        self.from_each.map(|own| own.unwrap_or(self.from_s))
    }
    /// The threshold in force: in the window's course (``course``) RULE_OIL_SHUT_LIVE_BPS, before it RULE_OIL_SHUT_BPS.
    pub fn bps_at(&self, course: bool) -> f64 {
        if course { self.live_bps } else { self.bps }
    }
}

/// The longest the sparse pre-sent orders may go on after the makers' moment (s): to the next quarter's moment.
pub const PRESEND_TAIL_MAX_S: f64 = 900.0;
/// RULE_PRESEND_PART at the most: the pre-sent orders' requests have as many slots of their own (PredictApi::PRESEND_PARALLEL).
pub const PRESEND_PART_MAX: i64 = 20;

impl Presend {
    pub fn parse(e: &Env) -> Result<Presend, String> {
        let ms = bounded(e, "RULE_PRESEND_MS", 0.0, 0.0, 1000.0, false)?;
        if ms > 0.0 && ms < 20.0 {
            return Err(format!("RULE_PRESEND_MS 是 0（不开）或 20～1000 毫秒，现在是 {}", g(ms)));
        }
        let from_s = bounded(e, "RULE_PRESEND_FROM_S", 1.5, 0.0, 60.0, false)?;
        let until_s = bounded(e, "RULE_PRESEND_UNTIL_S", 10.5, 0.0, 60.0, false)?;
        if until_s <= from_s {
            return Err(format!(
                "RULE_PRESEND_UNTIL_S（{}）要大于 RULE_PRESEND_FROM_S（{}）：预发单在对手挂单时刻后这两个秒数之间发",
                g(until_s),
                g(from_s)
            ));
        }
        let part = bounded(e, "RULE_PRESEND_PART", 5.0, 1.0, PRESEND_PART_MAX as f64, true)? as i64;
        let shares = bounded(e, "RULE_PRESEND_SHARES", 0.0, 0.0, 100_000.0, true)? as i64;
        let over = match get(e, "RULE_PRESEND_OVER_SHARES", "").trim() {
            "" => None,
            _ => Some(bounded(e, "RULE_PRESEND_OVER_SHARES", 0.0, 0.0, 100_000.0, true)? as i64),
        };
        let tail_s = bounded(e, "RULE_PRESEND_TAIL_S", 0.0, 0.0, PRESEND_TAIL_MAX_S, false)?;
        if tail_s > 0.0 && tail_s <= until_s {
            return Err(format!(
                "RULE_PRESEND_TAIL_S（{}）是 0（不发稀疏的预发单）或大于 RULE_PRESEND_UNTIL_S（{}）：密集的预发单发到后一个秒数，稀疏的接着发到前一个",
                g(tail_s),
                g(until_s)
            ));
        }
        let tail_ms = bounded(e, "RULE_PRESEND_TAIL_MS", 200.0, 20.0, 5000.0, false)?;
        let tail_shares = bounded(e, "RULE_PRESEND_TAIL_SHARES", 0.0, 0.0, 100_000.0, true)? as i64;
        Ok(Presend { ms, from_s, until_s, part, shares, over, tail_s, tail_ms, tail_shares })
    }
}

/// RULE_TAKER off | paper (只记录，不下单) | on (真实吃单); each market on or off with the most shares bought a window; each
/// rule's highest price in cents (0 = that rule off); the most spent a Beijing day; the per-second hours; the makers' lead;
/// the prices in the windows' course; the pre-sent orders.
#[derive(Clone, Debug, PartialEq)]
pub struct RuleSettings {
    pub mode: String,
    pub cents: Vec<(String, i64)>,
    pub markets: BTreeSet<String>,
    pub shares: Vec<(String, i64)>,
    pub max_day_usd: f64,
    pub fast: Spans,
    pub live: Vec<(String, i64)>,
    pub lead_minutes: i64,
    pub presend: Presend,
    pub follow: Follow,
    pub gold_live: GoldLive,
    /// 黄金休市 4 档's windows' own prices (SHUT_EACH_KEYS), None: the rule's
    pub shut_each: [Option<i64>; 4],
    /// RULE_GOLD_HEDGE_SHARES: 黄金休市跌后买跌's shares a window (0: RULE_GOLD_SHARES)
    pub hedge_shares: i64,
    /// RULE_GOLD_START_*: 黄金休市开场溢价
    pub opening: Opening,
    /// RULE_PAPER_RULES: rules (their keys) that record only — what they would buy at the book's prices, no order — while the
    /// others trade (RULE_TAKER on): a new rule tried on Predict's real books before money goes on it
    pub paper_rules: Vec<String>,
    /// RULE_INDEX_HOLD_S: an order whose go rests on Binance's index — the oil break rule's side, gold's in-play judges, the
    /// hedge's gate before the start, an opening rule's premium — goes out once Binance's samples have said the same go this
    /// long, one after another by their own times (s; 0: at the first one, as before)
    pub index_hold_s: f64,
    /// RULE_STOCK_*: the US stock rule
    pub stock: Stock,
    /// RULE_PEERS: other accounts whose public fills /peers sets beside this one's: (a name, the account's address in lower case)
    pub peers: Vec<(String, String)>,
    /// RULE_NOTIFY: fills and settlements told on Telegram (off: the alarms alone)
    pub notify: bool,
    /// CME_EARLY_DAYS, CME_CLOSED_DAYS: the holidays in force, the settings' own over the built-in ones
    pub cme_early: CmeDays,
    pub cme_closed: CmeDays,
}

/// RULE_GOLD_START_*: 黄金休市开场溢价 — gold's windows in CME's break bought Up in the first minute after their start, once the
/// mark price stood this far over the index as they started (Binance since 2026-05-11, when its index began to move through
/// the break: at 7 basis points or more 145 of 150 ended Up, 84 of 89 since September; what is on Predict's book at that
/// moment, nobody recorded).
#[derive(Clone, Debug, PartialEq)]
pub struct Opening {
    /// off | paper (what it would buy, at the book's prices, recorded — no order) | on (real orders while RULE_TAKER is on)
    pub mode: String,
    /// the dearest it buys (¢)
    pub cents: i64,
    /// the most shares a window (0: RULE_GOLD_SHARES)
    pub shares: i64,
    /// the premium at the start, basis points at the least
    pub bps: f64,
}

impl Default for Opening {
    fn default() -> Opening {
        Opening { mode: "paper".into(), cents: 75, shares: 0, bps: 7.0 }
    }
}

impl Opening {
    pub fn parse(e: &Env) -> Result<Opening, String> {
        let usual = Opening::default();
        let mode = get(e, "RULE_GOLD_START", &usual.mode).trim().to_lowercase();
        if !["off", "paper", "on"].contains(&mode.as_str()) {
            return Err("RULE_GOLD_START 只能是 off（不做）、paper（只记录）或 on（真买）".into());
        }
        let cents = bounded(e, "RULE_GOLD_START_CENTS", usual.cents as f64, 1.0, 95.0, true)? as i64;
        let shares = bounded(e, "RULE_GOLD_START_SHARES", usual.shares as f64, 0.0, 100_000.0, true)? as i64;
        let bps = bounded(e, "RULE_GOLD_START_BPS", usual.bps, 0.5, 100.0, false)?;
        Ok(Opening { mode, cents, shares, bps })
    }
}

/// Whether a name of the settings file is one of the rules' (RuleSettings): those the control page and the bot lay their own
/// values over.
pub fn rule_name(name: &str) -> bool {
    name.starts_with("RULE_") || name.starts_with("CME_")
}

/// RULE_STOCK_HOURS' names: the parts of the US trading day (clock::us_hours, in its order), the word of each.
pub const STOCK_HOURS: [(&str, &str); 4] = [("pre", "盘前"), ("regular", "正盘"), ("post", "盘后"), ("night", "夜盘")];

/// The US stock rule (RULE_STOCK_*): each 15-minute window of these stocks, a side from Binance's perpetual against its index
/// at 8 s before the start (rules::stock_gap_side, or stock_d and stock_side), the whole of ``shares`` at ``cents`` or under
/// bought at ``at_ms`` before it or nothing — see the README's 美股 section.
#[derive(Clone, Debug, PartialEq)]
pub struct Stock {
    /// off | paper (what it would buy, at the book's prices, recorded — no order) | on (real orders while RULE_TAKER is on)
    pub mode: String,
    /// (rules::STOCK_SYMBOLS' own: the settings are cloned at every look — no string of their own to copy)
    pub symbols: Vec<&'static str>,
    pub cents: i64,
    pub shares: i64,
    /// what the windows of one start may cost together (USDT; 0: no such cap)
    pub most_usd: f64,
    /// the parts of the US trading day it buys in (STOCK_HOURS)
    pub hours: [bool; 4],
    /// RULE_STOCK_JUDGE: gap (true) — the perpetual's real gap over the index 8 s before the start, held against the stock's own
    /// usual moves — or ds, the first judge: D a minute before it and S 8 s before it
    pub gap: bool,
    /// the gap judge's thresholds: basis points at the least, and times the index's usual 15-minute move
    pub gap_bps: f64,
    pub gap_times: f64,
    pub d_bps: f64,
    pub s_bps: f64,
    /// both | up | down: the sides it buys (the other's signals recorded only)
    pub sides: String,
    /// ms before the start its book is read and its one order goes
    pub at_ms: i64,
}

impl Default for Stock {
    fn default() -> Stock {
        Stock {
            mode: "off".into(),
            symbols: crate::rules::STOCK_SYMBOLS.to_vec(),
            cents: 53,
            shares: 25,
            most_usd: 0.0,
            hours: [true, false, true, false],
            gap: true,
            gap_bps: 5.0,
            gap_times: 0.5,
            d_bps: 7.5,
            s_bps: 9.0,
            sides: "both".into(),
            at_ms: 6_640,
        }
    }
}

impl Stock {
    pub fn parse(e: &Env) -> Result<Stock, String> {
        let mode = get(e, "RULE_STOCK", "off").trim().to_lowercase();
        if !["off", "paper", "on"].contains(&mode.as_str()) {
            return Err("RULE_STOCK 只能是 off（不做）、paper（只记录）或 on（真买）".into());
        }
        let known = crate::rules::STOCK_SYMBOLS;
        let raw = get(e, "RULE_STOCK_SYMBOLS", "all").trim().to_uppercase();
        let mut symbols: Vec<&'static str> = vec![];
        if raw.is_empty() || raw == "ALL" {
            symbols = known.to_vec();
        } else {
            for sym in raw.split(|c: char| c == ',' || c == '，' || c.is_whitespace()).filter(|s| !s.is_empty()) {
                let Some(&known_sym) = known.iter().find(|k| **k == sym) else {
                    return Err(format!("RULE_STOCK_SYMBOLS 写股票代码（逗号分开，all = 全部），可选：{}；“{sym}”不是", known.join("、")));
                };
                if !symbols.contains(&known_sym) {
                    symbols.push(known_sym);
                }
            }
            if symbols.is_empty() {
                // (separators alone: the rule was on with no stock to buy, and said nothing)
                return Err(format!(
                    "RULE_STOCK_SYMBOLS 里一个股票代码也没有：写代码（逗号分开，可选：{}），all = 全部；不做美股用 RULE_STOCK=off",
                    known.join("、")
                ));
            }
        }
        let cents = int_of("RULE_STOCK_CENTS", get(e, "RULE_STOCK_CENTS", "53"))?;
        let shares = int_of("RULE_STOCK_SHARES", get(e, "RULE_STOCK_SHARES", "25"))?;
        if !(1..=95).contains(&cents) || !(1..=100_000).contains(&shares) {
            return Err("RULE_STOCK_CENTS 是 1～95（¢，最高买价）；RULE_STOCK_SHARES 每场 1～100000 份".into());
        }
        let most_usd = bounded(e, "RULE_STOCK_MOST_USD", 0.0, 0.0, 1_000_000.0, false)?;
        let raw = get(e, "RULE_STOCK_HOURS", "").trim().to_lowercase();
        // ("all" beside other parts is all of them too: "all,pre" was the hours before the open alone)
        let parts: Vec<&str> = raw.split(|c: char| c == ',' || c == '，' || c.is_whitespace()).filter(|s| !s.is_empty()).collect();
        let mut hours = if raw.is_empty() { Stock::default().hours } else { [parts.contains(&"all"); 4] };
        for part in parts.into_iter().filter(|part| *part != "all") {
            let Some(i) = STOCK_HOURS.iter().position(|(key, word)| *key == part || *word == part) else {
                let known: Vec<String> = STOCK_HOURS.iter().map(|(key, word)| format!("{key} {word}")).collect();
                return Err(format!("RULE_STOCK_HOURS 写时段（逗号分开，all = 全部），可选：{}；“{part}”不是", known.join("、")));
            };
            hours[i] = true;
        }
        if hours == [false; 4] {
            return Err("RULE_STOCK_HOURS 至少写一个时段：pre 盘前、regular 正盘、post 盘后、night 夜盘，all = 全部（不做美股用 RULE_STOCK=off）".into());
        }
        let gap = match get(e, "RULE_STOCK_JUDGE", "gap").trim().to_lowercase().as_str() {
            "gap" | "" => true,
            "ds" => false,
            _ => return Err("RULE_STOCK_JUDGE 只能是 gap（开场前 8 秒的真实缺口）或 ds（原来的 D / S）".into()),
        };
        let gap_bps = bounded(e, "RULE_STOCK_GAP_BPS", 5.0, 0.0, 100.0, false)?;
        let gap_times = bounded(e, "RULE_STOCK_GAP", 0.5, 0.1, 10.0, false)?;
        let d_bps = bounded(e, "RULE_STOCK_D_BPS", 7.5, 0.5, 100.0, false)?;
        let s_bps = bounded(e, "RULE_STOCK_S_BPS", 9.0, 0.0, 100.0, false)?;
        let sides = get(e, "RULE_STOCK_SIDES", "both").trim().to_lowercase();
        if !["both", "up", "down"].contains(&sides.as_str()) {
            return Err("RULE_STOCK_SIDES 只能是 both（涨跌都买）、up（只买涨）或 down（只买跌）".into());
        }
        // (after S, read 7.8 s before the start; before the last moment an order goes out, 6 s before it)
        let at_ms = bounded(e, "RULE_STOCK_AT_MS", 6_640.0, 6_100.0, 7_700.0, true)? as i64;
        Ok(Stock { mode, symbols, cents, shares, most_usd, hours, gap, gap_bps, gap_times, d_bps, s_bps, sides, at_ms })
    }
    /// Whether it buys the windows starting at ``start_ms``: their part of the US trading day one of its own — never while the
    /// New York exchanges are shut.
    pub fn open_at(&self, start_ms: i64) -> bool {
        clock::us_hours(start_ms).is_some_and(|part| self.hours[part as usize])
    }
    /// RULE_STOCK_HOURS as the settings file writes it: "pre,post", "all".
    pub fn hours_key(&self) -> String {
        if self.hours == [true; 4] {
            return "all".into();
        }
        STOCK_HOURS.iter().zip(self.hours).filter(|(_, on)| *on).map(|((key, _), _)| *key).collect::<Vec<_>>().join(",")
    }
    /// The same in words: "盘前、盘后", "全部时段".
    pub fn hours_text(&self) -> String {
        if self.hours == [true; 4] {
            return "全部时段".into();
        }
        STOCK_HOURS.iter().zip(self.hours).filter(|(_, on)| *on).map(|((_, word), _)| *word).collect::<Vec<_>>().join("、")
    }
    /// How it chooses a side, in words.
    pub fn judge_text(&self) -> String {
        if self.gap {
            format!("开场前 8 秒的缺口 ≥{} 基点、且 ≥ 近来波动的 {} 倍", g(self.gap_bps), g(self.gap_times))
        } else {
            format!("D ≥{}、S ≥{} 基点（开场前 60 秒的 D，开场前 8 秒的 S）", g(self.d_bps), g(self.s_bps))
        }
    }
    /// Whether ``sym`` (any case) is one of its symbols.
    pub fn has(&self, sym: &str) -> bool {
        self.symbols.iter().any(|s| s.eq_ignore_ascii_case(sym))
    }
    /// Whether it buys ``side`` (RULE_STOCK_SIDES).
    pub fn takes(&self, side: &str) -> bool {
        self.sides == "both" || self.sides == side
    }
}

impl Default for RuleSettings {
    fn default() -> RuleSettings {
        RuleSettings {
            mode: "off".into(),
            cents: RULE_DEFAULT_CENTS.iter().map(|(k, c)| (k.to_string(), *c)).collect(),
            markets: ["gold", "oil"].iter().map(|s| s.to_string()).collect(),
            shares: vec![("gold".into(), 50), ("oil".into(), 50)],
            max_day_usd: 0.0,
            fast: vec![(60, 420)],
            live: vec![],
            lead_minutes: 300,
            presend: Presend::default(),
            follow: Follow::default(),
            gold_live: GoldLive::default(),
            shut_each: [None; 4],
            hedge_shares: 0,
            opening: Opening::default(),
            paper_rules: vec![],
            index_hold_s: 3.0,
            stock: Stock::default(),
            peers: vec![],
            notify: true,
            cme_early: CmeDays::parse("CME_EARLY_DAYS", "", DEFAULT_CME_EARLY).expect("the built-in list"),
            cme_closed: CmeDays::parse("CME_CLOSED_DAYS", "", DEFAULT_CME_CLOSED).expect("the built-in list"),
        }
    }
}

impl RuleSettings {
    pub fn enabled(&self) -> bool {
        self.mode != "off"
    }
    pub fn fast_at(&self, now_ms: i64) -> bool {
        in_spans(&self.fast, now_ms)
    }
    pub fn fast_in(&self, now_ms: i64) -> Option<i64> {
        spans_in(&self.fast, now_ms)
    }
    pub fn price(&self, key: &str) -> i64 {
        if let Some(sym) = key.strip_prefix("stock_") {
            // (the US stock rules: one price, a symbol of RULE_STOCK_SYMBOLS's)
            return if self.stock.has(sym) { self.stock.cents } else { 0 };
        }
        self.cents.iter().find(|(k, _)| k == key).map(|(_, c)| *c).unwrap_or(0)
    }
    /// The rule's price before its window starting at ``start_ms`` (¢): a 黄金休市 4 档 window's own (SHUT_EACH_KEYS) when set,
    /// else the rule's.
    pub fn price_at(&self, key: &str, start_ms: i64) -> i64 {
        if key.starts_with("stock_") && !self.stock.open_at(start_ms) {
            return 0; // (a part of the US trading day RULE_STOCK_HOURS leaves out, or none)
        }
        match shut_slot(start_ms).filter(|_| key == "gold_shut") {
            Some(slot) => self.shut_each[slot].unwrap_or_else(|| self.price(key)),
            None => self.price(key),
        }
    }
    /// The rule's highest price over its windows (¢): above 0 while it buys before one of them at least.
    pub fn top_price(&self, key: &str) -> i64 {
        if key != "gold_shut" {
            return self.price(key);
        }
        self.shut_each.iter().map(|own| own.unwrap_or_else(|| self.price(key))).max().unwrap_or(0)
    }
    pub fn on(&self, market: &str) -> bool {
        if market == "stock" {
            return self.stock.mode != "off";
        }
        self.markets.contains(market)
    }
    pub fn live_price(&self, key: &str) -> i64 {
        if key == crate::rules::OPENING {
            // (all it buys is in its windows' course: this is its one price)
            return if self.opening.mode == "off" { 0 } else { self.opening.cents };
        }
        self.live.iter().find(|(k, _)| k == key).map(|(_, c)| *c).unwrap_or(0)
    }
    pub fn shares_of(&self, market: &str) -> i64 {
        if market == "stock" {
            return self.stock.shares;
        }
        self.shares.iter().find(|(k, _)| k == market).map(|(_, c)| *c).unwrap_or(0)
    }
    /// RULE_INDEX_HOLD_S in ms.
    pub fn hold_ms(&self) -> i64 {
        (self.index_hold_s * 1000.0).round() as i64
    }
    /// Whether rule ``key`` records only (RULE_PAPER_RULES; the US stocks' RULE_STOCK and RULE_GOLD_START on paper).
    pub fn paper_rule(&self, key: &str) -> bool {
        self.paper_rules.iter().any(|k| k == key)
            || (key.starts_with("stock_") && self.stock.mode == "paper")
            || (key == crate::rules::OPENING && self.opening.mode == "paper")
    }
    /// Whether every rule trades in the service's own mode: none that paper_rule() says records only.
    pub fn one_mode(&self) -> bool {
        self.paper_rules.is_empty() && self.stock.mode != "paper" && self.opening.mode != "paper"
    }
    /// A window's shares by ``rule``: its market's (RULE_GOLD_SHARES, RULE_OIL_SHARES) — 黄金休市跌后买跌's and
    /// 黄金休市开场溢价's their own when set.
    pub fn shares_for(&self, rule: &crate::rules::Rule) -> i64 {
        let own = if rule.momentum {
            self.hedge_shares
        } else if rule.opening() {
            self.opening.shares
        } else {
            0
        };
        if own > 0 { own } else { self.shares_of(rule.market) }
    }
    /// The most a window of ``shares`` may come to: its own shares — or, its pre-sent orders all meeting one large offer,
    /// RULE_PRESEND_PART of them at RULE_PRESEND_SHARES each, RULE_PRESEND_OVER_SHARES past the window's shares at the most.
    pub fn window_most(&self, shares: i64) -> i64 {
        let p = &self.presend;
        if p.ms <= 0.0 || p.shares <= 0 {
            return shares;
        }
        let most = shares.saturating_add(p.over.unwrap_or(shares));
        shares.max(p.shares.min(shares).saturating_mul(p.part.max(1)).min(most))
    }
    pub fn with_mode(&self, mode: &str) -> RuleSettings {
        RuleSettings { mode: mode.to_string(), ..self.clone() }
    }

    pub fn parse(e: &Env, mode: Option<&str>) -> Result<RuleSettings, String> {
        let mode = mode.unwrap_or_else(|| get(e, "RULE_TAKER", "off")).trim().to_lowercase();
        if !matches!(mode.as_str(), "off" | "paper" | "on") {
            return Err("RULE_TAKER 只能是 off、paper（只记录不下单）或 on（真实吃单）".into());
        }
        let mut cents = vec![];
        for (key, name) in RULE_SETTING_KEYS {
            let raw = e.get(name).cloned().unwrap_or_else(|| default_cents(key).to_string());
            cents.push((key.to_string(), int_of(name, &raw)?));
        }
        let switches: Vec<(String, String)> =
            RULE_MARKET_KEYS.iter().map(|(m, switch, _)| (m.to_string(), get(e, switch, "on").trim().to_lowercase())).collect();
        let default = {
            let d = get(e, "RULE_SHARES", "50").trim();
            if d.is_empty() { "50".to_string() } else { d.to_string() }
        };
        let mut shares = vec![];
        for (m, _, name) in RULE_MARKET_KEYS {
            let raw = e.get(name).cloned().unwrap_or_else(|| default.clone());
            shares.push((m.to_string(), int_of(name, &raw)?));
        }
        let max_raw = get(e, "RULE_MAX_DAY_USD", "0").trim();
        let max_day: f64 = if max_raw.is_empty() {
            0.0
        } else {
            max_raw.parse().map_err(|_| format!("RULE_MAX_DAY_USD 应为数字，现在是“{max_raw}”"))?
        };
        let fast = day_spans(get(e, "RULE_FAST_HOURS", RULE_FAST_DEFAULT), "RULE_FAST_HOURS")?;
        let lead = int_of("RULE_LEAD_MINUTES", get(e, "RULE_LEAD_MINUTES", "300"))?;
        if !(0..=1440).contains(&lead) {
            return Err(
                "RULE_LEAD_MINUTES 0～1440（对手提前多少分钟挂单，规则吃单在那一刻前后每秒检查；0 = 不按这个时刻）".into()
            );
        }
        let mut live = vec![];
        for (key, name) in RULE_LIVE_KEYS {
            live.push((key.to_string(), int_of(name, get(e, name, "0"))?));
        }
        if live.iter().any(|(_, c)| !(*c == 0 || (1..=97).contains(c))) {
            return Err("RULE_*_LIVE_CENTS 是 0（盘中不做）或 1～97（¢，开场后的最高买价）".into());
        }
        if switches.iter().any(|(_, v)| v != "on" && v != "off") {
            return Err("RULE_GOLD、RULE_OIL 只能是 on 或 off".into());
        }
        if cents.iter().any(|(_, c)| !(*c == 0 || (1..=95).contains(c)))
            || shares.iter().any(|(_, n)| !(1..=100_000).contains(n))
            || !(0.0..=1_000_000.0).contains(&max_day)
        {
            return Err("RULE_*_CENTS 是 0（不做这条规则）或 1～95（¢，最高买价）；RULE_GOLD_SHARES、RULE_OIL_SHARES 每场最多买 1～100000 份；\
                        RULE_MAX_DAY_USD 0～1000000（每天最多花多少，0 = 不限）"
                .into());
        }
        let mut shut_each = [None; 4];
        for (slot, name) in SHUT_EACH_KEYS.iter().enumerate() {
            let raw = get(e, name, "").trim();
            if raw.is_empty() {
                continue;
            }
            let c = int_of(name, raw)?;
            if !(c == 0 || (1..=95).contains(&c)) {
                return Err(format!(
                    "{name} 是空（和 RULE_GOLD_SHUT_CENTS 一样）、0（这一场开场前不买）或 1～95（¢，这一场开场前的最高买价），现在是 {c}"
                ));
            }
            shut_each[slot] = Some(c);
        }
        let hedge_shares = bounded(e, "RULE_GOLD_HEDGE_SHARES", 0.0, 0.0, 100_000.0, true)? as i64;
        let opening = Opening::parse(e)?;
        let paper_rules = paper_rules_of(get(e, "RULE_PAPER_RULES", ""))?;
        let index_hold_s = bounded(e, "RULE_INDEX_HOLD_S", 3.0, 0.0, 60.0, false)?;
        let stock = Stock::parse(e)?;
        // (last: the rules' own settings are told wrong before these, as they were when these were read with the keys)
        let presend = Presend::parse(e)?;
        let follow = Follow::parse(e)?;
        let gold_live = GoldLive::parse(e)?;
        let peers = peers_of(get(e, "RULE_PEERS", ""))?;
        let notify = !matches!(get(e, "RULE_NOTIFY", "on").trim().to_lowercase().as_str(), "off" | "0" | "false" | "no");
        let cme_early = CmeDays::parse("CME_EARLY_DAYS", get(e, "CME_EARLY_DAYS", ""), DEFAULT_CME_EARLY)?;
        let cme_closed = CmeDays::parse("CME_CLOSED_DAYS", get(e, "CME_CLOSED_DAYS", ""), DEFAULT_CME_CLOSED)?;
        Ok(RuleSettings {
            mode,
            cents,
            markets: switches.into_iter().filter(|(_, v)| v == "on").map(|(m, _)| m).collect(),
            shares,
            max_day_usd: max_day,
            fast,
            live,
            lead_minutes: lead,
            presend,
            follow,
            gold_live,
            shut_each,
            hedge_shares,
            opening,
            paper_rules,
            index_hold_s,
            stock,
            peers,
            notify,
            cme_early,
            cme_closed,
        })
    }
}

/// The most accounts RULE_PEERS may name: each is pages of its fills at every /peers.
pub const PEERS_MOST: usize = 10;

/// RULE_PEERS: accounts by commas or spaces, each name=0x… or the address alone ("", off or none: no account) — an account's
/// link with its address in it reads too; the name left out is the address's two ends.
pub fn peers_of(raw: &str) -> Result<Vec<(String, String)>, String> {
    let raw = raw.trim();
    if raw.is_empty() || ["off", "none"].contains(&raw.to_lowercase().as_str()) {
        return Ok(vec![]);
    }
    let mut out: Vec<(String, String)> = vec![];
    for one in raw.split(|c: char| c == ',' || c == '，' || c.is_whitespace()).filter(|p| !p.is_empty()) {
        let (name, rest) = one.split_once('=').unwrap_or(("", one));
        let low = rest.to_ascii_lowercase();
        let address = low
            .match_indices("0x")
            .map(|(at, _)| low[at + 2..].bytes().take_while(u8::is_ascii_hexdigit).count())
            .zip(low.match_indices("0x"))
            .find(|(hex, _)| *hex == 40)
            .map(|(_, (at, _))| low[at..at + 42].to_string());
        let Some(address) = address else {
            return Err(format!("RULE_PEERS 写“名字=账户地址”（逗号分开，off = 没有），地址是 0x 开头的 42 位；“{one}”里没有"));
        };
        if out.iter().any(|(_, a)| *a == address) {
            continue;
        }
        let name = match name.trim() {
            "" => format!("{}…{}", &address[..6], &address[38..]),
            n => n.chars().take(24).collect(),
        };
        out.push((name, address));
    }
    if out.len() > PEERS_MOST {
        return Err(format!("RULE_PEERS 最多 {PEERS_MOST} 个账户，现在是 {} 个", out.len()));
    }
    Ok(out)
}

/// RULE_PAPER_RULES: rule keys, by commas or spaces ("", off or none: no rule); each one of RULES'.
pub fn paper_rules_of(raw: &str) -> Result<Vec<String>, String> {
    let raw = raw.trim().to_lowercase();
    if raw.is_empty() || raw == "off" || raw == "none" {
        return Ok(vec![]);
    }
    let mut out: Vec<String> = vec![];
    for key in raw.split(|c: char| c == ',' || c == '，' || c.is_whitespace()).filter(|k| !k.is_empty()) {
        if crate::rules::rule_of(key).is_none() {
            let known: Vec<&str> = crate::rules::RULES.iter().map(|r| r.key).collect();
            return Err(format!("RULE_PAPER_RULES 写规则名（逗号分开，off = 没有），可选：{}；“{key}”不是", known.join("、")));
        }
        if !out.iter().any(|k| k == key) {
            out.push(key.to_string());
        }
    }
    Ok(out)
}

pub fn bounded(e: &Env, name: &str, default: f64, low: f64, high: f64, integer: bool) -> Result<f64, String> {
    let raw = get(e, name, "").trim();
    let value = if raw.is_empty() {
        default
    } else if integer {
        raw.parse::<i64>().map(|v| v as f64).map_err(|_| format!("{name} 应为数字，现在是“{raw}”"))?
    } else {
        raw.parse::<f64>().map_err(|_| format!("{name} 应为数字，现在是“{raw}”"))?
    };
    if !(low <= value && value <= high) {
        return Err(format!("{name} 应在 {}～{} 之间，现在是 {}", g(low), g(high), g(value)));
    }
    Ok(value)
}

/// LIVE_TRADING_ALLOWED: only unset, or on / 1 / true / yes, allows real orders — anything else (empty, a typo, off) does not.
pub fn allowed(value: Option<&str>) -> bool {
    match value {
        None => true,
        Some(v) => matches!(v.trim().to_lowercase().as_str(), "on" | "1" | "true" | "yes"),
    }
}

#[derive(Clone)]
pub struct Config {
    pub rules: RuleSettings,
    pub trading_allowed: bool,
    pub api_key: String,
    pub own_key: bool,
    /// the spare keys (RULE_API_KEY_2 … RULE_API_KEY_9, in that order; empty ones and repeats of the main one left out): a 429
    /// on the key in use moves the requests to the next free one
    pub api_spares: Vec<String>,
    /// PREDICT_API_KEY when RULE_API_KEY is set to another key (and it is no spare): not used here — the self-check reads
    /// through it once, to show its budget beside the ones in use (whose it is, which to give this service)
    pub other_api_key: String,
    pub private_key: String,
    /// where the private key came from: "stored" (kept encrypted on this machine), "settings" (the settings file: plain text),
    /// "both" (the same key in both: the plain copy is to go), "" (none)
    pub key_kept: &'static str,
    /// run with systemd's credentials directory (the VM's unit): the key could be kept encrypted here
    pub key_store: bool,
    /// how many of the secrets (SECRET_SETTINGS) came from the encrypted store, not the settings file
    pub secrets_kept: usize,
    pub account: String,
    pub chain_id: i64,
    pub rpc_url: String,
    pub fee_bps: i64,
    pub rate_per_min: f64,
    /// how often the REST read beside the pushes may run at the makers' moment (ms; RULE_VERIFY_MS), never above 80% of the
    /// key's budget
    pub verify_ms: f64,
    /// RULE_SNIPE_MS: the REST reads' interval in the seconds offers show after the makers' moment (ms; 0 = no such burst),
    /// the burst never above SNIPE_SHARE of a minute's budget, through the main key alone
    pub snipe_ms: f64,
    /// RULE_RECORD: the followed markets' books written down as they arrive, beside the state database (record.rs)
    pub record: bool,
    /// RULE_RECORD_DAYS: a recording older than this many days is dropped
    pub record_days: i64,
    pub max_daily_loss_usd: f64,
    pub state_db: String,
    pub telegram_token: String,
    pub telegram_command_token: String,
    pub telegram_chats: Vec<(i64, i64)>,
    pub admin_user_id: i64,
    pub telegram_commands: bool,
    pub status_host: String,
    pub status_port: u16,
    pub status_key: String,
    pub ws_connections: usize,
    pub binance_fapi: String,
    pub binance_ws: String,
    pub region: String,
    pub log_level: String,
}

impl Default for Config {
    fn default() -> Config {
        Config {
            rules: RuleSettings::default(),
            trading_allowed: true,
            api_key: String::new(),
            own_key: false,
            api_spares: vec![],
            other_api_key: String::new(),
            private_key: String::new(),
            key_kept: "",
            key_store: false,
            secrets_kept: 0,
            account: String::new(),
            chain_id: 56,
            rpc_url: String::new(),
            fee_bps: 200,
            rate_per_min: 220.0,
            verify_ms: 340.0,
            snipe_ms: 0.0,
            record: true,
            record_days: 14,
            max_daily_loss_usd: 0.0,
            state_db: "data/ruletaker.sqlite3".into(),
            telegram_token: String::new(),
            telegram_command_token: String::new(),
            telegram_chats: vec![],
            admin_user_id: 0,
            telegram_commands: false,
            status_host: "127.0.0.1".into(),
            status_port: 8080,
            status_key: String::new(),
            ws_connections: 1,
            binance_fapi: "https://fapi.binance.com".into(),
            binance_ws: "wss://fstream.binance.com/market".into(),
            region: String::new(),
            log_level: "INFO".into(),
        }
    }
}

/// Printed without its secrets — the private key, the API key, the Telegram tokens, the page's key: a ``{:?}`` anywhere (a log
/// line, a panic, a test's message) shows only whether each is set.
impl std::fmt::Debug for Config {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "Config {{ {} }}", self.secrets_line())
    }
}

impl Config {
    pub fn live(&self) -> bool {
        self.rules.mode == "on"
    }

    /// The settings alone (no key kept encrypted: a test, a laptop).
    pub fn from_env(e: &Env) -> Result<Config, String> {
        Config::load(e, &Stored::default())
    }

    /// The settings, and the private key kept encrypted on this machine if there is one. The settings file's
    /// PREDICT_PRIVATE_KEY is used only when none is kept; the same key in both is that key (its plain copy reported, to go);
    /// two different keys are refused — never one of them picked behind the user's back.
    pub fn load(e: &Env, stored: &Stored) -> Result<Config, String> {
        // (the kept secrets fill in what the settings file does not set: a value there still wins)
        let merged;
        let mut secrets_kept = 0;
        let e = if stored.secrets.is_empty() {
            e
        } else {
            let mut m = e.clone();
            for (name, value) in &stored.secrets {
                if m.get(name).is_none_or(|v| v.trim().is_empty()) {
                    m.insert(name.clone(), value.clone());
                    secrets_kept += 1;
                }
            }
            merged = m;
            &merged
        };
        let rules = RuleSettings::parse(e, None)?;
        clock::configure(Some(rules.cme_early.days.clone()), Some(rules.cme_closed.days.clone()));
        let own = get(e, "RULE_API_KEY", "").trim().to_string();
        let shared = get(e, "PREDICT_API_KEY", "").trim().to_string();
        let key = if own.is_empty() { shared.clone() } else { own.clone() };
        let plain = key_of(get(e, "PREDICT_PRIVATE_KEY", "")).ok_or("PREDICT_PRIVATE_KEY 应为 64 位十六进制（0x 可省）")?;
        let kept = key_of(&stored.key).ok_or("加密保存的私钥不是 64 位十六进制：运行 bash deploy/gcp/rt.sh key 重新设定")?;
        let (private_key, key_kept) = match (kept.is_empty(), plain.is_empty()) {
            (true, true) => (String::new(), ""),
            (false, true) => (kept, "stored"),
            (true, false) => (plain, "settings"),
            (false, false) if kept.eq_ignore_ascii_case(&plain) => (kept, "both"),
            _ => {
                // (the one way to another key: checked on chain before it is kept — the file's line goes either way)
                return Err("设置文件里的 PREDICT_PRIVATE_KEY 和加密保存的私钥不是同一把：把设置文件里那一行删掉。要换私钥，\
                            运行 bash deploy/gcp/rt.sh key 再粘贴新的（核对过才换，照样加密保存）"
                    .into());
            }
        };
        let account = get(e, "PREDICT_ACCOUNT", "").trim().to_string();
        if !account.is_empty() && (!account.starts_with("0x") || account.len() != 42) {
            return Err("PREDICT_ACCOUNT 应为 0x 开头的 42 位地址（网站账户设置里的充值地址），用普通钱包交易就留空".into());
        }
        if rules.mode == "on" && private_key.is_empty() {
            return Err("RULE_TAKER=on 需要 PREDICT_PRIVATE_KEY（签名钱包私钥）".into());
        }
        let chain_raw = get(e, "PREDICT_CHAIN_ID", "56").trim();
        let chain_guess: i64 = if chain_raw.is_empty() { 56 } else { chain_raw.parse().unwrap_or(0) };
        if rules.mode != "off" && key.is_empty() && chain_guess == 56 {
            return Err("RULE_TAKER=paper / on 需要 PREDICT_API_KEY（或 RULE_API_KEY）：Predict 主网接口要 API Key".into());
        }
        let mut chats = vec![];
        for item in get(e, "TELEGRAM_CHAT_ID", "").replace('，', ",").split(',') {
            let item = item.trim();
            if item.is_empty() {
                continue;
            }
            let (chat, thread) = item.split_once(':').unwrap_or((item, ""));
            let bad = || format!("TELEGRAM_CHAT_ID 写成数字，群组话题写成 群ID:话题ID，多个用逗号分开；现在是“{item}”");
            let chat: i64 = chat.trim().parse().map_err(|_| bad())?;
            let thread: i64 = if thread.trim().is_empty() { 0 } else { thread.trim().parse().map_err(|_| bad())? };
            chats.push((chat, thread));
        }
        let ws = bounded(e, "RULE_WS_CONNECTIONS", 1.0, 1.0, 3.0, true)? as usize;
        let port = bounded(e, "STATUS_PORT", 8080.0, 0.0, 65535.0, true)? as u16;
        let mut status_host = get(e, "STATUS_HOST", "127.0.0.1").trim().to_string();
        if status_host.is_empty() {
            status_host = "127.0.0.1".into();
        }
        let status_key = get(e, "STATUS_KEY", "").trim().to_string();
        if !matches!(status_host.as_str(), "127.0.0.1" | "localhost" | "::1") && status_key.chars().count() < 12 {
            return Err("STATUS_HOST 不是本机时必须设置 STATUS_KEY（至少 12 位），否则任何人都能看状态、暂停".into());
        }
        let url = |name: &str, default: &str| {
            let v = get(e, name, default).trim().trim_end_matches('/').to_string();
            if v.is_empty() { default.to_string() } else { v }
        };
        let mut spares: Vec<String> = vec![];
        for n in 2..=9 {
            let k = get(e, &format!("RULE_API_KEY_{n}"), "").trim().to_string();
            if !k.is_empty() && k != key && !spares.contains(&k) {
                spares.push(k);
            }
        }
        let mut log_level = get(e, "LOG_LEVEL", "INFO").trim().to_uppercase();
        if log_level.is_empty() {
            log_level = "INFO".into();
        }
        Ok(Config {
            rules,
            trading_allowed: allowed(e.get("LIVE_TRADING_ALLOWED").map(String::as_str)),
            own_key: !own.is_empty() && own != shared,
            other_api_key: if !own.is_empty() && !shared.is_empty() && own != shared && !spares.contains(&shared) {
                shared
            } else {
                String::new()
            },
            api_spares: spares,
            api_key: key,
            private_key,
            key_kept,
            key_store: stored.store,
            secrets_kept,
            account,
            chain_id: bounded(e, "PREDICT_CHAIN_ID", 56.0, 1.0, 1e9, true)? as i64,
            rpc_url: get(e, "BSC_RPC_URL", "").trim().trim_end_matches('/').to_string(),
            fee_bps: bounded(e, "PREDICT_FEE_BPS", 200.0, 0.0, 1000.0, true)? as i64,
            rate_per_min: bounded(e, "PREDICT_RATE_PER_MIN", 220.0, 0.0, 6000.0, false)?,
            verify_ms: bounded(e, "RULE_VERIFY_MS", 340.0, 50.0, 2000.0, false)?,
            snipe_ms: {
                let v = bounded(e, "RULE_SNIPE_MS", 0.0, 0.0, 1000.0, false)?;
                if v > 0.0 && v < 15.0 {
                    return Err(format!("RULE_SNIPE_MS 是 0（不开）或 15～1000 毫秒，现在是 {}", g(v)));
                }
                v
            },
            record: match get(e, "RULE_RECORD", "on").trim().to_lowercase().as_str() {
                "" | "on" | "1" | "true" | "yes" => true,
                "off" | "0" | "false" | "no" => false,
                other => return Err(format!("RULE_RECORD 是 on（录制盘口）或 off，现在是“{other}”")),
            },
            record_days: bounded(e, "RULE_RECORD_DAYS", 14.0, 1.0, 365.0, true)? as i64,
            max_daily_loss_usd: bounded(e, "RULE_MAX_DAILY_LOSS_USD", 0.0, 0.0, 1_000_000.0, false)?,
            state_db: {
                let v = get(e, "STATE_DB", "").trim();
                if v.is_empty() { "data/ruletaker.sqlite3".to_string() } else { v.to_string() }
            },
            telegram_token: get(e, "TELEGRAM_BOT_TOKEN", "").trim().to_string(),
            telegram_command_token: get(e, "TELEGRAM_COMMAND_TOKEN", "").trim().to_string(),
            telegram_chats: chats,
            admin_user_id: bounded(e, "ADMIN_USER_ID", 0.0, 0.0, 1e15, true)? as i64,
            telegram_commands: matches!(
                get(e, "TELEGRAM_COMMANDS", "off").trim().to_lowercase().as_str(),
                "on" | "1" | "true" | "yes"
            ),
            status_host,
            status_port: port,
            status_key,
            ws_connections: ws,
            binance_fapi: url("BINANCE_BASE_URL", "https://fapi.binance.com"),
            binance_ws: url("BINANCE_WS_URL", "wss://fstream.binance.com/market"),
            region: get(e, "RULE_REGION", "").trim().to_string(),
            log_level,
        })
    }

    /// Which secrets are set (never their values): the deploy's first log line.
    /// (Also what a ``{:?}`` of the whole configuration shows: see the Debug below.)
    pub fn secrets_line(&self) -> String {
        format!(
            "secrets configured: predict_api_key={} own_rule_key={} spare_api_keys={} predict_private_key={} predict_account={} \
             telegram_token={} telegram_command_token={} telegram_commands={} status_key={} mode={} trading_allowed={} \
             secrets_kept={} private_key_kept={}",
            py_bool(!self.api_key.is_empty()),
            py_bool(self.own_key),
            self.api_spares.len(),
            py_bool(!self.private_key.is_empty()),
            py_bool(!self.account.is_empty()),
            py_bool(!self.telegram_token.is_empty()),
            py_bool(!self.telegram_command_token.is_empty()),
            py_bool(self.telegram_commands),
            py_bool(!self.status_key.is_empty()),
            self.rules.mode,
            py_bool(self.trading_allowed),
            self.secrets_kept,
            if self.key_kept.is_empty() { "none" } else { self.key_kept }
        )
    }
}

fn py_bool(b: bool) -> &'static str {
    if b { "True" } else { "False" }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn env(pairs: &[(&str, &str)]) -> Env {
        pairs.iter().map(|(k, v)| (k.to_string(), v.to_string())).collect()
    }

    #[test]
    fn settings() {
        let s = RuleSettings::parse(&env(&[("RULE_TAKER", "paper"), ("RULE_GOLD_SHARES", "900"), ("RULE_OIL", "off")]), None)
            .unwrap();
        assert_eq!(s.mode, "paper");
        assert_eq!(s.shares_of("gold"), 900);
        assert_eq!(s.shares_of("oil"), 50);
        assert!(s.on("gold") && !s.on("oil"));
        assert_eq!(s.price("gold_shut"), 58);
        assert_eq!(s.price("oil_open"), 50);
        assert_eq!(s.fast, vec![(60, 420)]);
        assert!(RuleSettings::parse(&env(&[("RULE_TAKER", "maybe")]), None).is_err());
        assert!(RuleSettings::parse(&env(&[("RULE_GOLD_SHUT_CENTS", "96")]), None).is_err());
        assert!(RuleSettings::parse(&env(&[("RULE_GOLD_SHUT_LIVE_CENTS", "98")]), None).is_err());
        assert!(RuleSettings::parse(&env(&[("RULE_LEAD_MINUTES", "1441")]), None).is_err());
    }

    #[test]
    fn config() {
        let c =
            Config::from_env(&env(&[("RULE_TAKER", "paper"), ("PREDICT_API_KEY", "k"), ("TELEGRAM_CHAT_ID", "-100123:7, 55")]))
                .unwrap();
        assert_eq!(c.telegram_chats, vec![(-100123, 7), (55, 0)]);
        assert!(!c.own_key);
        assert!(Config::from_env(&env(&[("RULE_TAKER", "paper")])).is_err());
        assert!(Config::from_env(&env(&[("STATUS_HOST", "0.0.0.0"), ("STATUS_KEY", "short")])).is_err());
        assert!(Config::from_env(&env(&[("STATUS_PORT", "70000")])).unwrap_err().contains("STATUS_PORT 应在 0～65535 之间"));
        assert!(!allowed(Some("")) && allowed(None) && allowed(Some("ON")));
    }

    #[test]
    fn the_settings_add_to_cme_s_built_in_holidays_and_never_replace_them() {
        let days = |pairs: &[(&str, &str)]| RuleSettings::parse(&env(pairs), None).map(|s| (s.cme_early, s.cme_closed));
        let built_in = days(&[]).unwrap();
        assert!(!built_in.0.days.is_empty() && !built_in.1.days.is_empty());
        for blank in ["", "  ", ",", " , ", "off", "none"] {
            assert_eq!(days(&[("CME_EARLY_DAYS", blank), ("CME_CLOSED_DAYS", blank)]).unwrap(), built_in, "{blank:?}");
        }
        // a day given joins the built-in ones; the other list as it was
        let day = |d: &str| crate::util::Date::parse(d).unwrap();
        let (early, closed) = days(&[("CME_CLOSED_DAYS", "2028-12-25，2027-01-09")]).unwrap();
        assert_eq!(early, built_in.0);
        assert_eq!(closed.days.len(), built_in.1.days.len() + 2);
        assert!(built_in.1.days.is_subset(&closed.days) && closed.days.contains(&day("2028-12-25")));
        assert_eq!(closed.given, "2028-12-25,2027-01-09");
        // a "-" takes one out, a span's days too
        let (early, _) = days(&[("CME_EARLY_DAYS", "-2026-12-31, 2027-03-01..2027-03-03 -2027-03-02")]).unwrap();
        assert!(!early.days.contains(&day("2026-12-31")) && early.days.contains(&day("2026-12-24")));
        assert!(early.days.contains(&day("2027-03-01")) && !early.days.contains(&day("2027-03-02")));
        // (written back, it reads the same)
        assert_eq!(days(&[("CME_EARLY_DAYS", &early.given)]).unwrap().0, early);
        for wrong in ["12-25", "-12-25", "2027-13-01"] {
            assert!(days(&[("CME_CLOSED_DAYS", wrong)]).unwrap_err().contains("CME_CLOSED_DAYS 日期格式"), "{wrong}");
        }
    }

    #[test]
    fn a_settings_file_that_cannot_be_read_is_an_error() {
        let dir = std::env::temp_dir().join(format!("ruletaker-env-{}", std::process::id()));
        std::fs::create_dir_all(&dir).unwrap();
        let at = |name: &str| dir.join(name).to_string_lossy().to_string();
        let mut e = Env::new();
        assert!(load_env_file(&at("none.env"), &mut e).unwrap_err().contains("读不到设置文件"));
        assert!(load_env_file(&dir.to_string_lossy(), &mut e).is_err(), "a directory");
        std::fs::write(at("latin.env"), b"RULE_TAKER=on\nX=\xff\xfe\n").unwrap();
        assert!(load_env_file(&at("latin.env"), &mut e).is_err() && e.is_empty(), "not a text file: nothing of it taken");
        // (Notepad's mark at the head of a file is no part of the first name)
        std::fs::write(at("bom.env"), "\u{feff}RULE_TAKER=paper\nRULE_GOLD_SHARES=20\n").unwrap();
        load_env_file(&at("bom.env"), &mut e).unwrap();
        assert_eq!((e["RULE_TAKER"].as_str(), e["RULE_GOLD_SHARES"].as_str()), ("paper", "20"));
        let _ = std::fs::remove_dir_all(&dir);
    }
}

#[cfg(test)]
mod secret_tests {
    use super::*;

    #[test]
    fn a_printed_configuration_never_shows_a_secret() {
        let key = format!("0x{}", "ab12".repeat(16));
        let env: Env = [
            ("RULE_TAKER", "paper"),
            ("PREDICT_PRIVATE_KEY", key.as_str()),
            ("PREDICT_API_KEY", "api-key-secret-123"),
            ("TELEGRAM_BOT_TOKEN", "123456:telegram-secret-token"),
            ("STATUS_KEY", "status-secret-key"),
        ]
        .iter()
        .map(|(k, v)| (k.to_string(), v.to_string()))
        .collect();
        let config = Config::from_env(&env).unwrap();
        let shown = format!("{config:?} {config:#?}");
        for secret in [&key[2..], "api-key-secret-123", "telegram-secret-token", "status-secret-key"] {
            assert!(!shown.contains(secret), "{shown}");
        }
        assert!(shown.contains("predict_private_key=True"), "{shown}");
    }
}

#[cfg(test)]
mod key_tests {
    use super::*;

    const A: &str = "a4c123b1612dd272d1371c17149d439536b3216fdaeeb975729fae923d5a4fd1";

    fn load(pairs: &[(&str, &str)], store: bool, key: &str) -> Result<Config, String> {
        let e: Env = pairs.iter().map(|(k, v)| (k.to_string(), v.to_string())).collect();
        Config::load(&e, &Stored { store, key: key.to_string(), secrets: vec![] })
    }

    #[test]
    fn the_secrets_kept_encrypted_fill_in_what_the_settings_file_does_not_set() {
        let kept = "PREDICT_API_KEY=kept-api-key\nTELEGRAM_BOT_TOKEN=123:kept-token\nRULE_TAKER=on\nSTATUS_KEY=\nRULE_API_KEY_2=spare-two\n";
        let stored = Stored { store: true, key: String::new(), secrets: secrets_of(kept) };
        // (RULE_TAKER is no secret: never taken from what is kept; an empty value neither)
        assert_eq!(stored.secrets.iter().map(|(n, _)| n.as_str()).collect::<Vec<_>>(), ["PREDICT_API_KEY", "TELEGRAM_BOT_TOKEN", "RULE_API_KEY_2"]);
        let e: Env = [("RULE_TAKER", "paper")].iter().map(|(k, v)| (k.to_string(), v.to_string())).collect();
        let c = Config::load(&e, &stored).unwrap();
        assert_eq!(
            (c.api_key.as_str(), c.telegram_token.as_str(), c.api_spares.clone(), c.secrets_kept, c.rules.mode.as_str()),
            ("kept-api-key", "123:kept-token", vec!["spare-two".to_string()], 3, "paper")
        );
        assert!(c.secrets_line().contains("secrets_kept=3"), "{}", c.secrets_line());
        // a value in the settings file wins (the next rt.sh edit / set / update keeps it instead); an empty one does not
        let e: Env = [("RULE_TAKER", "paper"), ("PREDICT_API_KEY", "file-api-key"), ("TELEGRAM_BOT_TOKEN", " ")]
            .iter()
            .map(|(k, v)| (k.to_string(), v.to_string()))
            .collect();
        let c = Config::load(&e, &stored).unwrap();
        assert_eq!((c.api_key.as_str(), c.telegram_token.as_str(), c.secrets_kept), ("file-api-key", "123:kept-token", 2));
        let shown = format!("{c:?} {c:#?}");
        for secret in ["kept-api-key", "kept-token", "spare-two", "file-api-key"] {
            assert!(!shown.contains(secret), "{shown}");
        }
    }

    #[test]
    fn the_key_kept_encrypted_is_used_and_two_different_keys_are_refused() {
        let a = format!("0x{A}");
        // kept encrypted alone: used (0x added; a line break left by whoever wrote it taken off)
        let c = load(&[("RULE_TAKER", "on"), ("PREDICT_API_KEY", "k")], true, &format!("{A}\n")).unwrap();
        assert_eq!((c.private_key.as_str(), c.key_kept, c.key_store), (a.as_str(), "stored", true));
        // the settings file's alone: not run by systemd (a laptop) ...
        let c = load(&[("PREDICT_PRIVATE_KEY", A)], false, "").unwrap();
        assert_eq!((c.private_key.as_str(), c.key_kept, c.key_store), (a.as_str(), "settings", false));
        // ... or on the VM with none kept yet
        let c = load(&[("PREDICT_PRIVATE_KEY", A)], true, "").unwrap();
        assert_eq!((c.key_kept, c.key_store), ("settings", true));
        // the same key in both (letter case and the 0x aside): that key, the plain copy reported
        let c = load(&[("PREDICT_PRIVATE_KEY", &A.to_uppercase())], true, &a).unwrap();
        assert_eq!((c.private_key.as_str(), c.key_kept), (a.as_str(), "both"));
        // two different keys: refused, whichever way round
        let other = "1".repeat(64);
        let said = load(&[("PREDICT_PRIVATE_KEY", &other)], true, A).unwrap_err();
        assert!(said.contains("不是同一把") && said.contains("rt.sh key") && !said.contains(&other), "{said}");
        assert!(load(&[("PREDICT_PRIVATE_KEY", A)], true, &other).unwrap_err().contains("不是同一把"));
        // a kept "key" that is none: refused, and said to be the kept one
        assert!(load(&[], true, "0x12").unwrap_err().contains("加密保存的私钥"));
        assert!(load(&[("PREDICT_PRIVATE_KEY", "0x12")], true, A).unwrap_err().contains("PREDICT_PRIVATE_KEY 应为"));
        // none anywhere: on refused as before, paper fine
        assert!(load(&[("RULE_TAKER", "on"), ("PREDICT_API_KEY", "k")], true, "").unwrap_err().contains("PREDICT_PRIVATE_KEY"));
        let c = load(&[("RULE_TAKER", "paper"), ("PREDICT_API_KEY", "k")], true, "").unwrap();
        assert_eq!((c.private_key.as_str(), c.key_kept), ("", ""));
        assert!(c.secrets_line().ends_with("private_key_kept=none"), "{}", c.secrets_line());
        let c = load(&[], true, A).unwrap();
        assert!(c.secrets_line().ends_with("private_key_kept=stored"));
        assert!(!format!("{c:?}").contains(A));
    }

    #[test]
    fn systemd_s_directory_is_read_and_an_unreadable_key_is_no_silent_none() {
        assert!(!Stored::from_dir(None).unwrap().store);
        assert!(!Stored::from_dir(Some("".into())).unwrap().store);
        let dir = std::env::temp_dir().join(format!("rt-creds-{}-{}", std::process::id(), crate::util::now_ms()));
        std::fs::create_dir_all(&dir).unwrap();
        let s = Stored::from_dir(Some(dir.clone().into_os_string())).unwrap();
        assert!(s.store && s.key.is_empty(), "a directory without the key: none kept");
        std::fs::write(dir.join(KEY_CREDENTIAL), format!("0x{A}\n")).unwrap();
        let s = Stored::from_dir(Some(dir.clone().into_os_string())).unwrap();
        assert_eq!(s.key, format!("0x{A}"));
        std::fs::write(dir.join(SECRETS_CREDENTIAL), "STATUS_KEY=kept-status-key-1\n").unwrap();
        let s = Stored::from_dir(Some(dir.clone().into_os_string())).unwrap();
        assert_eq!(s.secrets, vec![("STATUS_KEY".to_string(), "kept-status-key-1".to_string())]);
        std::fs::remove_file(dir.join(KEY_CREDENTIAL)).unwrap();
        std::fs::create_dir(dir.join(KEY_CREDENTIAL)).unwrap();
        let e = Stored::from_dir(Some(dir.clone().into_os_string())).err().expect("an unreadable key is an error");
        assert!(e.contains("读不到加密保存的私钥"), "{e}");
        std::fs::remove_dir(dir.join(KEY_CREDENTIAL)).unwrap();
        std::fs::remove_file(dir.join(SECRETS_CREDENTIAL)).unwrap();
        std::fs::create_dir(dir.join(SECRETS_CREDENTIAL)).unwrap();
        let e = Stored::from_dir(Some(dir.clone().into_os_string())).err().expect("unreadable secrets are an error");
        assert!(e.contains("读不到加密保存的设置"), "{e}");
        std::fs::remove_dir_all(&dir).unwrap();
    }
}

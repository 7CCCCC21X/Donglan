//! Small shared helpers: the clock zones, errors, the text forms, the records' JSON read the way the Python version reads its
//! dicts (`float(o.get(k) or 0)` and so on).
use serde_json::{Map, Value};
use std::fmt;
use std::sync::OnceLock;
use std::sync::atomic::{AtomicU8, Ordering};
use std::time::{Instant, SystemTime, UNIX_EPOCH};

pub const DAY_MS: i64 = 86_400_000;
pub const BEIJING_MS: i64 = 8 * 3_600_000;
pub const DUST: f64 = 1e-6;

// --- time ---------------------------------------------------------------------------------------------------------------
pub fn now_ms() -> i64 {
    SystemTime::now().duration_since(UNIX_EPOCH).map(|d| d.as_millis() as i64).unwrap_or(0)
}

static START: OnceLock<Instant> = OnceLock::new();

/// Seconds on a monotonic clock (Python's time.monotonic()).
pub fn mono() -> f64 {
    START.get_or_init(Instant::now).elapsed().as_secs_f64()
}

/// Days since 1970-01-01 -> (year, month, day) (the proleptic Gregorian calendar).
pub fn civil_from_days(z: i64) -> (i64, u32, u32) {
    let z = z + 719_468;
    let era = if z >= 0 { z } else { z - 146_096 } / 146_097;
    let doe = z - era * 146_097;
    let yoe = (doe - doe / 1460 + doe / 36_524 - doe / 146_096) / 365;
    let y = yoe + era * 400;
    let doy = doe - (365 * yoe + yoe / 4 - yoe / 100);
    let mp = (5 * doy + 2) / 153;
    let d = (doy - (153 * mp + 2) / 5 + 1) as u32;
    let m = if mp < 10 { mp + 3 } else { mp - 9 } as u32;
    (if m <= 2 { y + 1 } else { y }, m, d)
}

/// (year, month, day) -> days since 1970-01-01.
pub fn days_from_civil(y: i64, m: u32, d: u32) -> i64 {
    let y = if m <= 2 { y - 1 } else { y };
    let era = if y >= 0 { y } else { y - 399 } / 400;
    let yoe = y - era * 400;
    let m = m as i64;
    let doy = (153 * (if m > 2 { m - 3 } else { m + 9 }) + 2) / 5 + d as i64 - 1;
    let doe = yoe * 365 + yoe / 4 - yoe / 100 + doy;
    era * 146_097 + doe - 719_468
}

/// Monday 0 … Sunday 6 of a day number.
pub fn weekday(days: i64) -> u32 {
    ((days + 3).rem_euclid(7)) as u32
}

/// The moment (ms since 1970) a text of Predict's names: an RFC 3339 time — "2026-12-04T13:07:15.312Z", the fraction any
/// length up to nine digits or none, "Z" or an offset ("+08:00") after it — or a number of ms (of seconds when it is under
/// 10^11). None for anything else.
pub fn stamp_ms(text: &str) -> Option<i64> {
    let t = text.trim();
    let digits = |part: &str| !part.is_empty() && part.bytes().all(|b| b.is_ascii_digit());
    if digits(t) && t.len() <= 16 {
        let n: i64 = t.parse().ok()?;
        return Some(if n < 100_000_000_000 { n * 1000 } else { n });
    }
    if !t.is_ascii() || t.len() < 20 {
        return None;
    }
    let num = |part: &str| -> Option<i64> { if digits(part) { part.parse().ok() } else { None } };
    // (the zone: "Z", or ±HH:MM east of UTC)
    let (body, east) = match t.strip_suffix('Z') {
        Some(body) => (body, 0),
        None => {
            let (body, zone) = t.split_at(t.len() - 6);
            let z = zone.as_bytes();
            if (z[0] != b'+' && z[0] != b'-') || z[3] != b':' {
                return None;
            }
            let minutes = num(&zone[1..3])? * 60 + num(&zone[4..6])?;
            (body, if z[0] == b'-' { -minutes } else { minutes })
        }
    };
    let b = body.as_bytes();
    if b.len() < 19 || b[4] != b'-' || b[7] != b'-' || b[10] != b'T' || b[13] != b':' || b[16] != b':' {
        return None;
    }
    let (y, mo, d) = (num(&body[0..4])?, num(&body[5..7])?, num(&body[8..10])?);
    let (h, mi, sec) = (num(&body[11..13])?, num(&body[14..16])?, num(&body[17..19])?);
    let ms = match &body[19..] {
        "" => 0,
        fraction => {
            let part = fraction.strip_prefix('.')?;
            if !digits(part) || part.len() > 9 {
                return None;
            }
            format!("{part:0<3}")[..3].parse::<i64>().ok()?
        }
    };
    if !(1..=12).contains(&mo) || !(1..=31).contains(&d) || h > 23 || mi > 59 || sec > 59 {
        return None;
    }
    Some((days_from_civil(y, mo as u32, d as u32) * 86_400 + h * 3600 + mi * 60 + sec - east * 60) * 1000 + ms)
}

/// A date as a day number since 1970-01-01, with its ISO text.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct Date(pub i64);

impl Date {
    pub fn ymd(y: i64, m: u32, d: u32) -> Date {
        Date(days_from_civil(y, m, d))
    }
    pub fn parts(self) -> (i64, u32, u32) {
        civil_from_days(self.0)
    }
    pub fn weekday(self) -> u32 {
        weekday(self.0)
    }
    pub fn add(self, days: i64) -> Date {
        Date(self.0 + days)
    }
    /// "2026-12-25" (strictly YYYY-MM-DD, a real date).
    pub fn parse(text: &str) -> Option<Date> {
        let t = text.trim();
        let b = t.as_bytes();
        if b.len() != 10
            || b[4] != b'-'
            || b[7] != b'-'
            || !t.bytes().enumerate().all(|(i, c)| i == 4 || i == 7 || c.is_ascii_digit())
        {
            return None;
        }
        let (y, m, d) = (t[0..4].parse::<i64>().ok()?, t[5..7].parse::<u32>().ok()?, t[8..10].parse::<u32>().ok()?);
        if !(1..=12).contains(&m) || d == 0 || d > 31 {
            return None;
        }
        let date = Date::ymd(y, m, d);
        if date.parts() != (y, m, d) {
            return None;
        }
        Some(date)
    }
}

impl fmt::Display for Date {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let (y, m, d) = self.parts();
        write!(f, "{y:04}-{m:02}-{d:02}")
    }
}

/// (date, hour, minute, second, ms) of an instant shifted by ``offset_ms``.
pub fn wall(ms: i64, offset_ms: i64) -> (Date, u32, u32, u32, u32) {
    let local = ms + offset_ms;
    let day = local.div_euclid(DAY_MS);
    let tod = local.rem_euclid(DAY_MS);
    (Date(day), (tod / 3_600_000) as u32, (tod / 60_000 % 60) as u32, (tod / 1000 % 60) as u32, (tod % 1000) as u32)
}

/// Beijing time of an instant: 11-18 06:45 (or 06:45 with ``day`` false).
pub fn bj(ms: i64, day: bool) -> String {
    let (d, h, mi, _, _) = wall(ms, BEIJING_MS);
    if day {
        let (_, mo, dd) = d.parts();
        format!("{mo:02}-{dd:02} {h:02}:{mi:02}")
    } else {
        format!("{h:02}:{mi:02}")
    }
}

/// Beijing time to the millisecond: 01:45:02.359.
pub fn bj_clock(ms: i64) -> String {
    let (_, h, mi, s, _) = wall(ms, BEIJING_MS);
    format!("{h:02}:{mi:02}:{s:02}.{:03}", ms.rem_euclid(1000))
}

/// The Beijing date of an instant, as the records keep it (2026-11-18).
pub fn day_of(ms: i64) -> String {
    wall(ms, BEIJING_MS).0.to_string()
}

/// The instants of a Beijing date as day_of() writes it: from its first ms to the next day's first; nothing for no date.
pub fn day_span(day: &str) -> std::ops::Range<i64> {
    Date::parse(day).map(|d| d.0 * DAY_MS - BEIJING_MS).map_or(0..0, |from| from..from + DAY_MS)
}

// --- logging ------------------------------------------------------------------------------------------------------------
static LEVEL: AtomicU8 = AtomicU8::new(2); // 1 debug, 2 info, 3 warning, 4 error

pub fn set_log_level(name: &str) {
    let level = match name.trim().to_ascii_uppercase().as_str() {
        "DEBUG" => 1,
        "WARNING" | "WARN" => 3,
        "ERROR" | "CRITICAL" => 4,
        _ => 2,
    };
    LEVEL.store(level, Ordering::Relaxed);
}

pub fn log_enabled(level: u8) -> bool {
    level >= LEVEL.load(Ordering::Relaxed)
}

pub fn log_line(level: u8, text: &str) {
    if !log_enabled(level) {
        return;
    }
    let name = match level {
        1 => "DEBUG",
        2 => "INFO",
        3 => "WARNING",
        _ => "ERROR",
    };
    let now = now_ms();
    let (d, h, mi, s, ms) = wall(now, BEIJING_MS);
    // (a log that cannot be written — journald restarting — is dropped, never a panic in the middle of an order)
    use std::io::Write;
    let _ = writeln!(std::io::stderr(), "{d} {h:02}:{mi:02}:{s:02}.{ms:03} {name} {}", clean_error_keep(text));
}

#[macro_export]
macro_rules! debug { ($($t:tt)*) => { if $crate::util::log_enabled(1) { $crate::util::log_line(1, &format!($($t)*)) } } }
#[macro_export]
macro_rules! info { ($($t:tt)*) => { $crate::util::log_line(2, &format!($($t)*)) } }
#[macro_export]
macro_rules! warn { ($($t:tt)*) => { $crate::util::log_line(3, &format!($($t)*)) } }
#[macro_export]
macro_rules! error { ($($t:tt)*) => { $crate::util::log_line(4, &format!($($t)*)) } }

// --- errors -------------------------------------------------------------------------------------------------------------
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Kind {
    /// A request that failed (the HTTP status in its text: "HTTP 429: …").
    Remote,
    /// Predict refused the order outright: nothing was placed.
    Rejected,
    /// A local gate refused the request before its bytes were dispatched: nothing went out.
    NotSent,
    /// No connection to send it over, or one that broke before the whole of it was written: nothing was taken — the network
    /// may be back in a moment.
    NoConnection,
}

/// A request that failed: the HTTP status in its text, the server's own retry-after when it gave one, and the name the
/// server gives the refusal when its answer has one (Predict's ``error``: "create_order_min_order_value_not_met"; "" for none).
#[derive(Clone, Debug)]
pub struct RemoteError {
    pub msg: String,
    pub retry_after: u64,
    pub kind: Kind,
    pub code: String,
}

impl RemoteError {
    pub fn new(msg: impl Into<String>) -> RemoteError {
        RemoteError { msg: msg.into(), retry_after: 0, kind: Kind::Remote, code: String::new() }
    }
    pub fn retry(msg: impl Into<String>, retry_after: u64) -> RemoteError {
        RemoteError { msg: msg.into(), retry_after, kind: Kind::Remote, code: String::new() }
    }
    pub fn not_sent(msg: impl Into<String>) -> RemoteError {
        RemoteError { msg: msg.into(), retry_after: 0, kind: Kind::NotSent, code: String::new() }
    }
    /// Held back here before any of it left, for another ``retry_after`` seconds: every key's limit spent.
    pub fn held(msg: impl Into<String>, retry_after: u64) -> RemoteError {
        RemoteError { msg: msg.into(), retry_after, kind: Kind::NotSent, code: String::new() }
    }
    pub fn no_connection(msg: impl Into<String>) -> RemoteError {
        RemoteError { msg: msg.into(), retry_after: 0, kind: Kind::NoConnection, code: String::new() }
    }
    /// Surely not taken by the other side: it never left, or never whole.
    pub fn unsent(&self) -> bool {
        matches!(self.kind, Kind::NotSent | Kind::NoConnection)
    }
    #[cfg(test)]
    pub fn rejected(msg: impl Into<String>) -> RemoteError {
        RemoteError { msg: msg.into(), retry_after: 0, kind: Kind::Rejected, code: String::new() }
    }
    /// The HTTP status a "HTTP 4xx: …" error names, 0 for none.
    pub fn status(&self) -> u16 {
        http_status(&self.msg)
    }
}

impl fmt::Display for RemoteError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&self.msg)
    }
}

impl std::error::Error for RemoteError {}

pub type Res<T> = Result<T, RemoteError>;

pub fn http_status(text: &str) -> u16 {
    let b = text.as_bytes();
    if b.len() >= 8 && text.starts_with("HTTP ") && b[5..8].iter().all(u8::is_ascii_digit) {
        return text[5..8].parse().unwrap_or(0);
    }
    0
}

fn is_word(c: char) -> bool {
    c.is_alphanumeric() || c == '_'
}

/// Telegram tokens (digits:secret), login tokens and URLs taken out of a text.
fn redact(text: &str) -> String {
    redact_with(text, true)
}

/// Where a login token beginning at ``i`` starts and ends: a JWT — base64url, a JSON object's first ("eyJ…"), cut short or
/// whole — or what follows "Bearer ". None when none begins there.
fn login_token(chars: &[char], i: usize) -> Option<(usize, usize)> {
    if i > 0 && (is_word(chars[i - 1]) || chars[i - 1] == '-') {
        return None;
    }
    let is = |word: &str| chars.len() >= i + word.len() && word.chars().zip(&chars[i..]).all(|(a, b)| a == *b);
    let run = |from: usize, of: fn(char) -> bool| from + chars[from..].iter().take_while(|c| of(**c)).count();
    if is("eyJ") {
        let end = run(i, |c| c.is_ascii_alphanumeric() || "-_.".contains(c));
        return (end - i >= 20).then_some((i, end));
    }
    if is("Bearer ") || is("bearer ") {
        let (from, end) = (i + 7, run(i + 7, |c| !c.is_whitespace() && !"\"',;".contains(c)));
        return (end - from >= 8).then_some((from, end));
    }
    None
}

/// ``urls``: every URL taken out (an error's text: a URL may carry a key); else only the tokens — a bot's, a login's — and a
/// Telegram URL (a log line: the console's own address, an API's host stay readable).
fn redact_with(text: &str, urls: bool) -> String {
    let chars: Vec<char> = text.chars().collect();
    let mut out = String::with_capacity(text.len());
    let mut i = 0;
    while i < chars.len() {
        // (https?|wss?)://\S+
        let rest: String = chars[i..chars.len().min(i + 8)].iter().collect();
        let scheme = if rest.starts_with("https://") {
            8
        } else if rest.starts_with("http://") || rest.starts_with("wss://") {
            rest.find("://").map_or(0, |at| at + 3)
        } else if rest.starts_with("ws://") {
            5
        } else {
            0
        };
        if scheme > 0 && i + scheme < chars.len() && !chars[i + scheme].is_whitespace() {
            let mut j = i + scheme;
            while j < chars.len() && !chars[j].is_whitespace() {
                j += 1;
            }
            let url: String = chars[i..j].iter().collect();
            let (head, rest) = url[scheme..].split_once(['/', '?', '#']).map_or((url.as_str(), ""), |(host, _)| {
                let cut = scheme + host.len();
                (&url[..cut], &url[cut..])
            });
            let host = &head[scheme..];
            if urls || host.contains('@') || url.contains("telegram.org") || url.contains("key=") || url.contains("token=") {
                out.push_str("[URL]");
                i = j;
                continue;
            }
            // (a log line's URL kept to its host: its path and query dropped — a node's key may sit in its path, /v2/<key> —
            // unless it is the machine's own, the console's link)
            let name = host.to_ascii_lowercase();
            let name = if name.starts_with("[::1]") { "[::1]" } else { name.rsplit_once(':').map_or(name.as_str(), |(n, _)| n) };
            if rest.is_empty() || rest == "/" || ["127.0.0.1", "localhost", "[::1]", "0.0.0.0"].contains(&name) {
                out.push_str(&url);
            } else {
                out.push_str(head);
                out.push_str("/[…]");
            }
            i = j;
            continue;
        }
        if let Some((from, end)) = login_token(&chars, i) {
            out.extend(&chars[i..from]);
            out.push_str("[TOKEN REDACTED]");
            i = end;
            continue;
        }
        // \b\d{5,}:[A-Za-z0-9_-]{15,}\b — and one right after "bot" (a token in a Telegram path with no scheme before it:
        // /bot<digits>:<secret>/sendMessage)
        let after_bot = i >= 3 && chars[i - 3..i] == ['b', 'o', 't'];
        if chars[i].is_ascii_digit() && (i == 0 || !is_word(chars[i - 1]) || after_bot) {
            let mut j = i;
            while j < chars.len() && chars[j].is_ascii_digit() {
                j += 1;
            }
            if j - i >= 5 && j < chars.len() && chars[j] == ':' {
                let mut k = j + 1;
                while k < chars.len() && (chars[k].is_ascii_alphanumeric() || chars[k] == '_' || chars[k] == '-') {
                    k += 1;
                }
                // the greedy run backed off to the longest that ends on a word boundary (as the regex does)
                let boundary = |end: usize| {
                    if end >= chars.len() { is_word(chars[end - 1]) } else { is_word(chars[end - 1]) != is_word(chars[end]) }
                };
                if let Some(end) = (j + 16..=k).rev().find(|&end| boundary(end)) {
                    out.push_str("[TOKEN REDACTED]");
                    i = end;
                    continue;
                }
            }
            out.extend(&chars[i..j]);
            i = j;
            continue;
        }
        out.push(chars[i]);
        i += 1;
    }
    out
}

/// The version, with the commit it was built from where the build was told one (RULETAKER_BUILD: rt.sh update leaves it on
/// the VM) — "3.0.0+0d5848e". The tests' own is the bare one: what they expect must not hang on the commit they are built from
/// (12-23: three failed on the VM alone, the one place where their build was told it).
pub fn version() -> String {
    version_of(if cfg!(test) { None } else { option_env!("RULETAKER_BUILD") })
}

fn version_of(build: Option<&str>) -> String {
    match build.map(str::trim).filter(|b| !b.is_empty()) {
        Some(build) => format!("{}+{build}", env!("CARGO_PKG_VERSION")),
        None => env!("CARGO_PKG_VERSION").to_string(),
    }
}

/// Whether the program a process was started from has been replaced on the disk since: ``exe`` is its link in /proc. An update
/// that ends in a race leaves the new version there for the next restart (deploy/gcp/vm-setup.sh).
pub fn replaced(exe: &std::path::Path) -> bool {
    std::fs::read_link(exe).is_ok_and(|to| to.to_string_lossy().ends_with(" (deleted)"))
}

/// An error's text for logs and messages: tokens and URLs taken out (a URL may carry a key), cut to 280 characters.
pub fn clean_error(text: impl fmt::Display) -> String {
    let text = text.to_string();
    let text = if may_hold_secret(&text) { redact(&text) } else { text };
    if text.len() <= 280 { text } else { text.chars().take(280).collect() }
}

/// Whether a text may hold what redact() takes out: a URL, a login token, or five digits and a colon (a bot token's head).
fn may_hold_secret(text: &str) -> bool {
    if ["http://", "https://", "ws://", "wss://", "eyJ", "Bearer ", "bearer "].iter().any(|head| text.contains(head)) {
        return true;
    }
    let b = text.as_bytes();
    let mut run = 0;
    for &c in b {
        if c.is_ascii_digit() {
            run += 1;
        } else {
            if c == b':' && run >= 5 {
                return true;
            }
            run = 0;
        }
    }
    false
}

/// A log line: the tokens and URLs taken out, not cut.
fn clean_error_keep(text: &str) -> String {
    if may_hold_secret(text) { redact_with(text, false) } else { text.to_string() }
}

pub fn brief_error(text: &str, limit: usize) -> String {
    if text.chars().count() <= limit {
        text.to_string()
    } else {
        let mut out: String = text.chars().take(limit.saturating_sub(1)).collect();
        out.push('…');
        out
    }
}

/// The name an API gives a refusal (the ``error`` of its body, when that is one word of letters, digits and "_.-", 80 at the
/// most: Predict's "create_order_insufficient_collateral_balance"); "" when the body has none — a sentence there is a reason
/// (http_error_text), not a name.
pub fn http_error_code(body: &Value) -> String {
    match body.get("error").and_then(Value::as_str) {
        Some(name) if !name.is_empty() && name.len() <= 80 && name.bytes().all(|b| b.is_ascii_alphanumeric() || b"_.-".contains(&b)) => {
            name.to_string()
        }
        _ => String::new(),
    }
}

/// The reason an API puts in an error body (description / msg / message / detail / error); "" when none is readable.
pub fn http_error_text(body: &Value) -> String {
    let Some(obj) = body.as_object() else { return String::new() };
    for key in ["description", "msg", "message", "detail", "error"] {
        let mut value = obj.get(key).cloned().unwrap_or(Value::Null);
        if let Value::Object(inner) = &value {
            let found = [inner.get("message"), inner.get("msg"), inner.get("detail")]
                .into_iter()
                .flatten()
                .find(|v| truthy(v))
                .cloned()
                .unwrap_or(Value::String(String::new()));
            value = found;
        }
        if let Value::Array(items) = &value {
            value = Value::String(items.iter().filter(|v| truthy(v)).map(py_str).collect::<Vec<_>>().join("；"));
        }
        if let Value::String(s) = &value {
            let s = s.trim();
            if !s.is_empty() {
                return s.chars().take(200).collect();
            }
        }
    }
    String::new()
}

// --- text forms ---------------------------------------------------------------------------------------------------------
/// Python's ``format(x, "g")``: six significant digits, the zeros after the point dropped, exponent form outside 1e-4 … 1e6.
pub fn g(x: f64) -> String {
    gp(x, 6)
}

/// ``format(x, ".{p}g")``.
pub fn gp(x: f64, p: usize) -> String {
    if x.is_nan() {
        return "nan".into();
    }
    if x.is_infinite() {
        return if x > 0.0 { "inf".into() } else { "-inf".into() };
    }
    if x == 0.0 {
        return if x.is_sign_negative() { "-0".into() } else { "0".into() };
    }
    let p = p.max(1);
    let sci = format!("{:.*e}", p - 1, x);
    let (mant, exp) = sci.split_once('e').unwrap_or((&sci, "0"));
    let exp: i32 = exp.parse().unwrap_or(0);
    if exp < -4 || exp >= p as i32 {
        let mant = strip_zeros(mant);
        format!("{mant}e{}{:02}", if exp < 0 { '-' } else { '+' }, exp.abs())
    } else {
        let decimals = (p as i32 - 1 - exp).max(0) as usize;
        strip_zeros(&format!("{:.*}", decimals, x))
    }
}

fn strip_zeros(text: &str) -> String {
    if text.contains('.') { text.trim_end_matches('0').trim_end_matches('.').to_string() } else { text.to_string() }
}

/// Python's ``str(x)`` / ``repr(x)`` of a float: the shortest digits, "5.0" for a whole number, the exponent form outside
/// 1e-4 … 1e16.
pub fn py_float(x: f64) -> String {
    if x.is_nan() {
        return "nan".into();
    }
    if x.is_infinite() {
        return if x > 0.0 { "inf".into() } else { "-inf".into() };
    }
    if x == 0.0 {
        return if x.is_sign_negative() { "-0.0".into() } else { "0.0".into() };
    }
    let exp = x.abs().log10().floor() as i32;
    let exp = {
        // log10 can be off by one at the boundaries: read it back from the shortest exponent form
        let sci = format!("{:e}", x);
        sci.split_once('e').and_then(|(_, e)| e.parse::<i32>().ok()).unwrap_or(exp)
    };
    if exp < -4 || exp >= 16 {
        let sci = format!("{:e}", x);
        let (mant, e) = sci.split_once('e').unwrap_or((&sci, "0"));
        let e: i32 = e.parse().unwrap_or(0);
        format!("{mant}e{}{:02}", if e < 0 { '-' } else { '+' }, e.abs())
    } else {
        let text = format!("{}", x);
        if text.contains('.') { text } else { format!("{text}.0") }
    }
}

/// Python's ``str()`` of a JSON value as the records hold it.
pub fn py_str(v: &Value) -> String {
    match v {
        Value::Null => "None".into(),
        Value::Bool(b) => {
            if *b {
                "True".into()
            } else {
                "False".into()
            }
        }
        Value::Number(n) => {
            if n.is_f64() {
                py_float(n.as_f64().unwrap_or(0.0))
            } else {
                n.to_string()
            }
        }
        Value::String(s) => s.clone(),
        other => other.to_string(),
    }
}

fn group_thousands(int_part: &str) -> String {
    let (sign, digits) = if let Some(rest) = int_part.strip_prefix('-') { ("-", rest) } else { ("", int_part) };
    let mut out = String::new();
    for (i, c) in digits.chars().enumerate() {
        if i > 0 && (digits.len() - i) % 3 == 0 {
            out.push(',');
        }
        out.push(c);
    }
    format!("{sign}{out}")
}

/// ``f"{x:,.{decimals}f}"``.
pub fn comma(x: f64, decimals: usize) -> String {
    let text = format!("{:.*}", decimals, x);
    match text.split_once('.') {
        Some((i, f)) => format!("{}.{f}", group_thousands(i)),
        None => group_thousands(&text),
    }
}

/// An amount: thousands grouped, up to eight decimals, the trailing zeros dropped (``fmt``).
pub fn fmt_amount(x: f64) -> String {
    let text = comma(x, 8);
    strip_zeros(&text)
}

/// +$1,234.56 / −$0.50
pub fn money(x: f64) -> String {
    format!("{}{}", if x >= 0.0 { "+$" } else { "−$" }, comma(x.abs(), 2))
}

/// A value many hold and few change: a clone shares it (nothing copied), a change makes a copy of its own first while another
/// holds it, and two of the same are told equal without a look inside. (The settings, which every look keeps while its order
/// is on its way.)
#[derive(Clone, Debug, Default)]
pub struct Shared<T>(std::rc::Rc<T>);

impl<T> From<T> for Shared<T> {
    fn from(value: T) -> Shared<T> {
        Shared(std::rc::Rc::new(value))
    }
}

impl<T> std::ops::Deref for Shared<T> {
    type Target = T;
    fn deref(&self) -> &T {
        &self.0
    }
}

impl<T: Clone> std::ops::DerefMut for Shared<T> {
    fn deref_mut(&mut self) -> &mut T {
        std::rc::Rc::make_mut(&mut self.0)
    }
}

impl<T: PartialEq> PartialEq for Shared<T> {
    fn eq(&self, other: &Shared<T>) -> bool {
        std::rc::Rc::ptr_eq(&self.0, &other.0) || *self.0 == *other.0
    }
}

/// Python's ``round(x, n)`` (correctly rounded, half to even).
pub fn round_to(x: f64, n: usize) -> f64 {
    format!("{:.*}", n, x).parse().unwrap_or(x)
}

pub fn median(xs: &mut [f64]) -> Option<f64> {
    if xs.is_empty() {
        return None;
    }
    xs.sort_by(|a, b| a.partial_cmp(b).unwrap_or(std::cmp::Ordering::Equal));
    let n = xs.len();
    Some(if n % 2 == 1 { xs[n / 2] } else { (xs[n / 2 - 1] + xs[n / 2]) / 2.0 })
}

/// statistics.median of ints: an int for an odd count or an even sum, else the half (as JSON keeps it).
pub fn median_json(xs: &mut [i64]) -> Value {
    if xs.is_empty() {
        return Value::Null;
    }
    xs.sort();
    let n = xs.len();
    if n % 2 == 1 { Value::from(xs[n / 2]) } else { Value::from((xs[n / 2 - 1] + xs[n / 2]) as f64 / 2.0) }
}

// --- the records' JSON, read as the Python dicts are -------------------------------------------------------------------
pub fn truthy(v: &Value) -> bool {
    match v {
        Value::Null => false,
        Value::Bool(b) => *b,
        Value::Number(n) => n.as_f64().map(|x| x != 0.0).unwrap_or(true),
        Value::String(s) => !s.is_empty(),
        Value::Array(a) => !a.is_empty(),
        Value::Object(o) => !o.is_empty(),
    }
}

/// ``float(v)`` of a truthy value (0 for what does not read as a number).
pub fn as_f64(v: &Value) -> f64 {
    match v {
        Value::Number(n) => n.as_f64().unwrap_or(0.0),
        Value::Bool(b) => *b as i64 as f64,
        Value::String(s) => s.trim().parse().unwrap_or(0.0),
        _ => 0.0,
    }
}

/// ``int(v)`` of a truthy value (a float truncated).
pub fn as_i64(v: &Value) -> i64 {
    match v {
        Value::Number(n) => {
            n.as_i64().or_else(|| n.as_u64().map(|u| u as i64)).unwrap_or_else(|| n.as_f64().unwrap_or(0.0) as i64)
        }
        Value::Bool(b) => *b as i64,
        Value::String(s) => s.trim().parse::<i64>().unwrap_or_else(|_| s.trim().parse::<f64>().map(|x| x as i64).unwrap_or(0)),
        _ => 0,
    }
}

/// Python-style reads of a record (a JSON object).
pub trait Py {
    fn val(&self, k: &str) -> Option<&Value>;
    /// ``float(o.get(k) or 0)``
    fn f(&self, k: &str) -> f64 {
        self.val(k).filter(|v| truthy(v)).map(as_f64).unwrap_or(0.0)
    }
    /// ``int(o.get(k) or 0)``
    fn i(&self, k: &str) -> i64 {
        self.val(k).filter(|v| truthy(v)).map(as_i64).unwrap_or(0)
    }
    /// ``str(o.get(k) or "")``
    fn s(&self, k: &str) -> String {
        self.val(k).filter(|v| truthy(v)).map(py_str).unwrap_or_default()
    }
    /// ``bool(o.get(k))``
    fn t(&self, k: &str) -> bool {
        self.val(k).map(truthy).unwrap_or(false)
    }
    /// ``k in o``
    fn has(&self, k: &str) -> bool {
        self.val(k).is_some()
    }
    /// ``o.get(k) is None``
    fn none(&self, k: &str) -> bool {
        matches!(self.val(k), None | Some(Value::Null))
    }
    /// ``o.get(k) is False``
    fn is_false(&self, k: &str) -> bool {
        matches!(self.val(k), Some(Value::Bool(false)))
    }
    /// ``o.get(k) is True``
    fn is_true(&self, k: &str) -> bool {
        matches!(self.val(k), Some(Value::Bool(true)))
    }
    /// ``o.get(k)`` as a float when it is a number (None, null or not a number: None).
    fn of(&self, k: &str) -> Option<f64> {
        match self.val(k) {
            Some(Value::Number(n)) => n.as_f64(),
            _ => None,
        }
    }
    fn obj(&self, k: &str) -> Option<&Map<String, Value>> {
        self.val(k).and_then(Value::as_object)
    }
    fn arr(&self, k: &str) -> &[Value] {
        self.val(k).and_then(Value::as_array).map(Vec::as_slice).unwrap_or(&[])
    }
    fn state(&self) -> &str {
        self.val("state").and_then(Value::as_str).unwrap_or("")
    }
    /// A string field as it stands ("" for anything else) — no copy.
    fn sv(&self, k: &str) -> &str {
        self.val(k).and_then(Value::as_str).unwrap_or("")
    }
}

impl Py for Map<String, Value> {
    fn val(&self, k: &str) -> Option<&Value> {
        self.get(k)
    }
}

impl Py for Value {
    fn val(&self, k: &str) -> Option<&Value> {
        self.as_object().and_then(|o| o.get(k))
    }
}

pub type Obj = Map<String, Value>;

/// A JSON object from pairs.
#[macro_export]
macro_rules! obj {
    ($($k:expr => $v:expr),* $(,)?) => {{
        #[allow(unused_mut)]
        let mut m = serde_json::Map::new();
        $( m.insert(String::from($k), serde_json::Value::from($v)); )*
        m
    }};
}

/// A float as JSON (non-finite -> null).
pub fn jf(x: f64) -> Value {
    // (never a negative zero: a sum of nothing is one — the page showed "-0" and "$-0.00" for a rule that bought nothing)
    let x = if x == 0.0 { 0.0 } else { x };
    serde_json::Number::from_f64(x).map(Value::Number).unwrap_or(Value::Null)
}

pub fn jopt_f(x: Option<f64>) -> Value {
    x.map(jf).unwrap_or(Value::Null)
}

pub fn jopt_i(x: Option<i64>) -> Value {
    x.map(Value::from).unwrap_or(Value::Null)
}

#[cfg(test)]
mod tests {
    use super::*;

    /// The commit a build was told of is in the version it shows; the tests' is the bare one, whatever their build was told.
    #[test]
    fn the_version_names_the_commit_it_was_built_from() {
        let bare = env!("CARGO_PKG_VERSION");
        assert_eq!(version_of(Some("42fb471f6")), format!("{bare}+42fb471f6"));
        assert_eq!(version_of(Some("42fb471f6+\n")), format!("{bare}+42fb471f6+"));
        assert_eq!([version_of(Some(" ")), version_of(None), version()], [bare; 3]);
    }

    /// Shared: a clone is the same value until one of the two is changed — then the other keeps what it had.
    #[test]
    fn a_shared_value_is_copied_only_when_it_is_changed() {
        let mut one: Shared<Vec<i64>> = vec![1, 2].into();
        let held = one.clone();
        assert!(std::ptr::eq(&*one, &*held) && one == held);
        one.push(3);
        assert_eq!((one.as_slice(), held.as_slice()), (&[1, 2, 3][..], &[1, 2][..]));
        assert!(one != held);
        one.pop();
        assert!(!std::ptr::eq(&*one, &*held) && one == held);
    }

    #[test]
    fn dates() {
        assert_eq!(Date::parse("2026-12-25").unwrap().to_string(), "2026-12-25");
        assert!(Date::parse("2026-02-30").is_none());
        assert_eq!(Date::ymd(1970, 1, 1).0, 0);
        assert_eq!(Date::ymd(2026, 11, 19).weekday(), 3); // a Thursday
        assert_eq!(bj(1_763_500_000_000, true), "11-19 05:06");
        assert_eq!(bj_clock(1_763_500_000_359), "05:06:40.359");
        assert_eq!(day_of(1_763_500_000_000), "2025-11-19");
        // a date's instants: each of them that date, the one before and the one after them not
        let day = day_span("2025-11-19");
        assert_eq!([day.start - 1, day.start, day.end - 1, day.end].map(day_of), ["2025-11-18", "2025-11-19", "2025-11-19", "2025-11-20"]);
        assert!(day_span("no date").is_empty());
    }

    #[test]
    fn text_forms() {
        assert_eq!(g(900.0), "900");
        assert_eq!(g(0.5), "0.5");
        assert_eq!(g(1234567.0), "1.23457e+06");
        assert_eq!(g(0.0001), "0.0001");
        assert_eq!(g(0.00001), "1e-05");
        assert_eq!(g(12.3456789), "12.3457");
        assert_eq!(g(-3.0), "-3");
        assert_eq!(py_float(5.0), "5.0");
        assert_eq!(py_float(1e-5), "1e-05");
        assert_eq!(py_float(0.58), "0.58");
        assert_eq!(money(1234.5), "+$1,234.50");
        assert_eq!(money(-0.5), "−$0.50");
        assert_eq!(fmt_amount(1234.5), "1,234.5");
        assert_eq!(fmt_amount(3.0), "3");
        assert_eq!(round_to(0.125, 2), 0.12);
        assert_eq!(comma(1234567.891, 2), "1,234,567.89");
    }

    #[test]
    fn redaction() {
        assert_eq!(clean_error("bad 1234567:ABCDEFGHIJKLMNOPQRSTUV here"), "bad [TOKEN REDACTED] here");
        assert_eq!(clean_error("at https://api.telegram.org/bot1/x?y=1 failed"), "at [URL] failed");
        assert_eq!(clean_error("HTTP 429: too many"), "HTTP 429: too many");
        assert_eq!(http_status("HTTP 429: x"), 429);
        assert_eq!(http_status("网络错误"), 0);
        assert_eq!(clean_error_keep("控制台：http://127.0.0.1:8080/"), "控制台：http://127.0.0.1:8080/");
        assert_eq!(clean_error_keep("POST https://api.telegram.org/bot1234567:ABCDEFGHIJKLMNOPQRS/sendMessage"), "POST [URL]");
        // a log line's URL kept to its host: a node's key in its path never written (src: python/ruletaker/util.py redact_log)
        assert_eq!(clean_error_keep("节点 https://bsc.example:8545/v2/SUPER_SECRET_KEY 慢"), "节点 https://bsc.example:8545/[…] 慢");
        assert_eq!(clean_error_keep("https://user:pw@rpc.example/"), "[URL]");
        assert_eq!(clean_error_keep("https://rpc.example/?apikey=abc"), "[URL]");
        assert_eq!(clean_error_keep("状态：http://0.0.0.0:8080/status"), "状态：http://0.0.0.0:8080/status");
        assert_eq!(
            clean_error_keep("http://localhost:8080/status 和 https://api.predict.fun/"),
            "http://localhost:8080/status 和 https://api.predict.fun/"
        );
        // a Telegram path with no scheme before it; a WebSocket address as any other
        assert_eq!(
            clean_error("POST /bot1234567:ABCDEFGHIJKLMNOPQRS/sendMessage 失败"),
            "POST /bot[TOKEN REDACTED]/sendMessage 失败"
        );
        assert_eq!(clean_error("robot12345 here"), "robot12345 here");
        assert_eq!(clean_error("wss://ws.example/ws?token=abc 断了"), "[URL] 断了");
        assert_eq!(clean_error_keep("wss://ws.predict.fun/ws"), "wss://ws.predict.fun/[…]"); // (as an https one: to its host)
        assert_eq!(clean_error_keep("wss://ws.predict.fun/"), "wss://ws.predict.fun/");
        assert_eq!(clean_error_keep("ws://node.example:8546/v2/SUPER_SECRET_KEY"), "ws://node.example:8546/[…]");
        // a login token: whole, cut short, named by its header — in an error's text and in a log line
        let jwt = "eyJhbGciOiJIUzI1NiJ9.eyJleHAiOjQxMDI0NDQ4MDB9.c2lnbmF0dXJl-_9";
        for clean in [(|t: &str| clean_error(t)) as fn(&str) -> String, |t| clean_error_keep(t)] {
            assert_eq!(clean(&format!("令牌 {jwt} 过期了")), "令牌 [TOKEN REDACTED] 过期了");
            assert_eq!(clean(&format!("{{\"token\":\"{jwt}\"}}")), "{\"token\":\"[TOKEN REDACTED]\"}");
            assert_eq!(clean(&format!("token={} …", &jwt[..30])), "token=[TOKEN REDACTED] …");
            assert_eq!(clean(&format!("Authorization: Bearer {jwt}")), "Authorization: Bearer [TOKEN REDACTED]");
            assert_eq!(clean("header 'Bearer 0123456789abcdef' refused"), "header 'Bearer [TOKEN REDACTED]' refused");
            assert_eq!(clean("Bearer auth is needed"), "Bearer auth is needed");
            assert_eq!(clean("eyJ 开头的"), "eyJ 开头的");
            assert_eq!(clean("keyJournalEntriesAreKeptHere"), "keyJournalEntriesAreKeptHere");
        }
    }

    #[test]
    fn py_reads() {
        let o: Value = serde_json::json!({"a": 1.5, "b": "2", "c": null, "d": false, "e": "", "f": 3});
        assert_eq!(o.f("a"), 1.5);
        assert_eq!(o.f("b"), 2.0);
        assert_eq!(o.f("c"), 0.0);
        assert_eq!(o.i("a"), 1);
        assert_eq!(o.s("f"), "3");
        assert_eq!(o.s("e"), "");
        assert!(o.is_false("d"));
        assert!(o.none("c") && o.none("zz"));
        assert!(!o.has("zz") && o.has("c"));
    }
}

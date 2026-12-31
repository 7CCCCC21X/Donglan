//! The operator's HTTP server (STATUS_HOST:STATUS_PORT, 127.0.0.1:8080 by default — reached through an SSH tunnel: rt.sh console):
//!
//!   GET  /                   the control page and the review page (控制台 · 复盘), one page
//!   GET  /healthz            "ok" while the taker's loop runs (no key)
//!   GET  /status             the status in text, what /rules said in huice
//!   GET  /status.json        a summary in numbers
//!   GET  /api/state          the control page's data (its settings_epoch moves when the settings change)
//!   GET  /api/settings       the settings the page shows, each with its value, presets and help
//!   GET  /api/review?days=30 the review page's data (7 / 30 / 90 / all)
//!   GET  /api/records.csv    every order of every window
//!   POST /api/control        {"action": "pause" | "resume" | "mode" | "withdraw" | "check" | "test" | "trial", "arg": ...}
//!   POST /api/settings       {"values": {"RULE_GOLD_SHUT_CENTS": "60", ...}} or {"reset": ["RULE_…"]} / {"reset": "all"}; one
//!                            that lets more be risked (console::loosened) is answered with what, and saved with "sure": true
//!   POST /pause  /resume  /mode?to=off|paper|on   (rt.sh)
//!
//! With STATUS_KEY set every path but / and /healthz needs it, in the X-Status-Key header alone — never in an address, which a
//! browser keeps in its history and a proxy in its logs. Every POST also needs the header X-RT: 1 — a page of another site can
//! send neither, so nobody can pause or change the settings through a logged-in browser. Without a key, a request is also
//! answered only when its Host is this machine's (localhost, an address in figures) or Cloud Shell's web preview: a page of
//! another site whose name is made to point here (DNS rebinding) is of this server's own origin to the browser and can send any
//! header — its name is in Host all the same. A server on another address than the machine itself is refused at the start
//! without a key (Config).
use crate::taker::{Me, control};
use serde_json::{Value, json};
use std::cell::{Cell, RefCell};
use std::collections::HashMap;
use std::rc::Rc;
use std::time::Duration;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpListener;

pub const PAGE: &str = include_str!("../web/index.html");
pub const MAX_BODY: usize = 65_536;
/// Requests served at once (more are closed at once), and the pause after a failed accept.
pub const MAX_CONNECTIONS: usize = 32;
/// Served at once from an address not this machine's (STATUS_HOST open to others) at the most, and the places of the
/// MAX_CONNECTIONS kept for this machine's own (the console's SSH tunnel comes in as it): another address that holds every
/// place it can is never between the operator and a /pause.
pub const PER_ADDRESS: usize = 4;
pub const KEPT_FOR_LOCAL: usize = 8;
/// An answer's write given this long (s): a reader that stops reading lets go of its place then.
pub const WRITE_TIMEOUT_S: f64 = 10.0;
pub const ACCEPT_PAUSE_MS: u64 = 100;
/// The wrong keys an address not this machine's may give, and how long after the last of them its key is not looked at (s).
pub const KEY_TRIES: u32 = 10;
pub const KEY_WAIT_S: f64 = 60.0;
/// The names a page of this server may be asked by without a key, beside this machine's own: Cloud Shell's web preview (its
/// older addresses have "-dot-" for a dot).
pub const PREVIEW_HOSTS: [&str; 3] = [".cloudshell.dev", ".devshell.appspot.com", "-dot-devshell.appspot.com"];

pub struct Reply {
    pub status: u16,
    pub kind: &'static str,
    pub body: String,
}

const TEXT: &str = "text/plain; charset=utf-8";
const JS: &str = "application/json; charset=utf-8";

fn reply(status: u16, kind: &'static str, body: impl Into<String>) -> Reply {
    Reply { status, kind, body: body.into() }
}

fn json_reply(status: u16, value: Value) -> Reply {
    reply(status, JS, value.to_string())
}

/// Percent-decoding of a query part ('+' is a space).
pub fn unquote(text: &str) -> String {
    let bytes = text.as_bytes();
    let mut out = Vec::with_capacity(bytes.len());
    let mut i = 0;
    while i < bytes.len() {
        let b = bytes[i];
        if b == b'+' {
            out.push(b' ');
            i += 1;
            continue;
        }
        if b == b'%' && i + 3 <= bytes.len() {
            if let Ok(v) = u8::from_str_radix(std::str::from_utf8(&bytes[i + 1..i + 3]).unwrap_or("zz"), 16) {
                out.push(v);
                i += 3;
                continue;
            }
        }
        out.push(b);
        i += 1;
    }
    String::from_utf8_lossy(&out).to_string()
}

pub fn parse_query(query: &str) -> HashMap<String, String> {
    let mut out = HashMap::new();
    for pair in query.split('&') {
        if pair.is_empty() {
            continue;
        }
        let (k, v) = pair.split_once('=').unwrap_or((pair, ""));
        if v.is_empty() {
            continue; // (parse_qs drops a key with no value)
        }
        out.entry(unquote(k)).or_insert_with(|| unquote(v));
    }
    out
}

fn same_key(given: &str, key: &str) -> bool {
    let (a, b) = (given.as_bytes(), key.as_bytes());
    let mut diff = (a.len() ^ b.len()) as u8;
    for i in 0..a.len().max(b.len()) {
        diff |= a.get(i).copied().unwrap_or(0) ^ b.get(i).copied().unwrap_or(0);
    }
    diff == 0 && a.len() == b.len()
}

/// Whether ``host`` — a request's Host header — names this machine or Cloud Shell's web preview of it: localhost, an address in
/// figures (a name made to point here is never one), a preview's name; its port whatever it is. An empty one (no header: a
/// script, never a browser) passes.
fn own_host(host: &str) -> bool {
    let host = host.trim().to_lowercase();
    // ("[::1]:8080", "127.0.0.1:8080", "localhost")
    let name = match host.strip_prefix('[') {
        Some(rest) => return rest.split_once(']').is_some_and(|(ip, _)| ip.parse::<std::net::Ipv6Addr>().is_ok()),
        None => host.split_once(':').map_or(host.as_str(), |(name, _)| name).trim_end_matches('.'),
    };
    name.is_empty()
        || name == "localhost"
        || name.parse::<std::net::Ipv4Addr>().is_ok()
        || PREVIEW_HOSTS.iter().any(|end| name.len() > end.len() && name.ends_with(end))
}

/// The refusal of a request made by a name that is not this machine's, with no key set (see the head of this file); None
/// when it may be answered. The page itself is refused too: what it would show could only be such refusals.
fn wrong_host(key: &str, headers: &HashMap<String, String>) -> Option<Reply> {
    let host = headers.get("host").map(String::as_str).unwrap_or("");
    if !key.is_empty() || own_host(host) {
        return None;
    }
    let named: String = host.chars().filter(|c| c.is_ascii_graphic()).take(80).collect();
    Some(reply(
        421,
        TEXT,
        format!(
            "这个网址不认（Host: {named}）：没设口令时只认 localhost、数字 IP 地址和 Cloud Shell 的网页预览。\
             要从别的域名打开控制台，先设一个口令：bash deploy/gcp/rt.sh set STATUS_KEY（至少 12 位）"
        ),
    ))
}

/// Whether a request is refused on its head alone (every path but /healthz and the page): the key, the method, a POST's
/// X-RT header — judged before its body is read, so nobody without the key gets the server to take one in.
fn turned_away(key: &str, method: &str, headers: &HashMap<String, String>) -> Option<Reply> {
    if !key.is_empty() && !same_key(headers.get("x-status-key").map(String::as_str).unwrap_or(""), key) {
        return Some(reply(403, TEXT, "需要口令（STATUS_KEY），放在请求头 X-Status-Key 里"));
    }
    if method != "GET" && method != "POST" {
        return Some(reply(405, TEXT, "method not allowed"));
    }
    if method == "POST" && headers.get("x-rt").map(String::as_str) != Some("1") {
        return Some(reply(403, TEXT, "POST needs the header X-RT: 1"));
    }
    None
}

fn open_path(method: &str, path: &str) -> bool {
    path == "/healthz" || (matches!(path, "/" | "/console" | "/index.html") && method == "GET")
}

pub async fn route(
    me: &Me,
    key: &str,
    method: &str,
    path: &str,
    query: &HashMap<String, String>,
    headers: &HashMap<String, String>,
    body: &[u8],
) -> Reply {
    if path == "/healthz" {
        let ok = me.borrow().healthy();
        return reply(if ok { 200 } else { 503 }, TEXT, if ok { "ok" } else { "not running" });
    }
    if let Some(no) = wrong_host(key, headers) {
        return no;
    }
    if open_path(method, path) {
        return reply(200, "text/html; charset=utf-8", PAGE);
    }
    if let Some(no) = turned_away(key, method, headers) {
        return no;
    }
    if method == "GET" {
        return match path {
            "/status" => {
                control::after_the_race(me).await; // (milliseconds of the one thread the orders use: never in the race)
                reply(200, TEXT, me.borrow().status())
            }
            "/status.json" => json_reply(200, me.borrow().summary()),
            "/api/state" => json_reply(200, me.borrow().state()),
            "/api/settings" => {
                let t = me.borrow();
                json_reply(200, json!({"epoch": t.settings_epoch, "groups": t.settings_view(), "dropped": t.settings_dropped}))
            }
            "/api/review" => {
                let raw = query.get("days").cloned().unwrap_or_else(|| "30".into());
                let days = if raw == "all" {
                    0
                } else if !raw.is_empty() && raw.bytes().all(|b| b.is_ascii_digit()) {
                    raw.parse::<i64>().unwrap_or(30).clamp(1, 3650)
                } else {
                    30
                };
                json_reply(200, me.borrow_mut().review_data(days))
            }
            "/api/records.csv" => {
                control::after_the_race(me).await;
                reply(200, "text/csv; charset=utf-8", format!("\u{feff}{}", crate::review::records_csv(&me.borrow().recs)))
            }
            _ => {
                let post_only = ["/pause", "/resume", "/mode", "/api/control"].contains(&path);
                let api_like = ["/pause", "/resume", "/mode", "/api/"].iter().any(|p| path.starts_with(p));
                reply(if post_only { 405 } else { 404 }, TEXT, if api_like { "use POST" } else { "not found" })
            }
        };
    }
    match path {
        "/pause" => {
            let why = query.get("why").cloned().unwrap_or_else(|| "状态页".into());
            return reply(200, TEXT, control::control(me, "pause", &why).await);
        }
        "/resume" => return reply(200, TEXT, control::control(me, "resume", "").await),
        "/mode" => {
            let to = query.get("to").cloned().unwrap_or_default();
            return reply(200, TEXT, control::control(me, "mode", &to).await);
        }
        _ => {}
    }
    let data: Value = if body.is_empty() {
        json!({})
    } else {
        match serde_json::from_slice(body) {
            Ok(v) => v,
            Err(_) => return json_reply(400, json!({"ok": false, "message": "请求不是 JSON"})),
        }
    };
    let Some(data) = data.as_object() else {
        return json_reply(400, json!({"ok": false, "message": "请求不是 JSON 对象"}));
    };
    let result: control::SaveResult = match path {
        "/api/control" => {
            let action = data.get("action").map(crate::util::py_str).filter(|s| s != "None").unwrap_or_default();
            let arg = data.get("arg").filter(|v| crate::util::truthy(v)).map(crate::util::py_str).unwrap_or_default();
            match action.as_str() {
                "withdraw" => {
                    let line = crate::taker::orders::withdraw_all(me, "控制台撤单").await;
                    control::SaveResult::Done(if line.is_empty() { "没有挂着的规则吃单订单".into() } else { line })
                }
                "pause" | "resume" | "mode" | "check" | "test" | "trial" => {
                    let arg = if arg.is_empty() && action == "pause" { "控制台".to_string() } else { arg };
                    let said = control::control(me, &action, &arg).await;
                    // (a mode not changed — above the deploy's RULE_TAKER, not a mode — went back as done, in the green of
                    // a change made: judged by the mode in force, not by the words)
                    if action == "mode" && me.borrow().settings.mode != arg.trim().to_lowercase() {
                        control::SaveResult::Refused(said)
                    } else {
                        control::SaveResult::Done(said)
                    }
                }
                _ => return json_reply(400, json!({"ok": false, "message": format!("不认识的操作：{action}")})),
            }
        }
        "/api/settings" => {
            // (one that lets more be risked is asked about first: "confirm" has what, in words — sent again with "sure": true)
            let sure = data.get("sure") == Some(&Value::Bool(true));
            let ask = |what: Vec<String>| json_reply(200, json!({"ok": false, "confirm": what, "message": "这次改动会放宽，确认后再改"}));
            if let Some(reset) = data.get("reset") {
                let keys = match reset_keys(reset) {
                    Ok(keys) => keys,
                    Err(why) => return json_reply(400, json!({"ok": false, "message": why})),
                };
                let looser = me.borrow().reset_loosens(keys.as_deref());
                if !sure && !looser.is_empty() {
                    return ask(looser);
                }
                control::reset_settings(me, keys.as_deref(), control::By::Page).await
            } else {
                match data.get("values").and_then(Value::as_object) {
                    Some(values) if !values.is_empty() => {
                        let looser = me.borrow().save_loosens(values);
                        if !sure && !looser.is_empty() {
                            return ask(looser);
                        }
                        control::save_settings(me, values, control::By::Page).await
                    }
                    _ => return json_reply(400, json!({"ok": false, "message": "没有要保存的值"})),
                }
            }
        }
        _ => return json_reply(404, json!({"ok": false, "message": "not found"})),
    };
    match result {
        control::SaveResult::Done(message) => json_reply(200, json!({"ok": true, "message": message})),
        // (in force, not on disk: never told as saved — "applied" lets the page show the values in force)
        control::SaveResult::NotOnDisk(message) => json_reply(200, json!({"ok": false, "applied": true, "message": message})),
        control::SaveResult::Refused(message) => json_reply(200, json!({"ok": false, "message": message})),
    }
}

/// The fields a reset names: "all" (every one the page saved), or a list of the page's field names — anything else (a
/// bare name, an empty list, a name the page has not) is refused, never read as "all".
fn reset_keys(reset: &Value) -> Result<Option<Vec<String>>, String> {
    const HOW: &str = "reset 要写成字段名的数组（例如 [\"RULE_GOLD_SHUT_CENTS\"]），全部恢复写 \"all\"";
    match reset {
        Value::String(s) if s == "all" => Ok(None),
        Value::Array(items) if !items.is_empty() => {
            let mut keys = vec![];
            for item in items {
                let Some(key) = item.as_str() else { return Err(HOW.into()) };
                if crate::console::field(key).is_none() {
                    return Err(format!("{key} 不是控制台的设置项"));
                }
                keys.push(key.to_string());
            }
            Ok(Some(keys))
        }
        _ => Err(HOW.into()),
    }
}

struct Request {
    method: String,
    path: String,
    query: HashMap<String, String>,
    headers: HashMap<String, String>,
    body: Vec<u8>,
}

/// A request's line and headers (its body not read yet: ``body`` holds the bytes that came with the head).
async fn read_head(sock: &mut tokio::net::TcpStream) -> Result<Request, String> {
    let mut buf = Vec::new();
    let mut looked = 0;
    let end = loop {
        // (looked for in what came last, and the three bytes before it: a head sent a byte at a time is never looked through
        // again and again — the loop's own thread)
        if let Some(i) = buf[looked..].windows(4).position(|w| w == b"\r\n\r\n") {
            break looked + i;
        }
        looked = buf.len().saturating_sub(3);
        if buf.len() > 32_768 {
            return Err("HeaderTooLong".into());
        }
        let mut chunk = [0u8; 4096];
        let n = sock.read(&mut chunk).await.map_err(|_| "ConnectionError".to_string())?;
        if n == 0 {
            return Err("IncompleteReadError".into());
        }
        buf.extend_from_slice(&chunk[..n]);
    };
    let head = String::from_utf8_lossy(&buf[..end]).to_string();
    let mut lines = head.split("\r\n");
    let first: Vec<&str> = lines.next().unwrap_or("").split(' ').collect();
    let (method, target) = (first.first().copied().unwrap_or("").to_uppercase(), first.get(1).copied().unwrap_or("").to_string());
    let mut headers = HashMap::new();
    for line in lines {
        if let Some((k, v)) = line.split_once(':') {
            headers.insert(k.trim().to_lowercase(), v.trim().to_string());
        }
    }
    let body = buf[end + 4..].to_vec();
    let (path, query) = target.split_once('?').unwrap_or((&target, ""));
    let path = path.split('#').next().unwrap_or("").to_string();
    Ok(Request { method, path: if path.is_empty() { "/".into() } else { path }, query: parse_query(query), headers, body })
}

/// The rest of a request's body (Content-Length, at most MAX_BODY).
async fn read_body(sock: &mut tokio::net::TcpStream, req: &mut Request) -> Result<(), String> {
    let length: usize = req
        .headers
        .get("content-length")
        .map(|v| v.trim().parse().map_err(|_| "ValueError".to_string()))
        .transpose()?
        .unwrap_or(0);
    if length > MAX_BODY {
        return Err("ValueError".into());
    }
    while req.body.len() < length {
        let mut chunk = [0u8; 4096];
        let n = sock.read(&mut chunk).await.map_err(|_| "ConnectionError".to_string())?;
        if n == 0 {
            return Err("IncompleteReadError".into());
        }
        req.body.extend_from_slice(&chunk[..n]);
    }
    req.body.truncate(length);
    Ok(())
}

/// The wrong keys each address not this machine's gave: how many, and when the last (a right one forgets them). One that gave
/// KEY_TRIES has its key not looked at — a right one neither — until KEY_WAIT_S after the last: a key is not found by trying.
/// This machine's own are never held up: the operator's /pause comes from here, whatever a page left open keeps asking.
#[derive(Default)]
struct Tries(RefCell<HashMap<std::net::IpAddr, (u32, f64)>>);

impl Tries {
    /// Whether ``from`` waits now.
    fn held(&self, from: Option<std::net::IpAddr>, now: f64) -> bool {
        let Some(ip) = from else { return false };
        self.0.borrow().get(&ip).is_some_and(|(n, last)| *n >= KEY_TRIES && now - last < KEY_WAIT_S)
    }

    /// ``from`` gave a key: whether it was the ``right`` one. True: it has to wait from now on.
    fn gave(&self, from: Option<std::net::IpAddr>, right: bool, now: f64) -> bool {
        let Some(ip) = from else { return false };
        let mut by = self.0.borrow_mut();
        if right {
            by.remove(&ip);
            return false;
        }
        by.retain(|_, (_, last)| now - *last < KEY_WAIT_S);
        let tries = by.entry(ip).or_insert((0, now));
        *tries = (tries.0 + 1, now);
        tries.0 == KEY_TRIES
    }
}

/// The request read (its head, then — the key and the header judged first — its body; five seconds for both) and routed.
/// ``from``: the address it came from (None: this machine's own).
async fn answer(me: &Me, key: &str, tries: &Tries, from: Option<std::net::IpAddr>, sock: &mut tokio::net::TcpStream) -> Reply {
    let began = std::time::Instant::now();
    let limit = Duration::from_secs(5);
    let mut req = match tokio::time::timeout(limit, read_head(sock)).await {
        Ok(Ok(req)) => req,
        Ok(Err(kind)) => return reply(400, TEXT, format!("bad request: {kind}")),
        Err(_) => return reply(400, TEXT, "bad request: TimeoutError"),
    };
    if req.path != "/healthz" {
        if let Some(no) = wrong_host(key, &req.headers) {
            return no;
        }
    }
    if !open_path(&req.method, &req.path) {
        // (no key given at all is no try: the page asks once without it to learn that one is needed)
        let given = !key.is_empty() && req.headers.get("x-status-key").is_some_and(|k| !k.is_empty());
        if given {
            let now = crate::util::mono();
            if tries.held(from, now) {
                return reply(429, TEXT, format!("口令错的次数太多，{KEY_WAIT_S:.0} 秒后再试"));
            }
            let right = same_key(&req.headers["x-status-key"], key);
            if let (true, Some(ip)) = (tries.gave(from, right, now), from) {
                me.borrow_mut().note(&format!("控制台：{ip} 连续 {KEY_TRIES} 次口令不对，{KEY_WAIT_S:.0} 秒内不再看它的口令"));
            }
        }
        if let Some(no) = turned_away(key, &req.method, &req.headers) {
            return no;
        }
    }
    match tokio::time::timeout(limit.saturating_sub(began.elapsed()), read_body(sock, &mut req)).await {
        Ok(Ok(())) => route(me, key, &req.method, &req.path, &req.query, &req.headers, &req.body).await,
        Ok(Err(kind)) => reply(400, TEXT, format!("bad request: {kind}")),
        Err(_) => reply(400, TEXT, "bad request: TimeoutError"),
    }
}

/// No page of another site shows these inside its own (a frame under a decoy, the console's buttons clicked through it).
const FRAMES: &str = "X-Frame-Options: DENY\r\nContent-Security-Policy: frame-ancestors 'none'\r\n";

async fn handle(me: Me, key: String, tries: Rc<Tries>, from: Option<std::net::IpAddr>, mut sock: tokio::net::TcpStream) {
    let r = answer(&me, &key, &tries, from, &mut sock).await;
    let csv = r.kind.starts_with("text/csv");
    let data = r.body.into_bytes();
    let extra = if csv { "Content-Disposition: attachment; filename=\"ruletaker-records.csv\"\r\n" } else { "" };
    let head = format!(
        "HTTP/1.1 {} {}\r\nContent-Type: {}\r\n{extra}Content-Length: {}\r\nCache-Control: no-store\r\nX-Content-Type-Options: nosniff\r\nReferrer-Policy: no-referrer\r\n{FRAMES}Connection: close\r\n\r\n",
        r.status,
        if r.status == 200 { "OK" } else { "Error" },
        r.kind,
        data.len()
    );
    let mut out = head.into_bytes();
    out.extend(data);
    // (a reader that stops taking the answer holds its place WRITE_TIMEOUT_S at the most: never one of the MAX_CONNECTIONS for
    // good)
    let limit = std::time::Duration::from_secs_f64(WRITE_TIMEOUT_S);
    let _ = tokio::time::timeout(limit, async {
        let _ = sock.write_all(&out).await;
        let _ = sock.shutdown().await;
    })
    .await;
}

/// A request's place among the MAX_CONNECTIONS (and its address's, when not this machine's), given back however its task
/// ends.
struct Slot(Rc<Cell<usize>>, Rc<RefCell<HashMap<std::net::IpAddr, usize>>>, Option<std::net::IpAddr>);

impl Drop for Slot {
    fn drop(&mut self) {
        self.0.set(self.0.get().saturating_sub(1));
        if let Some(ip) = self.2 {
            let mut by = self.1.borrow_mut();
            if let Some(n) = by.get_mut(&ip) {
                *n = n.saturating_sub(1);
                if *n == 0 {
                    by.remove(&ip);
                }
            }
        }
    }
}

/// Whether a connection from ``from`` (None: this machine's own) is taken, ``open`` of MAX_CONNECTIONS served now, ``theirs``
/// of them from its address.
fn admits(from: Option<std::net::IpAddr>, open: usize, theirs: usize) -> bool {
    match from {
        None => open < MAX_CONNECTIONS,
        Some(_) => open < MAX_CONNECTIONS - KEPT_FOR_LOCAL && theirs < PER_ADDRESS,
    }
}

/// Who a connection is from: None for this machine itself; an IPv4 address written as IPv6 is the IPv4 one, and an IPv6 one
/// is counted by its network (/64: one customer's, who has every address in it).
fn caller(ip: std::net::IpAddr) -> Option<std::net::IpAddr> {
    use std::net::{IpAddr, Ipv6Addr};
    let ip = match ip {
        IpAddr::V6(v6) => v6.to_ipv4_mapped().map(IpAddr::V4).unwrap_or(IpAddr::V6(v6)),
        v4 => v4,
    };
    match ip {
        _ if ip.is_loopback() => None,
        IpAddr::V6(v6) => Some(IpAddr::V6(Ipv6Addr::from(u128::from(v6) >> 64 << 64))),
        v4 => Some(v4),
    }
}

/// The server, serving until the process ends (a port of 0: none).
pub async fn serve(me: Me, host: String, port: u16, key: String) -> Result<(), String> {
    if port == 0 {
        return Ok(());
    }
    let listener = TcpListener::bind((host.as_str(), port)).await.map_err(|e| format!("控制台端口 {host}:{port} 开不了：{e}"))?;
    if ["127.0.0.1", "localhost", "::1"].contains(&host.as_str()) {
        // (the machine's own address: a browser elsewhere reaches it through the SSH tunnel alone)
        crate::info!(
            "控制台和状态页在这台机器本机 {host}:{port}（别的电脑直接打不开；从浏览器看：Cloud Shell 里运行 bash deploy/gcp/rt.sh console）"
        );
    } else {
        crate::info!("控制台：http://{host}:{port}/  状态：http://{host}:{port}/status");
    }
    tokio::task::spawn_local(async move {
        let open = Rc::new(Cell::new(0usize));
        let by_address: Rc<RefCell<HashMap<std::net::IpAddr, usize>>> = Rc::new(RefCell::new(HashMap::new()));
        let tries: Rc<Tries> = Rc::default();
        loop {
            let (sock, peer) = match listener.accept().await {
                Ok(accepted) => accepted,
                Err(_) => {
                    // (out of file handles, or the like: a breath before the next try — never a spin on the orders' thread)
                    tokio::time::sleep(Duration::from_millis(ACCEPT_PAUSE_MS)).await;
                    continue;
                }
            };
            let from = caller(peer.ip());
            let theirs = from.and_then(|ip| by_address.borrow().get(&ip).copied()).unwrap_or(0);
            if !admits(from, open.get(), theirs) {
                continue; // (closed at once: the page asks again in two seconds)
            }
            let _ = sock.set_nodelay(true);
            open.set(open.get() + 1);
            if let Some(ip) = from {
                *by_address.borrow_mut().entry(ip).or_insert(0) += 1;
            }
            let (me, key, tries, slot) = (me.clone(), key.clone(), tries.clone(), Slot(open.clone(), by_address.clone(), from));
            tokio::task::spawn_local(async move {
                let _slot = slot;
                handle(me, key, tries, from, sock).await;
            });
        }
    });
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn this_machine_keeps_places_another_address_cannot_take() {
        let other = Some(std::net::IpAddr::from([203, 0, 113, 7]));
        // this machine's own: every place
        assert!(admits(None, MAX_CONNECTIONS - 1, 0) && !admits(None, MAX_CONNECTIONS, 0));
        // another address: PER_ADDRESS of its own at the most, never the places kept for this machine
        assert!(admits(other, 0, PER_ADDRESS - 1) && !admits(other, 0, PER_ADDRESS));
        assert!(admits(other, MAX_CONNECTIONS - KEPT_FOR_LOCAL - 1, 0) && !admits(other, MAX_CONNECTIONS - KEPT_FOR_LOCAL, 0));
    }

    #[test]
    fn without_a_key_only_this_machine_s_names_are_answered() {
        let head = |host: Option<&str>| host.map(|h| ("host".to_string(), h.to_string())).into_iter().collect::<HashMap<_, _>>();
        let own = [
            "127.0.0.1:8080",
            "localhost:8080",
            "LOCALHOST",
            "localhost.:8080",
            "[::1]:8080",
            "[2001:db8::7]",
            "192.168.1.5:8080",
            "8080-cs-1a2b3c-default.cs-asia-east1-jnrc.cloudshell.dev",
            "8080-dot-3141592-dot-devshell.appspot.com",
            "",
        ];
        for host in own {
            assert!(wrong_host("", &head(Some(host))).is_none(), "{host}");
        }
        assert!(wrong_host("", &head(None)).is_none(), "a script with no Host");
        let others = [
            "rebound.example.com:8080",
            "localhost.example.com",
            "127.0.0.1.example.com:8080",
            "evil-cloudshell.dev",
            "evil-devshell.appspot.com",
            ".cloudshell.dev",
            "cloudshell.dev.example.com",
            "[evil]:8080",
            "[::1",
            "notlocalhost",
        ];
        for host in others {
            let no = wrong_host("", &head(Some(host))).expect(host);
            assert!(no.status == 421 && no.body.contains(host) && no.body.contains("STATUS_KEY"), "{host}: {}", no.body);
            assert!(wrong_host("a-key-of-twelve", &head(Some(host))).is_none(), "a key decides: {host}");
        }
        let long = "x".repeat(5000);
        assert!(wrong_host("", &head(Some(&long))).unwrap().body.len() < 500);
    }

    #[test]
    fn an_address_that_tries_keys_waits_and_this_machine_never_does() {
        let (tries, other) = (Tries::default(), Some(std::net::IpAddr::from([203, 0, 113, 7])));
        for n in 1..KEY_TRIES {
            assert!(!tries.gave(other, false, n as f64) && !tries.held(other, n as f64), "try {n}");
        }
        assert!(tries.gave(other, false, 10.0), "told once: from now on it waits");
        assert!(tries.held(other, 10.0) && tries.held(other, 10.0 + KEY_WAIT_S - 0.1));
        assert!(!tries.held(Some(std::net::IpAddr::from([203, 0, 113, 8])), 10.0), "another address does not");
        assert!(!tries.held(other, 10.0 + KEY_WAIT_S), "the wait over");
        // (over: counted from none again)
        assert!(!tries.gave(other, false, 10.0 + KEY_WAIT_S + 1.0) && !tries.held(other, 10.0 + KEY_WAIT_S + 1.0));
        assert!(!tries.gave(other, true, 80.0) && tries.0.borrow().is_empty(), "a right key forgets the wrong ones");
        for n in 0..3 * KEY_TRIES {
            assert!(!tries.gave(None, false, n as f64) && !tries.held(None, n as f64), "this machine's own");
        }
    }

    /// What is answered to ``head`` sent from ``from``; the body it names never comes.
    async fn answered(me: &Me, key: &str, tries: &Tries, from: Option<std::net::IpAddr>, head: &str) -> Reply {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let mut asking = tokio::net::TcpStream::connect(listener.local_addr().unwrap()).await.unwrap();
        let (mut sock, _) = listener.accept().await.unwrap();
        asking.write_all(head.as_bytes()).await.unwrap();
        answer(me, key, tries, from, &mut sock).await
    }

    #[test]
    fn a_request_is_judged_by_its_head_before_its_body_is_waited_for() {
        crate::tests::run(async {
            let r = crate::tests::rig(crate::tests::start() - 3_600_000, &[]);
            let post = |host: &str, more: &str| format!("POST /api/control HTTP/1.1\r\nHost: {host}\r\n{more}Content-Length: 18\r\n\r\n");
            let (tries, own, key) = (Tries::default(), "127.0.0.1:8080", "secret-key-123");
            let began = std::time::Instant::now();
            for (key, head, status) in [
                ("", post("rebound.example.com:8080", "X-RT: 1\r\n"), 421),
                ("", post(own, ""), 403),
                (key, post(own, "X-RT: 1\r\n"), 403),
                (key, post(own, "X-RT: 1\r\nX-Status-Key: secret-key-124\r\n"), 403),
            ] {
                assert_eq!(answered(&r.me, key, &tries, None, &head).await.status, status, "{head}");
            }
            assert!(began.elapsed().as_secs_f64() < 2.0, "a body was waited for");
        });
    }

    #[test]
    fn a_key_is_not_found_by_trying() {
        crate::tests::run(async {
            let r = crate::tests::rig(crate::tests::start() - 3_600_000, &[]);
            let get = |key: &str| format!("GET /status.json HTTP/1.1\r\nHost: 203.0.113.1\r\nX-Status-Key: {key}\r\n\r\n");
            let (tries, me) = (Tries::default(), &r.me);
            let [one, other] = [7, 8].map(|n| Some(std::net::IpAddr::from([203, 0, 113, n])));
            for n in 0..KEY_TRIES {
                assert_eq!(answered(me, "secret-key-123", &tries, one, &get(&format!("guess-{n}"))).await.status, 403);
            }
            // the right one now: not looked at, from there; from another address or this machine it is
            assert_eq!(answered(me, "secret-key-123", &tries, one, &get("secret-key-123")).await.status, 429);
            for from in [other, None] {
                assert_eq!(answered(me, "secret-key-123", &tries, from, &get("secret-key-123")).await.status, 200, "{from:?}");
            }
            // this machine's own wrong ones hold nobody up
            for _ in 0..2 * KEY_TRIES {
                assert_eq!(answered(me, "secret-key-123", &tries, None, &get("wrong")).await.status, 403);
            }
            assert_eq!(answered(me, "secret-key-123", &tries, None, &get("secret-key-123")).await.status, 200);
            assert!(me.borrow().errors.iter().any(|(_, n)| n.contains("203.0.113.7 连续")), "{:?}", me.borrow().errors);
        });
    }

    #[test]
    fn an_ipv6_caller_is_its_network() {
        let of = |ip: &str| caller(ip.parse().unwrap()).map(|ip| ip.to_string());
        assert_eq!(of("127.0.0.1"), None);
        assert_eq!(of("::1"), None);
        assert_eq!(of("::ffff:127.0.0.1"), None);
        assert_eq!(of("::ffff:203.0.113.7").as_deref(), Some("203.0.113.7"));
        assert_eq!(of("2001:db8:1:2:3:4:5:6").as_deref(), Some("2001:db8:1:2::"));
        assert_eq!(of("2001:db8:1:2:ffff::9"), of("2001:db8:1:2::1"));
    }

    #[test]
    fn queries() {
        let q = parse_query("days=all&key=a%2Bb+c&empty=");
        assert_eq!(q["days"], "all");
        assert_eq!(q["key"], "a+b c");
        assert!(!q.contains_key("empty"));
        assert!(same_key("abc", "abc") && !same_key("abd", "abc") && !same_key("ab", "abc"));
        assert_eq!(unquote("%E4%B8%AD"), "中");
        assert_eq!(unquote("100%"), "100%");
    }
}

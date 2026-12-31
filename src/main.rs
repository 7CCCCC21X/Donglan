//! 规则吃单 · 独立服务（Rust 版）。
//!
//!   ruletaker [run | latency | check | plan | settings [NAME]] [--env FILE] [--no-order-probe]
//!
//!   run       the service (the default): the rule taker, its Telegram notifications and its status page
//!   latency   read-only: how far Predict is from this machine (compare regions before moving; no order is sent)
//!   check     read-only: the settings, the sign-in, the Predict account, the balance, the allowances, and whether Predict's
//!             order endpoint answers this region (an empty order body: refused as invalid, never placed)
//!   plan      no network: the rules' windows of the next two days in Beijing and New York time
//!   settings  no network: the settings file's values that are not the ones in force, and its names the service does not know
// (one thread, its state in RefCells: a borrow held while something is waited for would stop the service at the next one's — an
// error to clippy, which GitHub runs on every push; the tests hold theirs where nothing else runs)
#![cfg_attr(not(test), deny(clippy::await_holding_refcell_ref))]
mod cards;
mod clock;
mod config;
mod console;
mod http;
mod index;
mod parity;
mod peers;
mod predict;
mod record;
mod replay;
mod review;
mod rules;
mod server;
mod store;
mod stream;
mod sync;
mod taker;
mod telegram;
#[cfg(test)]
mod tests;
mod util;
mod wallet;
mod ws;

use config::{Config, Env, load_env_file};
use std::cell::RefCell;
use std::collections::HashMap;
use std::rc::Rc;
use util::{bj, clean_error, mono, now_ms, version};

/// Where the settings file is looked for when the command line names none: the first of these that is there.
const ENV_FILES: [&str; 2] = ["/etc/ruletaker/ruletaker.env", ".env"];

/// The settings: what the process environment has (``own``) and, under it, the settings file's — ``named`` on the command line
/// (--env), else the first of ``usual`` that is there. One that cannot be read is an error, never an empty one: the service
/// would start on its defaults, off, and nothing would say why. (A usual one is let go when the environment has the settings
/// itself: RULE_TAKER.)
pub fn load_env(own: Env, named: Option<&str>, usual: &[&str]) -> Result<Env, String> {
    use std::io::ErrorKind;
    let mut env = own;
    if let Some(path) = named {
        load_env_file(path, &mut env)?;
        return Ok(env);
    }
    for path in usual {
        let there = match std::fs::metadata(path) {
            Ok(m) => m.is_file(),
            Err(e) => !matches!(e.kind(), ErrorKind::NotFound | ErrorKind::NotADirectory),
        };
        if !there {
            continue;
        }
        match load_env_file(path, &mut env) {
            Err(e) if env.contains_key("RULE_TAKER") => warn!("{e}：用环境变量里的设置"),
            Err(e) => return Err(format!("{e}：换一个能读它的用户运行，或用 --env 指定别的文件")),
            Ok(()) => {}
        }
        break;
    }
    Ok(env)
}

/// The process environment (what is no text in it left out).
fn process_env() -> Env {
    std::env::vars_os().filter_map(|(k, v)| Some((k.into_string().ok()?, v.into_string().ok()?))).collect()
}

/// The Compute Engine zone this runs in (the metadata server), "" elsewhere.
async fn gce_zone() -> String {
    let url = "http://metadata.google.internal/computeMetadata/v1/instance/zone";
    match tokio::time::timeout(
        std::time::Duration::from_secs(1),
        http::http().request(url, None, 1.0, &[("Metadata-Flavor", "Google")]),
    )
    .await
    {
        Ok(Ok(raw)) => String::from_utf8_lossy(&raw).rsplit('/').next().unwrap_or("").trim().to_string(),
        _ => String::new(),
    }
}

fn make_telegram(config: &Config) -> Rc<telegram::Telegram> {
    let notify_token = if config.telegram_token.is_empty() { &config.telegram_command_token } else { &config.telegram_token };
    Rc::new(telegram::Telegram::new(
        notify_token,
        &config.telegram_chats,
        config.admin_user_id,
        config.telegram_commands,
        !notify_token.is_empty(),
        &config.telegram_command_token,
        Rc::new(predict::Live),
    ))
}

/// How long a start waits for the state database's lock (s): the service before this one may still be writing its records.
const LOCK_WAIT_S: f64 = 10.0;
/// A start that fails is told on Telegram once, then this far apart while it goes on for the same reason (ms).
pub const START_TOLD_MS: i64 = 30 * 60_000;

async fn hold_state(path: &str, wait_s: f64) -> Result<store::Lock, String> {
    let until = mono() + wait_s;
    loop {
        match store::lock(path)? {
            Some(lock) => return Ok(lock),
            None if mono() >= until => {
                return Err(format!("另一个规则吃单服务正在用同一个数据库（{path}）：这一个不启动，免得两个服务各下一遍单"));
            }
            None => sync::sleep(0.5).await,
        }
    }
}

/// The note a failed start leaves beside the state database: when it was told, and why it failed.
fn start_note(state_db: &str) -> String {
    format!("{state_db}.startfail")
}

/// Whether a failed start's reason was told already: the note says the same, less than START_TOLD_MS ago.
pub fn start_told(note: &str, why: &str, now: i64) -> bool {
    let (at, said) = note.split_once('\n').unwrap_or((note, ""));
    at.trim().parse::<i64>().is_ok_and(|at| (0..START_TOLD_MS).contains(&(now - at))) && said == why
}

/// The settings a failed start is told with when the whole do not parse: Telegram's own, and where the state is.
pub fn notice_config(env: &Env, stored: &config::Stored) -> Option<Config> {
    let own = |name: &str| name.starts_with("TELEGRAM_") || matches!(name, "ADMIN_USER_ID" | "STATE_DB");
    let env: Env = env.iter().filter(|(k, _)| own(k)).map(|(k, v)| (k.clone(), v.clone())).collect();
    let secrets = stored.secrets.iter().filter(|(k, _)| own(k)).cloned().collect();
    Config::load(&env, &config::Stored { store: stored.store, key: String::new(), secrets }).ok()
}

/// A start that failed: in the log, and on Telegram (systemd starts the service again every few seconds: start_told()).
async fn start_failed(config: &Config, why: &str) {
    error!("启动失败：{why}");
    let (note, why) = (start_note(&config.state_db), clean_error(why));
    if start_told(&std::fs::read_to_string(&note).unwrap_or_default(), &why, now_ms()) {
        return;
    }
    let telegram = make_telegram(config);
    telegram.alarm(&format!(
        "❌ 规则吃单没启动：{why}。服务每隔几秒自己重试，修好之前不下单（看日志：bash deploy/gcp/rt.sh logs）"
    ));
    telegram.stop(); // (one round of tries: the next start tries again)
    let _ = tokio::time::timeout(std::time::Duration::from_secs(20), telegram.drain(15.0)).await;
    if telegram.sent.get() > 0 {
        let _ = std::fs::write(&note, format!("{}\n{why}", now_ms()));
    }
}

async fn run_service(config: Config, env: Env) -> i32 {
    info!("规则吃单 {}（Rust）启动｜{}", version(), config.secrets_line());
    // (held until the process ends)
    let _lock = match hold_state(&config.state_db, LOCK_WAIT_S).await {
        Ok(lock) => lock,
        Err(e) => {
            start_failed(&config, &e).await;
            return 2;
        }
    };
    let store = match store::Store::open(&config.state_db) {
        Ok(s) => s,
        Err(e) => {
            start_failed(&config, &e).await;
            return 2;
        }
    };
    let region = if !config.region.is_empty() {
        config.region.clone()
    } else {
        let zone = gce_zone().await;
        if zone.is_empty() { std::env::var("RAILWAY_REPLICA_REGION").unwrap_or_default() } else { zone }
    };
    // the index feed of every rule that can buy in its windows' course (gold): made always — an in-play price may be set on the
    // control page while the service runs — and connected only while one is set (Taker::index_wanted)
    let mut symbols: Vec<&str> = rules::RULES.iter().filter(|r| r.in_play()).map(|r| r.spec().symbol).collect();
    symbols.sort();
    symbols.dedup();
    let index = Rc::new(index::IndexFeed::new(&symbols, &config.binance_fapi, &config.binance_ws));
    let telegram = make_telegram(&config);
    let base_env: Env = env.iter().filter(|(k, _)| config::rule_name(k)).map(|(k, v)| (k.clone(), v.clone())).collect();
    let (host, port, key) = (config.status_host.clone(), config.status_port, config.status_key.clone());
    let told_by = config.clone();
    let made = taker::Taker::new(taker::Parts {
        config,
        store,
        api: None,
        wallet: None,
        chain: None,
        stream: None,
        index: Some(index),
        telegram: Some(telegram.clone()),
        clock: None,
        base_env: Some(base_env),
    });
    let me = match made {
        Ok(t) => taker::install(t),
        Err(e) => {
            start_failed(&told_by, &e).await;
            return 2;
        }
    };
    let _ = std::fs::remove_file(start_note(&told_by.state_db));
    me.borrow_mut().region = region.clone();
    {
        let me2 = me.clone();
        *telegram.handler.borrow_mut() = Some(Rc::new(move |command: String, args: String| {
            let me = me2.clone();
            Box::pin(async move { taker::control::command(&me, &command, &args).await })
        }));
        let me3 = me.clone();
        *telegram.menu_head.borrow_mut() = Some(Rc::new(move || me3.borrow().menu_head()));
        let me4 = me.clone();
        *telegram.settings_view.borrow_mut() = Some(Rc::new(move || me4.borrow().settings_view()));
        let me5 = me.clone();
        *telegram.loosens.borrow_mut() = Some(Rc::new(move |key: &str, value: Option<&str>| me5.borrow().button_loosens(key, value)));
    }
    let stop = me.borrow().stop.clone();
    {
        let stop = stop.clone();
        tokio::task::spawn_local(async move {
            use tokio::signal::unix::{SignalKind, signal};
            let (Ok(mut term), Ok(mut int)) = (signal(SignalKind::terminate()), signal(SignalKind::interrupt())) else { return };
            tokio::select! {
                _ = term.recv() => {}
                _ = int.recv() => {}
            }
            info!("收到停止信号：撤掉在途单、写完记录后退出");
            stop.set();
        });
    }
    if let Err(e) = server::serve(me.clone(), host, port, key).await {
        warn!("{e}");
    }
    let tg = tokio::task::spawn_local(telegram.clone().run());
    let running = tokio::task::spawn_local(taker::flow::run(me.clone()));
    {
        let (me, telegram, region) = (me.clone(), telegram.clone(), region.clone());
        tokio::task::spawn_local(async move {
            // once signed in (real orders) or after 20 s: what the operator sees first is the state it settled in
            for _ in 0..40 {
                let done = {
                    let t = me.borrow();
                    t.settings.mode != "on" || t.ready() || !t.running && t.started_ms != 0
                };
                if done {
                    break;
                }
                sync::sleep(0.5).await;
            }
            let text = me.borrow().mode_text();
            telegram.send(&format!(
                "🚀 规则吃单 {}（Rust）已启动（{}）：{text}",
                version(),
                if region.is_empty() { "未知区域" } else { &region }
            ));
        });
    }
    let dropped = me.borrow().settings_dropped.clone();
    if !dropped.is_empty() {
        telegram.send(&format!("⚠️ 控制台保存的这些设置和设置文件冲突，已删掉（改用设置文件的值）：{}", dropped.join("、")));
        warn!("控制台保存的设置和设置文件冲突，已删掉：{}", dropped.join("、"));
    }
    let ended = running.await;
    let (code, word) = ending(&ended);
    if let Err(e) = &ended {
        warn!("主循环没有正常结束（{e}）：进程退出，等 systemd 重启");
        telegram.alarm(&word);
    } else {
        telegram.send(&word);
    }
    telegram.stop();
    let _ = tokio::time::timeout(std::time::Duration::from_secs(8), tg).await;
    let waiter = me.borrow().store.flush_waiter(10.0);
    store::flush_async(waiter).await;
    code
}

/// The service's exit code and its last word once the main loop is over: stopped as asked — or ended by a fault of the
/// program (a panic), which went out as "服务停止" with exit code 0, as if someone had stopped it.
fn ending(ended: &Result<(), tokio::task::JoinError>) -> (i32, String) {
    match ended {
        Ok(()) => (0, "🛑 规则吃单服务停止".into()),
        Err(e) => {
            let how = if e.is_panic() { "出错退出了（程序错误）" } else { "被中断了" };
            let then = "服务会在几秒内自动重启，重启后按订单日志接着跟没结束的单；原因在日志里（bash deploy/gcp/rt.sh logs）";
            (1, format!("🚨 规则吃单主循环{how}，不是有人停的。{then}"))
        }
    }
}

fn spread(xs: &[f64]) -> String {
    if xs.is_empty() {
        return "没量到".into();
    }
    let mut v = xs.to_vec();
    let lo = v.iter().copied().fold(f64::INFINITY, f64::min);
    let hi = v.iter().copied().fold(f64::NEG_INFINITY, f64::max);
    format!("中位 {:.1} ms（最快 {lo:.1}，最慢 {hi:.1}）", util::median(&mut v).unwrap_or(0.0))
}

/// How long the probe watches the pushed books for their delay (s).
pub(crate) const PUSH_SECONDS: f64 = 45.0;

/// A book's top five levels a side, as text: the same book read over REST and pushed compares equal.
fn book_sig(data: &serde_json::Value) -> String {
    let side = |key: &str, bids: bool| -> String {
        predict::predict_levels(data.get(key).unwrap_or(&serde_json::Value::Null), bids)
            .iter()
            .take(5)
            .map(|(p, q)| format!("{}@{}", p.normalize(), q.normalize()))
            .collect::<Vec<_>>()
            .join(",")
    };
    format!("{}|{}", side("bids", true), side("asks", false))
}

/// The fastest and the 10th percentile of a list of delays: "最快 8 ms、10% 分位 15 ms".
fn fastest(xs: &[f64]) -> String {
    let mut v = xs.to_vec();
    v.sort_by(f64::total_cmp);
    format!("最快 {:.0} ms、10% 分位 {:.0} ms", v[0], v[((v.len() - 1) as f64 * 0.1) as usize])
}

/// "中位 66 ms（最快 41，九成在 90 以内）": the push delays' median, fastest and 90th percentile.
fn delays(xs: &[f64]) -> String {
    let mut v = xs.to_vec();
    v.sort_by(f64::total_cmp);
    let p90 = v[((v.len() - 1) as f64 * 0.9) as usize];
    format!("中位 {:.0} ms（最快 {:.0}，九成在 {p90:.0} 以内）", util::median(&mut v.clone()).unwrap_or(0.0), v[0])
}

/// Read-only: a first request (a new connection: its handshake), reads of an order book on that connection, the push
/// connection's handshake, its ping there and back, and for PUSH_SECONDS the delay of every change Predict pushes of the
/// BTC quarter-hour books (its own timestamp to here) — what a race is decided on before an order leaves.
async fn latency(config: Config, rounds: usize) -> i32 {
    let base = predict::api_base(config.chain_id).to_string();
    probe(config, rounds, &base, stream::PREDICT_WS_URL, PUSH_SECONDS, &Say::printing()).await;
    0
}

/// Where ``probe`` writes its report: printed as it goes (the command line), or kept (Telegram's /speed).
pub struct Say {
    pub lines: RefCell<Vec<String>>,
    echo: bool,
}

impl Say {
    pub fn printing() -> Say {
        Say { lines: RefCell::new(vec![]), echo: true }
    }
    pub fn keeping() -> Say {
        Say { lines: RefCell::new(vec![]), echo: false }
    }
    pub fn line(&self, text: impl Into<String>) {
        let text = text.into();
        if self.echo {
            println!("{text}");
        }
        self.lines.borrow_mut().push(text);
    }
}

/// What ``probe`` measured (ms): the reads' round trips, Predict's push delays, Binance's; the age of each new book a REST read
/// showed (Predict's timestamp to here); and for each book both showed, by how much the REST read or the push came first.
#[derive(Debug, Default)]
#[cfg_attr(not(test), allow(dead_code))] // (the command prints them; the tests read them)
pub(crate) struct Probe {
    pub reads: Vec<f64>,
    pub lags: Vec<f64>,
    pub index: Vec<f64>,
    pub rest_ages: Vec<f64>,
    pub rest_ahead: Vec<f64>,
    pub push_ahead: Vec<f64>,
    /// this measurement's requests Predict refused with a 429 (the key's budget spent)
    pub limited: usize,
}

/// ``latency`` on the API at ``base`` and the push connection at ``ws_url`` (stand-ins, for the tests; the Binance index at
/// the configuration's BINANCE_WS_URL).
pub(crate) async fn probe(config: Config, rounds: usize, base: &str, ws_url: &str, push_seconds: f64, say: &Say) -> Probe {
    let host = http::Url::parse(base).map(|u| u.host).unwrap_or_default();
    let headers: Vec<(&str, &str)> =
        if config.api_key.is_empty() { vec![] } else { vec![("x-api-key", config.api_key.as_str())] };
    let zone = if config.region.is_empty() { gce_zone().await } else { config.region.clone() };
    say.line(format!(
        "Predict 网络延迟探测（只读，不下单）｜区域 {}｜版本 {}（Rust）{}",
        if zone.is_empty() { "未知" } else { &zone },
        version(),
        if config.api_key.is_empty() { "｜没有设置 API Key：可能被拒绝" } else { "" }
    ));
    say.line("（约 1 分钟，其间占这把 Key 每分钟额度的四分之一左右：别在抢单时段跑）");
    let pool = http::http();
    // (this measurement's own requests: set against what Predict counts for the key's minute)
    let sent = std::cell::Cell::new(0usize);
    let limited = std::cell::Cell::new(0usize);
    let now = now_ms();
    let slug = format!("btc-updown-15m-{}", (now - now % 900_000) / 1000);
    let mut market_id = String::new();
    let began = mono();
    sent.set(sent.get() + 1);
    match pool.request_json(&format!("{base}/categories/{slug}"), None, 10.0, &headers).await {
        Ok(answer) => {
            let first = (mono() - began) * 1000.0;
            market_id = predict::predict_markets(&answer).first().map(|m| util::Py::s(m, "id")).unwrap_or_default();
            say.line(format!(
                "第一次请求（含新建连接）{first:.0} ms｜市场 {slug} → {}",
                if market_id.is_empty() { "没找到" } else { &market_id }
            ));
        }
        Err(e) => {
            limited.set(limited.get() + usize::from(e.status() == 429));
            say.line(format!("读市场失败：{}", clean_error(&e)))
        }
    }
    // (the next quarter hour's market too: twice the books to time)
    let next = format!("btc-updown-15m-{}", (now - now % 900_000) / 1000 + 900);
    let mut watched: Vec<String> = vec![market_id.clone()];
    sent.set(sent.get() + 1);
    if let Ok(answer) = pool.request_json(&format!("{base}/categories/{next}"), None, 10.0, &headers).await {
        watched.extend(predict::predict_markets(&answer).first().map(|m| util::Py::s(m, "id")));
    }
    watched.retain(|m| !m.is_empty());
    let path = if market_id.is_empty() { format!("/categories/{slug}") } else { format!("/markets/{market_id}/orderbook") };
    let (mut reads, mut refused, mut why) = (vec![], vec![], String::new());
    for _ in 0..rounds {
        let began = mono();
        sent.set(sent.get() + 1);
        match pool.request(&format!("{base}{path}"), None, 10.0, &headers).await {
            Ok(_) => reads.push((mono() - began) * 1000.0),
            Err(e) => {
                limited.set(limited.get() + usize::from(e.status() == 429));
                why = clean_error(&e);
                if why.starts_with("HTTP ") {
                    refused.push((mono() - began) * 1000.0);
                }
            }
        }
        sync::sleep(0.4).await;
    }
    let net = pool.net_of(&host);
    let connect: Vec<f64> = net.connect.iter().copied().collect();
    say.line(format!(
        "{}{}{}",
        if !reads.is_empty() || refused.is_empty() {
            format!("读盘口 {} 次（同一条连接）：{}", reads.len(), spread(&reads))
        } else {
            format!("读盘口被拒绝（{why}），{} 次被拒的应答来回 {}——也是一次往返，可以拿来比", refused.len(), spread(&refused))
        },
        if connect.is_empty() { String::new() } else { format!("｜新建连接（TCP+TLS）{}", spread(&connect)) },
        if net.edge.is_empty() { String::new() } else { format!("｜入口 {}", net.edge) }
    ));
    let ws_headers: Vec<(String, String)> = headers.iter().map(|(k, v)| (k.to_string(), v.to_string())).collect();
    // Predict's push connection, and at the same time the Binance index the in-play rules buy on, and the first watched book
    // read over REST (a quarter of the key's budget): which of the two shows a new book first
    let index_url = format!("{}/stream?streams=xauusdt@markPrice@1s", config.binance_ws);
    let polled = watched.first().cloned().unwrap_or_default();
    let ws_first: RefCell<HashMap<String, (f64, bool)>> = RefCell::new(HashMap::new());
    let rest_first: RefCell<HashMap<String, (f64, bool)>> = RefCell::new(HashMap::new());
    let poll_s = (60.0 / (0.25 * config.rate_per_min.max(1.0))).max(0.1);
    // (the REST reads go on over the very seconds the pushes are watched: begun with the watch, ended with it)
    let (watching, watched_out) = (std::cell::Cell::new(false), std::cell::Cell::new(false));
    let rest = async {
        let (mut reads, mut stamped, mut ages) = (0usize, 0usize, vec![]);
        while !watching.get() && !watched_out.get() {
            sync::sleep(0.02).await;
        }
        let mut last = String::new();
        while !polled.is_empty() && !watched_out.get() {
            let asked = mono();
            sent.set(sent.get() + 1);
            let answer = pool.request_json(&format!("{base}/markets/{polled}/orderbook"), None, 10.0, &headers).await;
            if let Err(e) = &answer {
                if e.status() == 429 {
                    // (the key's budget spent: no more reads of the measurement's on it — the service's own need it)
                    limited.set(limited.get() + 1);
                    break;
                }
            }
            if let Ok(answer) = answer {
                let got = mono();
                reads += 1;
                let data = if answer["data"].is_object() { &answer["data"] } else { &answer };
                let stamp = data["updateTimestampMs"].as_f64().unwrap_or(0.0);
                stamped += (stamp > 0.0) as usize;
                let sig = book_sig(data);
                if sig != last {
                    // (a book new since the last read: when it first showed here, and how old Predict says it was)
                    rest_first.borrow_mut().entry(sig.clone()).or_insert((got, last.is_empty()));
                    let age = now_ms() as f64 - stamp;
                    if stamp > 0.0 && !last.is_empty() && (-1_000.0..60_000.0).contains(&age) {
                        ages.push(age);
                    }
                    last = sig;
                }
            }
            let left = poll_s - (mono() - asked);
            if left > 0.0 {
                sync::sleep(left).await;
            }
        }
        (reads, stamped, ages)
    };
    let predict = async {
        let began = mono();
        let mut lags: Vec<f64> = vec![];
        match stream::ws_connect(ws_url, &ws_headers).await {
            Err(e) => {
                watched_out.set(true);
                say.line(format!("推送连接失败：{}", clean_error(&e)))
            }
            Ok(mut ws) => {
                let open = (mono() - began) * 1000.0;
                let mut pings = vec![];
                let mut book_ms = None;
                let mut notices: Vec<String> = vec![];
                for _ in 0..5 {
                    let began = mono();
                    if ws.ping().await.is_err() {
                        break;
                    }
                    let pong = tokio::time::timeout(std::time::Duration::from_secs(5), async {
                        while let Some(Ok(frame)) = ws.recv().await {
                            if matches!(frame, crate::ws::Msg::Pong(_)) {
                                return true;
                            }
                        }
                        false
                    })
                    .await;
                    if pong != Ok(true) {
                        break;
                    }
                    pings.push((mono() - began) * 1000.0);
                    sync::sleep(0.2).await;
                }
                // every change of the watched books for push_seconds: its delay from Predict's own timestamp to here (the first
                // book of a market is the book as it stands, not a change: not timed — as the service times its pushes)
                if !watched.is_empty() {
                    let began = mono();
                    let mut subscribed = true;
                    for (i, mid) in watched.iter().enumerate() {
                        let ask = serde_json::json!({"method": "subscribe", "requestId": i + 1, "params": [format!("predictOrderbook/{mid}")]});
                        subscribed &= ws.send_text(&ask.to_string()).await.is_ok();
                    }
                    say.line(format!("看 {} 个 BTC 15 分钟盘口 {push_seconds:.0} 秒，量推送延迟…", watched.len()));
                    watching.set(true);
                    let mut seen = std::collections::HashSet::new();
                    while subscribed && mono() < began + push_seconds {
                        let left = began + push_seconds - mono();
                        if left <= 0.0 {
                            break;
                        }
                        let Ok(Some(Ok(frame))) = tokio::time::timeout(std::time::Duration::from_secs_f64(left), ws.recv()).await
                        else {
                            break;
                        };
                        let crate::ws::Msg::Text(text) = frame else { continue };
                        let v: serde_json::Value = serde_json::from_str(&text).unwrap_or_default();
                        if v["type"] == "R" {
                            let notice = stream::notice_text(&v);
                            if !notice.is_empty() && !notices.contains(&notice) {
                                notices.push(notice);
                            }
                        }
                        if v["type"] != "M" {
                            continue;
                        }
                        let topic = v["topic"].as_str().unwrap_or("");
                        if topic == stream::HEARTBEAT {
                            let echo = serde_json::json!({"method": "heartbeat", "data": v["data"].clone()});
                            let _ = ws.send_text(&echo.to_string()).await;
                            continue;
                        }
                        let Some(mid) = topic.strip_prefix("predictOrderbook/") else { continue };
                        if book_ms.is_none() {
                            book_ms = Some((mono() - began) * 1000.0);
                        }
                        if mid == polled {
                            let first = ws_first.borrow().is_empty();
                            ws_first.borrow_mut().entry(book_sig(&v["data"])).or_insert((mono(), first));
                        }
                        let stamp = v["data"]["updateTimestampMs"].as_f64().unwrap_or(0.0);
                        if !seen.insert(mid.to_string()) && stamp > 0.0 {
                            let lag = now_ms() as f64 - stamp;
                            if (-1_000.0..60_000.0).contains(&lag) {
                                lags.push(lag);
                            }
                        }
                    }
                }
                watched_out.set(true);
                let _ = tokio::time::timeout(std::time::Duration::from_secs(1), ws.close()).await;
                say.line(format!(
                    "推送连接：握手 {open:.0} ms｜ping 来回 {}{}｜{}",
                    spread(&pings),
                    book_ms.map(|b| format!("｜订阅到第一份盘口 {b:.0} ms")).unwrap_or_default(),
                    compression_words(&ws.agreed, ws.packed)
                ));
                for notice in &notices {
                    say.line(format!("Predict 的提醒：{notice}"));
                }
                say.line(match lags.len() {
                    0 => "推送延迟：没量到（盘口这段时间没变，或推送没连上）：换个时段再量".to_string(),
                    n if n < 5 => format!("推送延迟：盘口只变了 {n} 次，量不准（{}）：换个时段再量", delays(&lags)),
                    n => format!("推送延迟（Predict 盘口时间戳 → 这里收到，{n} 次盘口变化）：{}", delays(&lags)),
                });
            }
        }
        lags
    };
    let (lags, index, (rest_reads, stamped, rest_ages)) = tokio::join!(predict, index_delays(&index_url, push_seconds), rest);
    say.line(match &index {
        Err(e) => format!("币安指数：连不上（{e}）——这个区域做不了盘中规则（币安合约不对部分地区开放）"),
        Ok(xs) if xs.len() < 5 => format!("币安指数：{push_seconds:.0} 秒只收到 {} 次，量不准：换个时段再量", xs.len()),
        Ok(xs) => format!("币安指数推送延迟（XAUUSDT 每秒一次，币安时间戳 → 这里收到，{} 次）：{}", xs.len(), delays(xs)),
    });
    // the same book seen both ways (neither side's first book: that is the book as it stood, not a change)
    let (mut rest_ahead, mut push_ahead) = (vec![], vec![]);
    for (sig, (at_rest, first_rest)) in rest_first.borrow().iter() {
        if let Some((at_ws, first_ws)) = ws_first.borrow().get(sig) {
            if !first_rest && !first_ws {
                let lead = (at_ws - at_rest) * 1000.0;
                if lead >= 0.0 { rest_ahead.push(lead) } else { push_ahead.push(-lead) }
            }
        }
    }
    if rest_reads > 0 {
        say.line(format!(
            "REST 读盘口（每 {poll_s:.2} 秒一次，{rest_reads} 次）：{}",
            if stamped == 0 {
                "答复里没有盘口时间戳".to_string()
            } else if rest_ages.is_empty() {
                "盘口没变过".to_string()
            } else {
                format!(
                    "新盘口从 Predict 时间戳到这里 {}（含读的间隔，看最快的）；推送 {}",
                    fastest(&rest_ages),
                    if lags.is_empty() { "没量到".to_string() } else { fastest(&lags) }
                )
            }
        ));
        let (n_rest, n_push) = (rest_ahead.len(), push_ahead.len());
        if n_rest + n_push > 0 {
            let lead = |n: usize, xs: &mut Vec<f64>| {
                if n == 0 {
                    format!("{n} 次")
                } else {
                    format!("{n} 次（中位早 {:.0} ms）", util::median(xs).unwrap_or(0.0))
                }
            };
            say.line(format!(
                "同一份盘口两边都看到 {} 次：REST 先到 {}，推送先到 {}",
                n_rest + n_push,
                lead(n_rest, &mut rest_ahead),
                lead(n_push, &mut push_ahead)
            ));
        }
        say.line(rest_verdict(poll_s, &rest_ages, &lags, n_rest, n_push));
    }
    let limits = pool.net_of(&host).limits;
    say.line(if limits.is_empty() {
        "接口限额：Predict 的答复里没有写，按 Predict 给这把 Key 的额度设 PREDICT_RATE_PER_MIN（留一成余量）".to_string()
    } else {
        format!("接口限额（Predict 答复里写的）：{limits}——按它设 PREDICT_RATE_PER_MIN（留一成余量）")
    });
    // (what Predict counted for the key's minute, against what this measurement sent: the rest is another program's)
    if let Some((shared, line)) = taker::control::key_budget_line(&limits, sent.get()) {
        say.line(line);
        if shared {
            say.line(
                "→ 这把 Key 正被别的程序大量占用：先别跑 rt.sh latency 4000 / /speed 4000——会把这一分钟的额度顶破，\
                 两边一起被限流（429）。先停掉那边对这把 Key 的使用，再量",
            );
        }
    }
    say.line(
        "怎么看：抢单时卖单从出现到我们看到，就是“推送延迟”这一段（东京实测中位 66～85 ms）——比区域主要看它，越小越近。\
         盘中规则另看“币安指数推送延迟”：换区域时它也会变，两项一起比。\
         “读盘口”代表不了下单：东京读一次约 12 ms，下单往返约 49 ms（下单在 Predict 那边走得更远）。下单往返只能用私钥量：\
         在候选区域临时部署一台只记录模式的机器跑 rt.sh test（README“为什么是东京、怎么确认”）。各区域请在同一时段量。",
    );
    Probe { reads, lags, index: index.unwrap_or_default(), rest_ages, rest_ahead, push_ahead, limited: limited.get() }
}

/// A connection's compression in words: what it agreed to, and what the compressed messages came to.
pub(crate) fn compression_words(agreed: &str, packed: crate::ws::Packed) -> String {
    if agreed.is_empty() {
        return "没有协商到压缩（permessage-deflate）：Predict 从 12-14 22:00（北京时间）起拒绝这样的连接".into();
    }
    if packed.messages == 0 {
        return "压缩已协商（permessage-deflate）".into();
    }
    format!("压缩已协商（permessage-deflate），{} 条压缩消息 {} 字节→解压 {} 字节", packed.messages, packed.wire, packed.inflated)
}

/// The index the in-play rules buy on (Binance XAUUSDT markPrice, pushed every second) for ``seconds``: each push's delay from
/// Binance's own event time to here. Err: why no connection was had.
async fn index_delays(url: &str, seconds: f64) -> Result<Vec<f64>, String> {
    let began = mono();
    let mut ws = crate::ws::connect(url, &[], false).await.map_err(|e| clean_error(&e))?;
    let mut lags = vec![];
    loop {
        let left = began + seconds - mono();
        if left <= 0.0 {
            break;
        }
        let Ok(Some(Ok(frame))) = tokio::time::timeout(std::time::Duration::from_secs_f64(left), ws.recv()).await else {
            break;
        };
        let crate::ws::Msg::Text(text) = frame else { continue };
        let v: serde_json::Value = serde_json::from_str(&text).unwrap_or_default();
        let data = if v["data"].is_object() { &v["data"] } else { &v };
        let stamp = data["E"].as_f64().unwrap_or(0.0);
        if data["e"] == "markPriceUpdate" && stamp > 0.0 {
            let lag = now_ms() as f64 - stamp;
            if (-1_000.0..60_000.0).contains(&lag) {
                lags.push(lag);
            }
        }
    }
    let _ = tokio::time::timeout(std::time::Duration::from_secs(1), ws.close()).await;
    Ok(lags)
}

async fn check(config: Config, probe_order: bool) -> i32 {
    println!("规则吃单 {}（Rust）自检（只读）", version());
    println!("{}", config.secrets_line());
    let s = &config.rules;
    println!(
        "模式 RULE_TAKER={}｜黄金 {} 每场 {} 份｜原油 {} 每场 {} 份｜每天上限 ${}｜日亏损停机 ${}｜签名 Rust 原生",
        s.mode,
        if s.on("gold") { "开" } else { "关" },
        s.shares_of("gold"),
        if s.on("oil") { "开" } else { "关" },
        s.shares_of("oil"),
        util::g(s.max_day_usd),
        util::g(config.max_daily_loss_usd)
    );
    if config.private_key.is_empty() {
        println!("没有 PREDICT_PRIVATE_KEY：只能 off / paper。");
        return 0;
    }
    let wallet = match wallet::Wallet::new(&config.private_key, config.chain_id, &config.account) {
        Ok(w) => Rc::new(w),
        Err(e) => {
            println!("❌ {e}");
            return 1;
        }
    };
    println!(
        "钱包：{}｜下单账户 {}{}",
        wallet.kind(),
        wallet.maker,
        if wallet.predict_account.is_empty() { String::new() } else { format!("｜签名钱包 {}", wallet.signer) }
    );
    let live: Rc<dyn predict::Transport> = Rc::new(predict::Live);
    let api = predict::PredictApi::new(
        predict::api_base(config.chain_id),
        &config.api_key,
        Some(wallet.clone()),
        config.rate_per_min,
        live.clone(),
    )
    .with_spares(&config.api_spares);
    let rpc = if config.rpc_url.is_empty() { predict::rpc_url(config.chain_id).to_string() } else { config.rpc_url.clone() };
    let chain = predict::Chain::new(&rpc, wallet.clone(), live);
    let mut ok = true;
    match api.ensure_auth().await {
        Ok(()) => println!("✅ Predict 登录成功"),
        Err(e) => {
            ok = false;
            println!("❌ Predict 登录失败：{}", clean_error(&e));
        }
    }
    if !wallet.predict_account.is_empty() {
        match chain.account_owner(&wallet.predict_account).await {
            Ok(owner) => {
                let same = owner.to_lowercase() == wallet.signer.to_lowercase();
                ok &= same;
                println!(
                    "{}",
                    if same {
                        "✅ 私钥是这个 Predict 账户的控制钥匙".to_string()
                    } else {
                        format!("❌ 私钥不是这个 Predict 账户的控制钥匙（链上记录 {owner}）")
                    }
                );
            }
            Err(e) => {
                ok = false;
                println!("❌ 链上核对 Predict 账户失败：{}", clean_error(&e));
            }
        }
    }
    match (chain.usdt_balance().await, chain.bnb_balance().await) {
        (Ok(u), Ok(b)) => println!("余额：USDT {}｜签名钱包 BNB {:.4}", util::comma(wallet::from_wei(u), 2), wallet::from_wei(b)),
        (Err(e), _) | (_, Err(e)) => println!("⚠️ 余额没读到：{}", clean_error(&e)),
    }
    // (all of them: which one a market settles on is its protocol, its isNegRisk × isYieldBearing; the service's /check names the
    // ones in use)
    for key in wallet::EXCHANGES {
        match chain.allowance(key).await {
            Ok(a) => println!(
                "授权 {key}：{}",
                if a >= 100_000_000_000_000_000_000 {
                    "✅ 已授权"
                } else if key == wallet::PREDICT_EXCHANGE {
                    "ℹ️ 没有授权（Predict 新协议的市场才用到：换过去以后，在网站上用这个账户买一次最小的单）"
                } else {
                    "❌ 没有授权（在 Predict 网站用这个账户交易一次）"
                }
            ),
            Err(e) => println!("⚠️ 授权 {key} 没读到：{}", clean_error(&e)),
        }
    }
    if probe_order && api.usable() {
        // an empty order: Predict refuses it as invalid (400) — unless this region may not trade at all (403). Never placed
        match api.probe_orders(wallet::Protocol::Legacy).await {
            Ok(_) => println!("⚠️ 下单接口对空订单没有报错（意外），请人工核对"),
            Err(e) => match taker::control::order_probe(&e) {
                (taker::control::Probe::Usable, text) => println!("✅ {text}"),
                (taker::control::Probe::Refused, text) => {
                    ok = false;
                    println!("❌ {text}");
                }
                (taker::control::Probe::Unclear, text) => println!("⚠️ {text}"),
            },
        }
    }
    println!("结论：{}", if ok { "可以开 RULE_TAKER=on" } else { "先把上面的 ❌ 解决" });
    if ok { 0 } else { 1 }
}

fn plan(config: &Config, days: i64) -> i32 {
    let now = now_ms();
    let s = &config.rules;
    println!("接下来 {days} 天的规则场次（北京时间｜纽约时间）；RULE_TAKER={}，RULE_LEAD_MINUTES={}", s.mode, s.lead_minutes);
    if s.stock.mode != "off" {
        println!(
            "· 美股 15 分钟（{}，{}，只做{}）：{}，每场按币安永续相对指数的缺口选涨跌",
            if s.stock.mode == "paper" { "只记录" } else { "真买" },
            s.stock.symbols.join("、"),
            s.stock.hours_text(),
            rules::STOCK_WHEN
        );
    }
    for rule in rules::RULES.iter().filter(|r| !r.stock()) {
        let (price, live) = (s.price(rule.key), rules::live_price_of(s, rule));
        let each = if rule.key == "gold_shut" { rules::shut_each_text(s, now) } else { None };
        let mut state = match each {
            Some(each) => format!("每场单独设价：{each}"),
            None if rules::live_rule(s, rule) => format!("≤{price}¢"),
            None => "盘前不买".into(),
        };
        if rule.opening() {
            let least = util::g(s.opening.bps);
            state = format!("开场后 60 秒内 ≤{live}¢，开场时溢价 ≥{least} 基点才买{}", if s.paper_rule(rule.key) { "，只记录" } else { "" });
        } else if live != 0 {
            state += &format!("，盘中 ≤{live}¢");
        }
        if !rules::live_rule(s, rule) && live == 0 {
            state = "不做".into();
        }
        let starts = rules::windows(rule, now, now + days * 86_400_000);
        let shown: Vec<String> = starts.iter().map(|t| format!("{}｜{}", bj(*t, true), clock::et_clock(*t))).collect();
        println!(
            "· {}（买{}，{state}）：{}",
            rule.name,
            if rule.follow { "涨或跌，按币安价差" } else { rule.word() },
            if shown.is_empty() { "没有".into() } else { shown.join("、") }
        );
    }
    let holiday = rules::holiday_text(&rules::holiday_evenings(s, now, now + days * 86_400_000));
    if !holiday.is_empty() {
        println!("📅 CME 节假日的晚上，不买：{holiday}");
    }
    0
}

/// REST read at most this often to judge it against the push: sparser, a read lands between a change and its push too seldom
/// for the push not to come first nearly always, whatever either one's freshness.
pub const SPARSE_POLL_S: f64 = 0.2;

/// What the REST-against-push comparison says, in words — never a verdict from reads too sparse to catch a change first.
pub fn rest_verdict(poll_s: f64, rest_ages: &[f64], lags: &[f64], n_rest: usize, n_push: usize) -> String {
    if poll_s > SPARSE_POLL_S {
        return format!(
            "→ REST 每 {poll_s:.2} 秒才读一次，太稀，比不出谁更新（读得这么稀，推送自然多半先到）：这把 Key 不和别的程序共用时，\
             这次测量单独给个速率再量：bash deploy/gcp/rt.sh latency 4000（5000 的 Key；REST 约每 60 ms 读一次，设置不动）"
        );
    }
    let low = |xs: &[f64]| xs.iter().copied().fold(f64::INFINITY, f64::min);
    let fresher = rest_ages.len() >= 5 && !lags.is_empty() && low(rest_ages) + 15.0 < low(lags);
    if fresher || (n_rest >= 5 && n_rest > 2 * n_push) {
        "→ REST 的盘口比推送新：开场前那几秒加快 REST 读取有用（设置 RULE_VERIFY_MS，见 README）".into()
    } else if rest_ages.len() >= 5 || n_rest + n_push >= 5 {
        "→ REST 不比推送新：加快 REST 读取没用，RULE_VERIFY_MS 不用改".into()
    } else {
        "→ 样本太少，判断不了：换个盘口活跃的时段再量".into()
    }
}

fn usage() -> &'static str {
    "用法：ruletaker [run | latency | check | plan | key | replay | settings] [--env 文件] [--no-order-probe] [--stdin]\n\
     \x20 run      运行服务（默认）\n\
     \x20 latency  只读：量这台机器到 Predict 的网络延迟\n\
     \x20 check    只读：设置、登录、账户、余额、授权、下单接口是否对这个区域开放\n\
     \x20 plan     不联网：接下来两天的规则场次\n\
     \x20 key      只读：私钥的签名地址（从不显示私钥本身）——--stdin 从标准输入读一把，否则用这台机器加密保存的那把；\n\
     \x20          给了 --env 且设了 PREDICT_ACCOUNT，再在链上核对它是不是这个 Predict 账户的控制钥匙\n\
     \x20 replay   不联网：录下的盘口——不写场次列出所有录制；写场次（例：replay 12-04 06:45 黄金）打印那一场对手挂单时刻\n\
     \x20          前后的时间线；--at 时:分[:秒] 改看那个时刻前后，--all 整场，--raw 原始记录\n\
     \x20 settings 不联网：设置文件里的值有没有真的生效——哪些名字服务不认识、哪些被机器人或网页存过的值盖住；\n\
     \x20          后面写一个设置名就只看它（没有这个设置退出码 4，它没生效退出码 3）\n\
     \x20 --env    环境变量文件（默认 /etc/ruletaker/ruletaker.env 或 ./.env；key 只在给了时才读）"
}

/// `ruletaker key`: a private key's signing address, never the key itself — the one on standard input (--stdin), else the one
/// systemd hands the service (kept encrypted on this machine: deploy/gcp/vm-key.sh). With a settings file naming a
/// PREDICT_ACCOUNT, whether the key controls that account, on chain. The address alone on the first line (a script reads it);
/// exit 0 (it does, or no account to check), 1 (it does not), 2 (no key, or not a key), 3 (the chain could not be read).
async fn key_command(env: Env, from_stdin: bool) -> i32 {
    let raw = if from_stdin {
        let mut line = String::new();
        if let Err(e) = std::io::stdin().read_line(&mut line) {
            eprintln!("❌ 标准输入读不了：{e}");
            return 2;
        }
        line
    } else {
        match config::Stored::from_systemd() {
            Ok(stored) => stored.key,
            Err(e) => {
                eprintln!("❌ {e}");
                return 2;
            }
        }
    };
    let key = match config::key_of(&raw) {
        Some(k) if !k.is_empty() => k,
        Some(_) => {
            eprintln!("❌ 没有私钥{}", if from_stdin { "（标准输入是空的）" } else { "（这台机器上没有加密保存的私钥）" });
            return 2;
        }
        None => {
            eprintln!("❌ 这不是私钥：应为 64 位十六进制（0x 可省）");
            return 2;
        }
    };
    // (BSC_RPC_URL may be kept encrypted with the other secrets: filled in from there when the settings file has none)
    let kept = config::Stored::from_systemd().map(|s| s.secrets).unwrap_or_default();
    let setting = |name: &str| {
        let v = env.get(name).map(|v| v.trim().to_string()).unwrap_or_default();
        if !v.is_empty() {
            return v;
        }
        kept.iter().find(|(n, _)| n == name).map(|(_, v)| v.clone()).unwrap_or_default()
    };
    let chain_id: i64 = setting("PREDICT_CHAIN_ID").parse().unwrap_or(56);
    let wallet = match wallet::Wallet::new(&key, chain_id, &setting("PREDICT_ACCOUNT")) {
        Ok(w) => Rc::new(w),
        Err(e) => {
            eprintln!("❌ {e}");
            return 2;
        }
    };
    println!("{}", wallet.signer);
    if wallet.predict_account.is_empty() {
        return 0;
    }
    let rpc = setting("BSC_RPC_URL");
    let rpc = if rpc.is_empty() { predict::rpc_url(chain_id).to_string() } else { rpc.trim_end_matches('/').to_string() };
    let chain = predict::Chain::new(&rpc, wallet.clone(), Rc::new(predict::Live));
    match chain.account_owner(&wallet.predict_account).await {
        Ok(owner) if owner.eq_ignore_ascii_case(&wallet.signer) => {
            println!("✅ 是 Predict 账户 {} 的控制钥匙（链上核对）", wallet.predict_account);
            0
        }
        Ok(owner) => {
            println!("❌ 不是 Predict 账户 {} 的控制钥匙（链上记录的是 {owner}）", wallet.predict_account);
            1
        }
        Err(e) => {
            println!("⚠️ 链上核对没做成：{}", clean_error(&e));
            3
        }
    }
}

/// The command line as read: the command ("run" when none is named), the settings file, the switches, and — after ``replay``
/// — its own words (a window, --at, --all, --raw: replay.rs reads them).
#[derive(Debug, PartialEq)]
pub struct Cli {
    pub command: String,
    pub env_file: Option<String>,
    pub probe: bool,
    pub from_stdin: bool,
    pub words: Vec<String>,
}

#[derive(Debug, PartialEq)]
pub enum Asked {
    Go(Cli),
    Help,
    Version,
    Unknown(String),
}

pub fn read_args(args: impl IntoIterator<Item = String>) -> Asked {
    let mut cli = Cli { command: "run".into(), env_file: None, probe: true, from_stdin: false, words: vec![] };
    let mut args = args.into_iter();
    while let Some(arg) = args.next() {
        match arg.as_str() {
            "--env" => cli.env_file = args.next(),
            other if other.starts_with("--env=") => cli.env_file = Some(other["--env=".len()..].to_string()),
            _ if cli.command == "replay" => cli.words.push(arg),
            "run" | "latency" | "check" | "plan" | "key" | "replay" | "settings" => cli.command = arg,
            // (``settings``' one word: the setting asked of)
            _ if cli.command == "settings" && cli.words.is_empty() && !arg.starts_with('-') => cli.words.push(arg),
            "--no-order-probe" => cli.probe = false,
            "--stdin" => cli.from_stdin = true,
            "-h" | "--help" => return Asked::Help,
            "-V" | "--version" => return Asked::Version,
            _ => return Asked::Unknown(arg),
        }
    }
    Asked::Go(cli)
}

/// ``replay``: the recorded books looked at afterwards (replay.rs) — no network, no key: the recordings beside the state
/// database these settings name (STATE_DB, as the service reads it). (exit code, what to print)
pub fn replay_command(env: &Env, words: &[String]) -> (i32, String) {
    let db = env.get("STATE_DB").map(|v| v.trim().to_string()).filter(|v| !v.is_empty());
    let db = db.unwrap_or_else(|| "data/ruletaker.sqlite3".to_string());
    replay::run(record::folder_of(&db).as_deref(), words)
}

/// ``settings [NAME]``: whether the settings file's values are the ones in force (console::file_report) — no network, no key, the
/// state database read beside the service. (exit code, what to print): 0 they are, 3 NAME's is not, 4 there is no such setting.
pub fn settings_command(env_file: Option<&str>, env: &Env, words: &[String]) -> (i32, String) {
    let only = words.first().map(|w| w.trim().to_uppercase());
    if let Some(name) = only.as_deref().filter(|n| !console::known(n)) {
        return (4, format!("❌ {}\n", console::unknown_text(name)));
    }
    // (the file's own lines: what the process environment adds — STATE_DB, systemd's names — is no slip of the pen in it)
    let mut file = Env::new();
    if let Err(e) = load_env_file(env_file.unwrap_or(ENV_FILES[0]), &mut file) {
        return (1, format!("⚠️ {e}：以 /status 显示的为准\n"));
    }
    let db = env.get("STATE_DB").map(|v| v.trim().to_string()).filter(|v| !v.is_empty());
    let db = db.unwrap_or_else(|| "data/ruletaker.sqlite3".to_string());
    let row = |key: &str| store::peek(&db, key);
    let (saved, mode) = match (row(console::SAVED), row("control:mode")) {
        (Ok(saved), Ok(mode)) => (saved, mode),
        (Err(e), _) | (_, Err(e)) => return (1, format!("⚠️ 机器人和网页存过的设置没读到（{e}）：以 /status 显示的为准\n")),
    };
    let saved: console::Saved = saved
        .and_then(|v| v.as_object().cloned())
        .map(|o| o.iter().map(|(k, v)| (k.clone(), util::py_str(v))).collect())
        .unwrap_or_default();
    let mode = mode.and_then(|m| m.as_str().map(String::from)).unwrap_or_default();
    let (off, lines) = console::file_report(&file, &saved, &mode, only.as_deref());
    let text: String = lines.iter().map(|l| format!("{l}\n")).collect();
    (if off && only.is_some() { 3 } else { 0 }, text)
}

fn main() {
    let Cli { command, env_file, probe, from_stdin, words } = match read_args(std::env::args().skip(1)) {
        Asked::Go(cli) => cli,
        Asked::Help => {
            println!("{}", usage());
            return;
        }
        Asked::Version => {
            println!("ruletaker {}", version());
            return;
        }
        Asked::Unknown(other) => {
            eprintln!("不认识的参数：{other}\n{}", usage());
            std::process::exit(2);
        }
    };
    // (the settings, or the end of the program with ``code``: what cannot be read is said, never taken as empty)
    let settings = |code: i32| {
        load_env(process_env(), env_file.as_deref(), &ENV_FILES).unwrap_or_else(|e| {
            eprintln!("❌ {e}");
            std::process::exit(code)
        })
    };
    if command == "replay" {
        let (code, text) = replay_command(&settings(1), &words);
        // (its reader gone — `… | head` —: nothing more to say, and nothing to complain of)
        use std::io::Write;
        let mut out = std::io::stdout().lock();
        let _ = out.write_all(text.as_bytes()).and_then(|_| out.flush());
        std::process::exit(code);
    }
    if command == "settings" {
        let (code, text) = settings_command(env_file.as_deref(), &settings(1), &words);
        print!("{text}");
        std::process::exit(code);
    }
    let runtime = tokio::runtime::Builder::new_current_thread().enable_all().build().expect("a runtime");
    let local = tokio::task::LocalSet::new();
    if command == "key" {
        // (the settings only when named: the key alone needs none)
        let env = if env_file.is_some() { settings(2) } else { Env::new() };
        std::process::exit(local.block_on(&runtime, key_command(env, from_stdin)));
    }
    let env = settings(2);
    // the private key kept encrypted on this machine, as systemd hands it to the service (none outside systemd)
    let stored = config::Stored::from_systemd();
    let config = match stored.as_ref().map_err(String::clone).and_then(|stored| Config::load(&env, stored)) {
        Ok(c) => c,
        Err(e) => {
            eprintln!("设置有误：{e}");
            if command == "run" {
                if let Some(least) = notice_config(&env, &stored.unwrap_or_default()) {
                    local.block_on(&runtime, start_failed(&least, &format!("设置有误：{e}")));
                }
            }
            std::process::exit(2);
        }
    };
    util::set_log_level(&config.log_level);
    if command == "plan" {
        std::process::exit(plan(&config, 2));
    }
    let code = local.block_on(&runtime, async move {
        match command.as_str() {
            "latency" => latency(config, 10).await,
            "check" => check(config, probe).await,
            _ => run_service(config, env).await,
        }
    });
    std::process::exit(code);
}

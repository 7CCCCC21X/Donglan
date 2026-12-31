//! Predict.fun's REST API (api.predict.fun/v1) and the BNB-chain reads an order needs (huice live.PredictApi,
//! preopen.safe_api / category_market, main.PredictPacer and the market parsers).
//!
//! The orders of Predict's second protocol (wallet::Protocol) have endpoints of their own beside /v1 — /v2/orders and what is
//! under it, their answers alike; everything else — the sign-in, the keys and their budgets, the markets, the books, the
//! positions — serves both.
//!
//! The API key goes in x-api-key on every request; the JWT from the sign-in flow (GET /auth/message → sign → POST /auth) in
//! Authorization, renewed before it expires or after a 401. Every key has a budget (PREDICT_RATE_PER_MIN, 220 a minute against
//! Predict's 240): a read waits for its token, an order or a cancel may borrow a burst ahead of the reads. A 429 pauses every
//! request on the client for its retry-after (20 s without one). Orders and cancels have slots of their own, never queued
//! behind a read.
use crate::rules::{Level, dec_f64, f64_dec};
use crate::util::{Obj, Py, RemoteError, Res, as_f64, brief_error, clean_error, http_error_text, mono, py_str, truthy};
use crate::wallet::{Protocol, Wallet, keccak};
use base64::Engine;
use futures_util::future::LocalBoxFuture;
use rust_decimal::Decimal;
use serde_json::{Value, json};
use std::cell::{Cell, RefCell};
use std::collections::{HashSet, VecDeque};
use std::rc::Rc;
use std::str::FromStr;
use tokio::sync::{Mutex, Semaphore};

pub const PREDICT_REST: &str = "https://api.predict.fun/v1";
pub const API_TIMEOUT: f64 = 12.0;
/// The sign-in renewed in the background this long before its token runs out; a request still uses the token until
/// AUTH_USABLE_S before (s).
pub const AUTH_RENEW_S: i64 = 300;
pub const AUTH_USABLE_S: i64 = 30;
pub const ORDER_TIMEOUT: f64 = 20.0;
/// A chain node's answer waited for this long (s) — RPC_TRY_S with another node to ask —, and so many nodes asked for one answer.
pub const RPC_TIMEOUT: f64 = 15.0;
pub const RPC_TRY_S: f64 = 5.0;
pub const RPC_TRIES: usize = 3;
pub const PREDICT_DEPTH: usize = 20;
pub const UP_WORDS: [&str; 6] = ["yes", "up", "涨", "上涨", "higher", "above"];
pub const DOWN_WORDS: [&str; 6] = ["no", "down", "跌", "下跌", "lower", "below"];
pub const DUPLICATE_WORDS: [&str; 4] = ["already exist", "already placed", "duplicate", "exists"];

/// Whether a refusal says the order is there already: its words ("already exists", "duplicate") or the name Predict gives
/// it (create_order_duplicate_order) — never words that say a thing is not there ("Market no longer exists", "does not
/// exist": a refusal).
pub fn says_duplicate(text: &str, code: &str) -> bool {
    let mut words = format!("{text} {}", code.replace(['_', '-', '.'], " ")).to_lowercase();
    for gone in ["no longer exist", "not exist", "n't exist", "never exist"] {
        words = words.replace(gone, "");
    }
    DUPLICATE_WORDS.iter().any(|w| words.contains(w))
}
pub const LISTING_FULL_FIELDS: [&str; 9] =
    ["id", "conditionId", "status", "tradingStatus", "question", "outcomes", "feeRateBps", "isNegRisk", "isYieldBearing"];
pub const PRICE_FIELDS: [&str; 5] = ["startPrice", "priceToBeat", "targetPrice", "strikePrice", "referencePrice"];

pub fn api_base(chain_id: i64) -> &'static str {
    if chain_id == 97 { "https://api-testnet.predict.fun/v1" } else { PREDICT_REST }
}

/// The chain's public nodes when BSC_RPC_URL names none (Chain::new splits them): BNB Chain's own, the others there for when
/// the first does not answer.
pub fn rpc_url(chain_id: i64) -> &'static str {
    if chain_id == 97 {
        "https://bsc-testnet-dataseed.bnbchain.org/"
    } else {
        "https://bsc-dataseed.bnbchain.org/,https://bsc-dataseed1.bnbchain.org/,https://bsc-dataseed2.bnbchain.org/,\
         https://bsc-dataseed3.bnbchain.org/,https://bsc-dataseed4.bnbchain.org/"
    }
}

// --- the transport (the real one is http(); the tests put a fake here) ------------------------------------------------------
/// Judged right before an order's bytes go out ("" sends it; a reason refuses it — nothing leaves).
pub type Gate = Rc<dyn Fn() -> String>;

pub struct Req {
    pub url: String,
    pub payload: Option<Rc<Vec<u8>>>,
    pub timeout: f64,
    pub headers: Vec<(String, String)>,
    /// an order's last check: judged again once a new connection is up (its TCP + TLS handshake is a wait the pause, the
    /// mode or the start's line may have come during), right before its bytes are written
    pub gate: Option<Gate>,
    /// an order's timing on its way, filled in by the network layer (None: not asked for)
    pub trace: Option<Rc<crate::http::Trace>>,
}

pub trait Transport {
    fn request(&self, req: Req) -> LocalBoxFuture<'_, Res<Vec<u8>>>;
    /// ``count`` fresh connections to ``base`` kept ready (http::prewarm): how many were opened now. The stand-ins keep none.
    fn prewarm<'a>(&'a self, _base: &'a str, _within: f64, _count: usize) -> LocalBoxFuture<'a, Res<usize>> {
        Box::pin(async { Ok(0) })
    }
}

pub struct Live;

impl Transport for Live {
    fn request(&self, req: Req) -> LocalBoxFuture<'_, Res<Vec<u8>>> {
        Box::pin(async move {
            let headers: Vec<(&str, &str)> = req.headers.iter().map(|(k, v)| (k.as_str(), v.as_str())).collect();
            crate::http::http()
                .request_gated(
                    &req.url,
                    req.payload.as_deref().map(Vec::as_slice),
                    req.timeout,
                    &headers,
                    req.gate.as_deref(),
                    req.trace.as_deref(),
                )
                .await
        })
    }

    fn prewarm<'a>(&'a self, base: &'a str, within: f64, count: usize) -> LocalBoxFuture<'a, Res<usize>> {
        Box::pin(async move { crate::http::http().prewarm(base, within, count).await })
    }
}

pub fn jwt_expiry(token: &str) -> i64 {
    let Some(payload) = token.split('.').nth(1) else { return 0 };
    let Ok(raw) = base64::engine::general_purpose::URL_SAFE_NO_PAD.decode(payload.trim_end_matches('=')) else { return 0 };
    serde_json::from_slice::<Value>(&raw).ok().map(|d| d.i("exp")).unwrap_or(0)
}

/// An API answer's field names (one level into "data"), for an error that must not quote its values.
pub fn answer_shape(answer: &Value) -> String {
    let Some(obj) = answer.as_object() else {
        return match answer {
            Value::Null => "NoneType".into(),
            Value::Array(_) => "list".into(),
            Value::String(_) => "str".into(),
            Value::Bool(_) => "bool".into(),
            Value::Number(_) => "number".into(),
            Value::Object(_) => "dict".into(),
        };
    };
    let mut names: Vec<String> = obj.keys().cloned().collect();
    names.sort();
    if let Some(inner) = obj.get("data").and_then(Value::as_object) {
        let mut inner_names: Vec<String> = inner.keys().cloned().collect();
        inner_names.sort();
        names.push(format!("data{{{}}}", inner_names.join(",")));
    }
    names.join(",").chars().take(160).collect()
}

fn type_name(v: &Value) -> &'static str {
    match v {
        Value::Null => "NoneType",
        Value::Array(_) => "list",
        Value::String(_) => "str",
        Value::Bool(_) => "bool",
        Value::Number(n) => {
            if n.is_f64() {
                "float"
            } else {
                "int"
            }
        }
        Value::Object(_) => "dict",
    }
}

// --- the request budget of a key ------------------------------------------------------------------------------------------
/// A key's request budget: so many tokens a minute, a burst of BURST; a read waits for a whole token, an order or a cancel
/// (``write``) may borrow up to a burst ahead of the reads. Empty at first: a process just started does not know how much of
/// Predict's minute the one before it used.
pub struct Pacer {
    pub per_min: f64,
    pub tokens: f64,
    pub at: f64,
    pub waited: f64,
    pub sent: VecDeque<f64>,
    pub limits: VecDeque<(f64, usize)>,
}

impl Pacer {
    pub const BURST: f64 = 8.0;

    pub fn new(per_min: f64) -> Pacer {
        Pacer {
            per_min,
            tokens: 0.0,
            at: mono(),
            waited: 0.0,
            sent: VecDeque::new(),
            limits: VecDeque::new(),
        }
    }
    pub fn refill(&mut self) {
        let now = mono();
        self.tokens = Self::BURST.min(self.tokens + (now - self.at) * self.per_min / 60.0);
        self.at = now;
    }
    /// The tokens there this instant (a whole one is a read's; an order may borrow down to 1 − BURST); unpaced: no end to them.
    pub fn left(&mut self) -> f64 {
        if self.per_min <= 0.0 {
            return f64::INFINITY;
        }
        self.refill();
        self.tokens
    }
    pub fn last_minute(&self) -> usize {
        let cut = mono() - 60.0;
        self.sent.iter().filter(|t| **t >= cut).count()
    }
    pub fn note_429(&mut self) {
        let n = self.last_minute();
        push_cap(&mut self.limits, (mono(), n), 200);
    }
}

pub fn push_cap<T>(q: &mut VecDeque<T>, v: T, cap: usize) {
    q.push_back(v);
    while q.len() > cap {
        q.pop_front();
    }
}

pub async fn pacer_take(pacer: &RefCell<Pacer>, write: bool) {
    let need = if write { 1.0 - Pacer::BURST } else { 1.0 };
    let mut began = 0.0;
    loop {
        let wait = {
            let mut p = pacer.borrow_mut();
            if p.per_min <= 0.0 {
                break;
            }
            p.refill();
            if p.tokens >= need - 1e-9 {
                p.tokens -= 1.0;
                None
            } else {
                let w = (need - p.tokens) * 60.0 / p.per_min;
                p.waited += w;
                Some(w)
            }
        };
        match wait {
            None => break,
            Some(w) => {
                if began == 0.0 {
                    began = mono();
                }
                tokio::time::sleep(std::time::Duration::from_secs_f64(w)).await;
            }
        }
    }
    push_cap(&mut pacer.borrow_mut().sent, mono(), 4096);
}

// --- the API --------------------------------------------------------------------------------------------------------------
pub type BeforeSend = Rc<dyn Fn(&str) -> String>;

pub struct Created {
    pub order_id: String,
    pub hash: String,
    /// its way out: waiting for the key's budget and a slot (ms), a new connection's handshake (ms; None: a warm one), the
    /// moment its bytes were all written (wall ms; 0 when not known)
    pub queued_ms: f64,
    pub connect_ms: Option<f64>,
    pub wrote_wall: i64,
    /// Predict's ``removalLockedUntil`` as it stands (a market with a speed bump: the order waits until then, and cannot be
    /// withdrawn before; "" when the answer has none)
    pub removal_locked: String,
    /// the answer's rate-limit headers, as Net::limits keeps them ("" when it had none)
    pub limits: String,
}

/// The withdrawal of orders by their ids: the one request that goes out even while every key cools — and one not answered
/// within REMOVE_TIMEOUT s is given up, to be asked again (asking twice does no harm; a rest left on the book does).
pub const REMOVE_TIMEOUT: f64 = 4.0;

/// The orders' endpoint of a protocol: placed there, listed there, each read under it.
const fn orders_path(protocol: Protocol) -> &'static str {
    match protocol {
        Protocol::Legacy => "/orders",
        Protocol::Predict => "/v2/orders",
    }
}

const fn remove_path(protocol: Protocol) -> &'static str {
    match protocol {
        Protocol::Legacy => "/orders/remove",
        Protocol::Predict => "/v2/orders/remove",
    }
}

fn withdraws(path: &str) -> bool {
    path == remove_path(Protocol::Legacy) || path == remove_path(Protocol::Predict)
}

/// Whether a POST there is an order or a withdrawal: through the orders' own slots.
fn of_orders(path: &str) -> bool {
    path == orders_path(Protocol::Legacy) || path == orders_path(Protocol::Predict) || withdraws(path)
}

pub struct PredictApi {
    /// "https://api.predict.fun/v1", and the same without its "/v1": what the second protocol's paths ("/v2/…") are put to
    pub base: String,
    root: String,
    /// the main key (the first of ``keys``)
    pub api_key: String,
    /// the keys, the main one first, then the spares (RULE_API_KEY_2, _3, …): a 429 on the one in use sends the same request
    /// again at once through the next free one, which is used while the main one cools — back on the main key the moment it
    /// is free (a spare may be another program's: its budget is not ours to keep using); every request waits only when all
    /// are cooling
    pub keys: Vec<String>,
    /// the key in use (an index into ``keys``)
    pub active: Cell<usize>,
    /// per key: monotonic time its 429 cooling ends
    blocked: RefCell<Vec<f64>>,
    /// per key: the rate-limit headers of its last answer that stated them ("" none yet) — each key's budget is its own
    pub key_limits: RefCell<Vec<String>>,
    /// (monotonic, from, to): each time a 429 moved the requests to another key
    pub switches: RefCell<VecDeque<(f64, usize, usize)>>,
    pub wallet: Option<Rc<Wallet>>,
    pub host: String,
    pub pacer: RefCell<Pacer>,
    /// judged right before an order's bytes go out: "" sends it, a reason refuses it (NotSent)
    pub before_send: RefCell<Option<BeforeSend>>,
    pub jwt: RefCell<String>,
    pub jwt_exp: Cell<i64>,
    pub jwt_at: Cell<f64>,
    pub auth_error: RefCell<String>,
    auth_lock: Mutex<()>,
    gate: Semaphore,
    read_gate: Semaphore,
    order_gate: Semaphore,
    presend_gate: Semaphore,
    pub calls: Cell<u64>,
    pub limited: RefCell<VecDeque<f64>>,
    /// (method, ms): the request alone, after the pace and the gate
    pub trips: RefCell<VecDeque<(String, f64)>>,
    /// monotonic: the last answered request (a warm connection)
    pub last_ok: Cell<f64>,
    /// the last cancel's answer as Predict gave it (cut short): shown when the order asked for is not in it
    pub last_remove: RefCell<String>,
    pub transport: Rc<dyn Transport>,
    /// the tests' stand-in for whatever a request waits for before its bytes leave (a token, a slot, a sign-in)
    pub pre_send: RefCell<Option<Rc<dyn Fn()>>>,
}

impl PredictApi {
    /// The reads' slots (READ_PARALLEL of the ordinary ones, the others kept for those that hurry).
    pub const PARALLEL: usize = 6;
    pub const READ_PARALLEL: usize = 4;
    /// The orders' and their withdrawals' own slots: a dozen US stock windows send at one moment, half a second before their
    /// last one — six at a time, the second half would wait for the first's answers; and no withdrawal waits for a read.
    pub const ORDER_PARALLEL: usize = 16;
    /// The pre-sent orders' own slots (create_presend), as many as may be on their way at once (RULE_PRESEND_PART at the
    /// most): with Predict slow to answer — 0.3 to 1.2 s a POST in the windows of 12-15 and 12-16 — they neither wait for one
    /// another nor hold a slot the window's own order, a withdrawal or a read goes through.
    pub const PRESEND_PARALLEL: usize = crate::config::PRESEND_PART_MAX as usize;
    pub const BACKOFF_SECONDS: f64 = 20.0;
    /// The longest one answer may keep a key still (s), whatever its Retry-After says: asked again then, and told again to wait
    /// if it still must — never silent for an hour, through the windows, on one header.
    pub const RETRY_AFTER_MOST: f64 = 60.0;

    pub fn new(base: &str, api_key: &str, wallet: Option<Rc<Wallet>>, per_min: f64, transport: Rc<dyn Transport>) -> PredictApi {
        let base = base.trim_end_matches('/').to_string();
        let host = crate::http::Url::parse(&base).map(|u| u.host).unwrap_or_default();
        let root = base.strip_suffix("/v1").unwrap_or(&base).to_string();
        PredictApi {
            base,
            root,
            api_key: api_key.to_string(),
            keys: vec![api_key.to_string()],
            active: Cell::new(0),
            blocked: RefCell::new(vec![0.0]),
            key_limits: RefCell::new(vec![String::new()]),
            switches: RefCell::new(VecDeque::new()),
            wallet,
            host,
            pacer: RefCell::new(Pacer::new(per_min)),
            before_send: RefCell::new(None),
            jwt: RefCell::new(String::new()),
            jwt_exp: Cell::new(0),
            jwt_at: Cell::new(0.0),
            auth_error: RefCell::new(String::new()),
            auth_lock: Mutex::new(()),
            gate: Semaphore::new(Self::PARALLEL),
            read_gate: Semaphore::new(Self::READ_PARALLEL),
            order_gate: Semaphore::new(Self::ORDER_PARALLEL),
            presend_gate: Semaphore::new(Self::PRESEND_PARALLEL),
            calls: Cell::new(0),
            limited: RefCell::new(VecDeque::new()),
            trips: RefCell::new(VecDeque::new()),
            last_ok: Cell::new(0.0),
            transport,
            pre_send: RefCell::new(None),
            last_remove: RefCell::new(String::new()),
        }
    }

    /// Where a request's path is: under /v1 — a path of the second protocol's ("/v2/…") beside it.
    fn url(&self, path: &str) -> String {
        if path.starts_with("/v2/") { format!("{}{path}", self.root) } else { format!("{}{path}", self.base) }
    }

    /// The spare keys after the main one (empty ones and repeats left out).
    pub fn with_spares(mut self, spares: &[String]) -> PredictApi {
        for k in spares {
            let k = k.trim();
            if !k.is_empty() && !self.keys.iter().any(|x| x == k) {
                self.keys.push(k.to_string());
            }
        }
        *self.blocked.borrow_mut() = vec![0.0; self.keys.len()];
        *self.key_limits.borrow_mut() = vec![String::new(); self.keys.len()];
        self
    }

    /// Key ``k``'s answer just stated its budget (``limits``: its rate-limit headers; "" none stated: the last kept).
    pub fn note_limits(&self, k: usize, limits: &str) {
        if let (false, Some(held)) = (limits.is_empty(), self.key_limits.borrow_mut().get_mut(k)) {
            *held = limits.to_string();
        }
    }

    /// Key ``k``'s budget this minute as its own last answer stated it: (limit, left); None when none stated it yet.
    pub fn key_budget(&self, k: usize) -> Option<(i64, i64)> {
        self.key_limits.borrow().get(k).and_then(|text| crate::http::budget_of(text))
    }

    /// The headers a request through key ``k`` carries (the sign-in's token with it).
    pub fn headers_for(&self, k: usize) -> Vec<(String, String)> {
        let mut out = vec![];
        let key = self.keys.get(k).map(String::as_str).unwrap_or(self.api_key.as_str());
        if !key.is_empty() {
            out.push(("x-api-key".to_string(), key.to_string()));
        }
        let jwt = self.jwt.borrow();
        if !jwt.is_empty() {
            out.push(("Authorization".to_string(), format!("Bearer {jwt}")));
        }
        out
    }

    /// Seconds until a key is free again: none cooling (or a spare free) — zero or less.
    pub fn cooling(&self) -> f64 {
        let now = mono();
        self.blocked.borrow().iter().map(|until| until - now).fold(f64::INFINITY, f64::min)
    }

    /// Seconds key ``k`` still cools (zero or less: free).
    pub fn key_cooling(&self, k: usize) -> f64 {
        self.blocked.borrow().get(k).map(|until| until - mono()).unwrap_or(0.0)
    }

    /// Key ``k``'s budget seen spent outside these requests (the speed test's own got a 429 on it): cooled BACKOFF_SECONDS
    /// as one of these would cool it — the requests here go through a spare meanwhile, or wait, never into the same 429.
    pub fn cool_key(&self, k: usize) {
        let until = mono() + Self::BACKOFF_SECONDS;
        if let Some(b) = self.blocked.borrow_mut().get_mut(k) {
            *b = b.max(until);
        }
    }

    /// (the tests': every key's cooling over)
    #[cfg(test)]
    pub fn warm(&self) {
        self.blocked.borrow_mut().iter_mut().for_each(|b| *b = 0.0);
    }

    /// One read through ``key`` alone — a spare, or a key this service does not use, checked before it is relied on: its round
    /// trip (ms) or why Predict refused it, and the key's own budget as that very answer stated it ((limit, left) this minute;
    /// None when it stated none). No sign-in token goes with it (a market read needs none). Outside the budget and the cooling:
    /// the self-check's, a handful a check.
    pub async fn try_with(&self, key: &str, path: &str) -> (Res<f64>, Option<(i64, i64)>) {
        let began = mono();
        let trace = Rc::new(crate::http::Trace::default());
        let req = Req {
            url: self.url(path),
            payload: None,
            timeout: API_TIMEOUT,
            headers: if key.is_empty() { vec![] } else { vec![("x-api-key".to_string(), key.to_string())] },
            gate: None,
            trace: Some(trace.clone()),
        };
        let got = self.transport.request(req).await;
        let budget = crate::http::budget_of(&trace.limits.borrow());
        let result = got.and_then(|raw| {
            let answer: Value = serde_json::from_slice(&raw).map_err(|_| RemoteError::new("Predict 接口未返回有效 JSON"))?;
            match answer.get("success") {
                None | Some(Value::Bool(true)) => Ok((mono() - began) * 1000.0),
                _ => Err(RemoteError::new(http_error_text(&answer))),
            }
        });
        (result, budget)
    }

    /// The key a request goes through: the main one whenever it is free; while it cools, the spare in use while that one is
    /// free, else the next free one (then in use until the main one is free again).
    fn pick_key(&self) -> usize {
        let n = self.keys.len().max(1);
        let now = mono();
        let blocked = self.blocked.borrow();
        let free = |k: &usize| blocked.get(*k).is_none_or(|until| *until <= now);
        let at = self.active.get().min(n - 1);
        // (none free — a withdrawal's: the one that is soonest)
        let wait = |k: &usize| blocked.get(*k).copied().unwrap_or(0.0);
        let soonest = || (0..n).min_by(|a, b| wait(a).total_cmp(&wait(b))).unwrap_or(at);
        let k = if free(&0) { 0 } else { (0..n).map(|i| (at + i) % n).find(free).unwrap_or_else(soonest) };
        if k != at {
            self.active.set(k);
            if k != 0 {
                push_cap(&mut self.switches.borrow_mut(), (now, at, k), 100); // (a 429's move: the way back is none)
            }
        }
        k
    }

    fn cooling_error(left: f64) -> RemoteError {
        let n = left as u64 + 1;
        RemoteError::held(format!("Predict 接口限流冷却中（{n} 秒后重试）"), n)
    }

    /// One request: the key's token, a slot (a read takes one of the reads' slots first; an order or a withdrawal one of the
    /// orders' own; a pre-sent order — its trace says so — one of the pre-sent orders'), then the request. ``gate``: an order's check, judged inside the slot right
    /// before the bytes go out (and again once a new connection is up). An explicit success=false is a refusal.
    pub async fn call(
        &self,
        method: &str,
        path: &str,
        payload: Option<Rc<Vec<u8>>>,
        timeout: f64,
        priority: bool,
        gate: Option<Gate>,
    ) -> Res<Value> {
        self.call_traced(method, path, payload, timeout, priority, gate, None).await
    }

    /// ``call``, its way out timed in ``trace`` (an order's).
    #[allow(clippy::too_many_arguments)]
    pub async fn call_traced(
        &self,
        method: &str,
        path: &str,
        payload: Option<Rc<Vec<u8>>>,
        timeout: f64,
        priority: bool,
        gate: Option<Gate>,
        trace: Option<Rc<crate::http::Trace>>,
    ) -> Res<Value> {
        if let Some(t) = &trace {
            t.entered.set(mono());
        }
        let left = self.cooling();
        if left > 0.0 && !withdraws(path) {
            return Err(Self::cooling_error(left));
        }
        let payload = if method == "POST" && payload.is_none() { Some(Rc::new(b"{}".to_vec())) } else { payload };
        pacer_take(&self.pacer, priority).await;
        self.calls.set(self.calls.get() + 1);
        let (raw, began) = if trace.as_ref().is_some_and(|t| t.presend.get()) {
            let _slot = self.presend_gate.acquire().await.map_err(|_| RemoteError::new("closed"))?;
            self.send(path, payload, timeout, gate, trace).await?
        } else if method == "POST" && of_orders(path) {
            let _slot = self.order_gate.acquire().await.map_err(|_| RemoteError::new("closed"))?;
            self.send(path, payload, timeout, gate, trace).await?
        } else if priority {
            let _slot = self.gate.acquire().await.map_err(|_| RemoteError::new("closed"))?;
            self.send(path, payload, timeout, gate, trace).await?
        } else {
            let _read = self.read_gate.acquire().await.map_err(|_| RemoteError::new("closed"))?;
            let _slot = self.gate.acquire().await.map_err(|_| RemoteError::new("closed"))?;
            self.send(path, payload, timeout, gate, trace).await?
        };
        push_cap(&mut self.trips.borrow_mut(), (method.to_string(), (mono() - began) * 1000.0), 300);
        self.last_ok.set(mono());
        confirmed(method, path, &raw)
    }

    /// One read of a market's book through the main key alone, outside the steady pace the other requests keep: RULE_SNIPE_MS's
    /// burst at the makers' moment. Its pace and Predict's own figure for the key (the taker's snipe_every, SNIPE_RESERVE)
    /// keep it inside the key's minute; it takes a read's slot as any read does (an order's connection never waits for it),
    /// and is counted with the others. A 429 cools the main key and is not tried again through a spare — the spares may be
    /// other programs' too: the burst pauses until the main key is free.
    pub async fn orderbook_burst(&self, market_id: &str) -> Res<(Vec<Level>, Vec<Level>, i64)> {
        let left = self.key_cooling(0);
        if left > 0.0 {
            return Err(Self::cooling_error(left));
        }
        push_cap(&mut self.pacer.borrow_mut().sent, mono(), 4096);
        self.calls.set(self.calls.get() + 1);
        let path = format!("/markets/{}/orderbook", quote(market_id));
        let _read = self.read_gate.acquire().await.map_err(|_| RemoteError::new("closed"))?;
        let _slot = self.gate.acquire().await.map_err(|_| RemoteError::new("closed"))?;
        let began = mono();
        let trace = Rc::new(crate::http::Trace::default());
        let req = Req {
            url: self.url(&path),
            payload: None,
            timeout: API_TIMEOUT,
            headers: self.headers_for(0),
            gate: None,
            trace: Some(trace.clone()),
        };
        let got = self.transport.request(req).await;
        self.note_limits(0, &trace.limits.borrow());
        let raw = match got {
            Ok(raw) => raw,
            Err(error) => {
                if error.retry_after > 0 || error.status() == 429 {
                    // (cooled as send() cools a key: a 429 the main key alone, any other wait asked for every key)
                    let until = mono() + (error.retry_after as f64).clamp(Self::BACKOFF_SECONDS, Self::RETRY_AFTER_MOST);
                    for (i, b) in self.blocked.borrow_mut().iter_mut().enumerate() {
                        if i == 0 || error.status() != 429 {
                            *b = b.max(until);
                        }
                    }
                    if error.status() == 429 {
                        push_cap(&mut self.limited.borrow_mut(), mono(), 500);
                        self.pacer.borrow_mut().note_429();
                    }
                }
                return Err(error);
            }
        };
        push_cap(&mut self.trips.borrow_mut(), ("GET".to_string(), (mono() - began) * 1000.0), 300);
        self.last_ok.set(mono());
        book_of(confirmed("GET", &path, &raw)?)
    }

    async fn send(
        &self,
        path: &str,
        payload: Option<Rc<Vec<u8>>>,
        timeout: f64,
        gate: Option<Gate>,
        trace: Option<Rc<crate::http::Trace>>,
    ) -> Res<(Vec<u8>, f64)> {
        // (every key told to wait: a withdrawal alone is tried all the same, once — an order left on the book costs more than
        // one more refusal, and that one changes nothing of the wait)
        let left = self.cooling();
        let forced = left > 0.0;
        if forced && !withdraws(path) {
            return Err(Self::cooling_error(left));
        }
        let began = mono();
        if let Some(t) = &trace {
            t.queued_ms.set((began - t.entered.get()) * 1000.0);
        }
        // (every try traced: its answer's figures are its key's own)
        let trace = trace.unwrap_or_default();
        let mut tried = 0;
        loop {
            // an order's last check, before each try: a 429's round trip on one key is a wait as well (the pause, the start's
            // line may come during it) — and the spare's try may go out on the warm connection the 429 came back on, where the
            // network layer has no wait of its own to judge it again after
            if let Some(g) = &gate {
                let hook = self.pre_send.borrow().clone();
                if let Some(hook) = hook {
                    hook();
                }
                let why = g();
                if !why.is_empty() {
                    return Err(RemoteError::not_sent(why));
                }
            }
            let k = self.pick_key();
            trace.limits.borrow_mut().clear();
            let mut headers = self.headers_for(k);
            if matches!(path, "/auth" | "/auth/message") {
                // (the sign-in never carries the token it is to replace: one run out could have it refused, and the service
                // then never signed in again)
                headers.retain(|(name, _)| name != "Authorization");
            }
            let req = Req {
                url: self.url(path),
                payload: payload.clone(),
                timeout,
                headers,
                gate: gate.clone(),
                trace: Some(trace.clone()),
            };
            let got = self.transport.request(req).await;
            self.note_limits(k, &trace.limits.borrow());
            match got {
                Ok(raw) => return Ok((raw, began)),
                Err(error) if forced => return Err(error),
                Err(error) => {
                    if error.retry_after > 0 || error.status() == 429 {
                        let until = mono() + (error.retry_after as f64).clamp(Self::BACKOFF_SECONDS, Self::RETRY_AFTER_MOST);
                        let mut blocked = self.blocked.borrow_mut();
                        for (i, b) in blocked.iter_mut().enumerate() {
                            // a 429 is this key's budget spent; any other wait asked for is the whole server's: every key
                            if i == k || error.status() != 429 {
                                *b = b.max(until);
                            }
                        }
                        drop(blocked);
                        if error.status() == 429 {
                            push_cap(&mut self.limited.borrow_mut(), mono(), 500);
                            self.pacer.borrow_mut().note_429();
                            // refused before anything was done (an order too: nothing placed): the same request again at once
                            // through a spare that is free — an order judged again first (above)
                            tried += 1;
                            if tried < self.keys.len() && self.cooling() <= 0.0 {
                                continue;
                            }
                        }
                    }
                    return Err(error);
                }
            }
        }
    }

    pub async fn authed(
        &self,
        method: &str,
        path: &str,
        payload: Option<Rc<Vec<u8>>>,
        timeout: f64,
        priority: bool,
        gate: Option<Gate>,
    ) -> Res<Value> {
        self.authed_traced(method, path, payload, timeout, priority, gate, None).await
    }

    /// ``authed``, its way out timed in ``trace`` (an order's; a retry after a refused sign-in times the retry).
    #[allow(clippy::too_many_arguments)]
    pub async fn authed_traced(
        &self,
        method: &str,
        path: &str,
        payload: Option<Rc<Vec<u8>>>,
        timeout: f64,
        priority: bool,
        gate: Option<Gate>,
        trace: Option<Rc<crate::http::Trace>>,
    ) -> Res<Value> {
        self.ensure_auth().await?;
        let used = self.jwt.borrow().clone();
        match self.call_traced(method, path, payload.clone(), timeout, priority, gate.clone(), trace.clone()).await {
            Err(error) if error.status() == 401 && self.wallet.is_some() => {
                if *self.jwt.borrow() == used {
                    self.jwt.borrow_mut().clear(); // only the token that was refused is dropped
                }
                // (no new one to be had: the request stands refused with the 401 it got — an order: nothing was placed)
                if let Err(e) = self.ensure_auth().await {
                    return Err(RemoteError { msg: format!("{}（重新登录没成：{}）", error.msg, clean_error(&e)), ..error });
                }
                self.call_traced(method, path, payload, timeout, priority, gate, trace).await
            }
            other => other,
        }
    }

    /// Signed in, the token good for AUTH_RENEW_S more: when not, the readiness loop renews it in the background (renew_auth).
    pub fn fresh(&self) -> bool {
        self.good_for(AUTH_RENEW_S)
    }

    /// Signed in, the token good for AUTH_USABLE_S more: a request (an order) uses it as it is.
    pub fn usable(&self) -> bool {
        self.good_for(AUTH_USABLE_S)
    }

    fn good_for(&self, seconds: i64) -> bool {
        let exp = self.jwt_exp.get();
        !self.jwt.borrow().is_empty() && (exp == 0 || (crate::util::now_ms() / 1000) < exp - seconds)
    }

    /// Signed in for a request now: a sign-in (two round trips) only when the token is out, or nearly — never on an order's
    /// way while it is good (the readiness loop renews it ahead: renew_auth).
    pub async fn ensure_auth(&self) -> Res<()> {
        if self.usable() {
            return Ok(());
        }
        let _held = self.auth_lock.lock().await;
        if self.usable() {
            return Ok(());
        }
        self.sign_in().await.map(|_| ())
    }

    /// ``count`` connections to Predict parked for the next orders, those used within ``within`` seconds counted (no request over
    /// them: nothing of the key's budget): how many were opened now.
    pub async fn prewarm(&self, within: f64, count: usize) -> Res<usize> {
        self.transport.prewarm(&self.base, within, count).await
    }

    /// Signed in ahead: renewed once the token has less than AUTH_RENEW_S left (the readiness loop and the warm-up before a
    /// busy stretch — off an order's way).
    pub async fn renew_auth(&self) -> Res<()> {
        if self.fresh() {
            return Ok(());
        }
        let _held = self.auth_lock.lock().await;
        if self.fresh() {
            return Ok(());
        }
        self.sign_in().await.map(|_| ())
    }

    async fn sign_in(&self) -> Res<String> {
        let Some(wallet) = self.wallet.clone() else { return Err(RemoteError::new("没有签名钱包，无法登录 Predict")) };
        let result: Res<String> = async {
            let data = self.call("GET", "/auth/message", None, API_TIMEOUT, false, None).await?;
            let message = data.val("data").map(|d| d.s("message")).unwrap_or_default();
            if message.is_empty() {
                return Err(RemoteError::new(format!("登录消息格式异常（应答字段：{}）", answer_shape(&data))));
            }
            let body = json!({"signer": wallet.maker, "signature": wallet.sign_text(&message), "message": message});
            let answer = self
                .call("POST", "/auth", Some(Rc::new(serde_json::to_vec(&body).unwrap_or_default())), API_TIMEOUT, false, None)
                .await?;
            let token = answer.val("data").map(|d| d.s("token")).unwrap_or_default();
            if token.is_empty() {
                return Err(RemoteError::new(format!("登录未返回 token（应答字段：{}）", answer_shape(&answer))));
            }
            Ok(token)
        }
        .await;
        match result {
            Ok(token) => {
                self.jwt_exp.set(jwt_expiry(&token));
                *self.jwt.borrow_mut() = token.clone();
                self.jwt_at.set(crate::util::now_ms() as f64 / 1000.0);
                self.auth_error.borrow_mut().clear();
                Ok(token)
            }
            Err(error) => {
                *self.auth_error.borrow_mut() = clean_error(&error);
                Err(error)
            }
        }
    }

    // -- the endpoints --
    pub async fn market(&self, market_id: &str, priority: bool) -> Res<Obj> {
        let data = self.call("GET", &format!("/markets/{}", quote(market_id)), None, API_TIMEOUT, priority, None).await?;
        let market = data.get("data").cloned().unwrap_or(data);
        match market {
            Value::Object(m) if !m.is_empty() => Ok(m),
            _ => Err(RemoteError::new("Predict 市场详情格式异常")),
        }
    }

    pub async fn orderbook(&self, market_id: &str) -> Res<(Vec<Level>, Vec<Level>)> {
        let (bids, asks, _) = self.orderbook_stamped(market_id).await?;
        Ok((bids, asks))
    }

    /// ``orderbook`` with Predict's own timestamp on the book (updateTimestampMs, wall ms; 0 when it states none or an
    /// impossible one): how old the book a REST read found is, as the pushes' are timed.
    pub async fn orderbook_stamped(&self, market_id: &str) -> Res<(Vec<Level>, Vec<Level>, i64)> {
        let answer =
            self.call("GET", &format!("/markets/{}/orderbook", quote(market_id)), None, API_TIMEOUT, false, None).await?;
        book_of(answer)
    }

    /// A rule order's last check: before_send of its hash (None while no taker has put its before_send here).
    pub fn order_gate(&self, digest: &str) -> Option<Gate> {
        let hook = self.before_send.borrow().clone()?;
        let digest = digest.to_string();
        Some(Rc::new(move || hook(&digest)))
    }

    /// POST /orders (of the market's protocol) -> the order's id and hash; ``body`` the request's bytes made beforehand,
    /// ``gate`` its last check (a rule order's before_send, the order test's own). A 2xx answer without an order id is no
    /// refusal: the order may be there.
    pub async fn create_order(&self, protocol: Protocol, body: Rc<Vec<u8>>, gate: Option<Gate>) -> Res<Created> {
        self.create(protocol, body, gate, false).await
    }

    /// create_order() for a pre-sent order: through the pre-sent orders' own slots (PRESEND_PARALLEL).
    pub async fn create_presend(&self, protocol: Protocol, body: Rc<Vec<u8>>, gate: Option<Gate>) -> Res<Created> {
        self.create(protocol, body, gate, true).await
    }

    async fn create(&self, protocol: Protocol, body: Rc<Vec<u8>>, gate: Option<Gate>, presend: bool) -> Res<Created> {
        // (no sign-in to be had: the order never left)
        if let Err(e) = self.ensure_auth().await {
            return Err(RemoteError::not_sent(format!("登录 Predict 没成（{}），请求没有发出", clean_error(&e))));
        }
        let trace = Rc::new(crate::http::Trace::default());
        trace.presend.set(presend);
        let path = orders_path(protocol);
        let answer = self.authed_traced("POST", path, Some(body), ORDER_TIMEOUT, true, gate, Some(trace.clone())).await?;
        let shown = || brief_error(&serde_json::to_string(&answer).unwrap_or_default(), 120);
        // (its fields under "data" — or, as remove_orders() and order() take theirs too, at the top when an order's id is there)
        let named = |o: &&Obj| ["orderId", "id", "order_id"].iter().any(|k| o.get(*k).is_some_and(truthy));
        let Some(data) = answer.get("data").and_then(Value::as_object).or_else(|| answer.as_object().filter(named)) else {
            return Err(RemoteError::new(format!("下单应答没有可读的内容（订单可能已被接受，按哈希核对）：{}", shown())));
        };
        let order_id = [data.get("orderId"), data.get("id"), data.get("order_id")]
            .into_iter()
            .flatten()
            .find(|v| truthy(v))
            .map(py_str)
            .unwrap_or_default();
        if order_id.is_empty() {
            return Err(RemoteError::new(format!("下单应答没有订单号：{}", shown())));
        }
        let hash =
            [data.get("orderHash"), data.get("hash")].into_iter().flatten().find(|v| truthy(v)).map(py_str).unwrap_or_default();
        let removal_locked = data.get("removalLockedUntil").filter(|v| truthy(v)).map(py_str).unwrap_or_default();
        Ok(Created {
            order_id,
            hash,
            queued_ms: trace.queued_ms.get(),
            connect_ms: trace.connect_ms.get(),
            wrote_wall: trace.wrote_wall.get(),
            removal_locked,
            limits: trace.limits.borrow().clone(),
        })
    }

    /// An empty order to a protocol's endpoint: never placed — refused as invalid where orders are taken from here (an error
    /// always; control::order_probe reads it).
    pub async fn probe_orders(&self, protocol: Protocol) -> Res<Value> {
        let body = match protocol {
            Protocol::Legacy => json!({"data": {}}),
            Protocol::Predict => json!({}),
        };
        let bytes = Rc::new(serde_json::to_vec(&body).unwrap_or_default());
        self.authed("POST", orders_path(protocol), Some(bytes), API_TIMEOUT, true, None).await
    }

    /// The account's orders of one status on one protocol (GET /orders?status=…: "OPEN", "FILLED", "CANCELLED" …; the second
    /// protocol lists its "OPEN" ones, and as "FILLED" every closed one that filled at least in part), the first page of
    /// ORDERS_PAGE as Predict gives it.
    pub async fn orders_list(&self, protocol: Protocol, status: &str) -> Res<Vec<Obj>> {
        let path = format!("{}?first={ORDERS_PAGE}&status={}", orders_path(protocol), quote(status));
        let answer = self.authed("GET", &path, None, API_TIMEOUT, false, None).await?;
        Ok(answer.arr("data").iter().filter_map(|row| row.as_object().cloned()).collect())
    }

    /// Orders of one protocol withdrawn by their ids: those taken off the book, and those that were not on it any more. An
    /// order in neither list may be on it still — on the second protocol one whose removal the book has not confirmed yet
    /// ("pending"), or that cannot be taken off yet ("rejected"): asked again.
    pub async fn remove_orders(&self, protocol: Protocol, ids: &[String]) -> Res<(Vec<String>, Vec<String>)> {
        let body = match protocol {
            Protocol::Legacy => json!({"data": {"ids": ids}}),
            Protocol::Predict => json!({"ids": ids}),
        };
        let answer = self
            .authed(
                "POST",
                remove_path(protocol),
                Some(Rc::new(serde_json::to_vec(&body).unwrap_or_default())),
                REMOVE_TIMEOUT,
                true,
                None,
            )
            .await?;
        *self.last_remove.borrow_mut() = answer.to_string().chars().take(200).collect();
        let data = answer.get("data").filter(|d| d.is_object()).cloned().unwrap_or(answer);
        let list = |k: &str| data.arr(k).iter().map(py_str).collect::<Vec<_>>();
        Ok((list("removed"), list("noop")))
    }

    /// One order, open or closed, by its hash on its protocol (GET /orders/{hash}); None when Predict knows nothing of it
    /// (404). An answer with no order in it (an empty body, ``{}``) is None only for an order Predict never gave an id to: one
    /// it did is there, and such an answer says nothing of it — an error, read again later (its fills are never closed on it).
    pub async fn order(&self, protocol: Protocol, order_id: &str, hash: &str) -> Res<Option<Obj>> {
        if hash.is_empty() {
            return Ok(None);
        }
        let path = format!("{}/{}", orders_path(protocol), quote(hash));
        let data = match self.authed("GET", &path, None, API_TIMEOUT, false, None).await {
            Ok(d) => d,
            Err(e) if e.status() == 404 => return Ok(None),
            Err(e) => return Err(e),
        };
        let mut row = data.get("data").cloned().unwrap_or(data);
        if let Value::Array(rows) = &row {
            let want = hash.to_lowercase();
            row = rows
                .iter()
                .find(|r| {
                    r.is_object()
                        && (order_hash_of(r) == want
                            || (!order_id.is_empty() && py_str(r.get("id").unwrap_or(&Value::Null)) == order_id))
                })
                .cloned()
                .unwrap_or(Value::Null);
        }
        Ok(match row {
            Value::Object(o) if !o.none("id") || o.t("order") || o.t("status") => Some(o),
            _ if !order_id.is_empty() => {
                return Err(RemoteError::new(format!("查单应答里没有订单 #{order_id} 的内容（不是 404）：过一会儿再查")));
            }
            _ => None,
        })
    }

    /// The match events some orders of one protocol took part in (GET /orders/matches?orderHashes=…, public: the API key
    /// alone), newest first: what each fill was really executed at. At most MATCH_HASHES hashes a read; the pages followed
    /// while Predict names a next one, MATCH_PAGES at the most — the bool says whether more were left unread.
    pub async fn matches(&self, protocol: Protocol, hashes: &[String]) -> Res<(Vec<Value>, bool)> {
        let named: Vec<String> = hashes.iter().filter(|h| !h.is_empty()).take(MATCH_HASHES).map(|h| quote(&h.to_lowercase())).collect();
        if named.is_empty() {
            return Ok((vec![], false));
        }
        let (mut rows, mut after) = (vec![], String::new());
        for _ in 0..MATCH_PAGES {
            let mut path = format!("{}/matches?first=150&orderHashes={}", orders_path(protocol), named.join(","));
            if !after.is_empty() {
                path += &format!("&after={}", quote(&after));
            }
            let mut answer = self.call("GET", &path, None, API_TIMEOUT, false, None).await?;
            let Some(Value::Array(page)) = answer.get_mut("data") else {
                return Err(RemoteError::new("成交记录的应答里没有列表"));
            };
            let page = fees_named(protocol, std::mem::take(page));
            rows.extend(page.iter().cloned());
            after = answer.get("cursor").filter(|c| truthy(c)).map(py_str).unwrap_or_default();
            if after.is_empty() || page.is_empty() {
                return Ok((rows, false));
            }
        }
        Ok((rows, true))
    }

    /// One page of the match events an account took part in on one protocol, as maker or taker (GET
    /// /orders/matches?signerAddress=…, public: the API key alone), executed in (after, before) — newest first —, and the
    /// cursor of the page after it ("": none).
    pub async fn account_matches(
        &self,
        protocol: Protocol,
        address: &str,
        after_ms: i64,
        before_ms: i64,
        cursor: &str,
    ) -> Res<(Vec<Value>, String)> {
        let mut path = format!(
            "{}/matches?first=150&signerAddress={}&executedAfter={after_ms}&executedBefore={before_ms}",
            orders_path(protocol),
            quote(address)
        );
        if !cursor.is_empty() {
            path += &format!("&after={}", quote(cursor));
        }
        let mut answer = self.call("GET", &path, None, API_TIMEOUT, false, None).await?;
        let next = answer.get("cursor").filter(|c| truthy(c)).map(py_str).unwrap_or_default();
        match answer.get_mut("data").map(Value::take) {
            Some(Value::Array(page)) => {
                let next = if page.is_empty() { String::new() } else { next };
                Ok((fees_named(protocol, page), next))
            }
            _ => Err(RemoteError::new("成交记录的应答里没有列表")),
        }
    }

    /// What ``address`` has won in markets resolved before ``before_ms`` and nobody claimed, as Predict lists its positions (GET
    /// /positions/<address>?isResolved=true: the API key alone; the lost ones are not among them).
    pub async fn unclaimed(&self, address: &str, before_ms: i64) -> Res<Unclaimed> {
        let mut out = Unclaimed::default();
        let mut after = String::new();
        for _ in 0..CLAIM_PAGES {
            let mut path = format!("/positions/{}?isResolved=true&first=100", quote(address));
            if !after.is_empty() {
                path += &format!("&after={}", quote(&after));
            }
            let answer = self.call("GET", &path, None, API_TIMEOUT, false, None).await?;
            let Some(page) = answer.get("data").and_then(Value::as_array) else {
                return Err(RemoteError::new("持仓的应答里没有列表"));
            };
            for row in page.iter().filter_map(Value::as_object) {
                let market = row.obj("market").cloned().unwrap_or_default();
                if crate::util::stamp_ms(&market.s("resolvedAt")).is_none_or(|at| at >= before_ms) {
                    continue;
                }
                // (each share pays what its outcome does: 1 USDT when it won)
                let pays = row.obj("outcome").filter(|o| !o.none("payoutPerShare")).map(|o| o.f("payoutPerShare"));
                let usd = match pays {
                    Some(each) => row.s("amount").parse::<u128>().map(|a| a as f64 / crate::wallet::WEI as f64 * each).unwrap_or(0.0),
                    None => row.f("valueUsd"),
                };
                if usd > 0.0 {
                    out.usd += usd;
                    out.markets += 1;
                }
            }
            after = answer.get("cursor").filter(|c| truthy(c)).map(py_str).unwrap_or_default();
            if after.is_empty() || page.is_empty() {
                return Ok(out);
            }
        }
        out.more = true;
        Ok(out)
    }

    /// A window's market by its category (GET /categories/<slug>), then its details unless the category's own market object
    /// carries every field an order needs; the slug put on it, and the protocol its category trades on (other_protocol); None
    /// when the category is not listed (404).
    pub async fn category_market(&self, slug: &str) -> Res<Option<Obj>> {
        let answer = match self.call("GET", &format!("/categories/{}", quote(slug)), None, API_TIMEOUT, false, None).await {
            Ok(a) => a,
            Err(e) if e.status() == 404 => return Ok(None),
            Err(e) => return Err(e),
        };
        let stated = |o: &Value| o.get("protocol").and_then(Value::as_str).map(|p| p.trim().to_uppercase());
        let protocol = answer.get("data").and_then(stated).or_else(|| stated(&answer)).unwrap_or_default();
        let found = predict_markets(&answer);
        let Some(first) = found.first() else { return Ok(None) };
        let first_id = first.s("id");
        if let Some(node) = category_node(&answer) {
            if py_str(node.get("id").unwrap_or(&Value::Null)) == first_id && listing_complete(node) {
                let mut out = node.clone();
                out.insert("categorySlug".into(), json!(slug));
                out.insert("id".into(), json!(first_id));
                out.insert("_from".into(), json!("category"));
                out.insert("_protocol".into(), json!(protocol));
                return Ok(Some(out));
            }
        }
        let mut market = self.market(&first_id, false).await?;
        let id = if market.t("id") { py_str(&market["id"]) } else { first_id };
        market.insert("categorySlug".into(), json!(slug));
        market.insert("id".into(), json!(id));
        market.insert("_from".into(), json!("details"));
        market.insert("_protocol".into(), json!(protocol));
        Ok(Some(market))
    }
}

/// The pages of positions read at the most (100 each).
const CLAIM_PAGES: usize = 20;

/// What an account has won and not claimed: how much (USDT), in how many markets; ``more``: not every page was read.
#[derive(Clone, Debug, Default, PartialEq)]
pub struct Unclaimed {
    pub usd: f64,
    pub markets: usize,
    pub more: bool,
}

/// Match events of the second protocol with each party's fee named as the first's names its own: there it is a bare amount,
/// USDT whichever side it is of (a fee with no type would be taken for shares).
fn fees_named(protocol: Protocol, mut rows: Vec<Value>) -> Vec<Value> {
    if protocol == Protocol::Predict {
        for event in rows.iter_mut().filter_map(Value::as_object_mut) {
            let of = |v: &mut Value| {
                if let Some(fee) = v.get_mut("fee").filter(|f| f.is_string() || f.is_number()) {
                    *fee = json!({"amount": fee.take(), "type": "COLLATERAL"});
                }
            };
            if let Some(taker) = event.get_mut("taker") {
                of(taker);
            }
            if let Some(Value::Array(makers)) = event.get_mut("makers") {
                makers.iter_mut().for_each(of);
            }
        }
    }
    rows
}

/// The protocol a market found by its category (category_market) trades on; None: one unknown to this program — an order of
/// ours would be refused there. (Predict began to list new markets on its second one on 2026-12-17; a category that names
/// none is taken as the first's, as before.)
pub fn protocol_of(market: &Obj) -> Option<Protocol> {
    Protocol::named(market.sv("_protocol"))
}

/// Whether an order was refused because its outcome is not there (the error's name): the market moved to the other protocol
/// since it was found, or it was read wrong — found again by its category before the next order.
pub fn says_moved(code: &str) -> bool {
    matches!(code, "create_order_position_not_found" | "create_order_market_token_not_found")
}

/// Whether a market read again is another one than the ``held`` under the same id: its outcomes' ids are not the same — it
/// moved to the second protocol (its orders are another kind then, and its old ones void), as its category alone says.
pub fn moved(held: &Obj, market: &Obj) -> bool {
    let ids = |m: &Obj| sorted_outcomes(m).iter().map(|o| id_of(o, &TOKEN_FIELDS)).collect::<Vec<_>>();
    let now = ids(market);
    !now.is_empty() && now.iter().all(|id| !id.is_empty()) && now != ids(held)
}

pub fn quote(text: &str) -> String {
    let mut out = String::new();
    for b in text.bytes() {
        if b.is_ascii_alphanumeric() || b"-._~/".contains(&b) {
            out.push(b as char);
        } else {
            out.push_str(&format!("%{b:02X}"));
        }
    }
    out
}

// --- what the answers say -------------------------------------------------------------------------------------------------
/// ``D(str(v))`` of a JSON value: a number by its Python repr, a string as written.
pub fn dec_of(v: &Value) -> Option<Decimal> {
    let text = match v {
        Value::Number(n) => {
            if n.is_f64() {
                crate::util::py_float(n.as_f64()?)
            } else {
                n.to_string()
            }
        }
        Value::String(s) => s.trim().to_string(),
        Value::Bool(b) => (if *b { "1" } else { "0" }).to_string(),
        _ => return None,
    };
    Decimal::from_str(&text).ok().or_else(|| Decimal::from_scientific(&text).ok())
}

/// Predict's answer to a request, parsed — an error unless it is confirmed data (an explicit success=false is a refusal).
fn confirmed(method: &str, path: &str, raw: &[u8]) -> Res<Value> {
    let answer: Value =
        if raw.is_empty() { json!({}) } else { serde_json::from_slice(raw).map_err(|_| RemoteError::new("Predict 接口未返回有效 JSON"))? };
    let ok = match &answer {
        Value::Object(o) => matches!(o.get("success"), None | Some(Value::Bool(true))),
        _ => false,
    };
    if !ok {
        let why = if answer.is_object() { http_error_text(&answer) } else { type_name(&answer).to_string() };
        return Err(RemoteError::new(format!(
            "Predict 应答不是已确认成功的数据（{method} {}）：{why}",
            path.split('?').next().unwrap_or(path)
        )));
    }
    Ok(answer)
}

/// A book as Predict answers it: its bids, its asks and Predict's own time of it (updateTimestampMs; 0: none stated).
fn book_of(answer: Value) -> Res<(Vec<Level>, Vec<Level>, i64)> {
    let data = answer.get("data").cloned().unwrap_or(answer);
    let Some(d) = data.as_object().filter(|d| d.contains_key("bids") || d.contains_key("asks")) else {
        return Err(RemoteError::new("订单簿格式异常"));
    };
    let stamp = d.get("updateTimestampMs").and_then(Value::as_f64).unwrap_or(0.0);
    let stamp = if stamp > 0.0 && stamp <= (crate::util::now_ms() + 60_000) as f64 { stamp as i64 } else { 0 };
    Ok((
        predict_levels(d.get("bids").unwrap_or(&Value::Null), true),
        predict_levels(d.get("asks").unwrap_or(&Value::Null), false),
        stamp,
    ))
}

/// [[price, size], ...] or [{price, size}, ...] -> sorted (price, size), empty levels dropped, PREDICT_DEPTH a side.
pub fn predict_levels(rows: &Value, bids: bool) -> Vec<Level> {
    let mut out: Vec<Level> = vec![];
    for row in rows.as_array().map(Vec::as_slice).unwrap_or(&[]) {
        let (price, size) = match row {
            Value::Array(a) if a.len() >= 2 => (dec_of(&a[0]), dec_of(&a[1])),
            Value::Object(o) => (o.get("price").and_then(dec_of), o.get("size").or_else(|| o.get("quantity")).and_then(dec_of)),
            _ => continue,
        };
        let (Some(price), Some(size)) = (price, size) else { continue };
        if price > Decimal::ZERO && price < Decimal::ONE && size > Decimal::ZERO {
            out.push((price, size));
        }
    }
    if bids {
        out.sort_by(|a, b| b.0.cmp(&a.0));
    } else {
        out.sort_by(|a, b| a.0.cmp(&b.0));
    }
    out.truncate(PREDICT_DEPTH);
    out
}

pub fn predict_markets(data: &Value) -> Vec<Obj> {
    fn walk(node: &Value, depth: usize, found: &mut Vec<Obj>) {
        if depth > 8 {
            return;
        }
        match node {
            Value::Object(o) => {
                if !o.none("id") && (o.has("conditionId") || o.has("question")) && o.has("title") {
                    let title = if o.t("title") { o.s("title") } else { o.s("question") };
                    found.push(crate::obj! {
                        "id" => py_str(&o["id"]), "conditionId" => o.s("conditionId"), "title" => title, "question" => o.s("question")
                    });
                    return;
                }
                for v in o.values() {
                    walk(v, depth + 1, found);
                }
            }
            Value::Array(a) => {
                for v in a {
                    walk(v, depth + 1, found);
                }
            }
            _ => {}
        }
    }
    let mut found = vec![];
    walk(data, 0, &mut found);
    // the last of each id, in the order the first of each was found (a dict comprehension's way)
    let mut out: Vec<Obj> = vec![];
    for m in found {
        let id = m.s("id");
        if let Some(slot) = out.iter_mut().find(|x| x.s("id") == id) {
            *slot = m;
        } else {
            out.push(m);
        }
    }
    out
}

pub fn category_node(answer: &Value) -> Option<&Obj> {
    fn walk(node: &Value, depth: usize) -> Option<&Obj> {
        if depth > 8 {
            return None;
        }
        match node {
            Value::Object(o) => {
                if !o.none("id") && o.has("conditionId") && o.get("outcomes").map(Value::is_array).unwrap_or(false) {
                    return Some(o);
                }
                o.values().find_map(|v| walk(v, depth + 1))
            }
            Value::Array(a) => a.iter().find_map(|v| walk(v, depth + 1)),
            _ => None,
        }
    }
    walk(answer, 0)
}

pub fn listing_complete(node: &Obj) -> bool {
    let outcomes = node.arr("outcomes");
    LISTING_FULL_FIELDS.iter().all(|k| node.has(k))
        && node.get("outcomes").map(Value::is_array).unwrap_or(false)
        && outcomes.len() >= 2
        && outcomes.iter().all(|o| o.is_object() && (o.t("onChainId") || o.t("positionId")) && !o.none("indexSet"))
}

/// The target price (price to beat) a market's details may carry, under whichever name; None when none.
pub fn market_start_price(market: &Obj) -> Option<Decimal> {
    let mut rows: Vec<&Obj> = vec![market];
    for k in ["marketData", "metadata"] {
        if let Some(inner) = market.obj(k) {
            rows.push(inner);
        }
    }
    for row in rows {
        for name in PRICE_FIELDS {
            let Some(value) = row.get(name) else { continue };
            if !truthy(value) {
                continue;
            }
            if let Some(found) = dec_of(value) {
                if found > Decimal::ZERO {
                    return Some(found);
                }
            }
        }
    }
    None
}

fn sorted_outcomes(market: &Obj) -> Vec<&Obj> {
    let mut rows: Vec<&Obj> = market.arr("outcomes").iter().filter_map(Value::as_object).collect();
    rows.sort_by_key(|o| o.i("indexSet"));
    rows
}

#[derive(Clone, Debug, PartialEq)]
pub struct Resolution {
    pub index: Option<usize>,
    pub name: String,
    pub split: bool,
    pub how: &'static str,
}

/// What a market object says it settled on, as a window's result: "up", "down", "split"; None while open or unreadable.
pub fn window_result(market: &Obj) -> Option<&'static str> {
    let res = predict_resolution(market)?;
    if res.split {
        return Some("split");
    }
    let names: Vec<String> = sorted_outcomes(market).iter().map(|o| o.s("name").trim().to_lowercase()).collect();
    let up = if names.len() == 2 { named_up(&names).unwrap_or(0) } else { 0 };
    Some(if res.index? == up { "up" } else { "down" })
}

/// What a market object says it settled on; None while open or unreadable.
pub fn predict_resolution(market: &Obj) -> Option<Resolution> {
    let rows = sorted_outcomes(market);
    let names: Vec<String> = rows.iter().map(|o| o.s("name")).collect();
    let won: Vec<usize> = rows
        .iter()
        .enumerate()
        .filter(|(_, o)| matches!(o.s("status").trim().to_uppercase().as_str(), "WON" | "WIN" | "WINNER"))
        .map(|(i, _)| i)
        .collect();
    if won.len() == 1 {
        return Some(Resolution { index: Some(won[0]), name: names[won[0]].clone(), split: false, how: "outcomes.status" });
    }
    if won.len() == rows.len() && rows.len() == 2 {
        return Some(Resolution { index: None, name: "50/50".into(), split: true, how: "outcomes.status" });
    }
    let mut pays = vec![];
    for o in &rows {
        let value = ["payout", "payoutNumerator", "payoutPerShare"].iter().find_map(|k| match o.get(*k) {
            None | Some(Value::Null) => None,
            Some(Value::String(s)) if s.is_empty() => None,
            Some(v) => Some(v),
        });
        if let Some(v) = value {
            let parsed = match v {
                Value::Number(n) => n.as_f64(),
                Value::String(s) => s.trim().parse::<f64>().ok(),
                Value::Bool(b) => Some(*b as i64 as f64),
                _ => None,
            };
            if let Some(p) = parsed {
                pays.push(p);
            }
        }
    }
    // (an up/down market's two outcomes, each paying a real amount: a market with one outcome listed is no 50/50)
    let real = pays.iter().all(|p| p.is_finite() && *p >= 0.0);
    if rows.len() == 2 && pays.len() == 2 && real && pays.iter().sum::<f64>() > 0.0 {
        let top = pays.iter().copied().fold(f64::NEG_INFINITY, f64::max);
        if pays.iter().all(|p| (p - top).abs() < 1e-9) {
            return Some(Resolution { index: None, name: "50/50".into(), split: true, how: "outcomes.payout" });
        }
        if pays.iter().filter(|p| **p > 0.0).count() == 1 {
            let i = pays.iter().position(|p| *p == top).unwrap_or(0);
            return Some(Resolution { index: Some(i), name: names[i].clone(), split: false, how: "outcomes.payout" });
        }
    }
    let status = market.s("status").to_uppercase();
    if !["RESOLV", "SETTL", "FINAL"].iter().any(|w| status.contains(w)) {
        return None;
    }
    let res =
        ["resolution", "resolvedOutcome", "winningOutcome", "winner"].iter().find_map(|k| market.get(*k).filter(|v| truthy(v)));
    let name = match res {
        Some(Value::Object(r)) => {
            if r.t("name") {
                r.s("name")
            } else {
                r.s("outcome")
            }
        }
        Some(Value::String(s)) => s.clone(),
        _ => String::new(),
    };
    let mut index = None;
    if let Some(Value::Object(r)) = res {
        let set = r.s("indexSet");
        if !set.is_empty() && set.bytes().all(|b| b.is_ascii_digit()) {
            index = rows.iter().position(|o| py_str(o.get("indexSet").unwrap_or(&Value::Null)) == set);
        }
    }
    if index.is_none() && !name.is_empty() {
        index = names.iter().position(|n| n.trim().to_lowercase() == name.trim().to_lowercase());
    }
    let index = index?;
    Some(Resolution { index: Some(index), name: names[index].clone(), split: false, how: "resolution" })
}

/// A market's settings that hold back the orders that take (a speed bump: whatever field names a delay or a speed bump,
/// at any depth), as "speedBump.delayMs=500" — the race is another one where Predict delays the takers.
pub fn delay_fields(market: &Obj) -> Vec<String> {
    fn walk(prefix: &str, value: &Value, depth: usize, named: bool, out: &mut Vec<String>) {
        match value {
            Value::Object(o) if depth < 4 => {
                for (k, v) in o {
                    let path = if prefix.is_empty() { k.clone() } else { format!("{prefix}.{k}") };
                    let low = k.to_ascii_lowercase();
                    walk(&path, v, depth + 1, named || low.contains("delay") || low.contains("speedbump"), out);
                }
            }
            Value::Null | Value::Object(_) | Value::Array(_) => {}
            v if named => out.push(format!("{prefix}={}", py_str(v).chars().take(40).collect::<String>())),
            _ => {}
        }
    }
    let mut out = vec![];
    walk("", &Value::Object(market.clone()), 0, false, &mut out);
    out
}

/// A market's speed bump: how long Predict holds an order that takes before it decides on it (its speedBump.delayMs, ms) —
/// None where the market states none, or states it off.
pub fn speed_bump(market: &Obj) -> Option<i64> {
    let bump = market.get("speedBump")?;
    if bump.get("enabled") == Some(&Value::Bool(false)) {
        return None;
    }
    bump.get("delayMs").filter(|v| v.is_number() || v.is_string()).map(crate::util::as_i64).filter(|ms| *ms > 0)
}

/// The indexSet of the outcome a market settled on, numbered as parse_market numbers its outcomes; None for a split.
pub fn won_index_set(market: &Obj, res: &Resolution) -> Option<i64> {
    let i = res.index?;
    let row = *sorted_outcomes(market).get(i)?;
    Some(if row.t("indexSet") { row.i("indexSet") } else { i as i64 + 1 })
}

#[derive(Clone, Debug, PartialEq)]
pub struct Outcome {
    pub name: String,
    pub index_set: i64,
    pub token: String,
}

/// The names an outcome's id on the chain has gone by: "positionId" since 2026-12-17, "onChainId" before (the same value, to go
/// with /v1).
const TOKEN_FIELDS: [&str; 4] = ["onChainId", "positionId", "tokenId", "token_id"];

fn id_of(outcome: &Obj, names: &[&str]) -> String {
    names.iter().find(|k| outcome.t(k)).map(|k| outcome.s(k)).unwrap_or_default()
}

#[derive(Clone, Debug, PartialEq)]
pub struct MarketInfo {
    pub market_id: String,
    pub outcomes: Vec<Outcome>,
    pub protocol: Protocol,
    pub fee_bps: i64,
    /// the second protocol's fee curve (feeExponent; 1 while none is stated)
    pub fee_exp: i64,
    pub neg_risk: bool,
    pub yield_bearing: bool,
    pub condition_id: String,
    pub status: String,
}

impl MarketInfo {
    /// The exchange (wallet::EXCHANGES) its orders are signed for, and the USDT is to be approved for.
    pub fn exchange(&self) -> &'static str {
        self.protocol.exchange(self.neg_risk, self.yield_bearing)
    }

    /// The most an order that costs ``usd`` at its limit takes of the balance (most_of).
    pub fn most(&self, usd: f64) -> f64 {
        most_of(self.protocol, usd, self.fee_bps)
    }

    /// The same of a share at ``limit``, for the sizes' arithmetic (Taker::clamp).
    pub fn most_a_share(&self, limit: Decimal) -> Decimal {
        match self.protocol {
            Protocol::Legacy => limit,
            Protocol::Predict => limit * (Decimal::ONE + Decimal::new(self.fee_bps.max(0), 4)),
        }
    }
}

/// What a share of ``market`` bought at ``limit`` takes of the balance at the most (MarketInfo::most_a_share), read off the market
/// itself: its limit on the first protocol, the market's other fields left alone.
pub fn most_a_share(market: &Obj, limit: Decimal, default_fee: i64) -> Decimal {
    match protocol_of(market) {
        Some(Protocol::Predict) => parse_market(market, default_fee).most_a_share(limit),
        _ => limit,
    }
}

/// The most a buy that costs ``usd`` at its limit takes of the balance: that — on the second protocol with Predict's fee on
/// top, as much as its order must have at hand (rate × what is spent: no fill's is more, the fee of one at p is rate ×
/// (p(1 − p))^exponent a share).
pub fn most_of(protocol: Protocol, usd: f64, fee_bps: i64) -> f64 {
    match protocol {
        Protocol::Legacy => usd,
        Protocol::Predict => usd * (1.0 + fee_bps.max(0) as f64 / 10_000.0),
    }
}

/// A market's fields as an order needs them. One on a protocol unknown here has no outcome's id: nothing is signed for it.
pub fn parse_market(market: &Obj, default_fee: i64) -> MarketInfo {
    let protocol = protocol_of(market);
    let outcomes = sorted_outcomes(market)
        .iter()
        .enumerate()
        .map(|(i, o)| Outcome {
            name: o.s("name"),
            index_set: if o.t("indexSet") { o.i("indexSet") } else { i as i64 + 1 },
            token: match protocol {
                None => String::new(),
                Some(Protocol::Predict) if o.t("positionId") => o.s("positionId"),
                Some(_) => id_of(o, &TOKEN_FIELDS),
            },
        })
        .collect();
    let fee = market.get("feeRateBps").and_then(|v| match v {
        Value::Number(n) => n.as_i64().or_else(|| n.as_f64().map(|x| x as i64)),
        Value::String(s) => s.trim().parse::<i64>().ok(),
        Value::Bool(b) => Some(*b as i64),
        _ => None,
    });
    let fee = fee.filter(|f| (0..=10_000).contains(f));
    let curve = if market.none("feeExponent") { 1 } else { market.i("feeExponent") };
    MarketInfo {
        market_id: market.s("id"),
        outcomes,
        protocol: protocol.unwrap_or_default(),
        fee_bps: fee.unwrap_or(default_fee),
        fee_exp: if (1..=10).contains(&curve) { curve } else { 1 },
        neg_risk: market.t("isNegRisk"),
        yield_bearing: market.t("isYieldBearing"),
        condition_id: market.s("conditionId"),
        status: market.s("status"),
    }
}

/// The outcome an up/down window's side buys, and a note when it was assumed from the order of the outcomes rather than read
/// from their names.
pub fn outcome_for_side(side: &str, outcomes: &[Outcome]) -> (Option<Outcome>, String) {
    if outcomes.len() != 2 || !outcomes.iter().all(|o| !o.token.is_empty()) {
        return (None, "市场不是两个结果，或缺少结果代币编号".into());
    }
    let names: Vec<String> = outcomes.iter().map(|o| o.name.trim().to_lowercase()).collect();
    let hit = named_up(&names).map(|up| if side == "up" { up } else { 1 - up });
    if let Some(i) = hit {
        return (Some(outcomes[i].clone()), String::new());
    }
    (Some(outcomes[if side == "up" { 0 } else { 1 }].clone()), format!("按结果顺序推定（结果名称：{}）", names.join("、")))
}

/// Which of two outcomes is Up's by their names (lower case, trimmed): the one named Up, or the other of the one named Down;
/// None when the names do not say (neither named, or both the same way).
pub(crate) fn named_up(names: &[String]) -> Option<usize> {
    let ups: Vec<usize> = (0..2).filter(|i| UP_WORDS.contains(&names[*i].as_str())).collect();
    let downs: Vec<usize> = (0..2).filter(|i| DOWN_WORDS.contains(&names[*i].as_str())).collect();
    match (ups.as_slice(), downs.as_slice()) {
        ([up], _) => Some(*up),
        (_, [down]) => Some(1 - down),
        _ => None,
    }
}

/// Whether the market lists its Up outcome first (its book is then quoted for Up, as offered() reads it): the outcome
/// outcome_for_side buys for Up is the first one — "Fall" and "Up", in that order, list Up second.
pub fn book_up_first(market: &Obj) -> bool {
    let names: Vec<String> = sorted_outcomes(market).iter().map(|o| o.s("name").trim().to_lowercase()).collect();
    if names.len() == 2 {
        return named_up(&names).unwrap_or(0) == 0;
    }
    !names.first().is_some_and(|first| DOWN_WORDS.contains(&first.as_str()))
}

pub fn order_hash_of(row: &Value) -> String {
    let inner = row.get("order").filter(|o| o.is_object());
    let pick = inner
        .and_then(|o| o.get("hash"))
        .filter(|v| truthy(v))
        .or_else(|| row.get("hash").filter(|v| truthy(v)))
        .or_else(|| row.get("orderHash").filter(|v| truthy(v)));
    pick.map(py_str).unwrap_or_default().to_lowercase()
}

pub const FILLED_STATUSES: [&str; 4] = ["FILLED", "MATCHED", "COMPLETED", "DONE"];
/// (No "UNKNOWN" here: a status Predict does not name as open or closed is taken as open — followed, withdrawn — unless the
/// order is filled whole.)
pub const FINAL_STATUSES: [&str; 13] = [
    "FILLED",
    "CANCELLED",
    "CANCELED",
    "EXPIRED",
    "INVALIDATED",
    "REJECTED",
    "FAILED",
    "MATCHED",
    "CLOSED",
    "COMPLETED",
    "DONE",
    "SETTLED",
    "RESOLVED",
];
pub const OPEN_STATUSES: [&str; 9] =
    ["OPEN", "PENDING", "ACTIVE", "LIVE", "NEW", "PARTIAL", "PARTIALLY_FILLED", "PARTIALLY FILLED", "RESTING"];

fn is_final_status(s: &str) -> bool {
    FINAL_STATUSES.contains(&s)
}

fn big_int(v: Option<&Value>) -> Option<i128> {
    match v {
        None | Some(Value::Null) => Some(0),
        Some(v) if !truthy(v) => Some(0),
        // (a number written with a fraction — 12.5 — is not one: read below with its fraction kept, not cut to 12)
        Some(Value::Number(n)) => n
            .as_i64()
            .map(i128::from)
            .or_else(|| n.as_u64().map(i128::from))
            .or_else(|| n.as_f64().filter(|x| x.fract() == 0.0).map(|x| x as i128)),
        Some(Value::String(s)) => s.trim().parse::<i128>().ok(),
        Some(other) => Some(as_f64(other) as i128),
    }
}

/// ``ordered × got / amount`` of two wei counts, worked out in decimals: the float nearest to that figure. None where the
/// decimals cannot hold the counts (past 96 bits): the floats' own answer stands then.
fn part_of(ordered: f64, got: i128, amount: i128) -> Option<f64> {
    let count = |n: i128| Decimal::try_from_i128_with_scale(n, 0).ok();
    let (o, g, a) = (f64_dec(ordered), count(got)?, count(amount)?);
    let part = o.checked_mul(g).and_then(|x| x.checked_div(a)).or_else(|| g.checked_div(a).and_then(|x| x.checked_mul(o)))?;
    Some(dec_f64(part))
}

/// (shares filled, status) of an order record: amountFilled / amount of the shares ordered, the status upper-cased. The
/// shares are Predict's figure to the last digit: an order filled whole has the shares ordered, and a part of one is worked
/// out in decimals — in floats 59 × 59e18 / 59e18 is 58.99999999999999 (one whole fill in twenty-five, a part in three,
/// came out a digit off like that, and the export showed it).
pub fn order_fill(row: &Obj, ordered_shares: f64) -> (f64, String) {
    let status = row.s("status").to_uppercase();
    let got_value = if row.t("amountFilled") { row.get("amountFilled") } else { row.get("filled") };
    // (wei counts as Predict writes them: whole numbers, kept as they are for the decimals below)
    let counts = match (big_int(row.get("amount")), big_int(got_value)) {
        (Some(a), Some(g)) => Some((a, g)),
        _ => None,
    };
    let (amount, mut got) = match counts {
        Some((a, g)) => (a as f64, g as f64),
        None => {
            // int(float(...)) of what does not read as an integer — never "NaN" or "inf" (a NaN fill read as the whole order)
            let f = |v: Option<&Value>| -> Option<f64> {
                match v {
                    None | Some(Value::Null) => Some(0.0),
                    Some(v) if !truthy(v) => Some(0.0),
                    Some(Value::Number(n)) => n.as_f64(),
                    Some(Value::String(s)) => s.trim().parse::<f64>().ok(),
                    Some(other) => Some(as_f64(other)),
                }
                .filter(|x| x.is_finite())
            };
            // (the same fields as above — amountFilled, else filled — and their fractions kept: shares written as "12.5")
            match (f(row.get("amount")), f(got_value)) {
                (Some(a), Some(g)) => (a, g),
                _ => return (0.0, status),
            }
        }
    };
    if amount <= 0.0 {
        return (if FILLED_STATUSES.contains(&status.as_str()) { ordered_shares } else { 0.0 }, status);
    }
    if got <= 0.0 && FILLED_STATUSES.contains(&status.as_str()) {
        got = amount;
    }
    let floats = ordered_shares.min(ordered_shares * got / amount);
    if !(ordered_shares > 0.0 && got > 0.0) {
        return (floats, status); // (nothing filled — most of the records read by far —: no decimals worked for it)
    }
    if got >= amount {
        return (ordered_shares, status);
    }
    // (a part of the order, in decimals — taken only where it is the floats' answer but for its last digits: anything else
    // would be the decimals gone wrong, not a better figure)
    let exact = counts
        .and_then(|(a, g)| part_of(ordered_shares, g, a))
        .filter(|x| (x - floats).abs() <= floats.abs() * 1e-12)
        .map(|x| x.min(ordered_shares));
    (exact.unwrap_or(floats), status)
}

pub fn order_final(row: &Obj, ordered_shares: f64) -> bool {
    let status = row.s("status").to_uppercase();
    if OPEN_STATUSES.contains(&status.as_str()) {
        return false;
    }
    if is_final_status(&status) {
        return true;
    }
    let (got, _) = order_fill(row, ordered_shares);
    ordered_shares > 0.0 && got >= ordered_shares - 1e-9
}

/// How many pages of match events one read follows (150 events a page: an order's fills are a handful).
pub const MATCH_PAGES: usize = 4;
/// The order hashes one read of the match events may name (Predict's own limit).
pub const MATCH_HASHES: usize = 25;
/// The orders one read of the account's orders asks for (Predict's largest page).
pub const ORDERS_PAGE: usize = 150;

/// What Predict's match events say of one order's fills.
#[derive(Clone, Copy, Debug, Default, PartialEq)]
pub struct Execution {
    /// the shares the events account for (as bought: before the fee)
    pub shares: f64,
    /// what they cost in USDT: each fill at the price it was executed at
    pub value: f64,
    /// Predict's fee on them taken in shares (a buy's: out of the shares bought) …
    pub fee_shares: f64,
    /// … and taken in USDT (a sell's; on the second protocol a buy's too)
    pub fee_usdt: f64,
    /// the fills counted
    pub fills: usize,
    /// fills of the order that did not read (no amount, no price, a price outside 0..1): the sums are not the whole of it
    pub unread: usize,
}

/// A wei amount — a string of digits, or a whole number written out in digits — in units (÷ 10^18); None for anything else
/// (nothing, a fraction, a sign, an exponent: not an amount as Predict writes one).
pub fn wei_units(v: Option<&Value>) -> Option<f64> {
    let text = match v? {
        Value::String(s) => s.trim().to_string(),
        Value::Number(n) => n.to_string(),
        _ => return None,
    };
    if text.is_empty() || text.len() > 38 || !text.bytes().all(|b| b.is_ascii_digit()) {
        return None;
    }
    let n: u128 = text.parse().ok()?;
    Some(n as f64 / 1e18)
}

/// One order's execution out of match events (PredictApi::matches): its fills summed, as taker — each event's own
/// ``taker`` amount at its price, which is the makers' prices as the taker pays them (a buy under its limit costs what the
/// sellers asked) — and as maker (a resting order taken: at its own price, no fee). An event read twice counts once; the
/// other orders' fills in the same events are not this order's.
pub fn order_execution(rows: &[Value], hash: &str) -> Execution {
    let want = hash.trim().to_lowercase();
    let mut out = Execution::default();
    if want.is_empty() {
        return out;
    }
    let text = |v: Option<&Value>| v.map(py_str).unwrap_or_default();
    let hash_of = |party: &Value| text(party.get("hash")).trim().to_lowercase();
    let mut seen: HashSet<Vec<String>> = HashSet::new();
    for row in rows {
        let Some(event) = row.as_object() else { continue };
        let parties: Vec<&Value> =
            event.get("taker").into_iter().chain(event.arr("makers").iter()).filter(|p| p.is_object() && hash_of(p) == want).collect();
        if parties.is_empty() {
            continue;
        }
        // (the same event from two pages, or named twice by Predict: by its transaction, its time, its taker and its size)
        let taker = event.get("taker");
        let key = vec![
            text(event.get("transactionHash")),
            text(event.get("settlementId")),
            text(event.get("executedAt")),
            taker.map(hash_of).unwrap_or_default(),
            text(event.get("amountFilled")),
            text(event.get("priceExecuted")),
        ];
        if !seen.insert(key) {
            continue;
        }
        for party in parties {
            let (amount, price) = (wei_units(party.get("amount")), wei_units(party.get("price")));
            let (Some(amount), Some(price)) = (amount, price) else {
                out.unread += 1;
                continue;
            };
            if amount <= 0.0 || price <= 0.0 || price > 1.0 {
                out.unread += 1;
                continue;
            }
            out.shares += amount;
            out.value += amount * price;
            out.fills += 1;
            // (no fee named — none, null, an object with no amount: none. One named that does not read is no fee of 0: the
            // execution is short of it, as of a fill that does not read; a bare amount has no type)
            let fee = party.get("fee").filter(|f| !f.is_null());
            let amount = match fee {
                Some(Value::Object(f)) => f.get("amount").filter(|a| !a.is_null()),
                other => other,
            };
            let paid = match amount.map(|a| wei_units(Some(a))) {
                None => 0.0,
                Some(Some(paid)) => paid,
                Some(None) => {
                    out.unread += 1;
                    0.0
                }
            };
            if fee.is_some_and(|f| text(f.get("type")).trim().to_uppercase() == "COLLATERAL") {
                out.fee_usdt += paid;
            } else {
                out.fee_shares += paid;
            }
        }
    }
    out
}

// --- BNB chain (JSON-RPC): the balance, the allowance, the account's owner ---------------------------------------------------
pub struct Chain {
    /// the nodes, and the one asked now: the last that answered well
    pub nodes: Vec<String>,
    pub at: Cell<usize>,
    pub wallet: Rc<Wallet>,
    pub error: RefCell<String>,
    pub transport: Rc<dyn Transport>,
}

pub fn selector(signature: &str) -> [u8; 4] {
    let h = keccak(signature.as_bytes());
    [h[0], h[1], h[2], h[3]]
}

/// A 32-byte big-endian word as u128, saturating (an allowance of 2^256 − 1 is u128::MAX).
pub fn word_u128(bytes: &[u8]) -> u128 {
    if bytes.is_empty() {
        return 0;
    }
    let word = &bytes[..bytes.len().min(32)];
    let (high, low) = if word.len() > 16 { word.split_at(word.len() - 16) } else { (&[][..], word) };
    if high.iter().any(|b| *b != 0) {
        return u128::MAX;
    }
    let mut buf = [0u8; 16];
    buf[16 - low.len()..].copy_from_slice(low);
    u128::from_be_bytes(buf)
}

impl Chain {
    /// ``rpc_url``: one node, or several (commas between them), tried in turn.
    pub fn new(rpc_url: &str, wallet: Rc<Wallet>, transport: Rc<dyn Transport>) -> Chain {
        let nodes: Vec<String> = rpc_url.split([',', ' ']).map(str::trim).filter(|u| !u.is_empty()).map(str::to_string).collect();
        Chain { nodes, at: Cell::new(0), wallet, error: RefCell::new(String::new()), transport }
    }

    /// One question to the chain: to the node that answered last, and to the next ones (RPC_TRIES in all) when it does not.
    pub async fn rpc(&self, method: &str, params: Value) -> Res<Value> {
        let body = json!({"jsonrpc": "2.0", "id": 1, "method": method, "params": params});
        let body = Rc::new(serde_json::to_vec(&body).unwrap_or_default());
        let mut error = RemoteError::new("没有设置链上节点");
        for _ in 0..self.nodes.len().min(RPC_TRIES) {
            let at = self.at.get();
            match self.ask(&self.nodes[at], body.clone()).await {
                Ok(result) => {
                    self.error.borrow_mut().clear();
                    return Ok(result);
                }
                Err(e) => {
                    error = e;
                    self.next_node(at);
                }
            }
        }
        *self.error.borrow_mut() = clean_error(&error);
        Err(error)
    }

    /// Node ``at`` did not answer, or not with what was asked: the one after it from now on (unless another call moved on already).
    fn next_node(&self, at: usize) {
        if self.nodes.len() > 1 && self.at.get() == at {
            self.at.set((at + 1) % self.nodes.len());
            crate::warn!("链上节点第 {} 个没答好，换第 {} 个（共 {} 个）", at + 1, self.at.get() + 1, self.nodes.len());
        }
    }

    async fn ask(&self, node: &str, body: Rc<Vec<u8>>) -> Res<Value> {
        let req = Req {
            url: node.to_string(),
            payload: Some(body),
            timeout: if self.nodes.len() > 1 { RPC_TRY_S } else { RPC_TIMEOUT },
            headers: vec![],
            gate: None,
            trace: None,
        };
        let raw = self.transport.request(req).await?;
        let data: Value = serde_json::from_slice(&raw).map_err(|_| RemoteError::new("RPC 未返回有效 JSON"))?;
        if let Some(err) = data.get("error").filter(|e| truthy(e)) {
            let said = if let Some(m) = err.get("message") { py_str(m) } else { py_str(err) };
            return Err(RemoteError::new(format!("RPC 错误：{}", brief_error(&said, 120))));
        }
        Ok(data.get("result").cloned().unwrap_or(Value::Null))
    }

    /// What a node's answer holds, read by ``read``; one with nothing to be read in it is that node's slip: the next one is
    /// asked from now on.
    async fn told<T>(&self, method: &str, params: Value, read: impl Fn(&Value) -> Res<T>) -> Res<T> {
        let result = self.rpc(method, params).await?;
        let at = self.at.get();
        read(&result).inspect_err(|_| self.next_node(at))
    }

    /// An eth_call's answer as its bytes: a 0x hex string of whole bytes, a 32-byte word at the least — anything else (no
    /// result, a "0x" with nothing in it, odd or bad hex, a short answer) an error: a node's slip is never read as a zero (a
    /// balance or an allowance of nothing, an account nobody controls).
    fn word_bytes(result: &Value) -> Res<Vec<u8>> {
        let Value::String(text) = result else {
            return Err(RemoteError::new(format!("链上节点的应答不是十六进制数据（{}）", type_name(result))));
        };
        let out = hex::decode(text.trim_start_matches("0x"))
            .map_err(|_| RemoteError::new(format!("链上节点的应答不是有效的十六进制：{}", brief_error(text, 40))))?;
        if out.len() < 32 {
            return Err(RemoteError::new(format!("链上节点的应答只有 {} 字节（应有 32）", out.len())));
        }
        Ok(out)
    }

    pub async fn call_uint(&self, to: &str, signature: &str, addresses: &[&str]) -> Res<u128> {
        let mut data = selector(signature).to_vec();
        for a in addresses {
            data.extend_from_slice(&crate::wallet::address_word(a).map_err(RemoteError::new)?);
        }
        let call = json!([{"to": to, "data": format!("0x{}", hex::encode(&data))}, "latest"]);
        self.told("eth_call", call, |result| Ok(word_u128(&Self::word_bytes(result)?))).await
    }

    pub async fn usdt_balance(&self) -> Res<u128> {
        let usdt = self.wallet.address("USDT");
        self.call_uint(usdt, "balanceOf(address)", &[&self.wallet.maker]).await
    }

    pub async fn bnb_balance(&self) -> Res<u128> {
        // (a hex quantity, "0x0" for none: anything else is the node's slip, never a balance)
        let read = |result: &Value| {
            let digits = result.as_str().map(|t| t.trim_start_matches("0x")).unwrap_or("");
            u128::from_str_radix(digits, 16)
                .map_err(|_| RemoteError::new(format!("链上节点的余额应答读不出：{}", brief_error(&result.to_string(), 40))))
        };
        self.told("eth_getBalance", json!([self.wallet.signer, "latest"]), read).await
    }

    pub async fn allowance(&self, spender_key: &str) -> Res<u128> {
        let usdt = self.wallet.address("USDT");
        let spender = self.wallet.address(spender_key);
        self.call_uint(usdt, "allowance(address,address)", &[&self.wallet.maker, spender]).await
    }

    /// The signer the ECDSA validator holds for a Predict account (0x000… when the account is unknown to it).
    pub async fn account_owner(&self, account: &str) -> Res<String> {
        let mut data = selector("ecdsaValidatorStorage(address)").to_vec();
        data.extend_from_slice(&crate::wallet::address_word(account).map_err(RemoteError::new)?);
        let to = self.wallet.address("ECDSA_VALIDATOR");
        let call = json!([{"to": to, "data": format!("0x{}", hex::encode(&data))}, "latest"]);
        // (an account the validator does not know is a whole word of zeros — told apart from an answer with no word in it)
        self.told("eth_call", call, |result| Ok(format!("0x{}", hex::encode(&Self::word_bytes(result)?[12..32])))).await
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn the_book_is_up_s_when_the_up_outcome_bought_is_listed_first() {
        // (listed out of order: sorted by indexSet)
        let market = |first: &str, second: &str| -> Obj {
            serde_json::from_value(json!({"outcomes": [{"name": second, "indexSet": 2, "onChainId": "22"},
                                                       {"name": first, "indexSet": 1, "onChainId": "11"}]}))
            .unwrap()
        };
        let cases = [
            ("Up", "Down", true),
            ("Yes", "No", true),
            ("Down", "Up", false),
            ("Fall", "Up", false),
            ("Rise", "Down", true),
            ("No", "Rise", false),
            ("Rise", "Fall", true),
            ("Up", "Up", true),
        ];
        for (first, second, up_first) in cases {
            let m = market(first, second);
            assert_eq!(book_up_first(&m), up_first, "{first} {second}");
            // (the same rule as the outcome bought for Up)
            let (o, _) = outcome_for_side("up", &parse_market(&m, 0).outcomes);
            assert_eq!(o.unwrap().token == "11", up_first, "{first} {second}");
            let (o, _) = outcome_for_side("down", &parse_market(&m, 0).outcomes);
            assert_eq!(o.unwrap().token == "22", up_first || (first, second) == ("Up", "Up"), "{first} {second}");
        }
        let one: Obj = serde_json::from_value(json!({"outcomes": [{"name": "Down", "indexSet": 1}]})).unwrap();
        assert!(!book_up_first(&one));
    }

    #[test]
    fn a_payout_is_read_for_two_outcomes_paying_real_amounts() {
        let market = |rows: Value| -> Obj { serde_json::from_value(json!({"status": "RESOLVED", "outcomes": rows})).unwrap() };
        let up = |payout: Value| json!({"name": "Up", "indexSet": 1, "payout": payout});
        let down = |payout: Value| json!({"name": "Down", "indexSet": 2, "payout": payout});
        let won = predict_resolution(&market(json!([up(json!("0")), down(json!("1"))]))).unwrap();
        assert_eq!((won.index, won.split, won.how), (Some(1), false, "outcomes.payout"));
        let split = predict_resolution(&market(json!([up(json!(0.5)), down(json!("0.5"))]))).unwrap();
        assert_eq!((split.index, split.split), (None, true));
        // one outcome listed: no 50/50 (nothing else names a result: none)
        assert_eq!(predict_resolution(&market(json!([up(json!("1"))]))), None);
        // amounts that are none: not read — among them ones that would otherwise name a winner (a sum above 0, one paying)
        for bad in [json!("NaN"), json!("inf"), json!("-1")] {
            assert_eq!(predict_resolution(&market(json!([up(bad.clone()), down(json!("1"))]))), None, "{bad}");
        }
        assert_eq!(predict_resolution(&market(json!([up(json!("-1")), down(json!("2"))]))), None);
        assert_eq!(predict_resolution(&market(json!([up(json!("inf")), down(json!("0"))]))), None);
    }

    #[test]
    fn levels_and_parsers() {
        let rows = json!([[0.42, 100], ["0.40", "50.5"], [1.2, 3], [0.3, 0], {"price": 0.45, "size": 7}]);
        let bids = predict_levels(&rows, true);
        assert_eq!(bids.iter().map(|l| l.0.to_string()).collect::<Vec<_>>(), vec!["0.45", "0.42", "0.40"]);
        let m: Obj = serde_json::from_value(json!({"id": 7, "status": "RESOLVED", "outcomes": [
            {"name": "Up", "indexSet": 1, "onChainId": "11", "status": "LOST"}, {"name": "Down", "indexSet": 2, "onChainId": "22", "status": "WON"}]}))
        .unwrap();
        assert_eq!(predict_resolution(&m).unwrap().index, Some(1));
        let info = parse_market(&m, 200);
        assert_eq!(info.market_id, "7");
        assert_eq!(info.fee_bps, 200);
        let (o, note) = outcome_for_side("down", &info.outcomes);
        assert_eq!((o.unwrap().token.as_str(), note.as_str()), ("22", ""));
        let row: Obj = serde_json::from_value(
            json!({"status": "open", "amount": "50000000000000000000", "amountFilled": "25000000000000000000"}),
        )
        .unwrap();
        assert_eq!(order_fill(&row, 50.0), (25.0, "OPEN".to_string()));
        assert!(!order_final(&row, 50.0));
        let row: Obj = serde_json::from_value(json!({"status": "FILLED", "amount": "0"})).unwrap();
        assert_eq!(order_fill(&row, 50.0).0, 50.0);
        // a status Predict does not name as open or closed: open (followed, withdrawn) unless filled whole
        let row: Obj = serde_json::from_value(json!({"status": "UNKNOWN", "amount": "50", "amountFilled": "10"})).unwrap();
        assert!(!order_final(&row, 50.0));
        let row: Obj = serde_json::from_value(json!({"status": "unknown", "amount": "50", "amountFilled": "50"})).unwrap();
        assert!(order_final(&row, 50.0));
        // shares written with fractions: read as they are, from amountFilled or else filled
        let row: Obj = serde_json::from_value(json!({"status": "OPEN", "amount": "20.0", "filled": "12.5"})).unwrap();
        assert_eq!(order_fill(&row, 20.0).0, 12.5);
        let row: Obj = serde_json::from_value(json!({"status": "OPEN", "amount": "0.8", "amountFilled": "0.4"})).unwrap();
        assert_eq!(order_fill(&row, 10.0).0, 5.0);
        // …and written as numbers: the fraction kept too (an integer written as a float — 1.25e19 — still one)
        let row: Obj = serde_json::from_value(json!({"status": "OPEN", "amount": 20, "amountFilled": 12.5})).unwrap();
        assert_eq!(order_fill(&row, 20.0).0, 12.5);
        let row: Obj = serde_json::from_value(json!({"status": "OPEN", "amount": 2.5e19, "filled": 1.25e19})).unwrap();
        assert_eq!(order_fill(&row, 50.0).0, 25.0);
        // a figure that reads as no number — NaN, inf —: not read (as a figure that does not read at all), never as the
        // whole order filled
        for bad in ["NaN", "nan", "inf", "-inf", "infinity"] {
            let row: Obj = serde_json::from_value(json!({"status": "OPEN", "amount": "20.0", "amountFilled": bad})).unwrap();
            assert_eq!(order_fill(&row, 20.0), (0.0, "OPEN".to_string()), "{bad}");
            assert!(!order_final(&row, 20.0), "{bad}");
            let row: Obj = serde_json::from_value(json!({"status": "OPEN", "amount": bad, "amountFilled": "12.5"})).unwrap();
            assert_eq!(order_fill(&row, 20.0).0, 0.0, "{bad}");
            assert!(!order_final(&row, 20.0), "{bad}");
        }
        assert_eq!(word_u128(&[0xff; 32]), u128::MAX);
        assert_eq!(answer_shape(&json!({"success": true, "data": {"b": 1, "a": 2}})), "data,success,data{a,b}");
        let jwt = format!("x.{}.y", base64::engine::general_purpose::URL_SAFE_NO_PAD.encode(br#"{"exp":1790000000}"#));
        assert_eq!(jwt_expiry(&jwt), 1_790_000_000);
    }

    /// The sandbox trial of 12-24: an order of 59 shares, filled whole, was kept — and exported — as 58.99999999999999 (59 ×
    /// 59e18 / 59e18 in floats). A fill is Predict's own figure to the last digit, filled whole or in part.
    #[test]
    fn an_order_s_fill_is_predict_s_figure_to_the_last_digit() {
        // (shares written in decimals → their wei count, as Predict writes it: no float on the way)
        let wei = |shares: &str| (Decimal::from_str(shares).unwrap() * Decimal::from(10u64.pow(18))).normalize().to_string();
        let row = |status: &str, amount: &str, got: &str| -> Obj {
            serde_json::from_value(json!({"status": status, "amount": amount, "amountFilled": got})).unwrap()
        };
        // the floats' own answers, to see the fault is the one met: a hair under for a whole fill, a digit off for a part
        assert_eq!(59.0_f64 * 59e18 / 59e18, 58.99999999999999);
        assert_eq!(102.0_f64 * 29.5e18 / 102e18, 29.499999999999996);
        // filled whole: the shares ordered
        for shares in ["59", "102", "110", "150", "40.7", "264.661", "1309"] {
            let ordered: f64 = shares.parse().unwrap();
            for status in ["FILLED", "OPEN", "CANCELLED"] {
                let r = row(status, &wei(shares), &wei(shares));
                assert_eq!(order_fill(&r, ordered).0, ordered, "{shares} whole, {status}");
            }
            assert!(order_final(&row("SOMETHING", &wei(shares), &wei(shares)), ordered), "{shares} whole is final");
            // …named filled with no count of it: whole too
            assert_eq!(order_fill(&row("FILLED", &wei(shares), "0"), ordered).0, ordered, "{shares} named filled");
            // …and more than whole (never seen): the shares ordered, not more
            assert_eq!(order_fill(&row("OPEN", &wei(shares), &wei("2000")), ordered).0, ordered, "{shares} over");
        }
        // …whole in counts that are no whole numbers as written (read as floats): the shares ordered all the same
        let r = row("OPEN", "5.9e19", "5.9e19");
        assert_eq!(order_fill(&r, 59.0).0, 59.0);
        // filled in part: the part, as its decimals read
        for (ordered, part) in [
            ("102", "29.5"),
            ("1309", "738.7585"),
            ("745.125", "579.133"),
            ("859.97", "597.9335"),
            ("1018", "855.09"),
            ("867.341", "246.842"),
            ("521.16", "88"),
            ("39.2", "5.82"),
            ("300", "264.661"),
            ("150", "129.076"),
            ("60", "9.8193"),
        ] {
            let got = order_fill(&row("OPEN", &wei(ordered), &wei(part)), ordered.parse().unwrap()).0;
            assert_eq!(got, part.parse::<f64>().unwrap(), "{part} of {ordered}");
        }
        // …every count of a sweep of them: 1 to 1500 shares ordered, a part in thousandths
        let mut seed = 20261224_u64;
        let mut next = |below: u64| {
            seed = seed.wrapping_mul(6364136223846793005).wrapping_add(1442695040888963407);
            (seed >> 33) % below
        };
        let mut off = 0;
        for _ in 0..4000 {
            let ordered = 1 + next(1500);
            let thousandths = 1 + next(ordered * 1000 - 1);
            let (text, part) = (ordered.to_string(), format!("{}.{:03}", thousandths / 1000, thousandths % 1000));
            let want: f64 = part.parse().unwrap();
            let got = order_fill(&row("OPEN", &wei(&text), &wei(&part)), ordered as f64).0;
            assert_eq!(got, want, "{part} of {text}");
            assert!(got < ordered as f64);
            off += usize::from(ordered as f64 * (thousandths as f64 * 1e15) / (ordered as f64 * 1e18) != want);
        }
        assert!(off > 400, "the floats alone had {off} of 4000 a digit off"); // (what the sweep is there to catch)
        // counts in another unit than wei: the same part of the shares ordered (the nearest float to 10 / 3)
        assert_eq!(order_fill(&row("OPEN", "50", "10"), 50.0).0, 10.0);
        assert_eq!(order_fill(&row("OPEN", "3", "1"), 10.0).0, 10.0 / 3.0);
        // nothing filled, or nothing ordered: nothing
        assert_eq!(order_fill(&row("OPEN", &wei("59"), "0"), 59.0).0, 0.0);
        assert_eq!(order_fill(&row("OPEN", &wei("59"), &wei("59")), 0.0).0, 0.0);
        // counts the decimals hold, their product with the shares ordered past them: the part of the count first, the same
        // figure (the floats' own: 551.3827504372682)
        let (amount, got) = ("23464247268000000000000000000", "22040513110000000000000000000");
        assert_eq!(order_fill(&row("OPEN", amount, got), 587.0).0, 551.3827504372683);
        assert_ne!(587.0_f64 * 2.204051311e28 / 2.3464247268e28, 551.3827504372683);
        // counts past what the decimals hold (96 bits): the floats' answer, as before
        let (amount, got) = ("1000000000000000000000000000000", "250000000000000000000000000000");
        assert_eq!(order_fill(&row("OPEN", amount, got), 100.0).0, 100.0_f64 * 2.5e29 / 1e30);
    }
}

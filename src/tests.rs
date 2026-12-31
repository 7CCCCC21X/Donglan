//! The rule taker end to end against stand-ins of Predict, the chain and the push connection (no network, no key): a push
//! brings an offer, the order goes out in the same turn, its fills are read, its rest withdrawn, the window settled — and the
//! guards (the cap, the pause, the loss stop, a refusal, a lost answer, a restart, the settings changed on the order's way).
use crate::config::{Config, Env};
use crate::predict::{Chain, PredictApi, Req, Transport};
use crate::rules::held;
use crate::store::Store;
use crate::stream::BookStream;
use crate::taker::{self, Me, Parts, Taker, control, flow, look, orders};
use crate::util::{Obj, Py, RemoteError, Res, day_of};
use crate::wallet::{PREDICT_EXCHANGE, Protocol, Wallet};
use base64::Engine;
use futures_util::future::LocalBoxFuture;
use serde_json::{Value, json};
use std::cell::{Cell, RefCell};
use std::collections::{HashMap, HashSet, VecDeque};
use std::rc::Rc;

mod audit;
mod confirm;
mod early;
mod ledger;
mod missed;
mod opening;
mod pace;
mod review;
mod second;
mod service;
mod spread;
mod timing;

pub const KEY: &str = "0x4c4c4c4c4c4c4c4c4c4c4c4c4c4c4c4c4c4c4c4c4c4c4c4c4c4c4c4c4c4c4c4c";
pub const TOKEN_UP: &str = "1111111111111111111111";
pub const TOKEN_DOWN: &str = "2222222222222222222222";
pub const MID: &str = "77001";

/// 2026-11-18 22:00 UTC = 17:00 EST = 06:00 Beijing: gold's first shut window.
pub fn start() -> i64 {
    crate::util::Date::ymd(2026, 11, 18).0 * crate::util::DAY_MS + 22 * 3_600_000
}

pub fn slug_of(start: i64) -> String {
    format!("xau-updown-15m-{}", start / 1000)
}

pub fn market_of(mid: &str, slug: &str, status: &str) -> Obj {
    let v = json!({"id": mid, "conditionId": format!("0x{}", "ab".repeat(32)), "status": "REGISTERED", "tradingStatus": status,
        "question": "", "title": slug, "feeRateBps": 200, "isNegRisk": false, "isYieldBearing": false, "categorySlug": slug,
        "outcomes": [{"name": "Up", "indexSet": 1, "onChainId": TOKEN_UP}, {"name": "Down", "indexSet": 2, "onChainId": TOKEN_DOWN}]});
    v.as_object().cloned().unwrap_or_default()
}

/// The same market on Predict's second protocol: its outcomes' ids there, one past the other.
pub const POSITION_UP: &str = "906848064663402053215940918584027229085632884270075637995484324021189738496";
pub const POSITION_DOWN: &str = "906848064663402053215940918584027229085632884270075637995484324021189738497";

/// What happens meanwhile, given a request's path.
pub type PathHook = Rc<dyn Fn(&str)>;

/// A request's path as the fake answers it: what follows "/v1" — one of the second protocol's whole ("/v2/…").
fn path_of(url: &str) -> String {
    url.find("/v2/").map(|i| url[i..].to_string()).unwrap_or_else(|| url.split("/v1").nth(1).unwrap_or("").to_string())
}

/// An order request's order, on either protocol.
pub fn order_in(body: &Value) -> &Value {
    if body["data"]["order"].is_object() { &body["data"]["order"] } else { &body["order"] }
}

/// Whether an order of the fake's (a row of ``orders``) is one of the second protocol's.
fn second(row: &Obj) -> bool {
    row.sv("protocol") == "PREDICT"
}

/// A refusal with the name Predict gives it.
pub fn refusal(code: &str) -> RemoteError {
    RemoteError { code: code.into(), ..RemoteError::new(format!("HTTP 400: {code}")) }
}

/// What PredictApi asks of Predict, answered from maps; every request recorded.
#[derive(Default)]
pub struct FakePredict {
    pub markets: RefCell<HashMap<String, Obj>>,
    pub categories: RefCell<HashMap<String, String>>,
    /// the protocol a category names (none: it names none)
    pub protocols: RefCell<HashMap<String, String>>,
    /// GET /positions/<address>?isResolved=true: its rows, ``positions_page`` to a page (0: all on one)
    pub positions: RefCell<HashMap<String, Vec<Value>>>,
    pub positions_page: Cell<usize>,
    pub books: RefCell<HashMap<String, Value>>,
    pub orders: RefCell<HashMap<String, Obj>>,
    pub created: RefCell<Vec<Vec<u8>>>,
    pub removed: RefCell<Vec<String>>,
    pub calls: RefCell<Vec<String>>,
    /// the sign-in's requests that came with a token (Authorization) all the same
    pub bearer_to_auth: Cell<usize>,
    pub create_error: RefCell<Option<RemoteError>>,
    pub fill_on_create: Cell<f64>,
    pub create_delay: Cell<f64>,
    pub empty_order_answer: RefCell<String>,
    pub stream: RefCell<Option<Rc<BookStream>>>,
    pub chain_usdt: Cell<u128>,
    pub chain_allowed: Cell<u128>,
    /// a new connection's TCP + TLS handshake before an order's bytes can go out (s): the order's gate judged after it, as the
    /// real client does
    pub connect_delay: Cell<f64>,
    /// the order taken (it is on the book) and its answer lost on the way back
    pub lose_answer: Cell<bool>,
    /// no connection to be had (refused): an order's request never leaves, as the real client tells it
    pub refuse_connect: Cell<bool>,
    /// the taker's clock, moved on by ``book_ms`` while a REST book read is out
    pub clock: RefCell<Option<Rc<Cell<i64>>>>,
    pub book_ms: Cell<i64>,
    /// the chain's nodes this slow (s) to answer
    pub chain_delay: Cell<f64>,
    /// Predict this slow (s) to answer a market's details (its matching status)
    pub market_delay: Cell<f64>,
    /// … and to answer the requests whose path begins so
    pub slow: RefCell<Vec<(&'static str, f64)>>,
    /// an order's wait for its slot as the rig's own clock has it (ms), in place of the machine's — a busy one holds the test
    /// up for milliseconds between two of its lines; None: as it was measured
    pub queue_ms: Cell<Option<f64>>,
    /// connections asked to be kept ready (PredictApi::prewarm): how often, how many the last time
    pub prewarms: Cell<usize>,
    pub prewarmed: Cell<usize>,
    /// GET /orders/{hash}, one answer each in turn: "" as it stands, "empty" a 200 with no order in it, "timeout" lost, "hang"
    /// not answered for half a minute
    pub order_reads: RefCell<std::collections::VecDeque<&'static str>>,
    /// a cancel answered without naming the ids ("silent": carried out all the same; "ignored": not carried out), naming
    /// them as nothing to do ("noop": filled or gone already), or naming them as withdrawn and not carrying it out ("phantom");
    /// on the second protocol also "pending" and "rejected", so named and not carried out
    pub remove_mode: Cell<&'static str>,
    /// the USDT allowance per exchange (wallet::EXCHANGES key); one not named has ``chain_allowed``
    pub allowed_by: RefCell<HashMap<&'static str, u128>>,
    /// an order taken, then cancelled by Predict at once with nothing filled (its other side the account's own resting order:
    /// self-trade prevention cancels the taker)
    pub stp_cancel: Cell<bool>,
    /// API keys whose every request Predict refuses with a 429 (its budget spent), before anything is done
    pub limited_keys: RefCell<HashSet<String>>,
    /// whatever happens while a 429 is on its way back (the clock past a line, a pause), given the request's path
    pub on_429: RefCell<Option<PathHook>>,
    /// … each saying to come back after this long (s; 0: 30)
    pub retry_after: Cell<u64>,
    /// a cancel naming one of these ids is refused whole (HTTP 400)
    pub bad_ids: RefCell<HashSet<String>>,
    /// API keys Predict does not know (401)
    pub unknown_keys: RefCell<HashSet<String>>,
    /// told of each order's hash as its request lands, before anything is made of it
    pub on_order: RefCell<Option<PathHook>>,
    /// per API key: the rate-limit headers Predict's answers to it carry ("ratelimit-limit: 5000; ratelimit-remaining: …")
    pub key_limits: RefCell<HashMap<String, String>>,
    /// the chain nodes that do not answer (a part of each one's address), the BNB balance's reads that fail, and every node asked
    pub nodes_down: RefCell<HashSet<&'static str>>,
    pub bnb_down: Cell<bool>,
    pub nodes_asked: RefCell<Vec<String>>,
    /// a chain node's slip: this as the result of every eth_call and eth_getBalance ("0x", null, bad hex …)
    pub chain_slip: RefCell<Option<Value>>,
    /// the sign-in refused with this (Predict's auth down a moment)
    pub auth_error: RefCell<Option<String>>,
    /// GET /orders/matches: "" an event for each order named that has fills — the whole of them at ``exec_price``, the
    /// taker's fee in shares at ``match_fee_bps``; "none" no event yet; "half" half of each order's fills; "error" the read
    /// fails
    pub match_mode: Cell<&'static str>,
    /// … one answer each in turn while there are any ("": as it stands), then ``match_mode``
    pub match_script: RefCell<std::collections::VecDeque<&'static str>>,
    /// the price (wei) the fills were executed at; 0: each order's own limit
    pub exec_price: Cell<u128>,
    pub match_fee_bps: Cell<u128>,
    /// the events to answer with instead, as they stand
    pub match_rows: RefCell<Option<Vec<Value>>>,
    /// whole answers to give instead, page by page: the first to a request that names no cursor, then the one after the
    /// page whose ``cursor`` the request names
    pub match_pages: RefCell<Vec<Value>>,
    /// an account's fills (GET /orders/matches?signerAddress=…): its events, given out so many to a page, within the time asked;
    /// those of the second protocol
    pub account_events: RefCell<HashMap<String, Vec<Value>>>,
    pub second_events: RefCell<HashMap<String, Vec<Value>>>,
    pub account_page: Cell<usize>,
    /// each order's limit (its pricePerShare, wei) by its hash
    pub limits: RefCell<HashMap<String, u128>>,
    /// every request takes this long (ms): the taker's clock is moved on by it as the answer comes back
    pub trip_ms: Cell<i64>,
    /// MARKET orders: Predict holds one this long (the speed bump, ms), then matches it or cancels it …
    pub bump_ms: Cell<i64>,
    /// … matching it whole at this price (wei) when that is within the order's own; 0: nothing to match
    pub market_ask: Cell<u128>,
    /// … or never deciding: it stays open (what Predict says a market order never does)
    pub market_rests: Cell<bool>,
    /// … or refusing every one: its matching is not open
    pub market_closed: Cell<bool>,
    /// … and refusing one while another of the account's is held, unless it asks to skip the reserved-balance check
    pub reserve: Cell<bool>,
    /// the wallet's events of its MARKET orders go here, each stamped with the moment it arrives — and there from the first
    /// request answered at that moment or after it (trip()): never ahead of its time
    pub feed: RefCell<Option<Rc<crate::stream::WalletFeed>>>,
    /// … those on their way
    pub coming: RefCell<Vec<(i64, Value)>>,
    /// GET /markets/{id}/orderbook, one answer each in turn while there are any: a book as it stands, or "error" (the read
    /// fails)
    pub book_script: RefCell<std::collections::VecDeque<Value>>,
    /// the requests that fail (HTTP 503): "category", "market" (a market's details), "book", "list" (GET /orders?status=…),
    /// "remove" (a cancel), "remove_hang" (a cancel not answered for half a minute); and "bare_order": an order is answered
    /// with its fields at the top, no "data" around them; "void_order": with an answer that names no order at all
    pub fail: RefCell<HashSet<&'static str>>,
}

/// The fake address in the wallet's events and in a refusal's text: never to be seen in what the operator is told.
pub const FAKE_ADDRESS: &str = "0x8ba1f109551bD432803012645Ac136ddd64DBA72";

/// A moment as Predict writes one ("2026-12-04T13:07:15.312Z").
pub fn iso(ms: i64) -> String {
    let (day, h, mi, sec, _) = crate::util::wall(ms, 0);
    let (y, mo, d) = day.parts();
    format!("{y:04}-{mo:02}-{d:02}T{h:02}:{mi:02}:{sec:02}.{:03}Z", ms.rem_euclid(1000))
}

/// A match event as Predict states one: ``shares`` (wei) of the order ``hash`` bought as the taker at ``price`` (wei) from one
/// maker, the taker's fee taken in shares at ``bps``.
pub fn match_event(hash: &str, shares: u128, price: u128, bps: u128) -> Value {
    // (rate × min(p, 1 − p) a share, taken in shares: ÷ p)
    let fee = if price > 0 { (shares as f64 * bps as f64 / 10_000.0 * price.min(WEI - price) as f64 / price as f64) as u128 } else { 0 };
    let party = |hash: &str, quote: &str, fee: u128| {
        json!({"quoteType": quote, "amount": shares.to_string(), "price": price.to_string(), "signer": "0xsigner", "hash": hash,
               "outcome": {"name": "Up", "indexSet": 1, "onChainId": TOKEN_UP}, "fee": {"amount": fee.to_string(), "type": "SHARES"}})
    };
    json!({"market": {"id": 77001}, "taker": party(hash, "Bid", fee), "makers": [party("0xmaker", "Ask", 0)],
           "amountFilled": shares.to_string(), "priceExecuted": price.to_string(), "transactionHash": format!("0xtx{hash}{shares}"),
           "settlementId": format!("s{hash}{shares}"), "executedAt": "2026-12-04T00:06:46.000Z"})
}

/// A match event as the second protocol states one (tests/vectors/predict-rust.json: one of the test network's): ``shares`` (wei)
/// of the order ``hash`` bought as the taker at ``price``, ``fee`` in USDT (wei) — its market by its id, its outcome by that one's.
pub fn second_event(hash: &str, shares: u128, price: u128, fee: u128) -> Value {
    let party = |hash: &str, position: &str, price: u128, fee: u128| {
        json!({"amount": shares.to_string(), "fee": fee.to_string(), "hash": hash, "positionId": position, "price": price.to_string(),
               "side": "BID", "signer": "0xsigner"})
    };
    json!({"marketId": 77001, "taker": party(hash, POSITION_UP, price, fee), "makers": [party("0xmaker", POSITION_DOWN, WEI - price, 0)],
           "amountFilled": shares.to_string(), "priceExecuted": price.to_string(), "transactionHash": format!("0xtx{hash}{shares}"),
           "settlementId": format!("s{hash}{shares}"), "executedAt": "2026-12-04T00:06:46.000Z"})
}

impl FakePredict {
    pub fn new() -> Rc<FakePredict> {
        let f = FakePredict::default();
        *f.empty_order_answer.borrow_mut() = "HTTP 400: order is invalid".into();
        f.chain_usdt.set(1000 * crate::wallet::WEI);
        f.chain_allowed.set(u128::MAX);
        f.match_fee_bps.set(200);
        f.bump_ms.set(250);
        Rc::new(f)
    }

    fn now(&self) -> i64 {
        self.clock.borrow().as_ref().map(|c| c.get()).unwrap_or(0)
    }

    /// A request's answer on its way back: the taker's clock moved on — and the wallet's events that arrived meanwhile are in
    /// its feed.
    fn trip(&self) {
        if let (Some(clock), true) = (self.clock.borrow().as_ref(), self.trip_ms.get() > 0) {
            clock.set(clock.get() + self.trip_ms.get());
        }
        let now = self.now();
        if let Some(feed) = self.feed.borrow().as_ref() {
            let (mut due, later): (Vec<_>, Vec<_>) = self.coming.borrow_mut().drain(..).partition(|(at, _)| *at <= now);
            *self.coming.borrow_mut() = later;
            due.sort_by_key(|(at, _)| *at);
            feed.events.borrow_mut().extend(due);
        }
    }

    /// The MARKET orders whose speed bump is over, matched or cancelled.
    fn settle(&self) {
        if self.market_rests.get() {
            return;
        }
        let (now, ask) = (self.now(), self.market_ask.get());
        for (hash, row) in self.orders.borrow_mut().iter_mut() {
            if row.sv("strategy") != "MARKET" || row.sv("status") != "OPEN" || now < row.i("placed") + self.bump_ms.get() {
                continue;
            }
            let limit = self.limits.borrow().get(hash).copied().unwrap_or(0);
            if ask > 0 && ask <= limit {
                row.insert("status".into(), json!("FILLED"));
                row.insert("amountFilled".into(), json!(row.s("amount")));
            } else {
                row.insert("status".into(), json!("CANCELLED"));
            }
        }
    }

    /// A MARKET order as Predict treats one: taken, held for the speed bump, then matched or cancelled (settle()); its
    /// events to the wallet's feed.
    fn market_order(&self, data: &Value) -> Res<Vec<u8>> {
        self.settle();
        if self.market_closed.get() {
            return Err(RemoteError {
                code: "create_order_market_orders_disabled".into(),
                ..RemoteError::new("HTTP 400: Market orders are disabled")
            });
        }
        let (now, order) = (self.now(), &data["order"]);
        let held = self.orders.borrow().values().any(|row| row.sv("strategy") == "MARKET" && row.sv("status") == "OPEN");
        if self.reserve.get() && held && data["reservedBalancePolicy"] != crate::wallet::SKIP_RESERVED {
            return Err(RemoteError {
                code: "create_order_insufficient_collateral_balance".into(),
                ..RemoteError::new(format!("HTTP 400: Insufficient collateral for {FAKE_ADDRESS}"))
            });
        }
        let oid = format!("id{}", self.created.borrow().len());
        let hash = order["hash"].as_str().unwrap_or("").to_lowercase();
        let shares: u128 = order["takerAmount"].as_str().unwrap_or("0").parse().unwrap_or(0);
        let limit: u128 = data["pricePerShare"].as_str().unwrap_or("0").parse().unwrap_or(0);
        let mut row = json!({"id": oid, "status": "OPEN", "strategy": "MARKET", "amount": shares.to_string(), "amountFilled": "0",
                             "placed": now, "order": {"hash": hash, "salt": order["salt"]}});
        if data["protocol"] == "PREDICT" {
            row["protocol"] = json!("PREDICT");
        }
        self.orders.borrow_mut().insert(hash.clone(), row.as_object().cloned().unwrap_or_default());
        self.limits.borrow_mut().insert(hash.clone(), limit);
        if self.feed.borrow().is_some() {
            let (bump, ask) = (self.bump_ms.get(), self.market_ask.get());
            let event = |kind: &str, at: i64, more: Value| {
                let mut data = json!({"type": kind, "orderId": oid, "orderHash": hash, "walletAddress": FAKE_ADDRESS, "timestamp": at,
                                      "details": {"marketId": 77001, "quoteType": "BID", "strategyType": "MARKET"}});
                for (k, v) in more.as_object().cloned().unwrap_or_default() {
                    data[k] = v;
                }
                self.coming.borrow_mut().push((at + 8, data)); // (on its way 8 ms)
            };
            event("orderAccepted", now + 1, json!({}));
            if self.market_rests.get() {
            } else if ask > 0 && ask <= limit {
                let fill = json!({"executedPriceWei": ask.to_string(), "executedSizeWei": shares.to_string(),
                                  "executedValueWei": (ask * (shares / 10_000_000_000) / 100_000_000).to_string()});
                event(
                    "orderMarketMatchPlan",
                    now + bump + 1,
                    json!({"amount": shares.to_string(), "amountFilled": "0", "plannedFill": shares.to_string(),
                           "remainderCancelled": "0", "settlementIds": ["s1"]}),
                );
                event("orderTransactionSubmitted", now + bump + 30, json!({"settlementId": "s1", "kind": "PURCHASE", "isMaker": false, "fill": fill}));
                let fee = if data["protocol"] == "PREDICT" {
                    (self.fee_v2(shares, ask).to_string(), "COLLATERAL")
                } else {
                    ((shares / 10_000 * self.match_fee_bps.get() * ask.min(WEI - ask) / ask).to_string(), "SHARES")
                };
                event(
                    "orderTransactionSuccess",
                    now + bump + 2100,
                    json!({"settlementId": "s1", "isMaker": false, "fill": fill, "fee": {"amountWei": fee.0, "type": fee.1}}),
                );
            } else {
                event("orderNotAccepted", now + bump + 1, json!({"reason": "noMarketMatch", "settlementId": null}));
            }
        }
        Self::ok(json!({"orderId": oid, "orderHash": hash, "removalLockedUntil": iso(now + self.bump_ms.get())}))
    }

    pub fn list(&self, mid: &str, slug: &str, status: &str) {
        self.categories.borrow_mut().insert(slug.to_string(), mid.to_string());
        self.markets.borrow_mut().insert(mid.to_string(), market_of(mid, slug, status));
    }

    /// list() on Predict's second protocol: its category names it, its outcomes have ids of their own there (as the test
    /// network lists such a market: tests/vectors/predict-rust.json).
    pub fn list_second(&self, mid: &str, slug: &str, status: &str) {
        self.list(mid, slug, status);
        self.protocols.borrow_mut().insert(slug.to_string(), "PREDICT".into());
        let mut markets = self.markets.borrow_mut();
        let market = markets.get_mut(mid).unwrap();
        let outcome = |name: &str, set: i64, id: &str| json!({"name": name, "indexSet": set, "onChainId": id, "positionId": id, "status": null});
        market.insert("outcomes".into(), json!([outcome("Up", 1, POSITION_UP), outcome("Down", 2, POSITION_DOWN)]));
        for (k, v) in [("makerFeeBps", 0), ("feeExponent", 1), ("decimalPrecision", 2)] {
            market.insert(k.into(), json!(v));
        }
    }

    fn ok(data: Value) -> Res<Vec<u8>> {
        Ok(serde_json::to_vec(&json!({"success": true, "data": data})).unwrap_or_default())
    }

    /// Whether a market listed is on the second protocol, by its category.
    fn on_second(&self, market: &Obj) -> bool {
        self.protocols.borrow().get(market.sv("categorySlug")).is_some_and(|p| p == "PREDICT")
    }

    /// Whether ``id`` is an outcome of a market listed on the protocol (``of_second``).
    fn outcome_there(&self, id: &str, of_second: bool) -> bool {
        self.markets.borrow().values().any(|m| self.on_second(m) == of_second && m.arr("outcomes").iter().any(|o| o.sv("onChainId") == id))
    }

    fn answer(&self, method: &str, path: &str, body: Option<&[u8]>) -> Res<Vec<u8>> {
        self.calls.borrow_mut().push(format!("{method} {path}"));
        let not_found = || Err(RemoteError::new("HTTP 404: not found"));
        if path.starts_with("/v2/") {
            return self.answer_second(method, path, body);
        }
        if let (true, Some(error)) = (path.starts_with("/auth"), self.auth_error.borrow().as_ref()) {
            return Err(RemoteError::new(error.clone()));
        }
        if path == "/auth/message" {
            return Self::ok(json!({"message": "Sign in to predict.fun"}));
        }
        if path == "/auth" {
            let payload = base64::engine::general_purpose::URL_SAFE_NO_PAD.encode(br#"{"exp":4102444800}"#);
            return Self::ok(json!({"token": format!("h.{payload}.s")}));
        }
        if let Some(slug) = path.strip_prefix("/categories/") {
            if self.fail.borrow().contains("category") {
                return Err(RemoteError::new("HTTP 503: categories unavailable"));
            }
            let Some(mid) = self.categories.borrow().get(slug).cloned() else { return not_found() };
            let market = self.markets.borrow().get(&mid).cloned().unwrap_or_default();
            let mut category = json!({"slug": slug, "markets": [market]});
            if let Some(protocol) = self.protocols.borrow().get(slug) {
                category["protocol"] = json!(protocol);
            }
            return Self::ok(category);
        }
        if let Some(rest) = path.strip_prefix("/positions/") {
            if self.fail.borrow().contains("positions") {
                return Err(RemoteError::new("HTTP 503: positions unavailable"));
            }
            let (address, query) = rest.split_once('?').unwrap_or((rest, ""));
            assert!(query.contains("isResolved=true"), "{query}");
            let rows = self.positions.borrow().get(address).cloned().unwrap_or_default();
            let from: usize = query.split("after=").nth(1).and_then(|n| n.parse().ok()).unwrap_or(0);
            let page = if self.positions_page.get() == 0 { rows.len() } else { self.positions_page.get() };
            let upto = (from + page).min(rows.len());
            let cursor = if upto < rows.len() { json!(upto.to_string()) } else { Value::Null };
            return Ok(json!({"success": true, "cursor": cursor, "data": rows[from..upto]}).to_string().into_bytes());
        }
        if let Some(rest) = path.strip_prefix("/markets/") {
            if let Some(mid) = rest.strip_suffix("/orderbook") {
                if let Some(clock) = self.clock.borrow().as_ref() {
                    clock.set(clock.get() + self.book_ms.get()); // (the read took that long)
                }
                if self.fail.borrow().contains("book") {
                    return Err(RemoteError::new("HTTP 503: orderbook unavailable"));
                }
                match self.book_script.borrow_mut().pop_front() {
                    Some(Value::String(_)) => return Err(RemoteError::new("HTTP 503: orderbook unavailable")),
                    Some(scripted) => return Self::ok(scripted),
                    None => {}
                }
                if let Some(b) = self.books.borrow().get(mid) {
                    return Self::ok(b.clone());
                }
                // (Predict's book is the one it last pushed)
                let pushed = self.stream.borrow().as_ref().and_then(|s| s.held(mid));
                let (bids, asks) = pushed.map(|(b, a, _)| ((*b).clone(), (*a).clone())).unwrap_or_default();
                let rows = |levels: &Vec<crate::rules::Level>| -> Vec<Value> {
                    levels.iter().map(|(p, q)| json!([p.to_string(), q.to_string()])).collect()
                };
                return Self::ok(json!({"bids": rows(&bids), "asks": rows(&asks)}));
            }
            if self.fail.borrow().contains("market") {
                return Err(RemoteError::new("HTTP 503: markets unavailable"));
            }
            let Some(m) = self.markets.borrow().get(rest).cloned() else { return not_found() };
            return Self::ok(Value::Object(m));
        }
        if path == "/orders" && method == "POST" {
            let body: Value = serde_json::from_slice(body.unwrap_or(b"{}")).unwrap_or_default();
            if body["data"].as_object().map(|d| d.is_empty()).unwrap_or(true) {
                return Err(RemoteError::new(self.empty_order_answer.borrow().clone()));
            }
            if let Some(error) = self.create_error.borrow_mut().take() {
                return Err(error);
            }
            let order = &body["data"]["order"];
            // (a market that moved to the second protocol: the ids its outcomes had are nobody's any more)
            let moved = self.markets.borrow().values().any(|m| self.on_second(m));
            if moved && !self.outcome_there(order["tokenId"].as_str().unwrap_or(""), false) {
                return Err(refusal("create_order_market_token_not_found"));
            }
            // (as Predict answers an order signed to expire within two minutes of its arrival)
            let expiration: i64 = order["expiration"].as_str().unwrap_or("0").parse().unwrap_or(0);
            if let Some(clock) = self.clock.borrow().as_ref() {
                if expiration * 1000 < clock.get() + 120_000 {
                    return Err(RemoteError::new("HTTP 400: expiry is too soon (minimum 2 minutes from now)"));
                }
            }
            if body["data"]["strategy"] == "MARKET" {
                return self.market_order(&body["data"]);
            }
            let shares: u128 = order["takerAmount"].as_str().unwrap_or("0").parse().unwrap_or(0);
            let filled = ((self.fill_on_create.get() * 1e18) as u128).min(shares);
            let oid = format!("id{}", self.created.borrow().len());
            let hash = order["hash"].as_str().unwrap_or("").to_lowercase();
            let status = if self.stp_cancel.get() {
                "CANCELLED"
            } else if filled >= shares {
                "FILLED"
            } else {
                "OPEN"
            };
            let filled = if self.stp_cancel.get() { 0 } else { filled };
            let row = json!({"id": oid, "status": status, "amount": shares.to_string(),
                             "amountFilled": filled.to_string(), "order": {"hash": hash}});
            self.orders.borrow_mut().insert(hash.clone(), row.as_object().cloned().unwrap_or_default());
            let limit: u128 = body["data"]["pricePerShare"].as_str().unwrap_or("0").parse().unwrap_or(0);
            self.limits.borrow_mut().insert(hash.clone(), limit);
            return Self::ok(json!({"orderId": oid, "orderHash": hash}));
        }
        if path == "/orders/remove" {
            if self.fail.borrow().contains("remove") {
                return Err(RemoteError::new("HTTP 503: remove unavailable"));
            }
            let body: Value = serde_json::from_slice(body.unwrap_or(b"{}")).unwrap_or_default();
            let ids: Vec<String> =
                body["data"]["ids"].as_array().map(|a| a.iter().map(crate::util::py_str).collect()).unwrap_or_default();
            if ids.iter().any(|id| self.bad_ids.borrow().contains(id)) {
                return Err(RemoteError::new("HTTP 400: order id is invalid"));
            }
            self.removed.borrow_mut().extend(ids.clone());
            // (an order of the second protocol is nothing to this endpoint)
            if self.orders.borrow().values().any(|row| second(row) && ids.contains(&row.s("id"))) {
                return Self::ok(json!({"removed": [], "noop": ids}));
            }
            let mode = self.remove_mode.get();
            if mode != "ignored" && mode != "phantom" {
                for row in self.orders.borrow_mut().values_mut() {
                    if ids.contains(&row.s("id")) && row.s("status") == "OPEN" {
                        row.insert("status".into(), json!("CANCELLED"));
                    }
                }
            }
            if mode == "noop" {
                return Self::ok(json!({"removed": [], "noop": ids}));
            }
            if mode == "phantom" {
                return Self::ok(json!({"removed": ids, "noop": []})); // (named as withdrawn, left on the book all the same)
            }
            if !mode.is_empty() {
                return Self::ok(json!({"removed": [], "noop": []}));
            }
            return Self::ok(json!({"removed": ids, "noop": []}));
        }
        if let (Some(query), "GET") = (path.strip_prefix("/orders/matches"), method) {
            let mode = self.match_script.borrow_mut().pop_front().unwrap_or(self.match_mode.get());
            if mode == "error" {
                return Err(RemoteError::new("HTTP 503: matches unavailable"));
            }
            if query.contains("signerAddress=") {
                return self.account_page(query, &self.account_events);
            }
            let pages = self.match_pages.borrow();
            if !pages.is_empty() {
                let after = query.split(['?', '&']).find_map(|part| part.strip_prefix("after=")).unwrap_or("");
                let named = |p: &Value| crate::predict::quote(&crate::util::py_str(&p["cursor"])) == after;
                let at = if after.is_empty() { 0 } else { pages.iter().position(named).map(|i| i + 1).unwrap_or(pages.len()) };
                return Ok(serde_json::to_vec(pages.get(at).unwrap_or(&json!({"success": true, "data": []}))).unwrap_or_default());
            }
            if let Some(rows) = self.match_rows.borrow().as_ref() {
                return Self::ok(json!(rows));
            }
            let named = query.split(['?', '&']).find_map(|part| part.strip_prefix("orderHashes=")).unwrap_or("");
            let mut rows = vec![];
            for hash in named.split(',').map(str::to_lowercase) {
                if let Some((filled, price)) = self.fills_of(&hash, mode, false) {
                    rows.push(match_event(&hash, filled, price, self.match_fee_bps.get()));
                }
            }
            return Self::ok(json!(rows));
        }
        if let (Some(query), "GET") = (path.strip_prefix("/orders?"), method) {
            if self.fail.borrow().contains("list") {
                return Err(RemoteError::new("HTTP 503: orders unavailable"));
            }
            self.settle();
            let status = query.split('&').find_map(|part| part.strip_prefix("status=")).unwrap_or("OPEN");
            let mut rows: Vec<Obj> =
                self.orders.borrow().values().filter(|row| !second(row) && row.sv("status") == status).cloned().collect();
            // (the newest first)
            rows.sort_by_key(|row| std::cmp::Reverse(row.s("id").trim_start_matches("id").parse::<i64>().unwrap_or(0)));
            return Self::ok(json!(rows));
        }
        if let Some(hash) = path.strip_prefix("/orders/") {
            self.settle();
            match self.order_reads.borrow_mut().pop_front().unwrap_or("") {
                "empty" => return Self::ok(json!({})),
                "timeout" => return Err(RemoteError::new("网络错误 (TimeoutError: timed out)")),
                "missing" => return not_found(),
                _ => {}
            }
            let Some(row) = self.orders.borrow().get(&hash.to_lowercase()).filter(|row| !second(row)).cloned() else {
                return not_found();
            };
            return Self::ok(Value::Object(row));
        }
        Err(RemoteError::new(format!("HTTP 404: {path}")))
    }

    /// An account's fills, a page of them, as the query asks.
    fn account_page(&self, query: &str, events: &RefCell<HashMap<String, Vec<Value>>>) -> Res<Vec<u8>> {
        let word = |name: &str| query.split(['?', '&']).find_map(|part| part.strip_prefix(name)).unwrap_or("");
        let (after, before) = (word("executedAfter=").parse::<i64>().unwrap(), word("executedBefore=").parse::<i64>().unwrap());
        let at = |row: &Value| crate::util::stamp_ms(&row.s("executedAt")).unwrap();
        let mut rows = events.borrow().get(word("signerAddress=")).cloned().unwrap_or_default();
        rows.retain(|row| after < at(row) && at(row) < before);
        rows.sort_by_key(|row| std::cmp::Reverse(at(row)));
        let from: usize = word("after=").parse().unwrap_or(0);
        let to = rows.len().min(from + self.account_page.get().max(1));
        let next = if to < rows.len() { json!(to.to_string()) } else { Value::Null };
        Ok(serde_json::to_vec(&json!({"success": true, "cursor": next, "data": rows[from..to]})).unwrap_or_default())
    }

    /// What of an order the match events of its protocol account for now, and at what price (wei): None for one with no fill, of
    /// the other protocol, or no event yet.
    fn fills_of(&self, hash: &str, mode: &str, of_second: bool) -> Option<(u128, u128)> {
        let filled: u128 = self.orders.borrow().get(hash).filter(|row| second(row) == of_second)?.s("amountFilled").parse().unwrap_or(0);
        let filled = if mode == "half" { filled / 2 } else { filled };
        let limit = self.limits.borrow().get(hash).copied().unwrap_or(0);
        let price = if self.exec_price.get() > 0 { self.exec_price.get() } else { limit };
        (filled > 0 && mode != "none").then_some((filled, price))
    }

    /// The second protocol's fee on a fill, in USDT (wei): rate × p(1 − p) × shares.
    fn fee_v2(&self, shares: u128, price: u128) -> u128 {
        (self.match_fee_bps.get() * (price * (WEI - price) / WEI) / 10_000) * (shares / 10_000_000_000) / 100_000_000
    }

    /// An order asked of the second protocol, checked as Predict documents it (its fields and their kinds, its amounts, its
    /// hash and signature, its outcome, its expiry, the exchange's allowance): its hash, its shares, its price, whether it takes.
    fn check_second(&self, body: &Value) -> Res<(String, u128, u128, bool)> {
        let keys = |v: &Value| v.as_object().map(|o| o.keys().cloned().collect::<HashSet<String>>()).unwrap_or_default();
        let named = |names: &str| names.split(' ').map(String::from).collect::<HashSet<String>>();
        let taking = body["timeInForce"] == "IOC";
        let (mut given, mut terms) = (keys(body), named("order price timeInForce selfTradePrevention"));
        if taking {
            given.remove("reservedBalancePolicy");
            terms.extend(named("slippageBps isMinAmountOut"));
        }
        let order = &body["order"];
        let whole = |v: &Value| v.as_str().and_then(|s| s.parse::<u128>().ok());
        let shape = given == terms
            && (taking || body["timeInForce"] == "GTD")
            && body["selfTradePrevention"] == "CANCEL_TAKER"
            && keys(order) == named("salt maker positionId makerAmount takerAmount side expiration builder signature hash")
            && order["builder"].is_null()
            && order["side"] == 0;
        let amounts = (whole(&order["makerAmount"]), whole(&order["takerAmount"]), whole(&body["price"]), whole(&order["salt"]));
        let ((Some(pays), Some(gets), Some(price), Some(salt)), Some(expires), true) = (amounts, order["expiration"].as_i64(), shape) else {
            return Err(refusal("bad_request"));
        };
        let text = |k: &str| order[k].as_str().unwrap_or("").to_string();
        if !self.outcome_there(&text("positionId"), true) {
            return Err(refusal("create_order_position_not_found"));
        }
        let wallet = Wallet::new(KEY, 56, "").unwrap();
        let signed = crate::wallet::build_order(&wallet, PREDICT_EXCHANGE, &text("positionId"), pays, gets, 0, expires, salt as u64);
        let (hash, signature) = wallet.sign_order(&signed).unwrap();
        // (the price × the shares, exactly for an order that rests)
        let worth = (price / 100_000_000) * (gets / 10_000_000_000);
        let now = self.now() / 1000;
        for (wrong, code) in [
            (text("maker") != wallet.maker, "create_order_maker_signer_mismatch"),
            (text("hash") != hash, "create_order_hash_mismatch"),
            (text("signature") != signature, "create_order_contract_invalid_signature"),
            (if taking { pays < worth / 100 * 99 } else { pays != worth }, "create_order_limit_amounts_mismatch"),
            (price % 10_000_000_000_000_000 != 0, "create_order_price_precision_too_high"),
            (pays < WEI, "create_order_min_order_value_not_met"),
            (expires < now + 120, "create_order_expiry_too_soon"),
            (expires > now + 30 * 86_400, "create_order_expiry_too_far"),
            (
                self.allowed_by.borrow().get(PREDICT_EXCHANGE).copied().unwrap_or(self.chain_allowed.get()) < pays,
                "create_order_insufficient_collateral_allowance",
            ),
        ] {
            if wrong {
                return Err(refusal(code));
            }
        }
        Ok((hash, gets, price, taking))
    }

    /// The second protocol's endpoints ("/v2/…"), as Predict documents them: only its own orders are known there.
    fn answer_second(&self, method: &str, path: &str, body: Option<&[u8]>) -> Res<Vec<u8>> {
        let said: Value = serde_json::from_slice(body.unwrap_or(b"{}")).unwrap_or_default();
        assert!(said.get("data").is_none(), "nothing asked there is wrapped: {said}");
        if path == "/v2/orders" && method == "POST" {
            if said.as_object().is_none_or(|o| o.is_empty()) {
                return Err(RemoteError::new(self.empty_order_answer.borrow().clone()));
            }
            if let Some(error) = self.create_error.borrow_mut().take() {
                return Err(error);
            }
            let (hash, shares, price, taking) = self.check_second(&said)?;
            if taking {
                return self.market_order(&json!({"order": said["order"], "pricePerShare": said["price"], "protocol": "PREDICT",
                                                 "reservedBalancePolicy": said["reservedBalancePolicy"]}));
            }
            let (oid, filled) = (format!("id{}", self.created.borrow().len()), ((self.fill_on_create.get() * 1e18) as u128).min(shares));
            let (status, filled) = match (self.stp_cancel.get(), filled >= shares) {
                (true, _) => ("CANCELLED", 0),
                (_, true) => ("FILLED", filled),
                _ => ("OPEN", filled),
            };
            let row = json!({"id": oid, "status": status, "amount": shares.to_string(), "amountFilled": filled.to_string(),
                             "protocol": "PREDICT", "order": {"hash": hash}});
            self.orders.borrow_mut().insert(hash.clone(), row.as_object().cloned().unwrap());
            self.limits.borrow_mut().insert(hash.clone(), price);
            return Self::ok(json!({"orderId": oid, "orderHash": hash}));
        }
        if path == "/v2/orders/remove" {
            if self.fail.borrow().contains("remove") {
                return Err(RemoteError::new("HTTP 503: remove unavailable"));
            }
            assert_eq!(said.as_object().map(|o| o.keys().cloned().collect::<Vec<_>>()), Some(vec!["ids".to_string()]), "{said}");
            let ids: Vec<String> = said.arr("ids").iter().map(crate::util::py_str).collect();
            self.removed.borrow_mut().extend(ids.clone());
            let mode = self.remove_mode.get();
            let (mut removed, mut noop, mut left) = (vec![], vec![], vec![]);
            for id in ids {
                let mut orders = self.orders.borrow_mut();
                match orders.values_mut().find(|row| second(row) && row.sv("id") == id && row.sv("status") == "OPEN") {
                    None => noop.push(id),
                    Some(_) if ["pending", "rejected", "ignored"].contains(&mode) => left.push(id),
                    Some(_) if mode == "noop" => noop.push(id),
                    Some(row) => {
                        row.insert("status".into(), json!("CANCELLED"));
                        removed.push(id);
                    }
                }
            }
            let named = |which: &str| if mode == which { json!(left) } else { json!([]) };
            return Ok(serde_json::to_vec(&json!({"success": true, "removed": removed, "noop": noop, "rejected": named("rejected"),
                                                 "pending": named("pending")}))
            .unwrap_or_default());
        }
        if let (Some(query), "GET") = (path.strip_prefix("/v2/orders/matches"), method) {
            let mode = self.match_script.borrow_mut().pop_front().unwrap_or(self.match_mode.get());
            if mode == "error" {
                return Err(RemoteError::new("HTTP 503: matches unavailable"));
            }
            if query.contains("signerAddress=") {
                return self.account_page(query, &self.second_events);
            }
            let named = query.split(['?', '&']).find_map(|part| part.strip_prefix("orderHashes=")).unwrap_or("");
            assert!(named.split(',').count() <= 25, "{query}");
            let fills = named.split(',').map(str::to_lowercase).filter_map(|hash| {
                self.fills_of(&hash, mode, true).map(|(filled, price)| second_event(&hash, filled, price, self.fee_v2(filled, price)))
            });
            return Self::ok(json!(fills.collect::<Vec<_>>()));
        }
        if let (Some(query), "GET") = (path.strip_prefix("/v2/orders?"), method) {
            if self.fail.borrow().contains("list") {
                return Err(RemoteError::new("HTTP 503: orders unavailable"));
            }
            self.settle();
            // (its open ones that rest, and as "FILLED" the closed ones that filled at least in part: none else is listed)
            let status = query.split('&').find_map(|part| part.strip_prefix("status=")).unwrap_or("OPEN");
            let listed = |row: &Obj| match status {
                "OPEN" => row.sv("status") == "OPEN" && row.sv("strategy") != "MARKET",
                "FILLED" => row.sv("status") != "OPEN" && row.sv("amountFilled") != "0",
                other => panic!("no such list on the second protocol: {other}"),
            };
            let orders = self.orders.borrow();
            let mut rows: Vec<(&String, &Obj)> = orders.iter().filter(|(_, row)| second(row) && listed(row)).collect();
            rows.sort_by_key(|(_, row)| std::cmp::Reverse(row.s("id").trim_start_matches("id").parse::<i64>().unwrap_or(0)));
            return Self::ok(json!(rows.into_iter().map(|(hash, row)| self.second_row(hash, row)).collect::<Vec<_>>()));
        }
        if let Some(hash) = path.strip_prefix("/v2/orders/") {
            self.settle();
            match self.order_reads.borrow_mut().pop_front().unwrap_or("") {
                "empty" => return Self::ok(json!({})),
                "timeout" => return Err(RemoteError::new("网络错误 (TimeoutError: timed out)")),
                "missing" => return Err(RemoteError::new("HTTP 404: not found")),
                _ => {}
            }
            let hash = hash.to_lowercase();
            return match self.orders.borrow().get(&hash).filter(|row| second(row)) {
                Some(row) => Self::ok(self.second_row(&hash, row)),
                None => Err(RemoteError::new("HTTP 404: not_found")),
            };
        }
        Err(RemoteError::new(format!("HTTP 404: {path}")))
    }

    /// An order as the second protocol states one.
    fn second_row(&self, hash: &str, row: &Obj) -> Value {
        let n = |k: &str| row.s(k).parse::<u128>().unwrap_or(0);
        let taking = row.sv("strategy") == "MARKET";
        let reason = match row.sv("status") {
            "CANCELLED" if taking => json!("NO_MARKET_MATCH"),
            "CANCELLED" => json!("USER"),
            "INVALIDATED" => json!("ONCHAIN"),
            _ => Value::Null,
        };
        let limit = self.limits.borrow().get(hash).copied().unwrap_or(0);
        json!({"id": row.s("id"), "hash": hash, "marketId": 77001, "positionId": POSITION_UP, "side": "BID",
               "timeInForce": if taking { "IOC" } else { "GTD" }, "price": limit.to_string(), "amount": row.s("amount"),
               "amountFilled": row.s("amountFilled"), "amountRemaining": (n("amount") - n("amountFilled")).to_string(),
               "status": row.s("status"), "statusReason": reason, "createdAt": iso(self.now()), "updatedAt": iso(self.now()),
               "expiresAt": iso(self.now() + 3_600_000), "removalLockedUntil": null})
    }

    fn rpc(&self, body: &[u8]) -> Res<Vec<u8>> {
        let req: Value = serde_json::from_slice(body).unwrap_or_default();
        let word = |v: u128| format!("0x{:064x}", v);
        let result = match req["method"].as_str().unwrap_or("") {
            "eth_getBalance" if self.bnb_down.get() => json!("0x"),
            "eth_getBalance" => json!(format!("0x{:x}", 100_000_000_000_000_000u128)),
            "eth_call" => {
                let data = req["params"][0]["data"].as_str().unwrap_or("");
                let sel = &data[..data.len().min(10)];
                let balance_of = format!("0x{}", hex::encode(crate::predict::selector("balanceOf(address)")));
                let allowance = format!("0x{}", hex::encode(crate::predict::selector("allowance(address,address)")));
                if sel == balance_of {
                    json!(word(self.chain_usdt.get()))
                } else if sel == allowance {
                    // (owner, spender): the spender's address is the last 20 bytes of the second word
                    let spender = data.get(10 + 64 + 24..10 + 128).unwrap_or("").to_lowercase();
                    let named = crate::wallet::addresses(56)
                        .unwrap()
                        .iter()
                        .find(|(_, a)| a.to_lowercase().ends_with(&spender) && !spender.is_empty())
                        .and_then(|(k, _)| self.allowed_by.borrow().get(k).copied());
                    let a = named.unwrap_or(self.chain_allowed.get());
                    if a == u128::MAX { json!(format!("0x{}", "f".repeat(64))) } else { json!(word(a)) }
                } else {
                    json!(word(0))
                }
            }
            _ => Value::Null,
        };
        let result = self.chain_slip.borrow().clone().unwrap_or(result);
        Ok(serde_json::to_vec(&json!({"jsonrpc": "2.0", "id": 1, "result": result})).unwrap_or_default())
    }
}

impl Transport for FakePredict {
    fn prewarm<'a>(&'a self, _base: &'a str, _within: f64, count: usize) -> LocalBoxFuture<'a, Res<usize>> {
        self.prewarms.set(self.prewarms.get() + 1);
        self.prewarmed.set(count);
        Box::pin(async move { Ok(count) })
    }

    fn request(&self, req: Req) -> LocalBoxFuture<'_, Res<Vec<u8>>> {
        Box::pin(async move {
            if req.url.contains("bsc") || req.url.contains("rpc") {
                self.nodes_asked.borrow_mut().push(req.url.clone());
                if self.nodes_down.borrow().iter().any(|n| req.url.contains(n)) {
                    return Err(RemoteError::new("网络错误 (TimeoutError: timed out)"));
                }
                if self.chain_delay.get() > 0.0 {
                    crate::sync::sleep(self.chain_delay.get()).await;
                }
                return self.rpc(req.payload.as_deref().map(Vec::as_slice).unwrap_or(b"{}"));
            }
            let key = req.headers.iter().find(|(h, _)| h == "x-api-key").map(|(_, v)| v.clone()).unwrap_or_default();
            let limits = self.key_limits.borrow().get(&key).cloned();
            if let Some(limits) = limits {
                // (as the network layer keeps an answer's rate-limit headers: for the host, and for the request's own trace)
                crate::http::http().net.borrow_mut().entry("api.predict.fun".into()).or_default().limits = limits.clone();
                if let Some(t) = &req.trace {
                    *t.limits.borrow_mut() = limits;
                }
            }
            if self.limited_keys.borrow().contains(&key) {
                let meanwhile = self.on_429.borrow().clone();
                if let Some(meanwhile) = meanwhile {
                    meanwhile(&path_of(&req.url));
                }
                let wait = if self.retry_after.get() > 0 { self.retry_after.get() } else { 30 };
                return Err(RemoteError::retry("HTTP 429: Rate limit exceeded", wait)); // (refused before anything is done)
            }
            if self.unknown_keys.borrow().contains(&key) {
                return Err(RemoteError::new("HTTP 401: Invalid API key"));
            }
            let path = path_of(&req.url);
            let method = if req.payload.is_some() { "POST" } else { "GET" };
            if path.starts_with("/auth") && req.headers.iter().any(|(h, _)| h.eq_ignore_ascii_case("authorization")) {
                self.bearer_to_auth.set(self.bearer_to_auth.get() + 1);
            }
            if method == "POST" && (path == "/orders" || path == "/v2/orders") {
                let raw = req.payload.as_deref().map(Vec::as_slice).unwrap_or(b"{}");
                if raw != br#"{"data":{}}"# && raw != b"{}" {
                    if self.refuse_connect.get() {
                        return Err(RemoteError::no_connection(
                            "连接没建立（网络错误 (ConnectionRefusedError: Connection refused)），请求没有发出",
                        ));
                    }
                    if self.connect_delay.get() > 0.0 {
                        crate::sync::sleep(self.connect_delay.get()).await;
                        if let Some(gate) = &req.gate {
                            let why = gate();
                            if !why.is_empty() {
                                return Err(RemoteError::not_sent(why)); // (nothing of it written)
                            }
                        }
                    }
                    if let Some(t) = &req.trace {
                        if let Some(waited) = self.queue_ms.get() {
                            t.queued_ms.set(waited);
                        }
                        // (as the real client tells it: a handshake when one was waited for, the bytes out as they land)
                        if self.connect_delay.get() > 0.0 {
                            t.connect_ms.set(Some(self.connect_delay.get() * 1000.0));
                        }
                        t.wrote_wall.set(crate::util::now_ms());
                    }
                    self.created.borrow_mut().push(req.payload.as_deref().cloned().unwrap_or_default()); // (as the request lands)
                    let told = self.on_order.borrow().clone();
                    if let Some(told) = told {
                        let body: Value = serde_json::from_slice(raw).unwrap_or_default();
                        told(order_in(&body)["hash"].as_str().unwrap_or(""));
                    }
                    if self.create_delay.get() > 0.0 {
                        crate::sync::sleep(self.create_delay.get()).await;
                    }
                    if self.lose_answer.get() {
                        let _ = self.answer(method, &path, Some(raw));
                        self.trip();
                        return Err(RemoteError::new("网络错误 (TimeoutError: timed out)"));
                    }
                }
            }
            if method == "GET" && path.starts_with("/markets/") && !path.ends_with("/orderbook") && self.market_delay.get() > 0.0 {
                crate::sync::sleep(self.market_delay.get()).await; // (answered as it stands once the wait is over)
            }
            let slow = self.slow.borrow().iter().find(|(part, _)| path.starts_with(part)).map(|(_, s)| *s);
            if let Some(seconds) = slow {
                crate::sync::sleep(seconds).await;
            }
            let hung = method == "GET"
                && (path.starts_with("/orders/0x") || path.starts_with("/v2/orders/0x"))
                && self.order_reads.borrow().front() == Some(&"hang")
                && self.order_reads.borrow_mut().pop_front().is_some();
            if hung || (path.ends_with("/orders/remove") && self.fail.borrow().contains("remove_hang")) {
                crate::sync::sleep(30.0).await;
            }
            let answer = self.answer(method, &path, req.payload.as_deref().map(Vec::as_slice));
            self.trip(); // (the answer on its way back)
            if method == "POST" && (path == "/orders" || path == "/v2/orders") && self.fail.borrow().contains("void_order") {
                // (an order's answer that names no order: no "data", no id at the top)
                return answer.map(|_| br#"{"success":true}"#.to_vec());
            }
            if method == "POST" && (path == "/orders" || path == "/v2/orders") && self.fail.borrow().contains("bare_order") {
                // (an order's answer with its fields at the top, no "data" around them)
                return answer.map(|raw| {
                    let whole: Value = serde_json::from_slice(&raw).unwrap_or_default();
                    serde_json::to_vec(&whole["data"]).unwrap_or_default()
                });
            }
            answer
        })
    }
}

pub struct Rig {
    pub me: Me,
    pub api: Rc<FakePredict>,
    pub stream: Rc<BookStream>,
    pub clock: Rc<Cell<i64>>,
}

pub fn env_of(pairs: &[(&str, &str)]) -> Env {
    let mut base: Env = [
        ("RULE_TAKER", "on"),
        ("PREDICT_API_KEY", "k"),
        ("PREDICT_PRIVATE_KEY", KEY),
        ("STATUS_PORT", "0"),
        ("RULE_FAST_HOURS", "off"),
        ("RULE_LEAD_MINUTES", "0"),
        ("RULE_INDEX_HOLD_S", "0"),
        // (recorded only by default, on the break's windows beside the others: its own tests put it on)
        ("RULE_GOLD_START", "off"),
    ]
    .iter()
    .map(|(k, v)| (k.to_string(), v.to_string()))
    .collect();
    for (k, v) in pairs {
        base.insert(k.to_string(), v.to_string());
    }
    base
}

pub fn rig_with(clock_ms: i64, store: Store, api: Rc<FakePredict>, pairs: &[(&str, &str)]) -> Rig {
    rig_full(clock_ms, store, api, pairs, None)
}

pub fn rig_full(
    clock_ms: i64,
    store: Store,
    api: Rc<FakePredict>,
    pairs: &[(&str, &str)],
    index: Option<Rc<crate::index::IndexFeed>>,
) -> Rig {
    let config = Config::from_env(&env_of(pairs)).unwrap();
    let wallet = Rc::new(Wallet::new(KEY, 56, "").unwrap());
    let transport: Rc<dyn Transport> = api.clone();
    let predict = Rc::new(
        PredictApi::new("https://api.predict.fun/v1", "k", Some(wallet.clone()), 0.0, transport.clone())
            .with_spares(&config.api_spares),
    );
    let chain = Rc::new(Chain::new("https://bsc-rpc.test/", wallet.clone(), transport));
    let stream = Rc::new(BookStream::new("", 1));
    stream.fake_alive.set(Some(true));
    *api.stream.borrow_mut() = Some(stream.clone());
    let clock = Rc::new(Cell::new(clock_ms));
    *api.clock.borrow_mut() = Some(clock.clone());
    let t = Taker::new(Parts {
        config,
        store,
        api: Some(predict),
        wallet: Some(wallet),
        chain: Some(Some(chain)),
        stream: Some(stream.clone()),
        index,
        telegram: None,
        clock: Some(clock.clone()),
        base_env: None,
    })
    .unwrap();
    let me = taker::install(t);
    {
        let mut t = me.borrow_mut();
        t.ready_error.clear();
        t.usdt = Some(api.chain_usdt.get());
        t.balance_asked_ms = clock_ms - 60_000; // (the balance read a minute before the test begins)
        t.running = true;
    }
    Rig { me, api, stream, clock }
}

pub fn rig(clock_ms: i64, pairs: &[(&str, &str)]) -> Rig {
    rig_with(clock_ms, Store::memory(), FakePredict::new(), pairs)
}

pub fn run<F: std::future::Future>(f: F) -> F::Output {
    let rt = tokio::runtime::Builder::new_current_thread().enable_all().build().unwrap();
    tokio::task::LocalSet::new().block_on(&rt, f)
}

/// A pushed frame's data: asks / bids as [[price, size], ...] (the book quoted for Up).
pub fn book(asks: &[(&str, &str)], bids: &[(&str, &str)]) -> Value {
    let now = crate::util::now_ms();
    json!({"version": now, "updateTimestampMs": now - 5, "asks": asks.iter().map(|(p, q)| json!([p, q])).collect::<Vec<_>>(),
           "bids": bids.iter().map(|(p, q)| json!([p, q])).collect::<Vec<_>>()})
}

impl Taker {
    /// presend_fate(), the event come this instant.
    pub fn presend_event(&mut self, data: &Value, now: i64) {
        self.presend_fate(data, crate::util::now_ms(), now);
    }
}

impl Rig {
    /// The plan made and the window's market found (its first look).
    pub async fn found(&self) {
        {
            let mut t = self.me.borrow_mut();
            let now = t.now();
            t.plan(now);
            t.planned_ms = now;
        }
        self.api.list(MID, &slug_of(start()), "OPEN");
        flow::turn(&self.me).await;
        let t = self.me.borrow();
        let w = t.track.get(&slug_of(start())).expect("the window is followed").borrow();
        assert!(w.market.is_some(), "{}", w.word);
    }

    /// found(), the window's market on Predict's second protocol.
    pub async fn found_second(&self) {
        {
            let mut t = self.me.borrow_mut();
            let now = t.now();
            t.plan(now);
            t.planned_ms = now;
        }
        self.api.list_second(MID, &slug_of(start()), "OPEN");
        flow::turn(&self.me).await;
        let t = self.me.borrow();
        let w = t.track.get(&slug_of(start())).expect("the window is followed").borrow();
        assert!(w.market.is_some(), "{}", w.word);
    }

    pub fn push(&self, mid: &str, data: Value) {
        self.stream.take(mid, &data);
    }

    pub async fn sends(&self) {
        let pending: Vec<_> = std::mem::take(&mut self.me.borrow_mut().sends);
        for task in pending {
            let _ = task.await;
        }
    }

    pub fn created(&self) -> Vec<Value> {
        self.api.created.borrow().iter().map(|raw| serde_json::from_slice(raw).unwrap_or_default()).collect()
    }

    pub fn taker_amount(&self, i: usize) -> u128 {
        order_in(&self.created()[i])["takerAmount"].as_str().unwrap().parse().unwrap()
    }

    pub fn order(&self, i: usize) -> Obj {
        let t = self.me.borrow();
        let rec = t.record(&slug_of(start()), Some("on")).expect("a record");
        crate::rules::orders(rec).nth(i).cloned().expect("an order")
    }

    pub fn word(&self) -> String {
        self.me.borrow().track.get(&slug_of(start())).map(|w| w.borrow().word.clone()).unwrap_or_default()
    }

    pub fn advance(&self, ms: i64) {
        self.clock.set(self.clock.get() + ms);
    }
}

const WEI: u128 = crate::wallet::WEI;

#[test]
fn push_places_the_whole_window_at_once() {
    run(async {
        let r = rig(start() - 3_600_000, &[]);
        r.found().await;
        assert!(r.stream.wanted.borrow().contains(MID));
        assert!(r.created().is_empty());
        // an offer of 100 Up at 55¢ (the rule's 58¢): bought in the push's own turn — the window's 50 shares, at 58¢
        r.push(MID, book(&[("0.55", "100")], &[]));
        assert_eq!(r.created().len(), 1, "{}", r.word());
        let body = &r.created()[0]["data"];
        assert_eq!(body["strategy"], "LIMIT");
        assert_eq!(body["pricePerShare"], (58 * 10u128.pow(16)).to_string());
        assert_eq!(r.taker_amount(0), 50 * WEI);
        assert_eq!(body["order"]["makerAmount"], (29 * WEI).to_string());
        assert_eq!(body["order"]["tokenId"], TOKEN_UP);
        assert_eq!(body["order"]["expiration"], (start() / 1000 - taker::EXPIRY_BEFORE_S).to_string());
        r.sends().await;
        let o = r.order(0);
        assert_eq!(o.state(), "open");
        assert_eq!(o.s("hash"), body["order"]["hash"].as_str().unwrap().to_lowercase());
        assert!(o.is_true("fresh"));
        assert!(r.word().contains("已下单"), "{}", r.word());
        // the signature is the wallet's over the order's hash
        let hash = hex::decode(body["order"]["hash"].as_str().unwrap().trim_start_matches("0x")).unwrap();
        let sig = hex::decode(body["order"]["signature"].as_str().unwrap().trim_start_matches("0x")).unwrap();
        let rs = k256::ecdsa::Signature::from_slice(&sig[..64]).unwrap();
        let recid = k256::ecdsa::RecoveryId::from_byte(sig[64] - 27).unwrap();
        let key = k256::ecdsa::VerifyingKey::recover_from_prehash(&hash, &rs, recid).unwrap();
        let point = key.to_encoded_point(false);
        let addr = &crate::wallet::keccak(&point.as_bytes()[1..])[12..];
        let mut a = [0u8; 20];
        a.copy_from_slice(addr);
        assert_eq!(crate::wallet::checksum(&a), r.me.borrow().wallet.as_ref().unwrap().signer);
    });
}

#[test]
fn small_offer_is_bought_as_shown_and_a_second_order_beside_it() {
    run(async {
        let r = rig(start() - 3_600_000, &[]);
        r.found().await;
        r.api.create_delay.set(0.05); // the first order's answer still on its way...
        r.push(MID, book(&[("0.57", "8")], &[]));
        assert_eq!(r.taker_amount(0), 8 * WEI);
        r.push(MID, book(&[("0.57", "8"), ("0.58", "30")], &[])); // ...when more is posted: ordered beside it
        crate::sync::sleep(0.01).await;
        assert_eq!(r.created().len(), 2, "{}", r.word());
        // 38 offered, 8 of them the first order's: 30 fresh — at least 20 and a quarter of the 42 the window may still buy: all 42
        assert_eq!(r.taker_amount(1), 42 * WEI);
        assert_ne!(r.created()[0]["data"]["order"]["salt"], r.created()[1]["data"]["order"]["salt"]);
        r.sends().await;
        assert_eq!(held(r.me.borrow().record(&slug_of(start()), Some("on")).unwrap()), 50.0);
    });
}

#[test]
fn follow_reads_fills_withdraws_and_ends() {
    run(async {
        let r = rig(start() - 3_600_000, &[]);
        r.found().await;
        r.api.fill_on_create.set(30.0);
        r.push(MID, book(&[("0.55", "100")], &[]));
        r.sends().await;
        r.advance(taker::FILL_READ_MS);
        orders::follow(&r.me).await;
        assert_eq!(r.order(0).f("filled"), 30.0);
        assert_eq!(r.order(0).state(), "cancelling");
        assert_eq!(*r.api.removed.borrow(), vec!["id1".to_string()]);
        r.advance(1_000);
        orders::follow(&r.me).await;
        assert_eq!(r.order(0).state(), "closing"); // off the book: final only a minute on (a late fill)
        r.advance(taker::LATE_FILL_MS);
        orders::follow(&r.me).await;
        assert_eq!(r.order(0).state(), "final");
        // settled on Predict's result: Up won
        r.api.markets.borrow_mut().get_mut(MID).unwrap()["outcomes"][0]["status"] = json!("WON");
        r.clock.set(start() + 15 * 60_000 + taker::SETTLE_AFTER_MS);
        orders::settle(&r.me).await;
        let t = r.me.borrow();
        let rec = t.record(&slug_of(start()), Some("on")).unwrap();
        assert_eq!(rec.s("result"), "up");
        let fee = 0.02 * 0.42 / 0.58;
        assert!((rec.f("pnl") - (30.0 * (1.0 - fee) - 30.0 * 0.58)).abs() < 1e-6, "{}", rec.f("pnl"));
    });
}

#[test]
fn day_cap_counts_every_window() {
    run(async {
        let r = rig(start() - 3_600_000, &[("RULE_MAX_DAY_USD", "40")]);
        r.found().await;
        r.push(MID, book(&[("0.55", "100")], &[]));
        r.sends().await;
        // $40 a day at 58¢: the first window takes 50 ($29)
        assert_eq!(r.taker_amount(0), 50 * WEI);
        let second = start() + 15 * 60_000;
        r.api.list("77002", &slug_of(second), "OPEN");
        r.advance((taker::PROBE_SLOW_S * 1000.0) as i64 + 1); // (its listing looked for again)
        flow::turn(&r.me).await;
        r.push("77002", book(&[("0.55", "100")], &[]));
        r.sends().await;
        assert_eq!(r.taker_amount(1), 18 * WEI); // $11 left → 18 shares
    });
}

#[test]
fn the_day_s_cap_is_judged_again_as_the_order_goes_out() {
    run(async {
        // an order that just fits the cap goes out ($29 of $29)
        let r = rig(start() - 3_600_000, &[("RULE_MAX_DAY_USD", "29")]);
        r.found().await;
        r.api.connect_delay.set(0.05); // (the order's bytes go out once its connection is up)
        r.push(MID, book(&[("0.55", "100")], &[]));
        r.sends().await;
        assert_eq!((r.created().len(), r.taker_amount(0)), (1, 50 * WEI), "{:?}", r.order(0));
        let r = rig(start() - 3_600_000, &[("RULE_MAX_DAY_USD", "40")]);
        r.found().await;
        r.api.connect_delay.set(0.05);
        r.push(MID, book(&[("0.55", "100")], &[]));
        assert_eq!(r.order(0).f("shares"), 50.0); // ($29 of the day's $40)
        // on its way, another window's $20 on the day's record: the order would pass the cap — not sent
        {
            let mut t = r.me.borrow_mut();
            let now = t.now();
            let other = start() + 15 * 60_000;
            let rec = json!({"slug": slug_of(other), "mode": "on", "start_ms": other, "orders": [
                {"hash": format!("0x{}", "ef".repeat(32)), "state": "final", "shares": 40.0, "limit": 0.5, "filled": 40.0,
                 "avg": 0.5, "at": now}]});
            t.save(rec.as_object().cloned().unwrap());
        }
        r.sends().await;
        assert!(r.created().is_empty(), "the order went out past the day's cap");
        let o = r.order(0);
        assert_eq!(o.state(), "not_sent");
        assert!(o.s("error").contains("今天要花 $49.00，超过每天上限 $40"), "{}", o.s("error"));
    });
}

#[test]
fn balance_caps_the_order() {
    run(async {
        let r = rig(start() - 3_600_000, &[]);
        r.me.borrow_mut().usdt = Some(10 * WEI); // $10: 17 shares at 58¢
        r.found().await;
        r.push(MID, book(&[("0.55", "100")], &[]));
        assert_eq!(r.taker_amount(0), 17 * WEI);
        r.sends().await;
    });
}

#[test]
fn nothing_while_paused_or_stopped_for_the_day() {
    run(async {
        let r = rig(start() - 3_600_000, &[("RULE_MAX_DAILY_LOSS_USD", "20")]);
        r.found().await;
        control::control(&r.me, "pause", "test").await;
        r.push(MID, book(&[("0.55", "100")], &[]));
        assert!(r.created().is_empty());
        assert!(r.word().contains("暂停"), "{}", r.word());
        control::control(&r.me, "resume", "").await;
        // a settled loss of $25 today: the loss stop holds every new order
        {
            let mut t = r.me.borrow_mut();
            let day = t.now();
            let rec = json!({"slug": "old", "mode": "on", "rule": "gold_shut", "side": "up", "pnl": -25.0, "orders": [],
                             "settled_day": day_of(day), "start_ms": day});
            t.recs.insert("old".into(), rec.as_object().cloned().unwrap());
        }
        r.push(MID, book(&[("0.54", "100")], &[]));
        assert!(r.created().is_empty());
        assert!(r.me.borrow().block(0.0, None).contains("停机线"));
        // /resume moves the line: from the P&L now, another $20
        let reply = control::control(&r.me, "resume", "").await;
        assert!(reply.contains("停机线移到"), "{reply}");
        assert_eq!(r.me.borrow().block(0.0, None), "");
    });
}

#[test]
fn refusal_pauses_the_window_and_counts() {
    run(async {
        let r = rig(start() - 3_600_000, &[]);
        r.found().await;
        *r.api.create_error.borrow_mut() = Some(RemoteError::new("HTTP 400: order value too small"));
        r.push(MID, book(&[("0.55", "100")], &[]));
        r.sends().await;
        assert_eq!(r.order(0).state(), "rejected");
        let look_ms = r.me.borrow().track.get(&slug_of(start())).unwrap().borrow().look_ms;
        assert!(look_ms > r.clock.get()); // not again for half a minute
        r.push(MID, book(&[("0.54", "100")], &[]));
        assert_eq!(r.created().len(), 1);
    });
}

#[test]
fn lost_answer_is_found_by_hash_never_sent_again() {
    run(async {
        let r = rig(start() - 3_600_000, &[]);
        r.found().await;
        *r.api.create_error.borrow_mut() = Some(RemoteError::new("网络错误 (TimeoutError)"));
        r.push(MID, book(&[("0.55", "100")], &[]));
        r.sends().await;
        let o = r.order(0);
        assert_eq!(o.state(), "unknown");
        // the window holds: its 50 shares are counted whole while the order may exist
        r.push(MID, book(&[("0.54", "100")], &[]));
        assert_eq!(r.created().len(), 1);
        // Predict did take it (the answer was lost on the way): found by its hash
        let row =
            json!({"id": "x9", "status": "FILLED", "amount": (50 * WEI).to_string(), "amountFilled": (50 * WEI).to_string()});
        r.api.orders.borrow_mut().insert(o.s("hash"), row.as_object().cloned().unwrap());
        r.advance(taker::UNKNOWN_EVERY_MS);
        orders::follow(&r.me).await;
        let o = r.order(0);
        assert_eq!((o.s("id").as_str(), o.state(), o.f("filled")), ("x9", "final", 50.0));
    });
}

#[test]
fn conflict_not_found_frees_the_window() {
    // (a 409, and a refusal Predict names a duplicate: the same)
    let duplicate = RemoteError { code: "create_order_duplicate_order".into(), ..RemoteError::new("HTTP 400: Bad request") };
    for error in [RemoteError::new("HTTP 409: Conflict"), duplicate] {
        run(async move {
            let r = rig(start() - 3_600_000, &[]);
            r.found().await;
            *r.api.create_error.borrow_mut() = Some(error);
            r.push(MID, book(&[("0.55", "100")], &[]));
            r.sends().await;
            let o = r.order(0);
            assert_eq!((o.state(), o.t("conflict")), ("unknown", true));
            r.api.orders.borrow_mut().remove(&o.s("hash"));
            let key = crate::rules::rid(&slug_of(start()), "on");
            for _ in 0..=taker::CONFLICT_MISSES {
                r.advance(taker::CONFLICT_GRACE_MS / taker::CONFLICT_MISSES + 1);
                r.me.borrow_mut().order_mut(&key, &o.s("hash")).unwrap().insert("next_ms".into(), json!(0));
                orders::follow(&r.me).await;
            }
            assert_eq!(r.order(0).state(), "not_found");
            assert_eq!(held(r.me.borrow().record(&slug_of(start()), Some("on")).unwrap()), 0.0);
        });
    }
}

#[test]
fn an_answer_is_taken_as_a_refusal_only_when_it_is_one() {
    use look::{Placed, answered_duplicate, sent_or_not};
    let named = |msg: &str, code: &str| RemoteError { code: code.into(), ..RemoteError::new(msg) };
    for (error, placed, duplicate) in [
        (named("HTTP 400: Order value too small", ""), Placed::Refused, false),
        // words that say a thing is not there: a refusal, never a duplicate
        (named("HTTP 400: Market no longer exists", ""), Placed::Refused, false),
        (named("HTTP 400: Market doesn't exist", ""), Placed::Refused, false),
        (named("HTTP 404: Market does not exist", ""), Placed::Refused, false),
        (named("HTTP 400: Bad request", "market_not_found"), Placed::Refused, false),
        // the order there already, by its words or by Predict's name for the refusal
        (named("HTTP 400: Order already exists", ""), Placed::Maybe, true),
        (named("HTTP 400: Order exists", ""), Placed::Maybe, true),
        (named("HTTP 400: Duplicate order", ""), Placed::Maybe, true),
        (named("HTTP 400: Bad request", "create_order_duplicate_order"), Placed::Maybe, true),
        (named("HTTP 400: Bad request", "order-already-exists"), Placed::Maybe, true),
        (named("HTTP 409: Conflict", ""), Placed::Maybe, true),
        // a gateway's timeout or a client gone: the request may have reached Predict — looked for by its hash
        (named("HTTP 408: Request Timeout", ""), Placed::Maybe, false),
        (named("HTTP 499: Client Closed Request", ""), Placed::Maybe, false),
        (named("HTTP 503: x", ""), Placed::Maybe, false),
        (RemoteError::new("网络错误 (TimeoutError: timed out)"), Placed::Maybe, false),
        (named("HTTP 429: x", ""), Placed::NotSent, false),
        (RemoteError::not_sent("x"), Placed::NotSent, false),
        (RemoteError::rejected("签名不对"), Placed::Refused, false),
    ] {
        assert_eq!((sent_or_not(&error), answered_duplicate(&error)), (placed, duplicate), "{}", error.msg);
    }
}

#[test]
fn settings_changed_on_the_way_hold_the_order() {
    run(async {
        let r = rig(start() - 3_600_000, &[]);
        r.found().await;
        let me = Rc::downgrade(&r.me);
        let api = r.me.borrow().api.clone();
        *api.pre_send.borrow_mut() = Some(Rc::new(move || {
            // switched while the request waited for its slot
            if let Some(me) = me.upgrade() {
                let mut t = me.borrow_mut();
                let s = t.settings.with_mode("paper");
                t.configure(s);
            }
        }));
        r.push(MID, book(&[("0.55", "100")], &[]));
        r.sends().await;
        assert_eq!(r.order(0).state(), "not_sent");
        assert!(r.created().is_empty());
    });
}

#[test]
fn matching_not_open_waits_then_buys_the_moment_it_opens() {
    run(async {
        let r = rig(start() - 3_600_000, &[]);
        {
            let mut t = r.me.borrow_mut();
            let now = t.now();
            t.plan(now);
            t.planned_ms = now;
        }
        r.api.list(MID, &slug_of(start()), "MATCHING_NOT_ENABLED");
        flow::turn(&r.me).await;
        r.push(MID, book(&[("0.55", "100")], &[]));
        assert!(r.created().is_empty());
        assert!(r.word().contains("等撮合开启"), "{}", r.word());
        r.api.markets.borrow_mut().get_mut(MID).unwrap().insert("tradingStatus".into(), json!("OPEN"));
        crate::sync::sleep(0.4).await; // the rush's next read of the status sees it open, and the look buys
        assert_eq!(r.created().len(), 1, "{}", r.word());
        assert!(r.order(0).has("open_wait"));
        r.sends().await;
    });
}

#[test]
fn a_slow_status_read_never_holds_up_the_window_s_next_push() {
    run(async {
        let r = rig(start() - 3_600_000, &[]);
        {
            let mut t = r.me.borrow_mut();
            let now = t.now();
            t.plan(now);
            t.planned_ms = now;
        }
        r.api.list(MID, &slug_of(start()), "MATCHING_NOT_ENABLED");
        flow::turn(&r.me).await;
        r.api.market_delay.set(0.5); // (Predict slow to answer a market's status)
        r.advance((taker::OFFER_STATUS_S * 1000.0) as i64 + 1_000); // (its status due to be read again)
        let v0 = crate::util::now_ms();
        let mut first = book(&[("0.55", "100")], &[]);
        first["version"] = json!(v0);
        r.push(MID, first);
        assert!(r.word().contains("等撮合开启") && r.word().contains("100 份"), "{}", r.word());
        // a second push while the status read is out: looked at at once, not after the read
        let mut second = book(&[("0.55", "40")], &[]);
        second["version"] = json!(v0 + 1);
        r.push(MID, second);
        assert!(r.word().contains("40 份"), "{}", r.word());
        // open by the time Predict answers: the window nudged, the order out
        r.api.markets.borrow_mut().get_mut(MID).unwrap().insert("tradingStatus".into(), json!("OPEN"));
        crate::sync::sleep(0.8).await;
        assert_eq!(r.created().len(), 1, "{}", r.word());
        r.sends().await;
    });
}

#[test]
fn an_order_never_signs_in_on_its_way_while_the_token_is_good() {
    run(async {
        let r = rig(start() - 3_600_000, &[]);
        r.found().await;
        let api = r.me.borrow().api.clone();
        api.ensure_auth().await.unwrap();
        let signins = || r.api.calls.borrow().iter().filter(|c| *c == "GET /auth/message").count();
        let before = signins();
        // the token with 200 s left: due for renewal (the readiness loop's), still good for an order
        api.jwt_exp.set(crate::util::now_ms() / 1000 + 200);
        assert!(!api.fresh() && api.usable());
        r.push(MID, book(&[("0.55", "100")], &[]));
        r.sends().await;
        assert_eq!(r.created().len(), 1, "{}", r.word());
        assert_eq!(signins(), before, "signed in on the order's way");
        // the readiness loop: renewed ahead, off the order's way
        flow::prepare(&r.me).await;
        assert_eq!(signins(), before + 1);
        assert!(api.fresh());
        // a token nearly out (20 s left): a request signs in first, as before
        api.jwt_exp.set(crate::util::now_ms() / 1000 + 20);
        assert!(!api.usable());
        api.ensure_auth().await.unwrap();
        assert_eq!(signins(), before + 2);
        // (and a token run out: the sign-ins never carried the one they replace)
        api.jwt_exp.set(crate::util::now_ms() / 1000 - 600);
        api.ensure_auth().await.unwrap();
        assert_eq!((signins(), r.api.bearer_to_auth.get()), (before + 3, 0));
        // (an order still carries the token it signed in for)
        assert!(api.headers_for(0).iter().any(|(h, v)| h == "Authorization" && v.starts_with("Bearer ")));
    });
}

#[test]
fn out_of_the_busy_stretches_a_connection_is_kept_ready_while_a_window_may_buy() {
    run(async {
        // an hour before the start (no per-second hours, no makers' moment): matching open, the rule's price set — a window
        // that may buy at any moment: a just-opened connection parked, no request over it
        let r = rig(start() - 3_600_000, &[]);
        r.found().await;
        let now = r.me.borrow().now();
        assert_eq!(r.me.borrow().busy_in(now).map(|ms| ms > 0), Some(true), "not a busy stretch");
        let reads = r.api.calls.borrow().len();
        flow::keep_warm(&r.me, now);
        settle_tasks().await;
        assert_eq!(r.api.prewarms.get(), 1);
        assert_eq!(r.api.calls.borrow().len(), reads, "no request for it: nothing of the key's budget");
        // paused: no order may go out, no connection kept for one
        r.me.borrow_mut().paused = "测试暂停".into();
        assert!(!r.me.borrow().block(0.0, None).is_empty());
        flow::keep_warm(&r.me, now);
        settle_tasks().await;
        assert_eq!(r.api.prewarms.get(), 1);
    });
    run(async {
        // matching not open yet: no order can go out — no connection kept for one
        let r = rig(start() - 3_600_000, &[]);
        {
            let mut t = r.me.borrow_mut();
            let now = t.now();
            t.plan(now);
            t.planned_ms = now;
        }
        r.api.list(MID, &slug_of(start()), "MATCHING_NOT_ENABLED");
        flow::turn(&r.me).await;
        r.api.prewarms.set(0);
        let now = r.me.borrow().now();
        flow::keep_warm(&r.me, now);
        settle_tasks().await;
        assert_eq!(r.api.prewarms.get(), 0);
    });
    run(async {
        // in a busy stretch (ten minutes before the start): the book read keeps the connection used, as before
        let r = rig(start() - 600_000, &[]);
        r.found().await;
        r.api.prewarms.set(0);
        let now = r.me.borrow().now();
        assert_eq!(r.me.borrow().busy_in(now), Some(0));
        flow::keep_warm(&r.me, now);
        settle_tasks().await;
        assert_eq!(r.api.prewarms.get(), 0);
    });
}

#[test]
fn a_price_changed_since_is_judged_on_what_was_there() {
    // three past windows watched at 60¢; the price is 73¢ now: the offers counted at 60¢ said to be at 60¢, and how many the
    // lowest offer seen would have done at 73¢
    let r = rig(start() - 3_600_000, &[("RULE_GOLD_SHUT_CENTS", "73")]);
    let mut t = r.me.borrow_mut();
    let now = t.now();
    for (i, (best, offer)) in [(0.58, 30.0), (0.70, 0.0), (0.76, 0.0)].iter().enumerate() {
        let at = now - (i as i64 + 1) * crate::util::DAY_MS;
        let key = format!("xau-updown-15m-{}", at / 1000);
        let rec = json!({"slug": key, "rule": "gold_shut", "mode": "on", "start_ms": at, "end_ms": at + 900_000, "orders": [],
            "seen": {"start_ms": at, "cents": 60, "best": best, "offer_max": offer, "offer_ms": if *offer > 0.0 { at - 60_000 } else { 0 }}});
        t.recs.insert(key, rec.as_object().cloned().unwrap());
    }
    let text = t.status();
    assert!(
        text.contains("近 30 天看了 3 场，1 场有 ≤60¢（当时的规则价）的卖单（平均 30 份），按现在的 ≤73¢ 算有 2 场，最低卖价中位 70¢"),
        "{text}"
    );
    // the price unchanged: said as before
    t.settings = crate::config::RuleSettings::parse(&env_of(&[("RULE_GOLD_SHUT_CENTS", "60")]), None).unwrap().into();
    let text = t.status();
    assert!(text.contains("近 30 天看了 3 场，1 场有 ≤60¢ 的卖单（平均 30 份），最低卖价中位 70¢"), "{text}");
}

#[test]
fn the_push_with_no_market_to_watch_stands_by_and_says_so() {
    use std::collections::BTreeSet;
    let r = rig(start() - 3_600_000, &[]);
    r.stream.fake_alive.set(Some(false));
    *r.stream.conns[0].error.borrow_mut() = "连接结束".into();
    let said = |r: &Rig| {
        let t = r.me.borrow();
        let text = t.status();
        let head = text.lines().find(|l| l.starts_with("规则吃单 ")).unwrap_or_default();
        (head.split('｜').find(|p| p.starts_with("推送 ")).unwrap_or_default().to_string(), t.state()["stream"]["wanted"].clone())
    };
    // no market watched: no connection, by design — standing by, said as such (an old error is no news then)
    r.stream.want(&BTreeSet::new());
    assert_eq!(said(&r), ("推送 待命（现在没有要盯的市场，下一场的市场出来后自动连上）".to_string(), json!(0)));
    // a market watched and no connection: a fault, with its reason
    r.stream.want(&BTreeSet::from(["m1".to_string()]));
    assert_eq!(said(&r), ("推送 未连接（连接结束）".to_string(), json!(1)));
    r.stream.fake_alive.set(Some(true));
    assert_eq!(said(&r).0, "推送 已连接");
}

#[test]
fn presigned_order_is_the_one_sent() {
    run(async {
        let r = rig(start() - 3_600_000, &[("RULE_FAST_HOURS", "00:00-24:00")]);
        r.found().await;
        {
            let mut t = r.me.borrow_mut();
            let now = t.now();
            let _ = t.pace(now);
            assert!(t.fast);
            look::presign(&mut t, now);
            assert_eq!(t.presigned, 1);
        }
        r.push(MID, book(&[("0.55", "100")], &[]));
        r.sends().await;
        assert_eq!(r.me.borrow().presign_hits, 1);
        assert!(r.order(0).is_true("presigned"));
    });
}

#[test]
fn journal_recovers_an_order_the_store_never_got() {
    run(async {
        let dir = std::env::temp_dir().join(format!("ruletaker-journal-{}-{}", std::process::id(), crate::util::now_ms()));
        let path = dir.join("t.sqlite3").to_string_lossy().to_string();
        let api = FakePredict::new();
        let r = rig_with(start() - 3_600_000, Store::open(&path).unwrap(), api.clone(), &[]);
        r.found().await;
        r.push(MID, book(&[("0.55", "100")], &[]));
        r.sends().await;
        let o = r.order(0);
        let journal = r.me.borrow().journal_path();
        let lines: Vec<Value> = std::fs::read_to_string(&journal)
            .unwrap()
            .lines()
            .filter(|l| !l.trim().is_empty())
            .map(|l| serde_json::from_str(l).unwrap())
            .collect();
        assert_eq!(lines[0]["order"]["hash"], o.s("hash"));
        // the store lost the record (a crash before its writer got to it): the journal brings the order back as unknown
        assert!(r.me.borrow().store.flush(10.0));
        let mut store = Store::open(&path).unwrap();
        let keys: Vec<String> = store.take_prefix("rule:").into_iter().map(|(k, _)| k).collect();
        store.delete_keys(&keys);
        assert!(store.flush(10.0));
        drop(store);
        let again = rig_with(start() - 3_600_000, Store::open(&path).unwrap(), api, &[]);
        let t = again.me.borrow();
        let rec = t.record(&slug_of(start()), Some("on")).expect("brought back");
        let back = crate::rules::orders(rec).next().unwrap();
        assert_eq!((back.s("hash"), back.state()), (o.s("hash"), "unknown"));
        drop(t);
        let _ = std::fs::remove_dir_all(dir);
    });
}

#[test]
fn paper_records_once_and_sends_nothing() {
    run(async {
        let r = rig(start() - 3_600_000, &[("RULE_TAKER", "paper")]);
        r.found().await;
        r.push(MID, book(&[("0.55", "20"), ("0.57", "40")], &[]));
        r.push(MID, book(&[("0.55", "25"), ("0.57", "40")], &[]));
        assert!(r.created().is_empty());
        let t = r.me.borrow();
        let rec = t.record(&slug_of(start()), Some("paper")).unwrap();
        let ords: Vec<&Obj> = crate::rules::orders(rec).collect();
        assert_eq!(ords.len(), 1);
        assert_eq!(ords[0].f("filled"), 50.0);
        assert!((ords[0].f("avg") - (0.55 * 20.0 + 0.57 * 30.0) / 50.0).abs() < 1e-9);
    });
}

#[test]
fn nothing_in_the_last_seconds_before_the_start() {
    run(async {
        let r = rig(start() - 3_600_000, &[]);
        r.found().await;
        r.clock.set(start() - taker::STOP_MS + 1);
        r.push(MID, book(&[("0.55", "100")], &[]));
        assert!(r.created().is_empty());
    });
}

#[test]
fn withdraw_all_on_pause() {
    run(async {
        let r = rig(start() - 3_600_000, &[]);
        r.found().await;
        r.push(MID, book(&[("0.55", "100")], &[]));
        r.sends().await;
        let reply = control::control(&r.me, "pause", "test").await;
        assert!(reply.contains("已请求撤回"), "{reply}");
        assert_eq!(*r.api.removed.borrow(), vec!["id1".to_string()]);
    });
}

#[test]
fn a_pause_withdraws_an_order_a_crash_left_on_its_way() {
    run(async {
        let r = rig(start() - 3_600_000, &[]);
        r.found().await;
        r.push(MID, book(&[("0.55", "100")], &[]));
        r.sends().await;
        // its record as a process gone before the answer left it: "placing", no id — and on its way no more
        let key = crate::rules::rid(&slug_of(start()), "on");
        let hash = r.order(0).s("hash");
        {
            let mut t = r.me.borrow_mut();
            assert!(!t.sending.contains_key(&hash));
            let o = t.order_mut(&key, &hash).unwrap();
            o.insert("state".into(), json!("placing"));
            o.remove("id");
        }
        let reply = control::control(&r.me, "pause", "test").await;
        assert!(reply.contains("已请求撤回") && !reply.contains("还在发送途中"), "{reply}");
        assert_eq!(*r.api.removed.borrow(), vec!["id1".to_string()]);
        assert_eq!((r.order(0).s("id").as_str(), r.order(0).state()), ("id1", "cancelling"));
    });
}

#[test]
fn nothing_is_made_once_the_service_is_stopping() {
    run(async {
        let r = rig(start() - 3_600_000, &[]);
        r.found().await;
        r.me.borrow().stop.set();
        assert_eq!(r.me.borrow().block(0.0, None), "服务正在停止，不再发单");
        r.push(MID, book(&[("0.55", "100")], &[]));
        r.sends().await;
        assert!(r.created().is_empty());
        let t = r.me.borrow();
        assert!(t.record(&slug_of(start()), Some("on")).is_none_or(|rec| crate::rules::orders(rec).next().is_none()));
    });
}

#[test]
fn status_text_and_state() {
    run(async {
        let r = rig(start() - 3_600_000, &[]);
        r.found().await;
        r.push(MID, book(&[("0.55", "100")], &[]));
        r.sends().await;
        let text = r.me.borrow().status();
        assert!(text.contains("规则吃单"), "{text}");
        assert!(text.contains("真实吃单"), "{text}");
        assert!(text.contains("黄金休市 4 档 买涨 ≤58¢"), "{text}");
        assert!(text.contains("抢单记录"), "{text}");
        let state = r.me.borrow().state();
        assert_eq!(state["mode"], "on");
        assert_eq!(state["rules"].as_array().unwrap().len(), 10);
        assert!(state.get("settings").is_none()); // (read apart, when settings_epoch moves: not every 3 s)
        let view = r.me.borrow().settings_view();
        assert_eq!(view.as_array().unwrap().len(), 5); // (gold, oil, the limits, the pre-sent orders, the US stocks)
        let summary = r.me.borrow().summary();
        assert_eq!(summary["windows"][0]["slug"], slug_of(start()));
    });
}

#[test]
fn the_15_second_line_holds_when_the_bytes_leave() {
    run(async {
        let r = rig(start() - 3_600_000, &[]);
        r.found().await;
        let clock = r.clock.clone();
        let api = r.me.borrow().api.clone();
        *api.pre_send.borrow_mut() = Some(Rc::new(move || clock.set(start() - taker::STOP_MS + 10)));
        r.push(MID, book(&[("0.55", "100")], &[]));
        r.sends().await;
        let o = r.order(0);
        assert_eq!(o.state(), "not_sent");
        assert!(o.s("error").contains("离开场不足 15 秒"), "{}", o.s("error"));
        assert!(r.created().is_empty());
    });
}

#[test]
fn an_order_answered_as_the_service_stops_is_withdrawn() {
    run(async {
        let r = rig(start() - 3_600_000, &[]);
        r.found().await;
        r.api.create_delay.set(0.02);
        r.push(MID, book(&[("0.55", "100")], &[]));
        r.me.borrow().stop.set(); // the service stops while the answer is on its way
        r.sends().await;
        assert_eq!(r.order(0).state(), "cancelling");
        assert_eq!(*r.api.removed.borrow(), vec!["id1".to_string()]);
    });
}

#[test]
fn follow_leaves_an_order_on_its_way_alone() {
    run(async {
        let r = rig(start() - 3_600_000, &[]);
        r.found().await;
        r.api.create_delay.set(0.05);
        r.push(MID, book(&[("0.55", "100")], &[]));
        r.advance(10 * taker::FILL_READ_MS);
        orders::follow(&r.me).await;
        assert!(!r.api.calls.borrow().iter().any(|c| c.starts_with("GET /orders/")), "{:?}", r.api.calls.borrow());
        r.sends().await;
        assert_eq!(r.order(0).state(), "open");
    });
}

#[test]
fn balance_counts_the_orders_placed_since_its_read() {
    run(async {
        let r = rig(start() - 3_600_000, &[]);
        r.found().await;
        r.me.borrow_mut().usdt = Some(40 * WEI);
        r.push(MID, book(&[("0.55", "100")], &[]));
        r.sends().await;
        // $40 read before the order: $29 of it is on the order's way — $11 left beside it
        let left = r.me.borrow().usd(None).unwrap();
        assert!((left - 11.0).abs() < 1e-9, "{left}");
    });
}

#[test]
fn a_store_that_cannot_write_holds_every_order() {
    run(async {
        let r = rig(start() - 3_600_000, &[]);
        r.found().await;
        r.me.borrow().store.fail_for_test("disk full");
        r.push(MID, book(&[("0.55", "100")], &[]));
        assert!(r.created().is_empty());
        assert!(r.word().contains("记录写不进数据库"), "{}", r.word());
    });
}

#[test]
fn self_check_all_good_then_a_region_that_may_not_trade() {
    run(async {
        let r = rig(start() - 3_600_000, &[]);
        r.found().await;
        let text = control::self_check(&r.me).await;
        assert!(text.contains("✅ Predict 登录：成功"), "{text}");
        assert!(text.contains("下单接口在这个区域可用"), "{text}");
        assert!(text.contains("结论：✅ 可以真实吃单"), "{text}");
        *r.api.empty_order_answer.borrow_mut() = "HTTP 403: 访问被拒绝".into();
        let text = control::self_check(&r.me).await;
        assert!(text.contains("❌ 下单接口 403"), "{text}");
        assert!(text.contains("结论：❌"), "{text}");
    });
}

#[test]
fn self_check_says_where_the_key_is_kept() {
    run(async {
        let r = rig(start() - 3_600_000, &[]);
        r.found().await;
        // not run by systemd (a laptop, a test): nothing to keep it in, nothing said
        let text = control::self_check(&r.me).await;
        assert!(!text.contains("私钥："), "{text}");
        for (kept, want) in [
            ("stored", "✅ 私钥：加密保存在这台机器上"),
            ("both", "⚠️ 私钥：已加密保存，但设置文件里还留着同一把的明文"),
            ("settings", "⚠️ 私钥：在设置文件里是明文"),
        ] {
            {
                let mut t = r.me.borrow_mut();
                t.config.key_kept = kept;
                t.config.key_store = true;
            }
            let text = control::self_check(&r.me).await;
            assert!(text.contains(want), "{kept}: {text}");
            // (a warning, never a reason not to trade)
            assert!(text.contains("结论：✅ 可以真实吃单"), "{kept}: {text}");
        }
    });
}

#[test]
fn order_test_rests_far_under_the_market_and_is_withdrawn() {
    run(async {
        let r = rig(start() - 3_600_000, &[]);
        r.found().await;
        r.api.books.borrow_mut().insert(MID.into(), json!({"bids": [["0.40", "10"]], "asks": [["0.60", "10"]]}));
        let text = control::order_test(&r.me).await;
        assert!(text.contains("1/4 下单成功"), "{text}");
        assert!(text.contains("3/4 撤单成功"), "{text}");
        assert!(text.contains("结论：✅"), "{text}");
        let order = &r.created()[0]["data"]["order"];
        assert_eq!(r.created()[0]["data"]["pricePerShare"], (2 * 10u128.pow(16)).to_string()); // 2¢
        assert_eq!(order["takerAmount"], (50 * WEI).to_string()); // about a dollar
        assert!(r.me.borrow().record(&slug_of(start()), Some("on")).is_none()); // no rule order
    });
}

#[test]
fn settings_save_check_reset_and_mode() {
    run(async {
        let r = rig(start() - 3_600_000, &[("RULE_TAKER", "paper")]);
        let mut values = serde_json::Map::new();
        values.insert("RULE_GOLD_SHUT_CENTS".into(), json!("61"));
        assert!(matches!(control::save_settings(&r.me, &values, control::By::Page).await, control::SaveResult::Done(m) if m.contains("已保存")));
        assert_eq!(r.me.borrow().settings.price("gold_shut"), 61);
        values.insert("RULE_GOLD_SHUT_CENTS".into(), json!("99"));
        assert!(matches!(control::save_settings(&r.me, &values, control::By::Page).await, control::SaveResult::Refused(_)));
        assert_eq!(r.me.borrow().settings.price("gold_shut"), 61);
        assert!(
            matches!(control::reset_settings(&r.me, None, control::By::Page).await, control::SaveResult::Done(m) if m.contains("已恢复部署设置"))
        );
        assert_eq!(r.me.borrow().settings.price("gold_shut"), 58);
        // the mode never above the settings file's RULE_TAKER
        let reply = control::control(&r.me, "mode", "on").await;
        assert!(reply.contains("最多调到 paper"), "{reply}");
        let reply = control::control(&r.me, "mode", "off").await;
        assert!(reply.contains("关"), "{reply}");
        assert_eq!(r.me.borrow().store.get_str("control:mode"), "off");
    });
}

#[test]
fn routes_page_api_and_the_header_check() {
    run(async {
        let r = rig(start() - 3_600_000, &[]);
        let q = HashMap::new();
        let mut h = HashMap::new();
        let page = crate::server::route(&r.me, "", "GET", "/", &q, &h, b"").await;
        assert!(page.body.contains("<html") || page.body.contains("<!doctype") || page.body.contains("<!DOCTYPE"));
        let state = crate::server::route(&r.me, "", "GET", "/api/state", &q, &h, b"").await;
        assert_eq!(state.status, 200);
        assert_eq!(serde_json::from_str::<Value>(&state.body).unwrap()["mode"], "on");
        let refused = crate::server::route(&r.me, "", "POST", "/api/control", &q, &h, br#"{"action":"pause"}"#).await;
        assert_eq!(refused.status, 403);
        h.insert("x-rt".to_string(), "1".to_string());
        let paused = crate::server::route(&r.me, "", "POST", "/api/control", &q, &h, br#"{"action":"pause"}"#).await;
        assert!(paused.body.contains("已暂停"), "{}", paused.body);
        let keyed = crate::server::route(&r.me, "secret-key-123", "GET", "/status", &q, &h, b"").await;
        assert_eq!(keyed.status, 403);
        // (the key in the request's head alone: an address with a key in it would stay in histories and logs)
        let mut q2 = HashMap::new();
        q2.insert("key".to_string(), "secret-key-123".to_string());
        assert_eq!(crate::server::route(&r.me, "secret-key-123", "GET", "/status", &q2, &h, b"").await.status, 403);
        let mut h2 = h.clone();
        h2.insert("x-status-key".to_string(), "secret-key-123".to_string());
        assert_eq!(crate::server::route(&r.me, "secret-key-123", "GET", "/status", &q, &h2, b"").await.status, 200);
        let csv = crate::server::route(&r.me, "", "GET", "/api/records.csv", &q, &h, b"").await;
        assert!(csv.body.starts_with('\u{feff}'));
        let bad = crate::server::route(&r.me, "", "POST", "/api/settings", &q, &h, br#"{"values":{"RULE_GOLD":"maybe"}}"#).await;
        assert!(bad.body.contains("\"ok\":false"), "{}", bad.body);
    });
}

#[test]
fn telegram_commands_and_id() {
    run(async {
        #[derive(Default)]
        struct Sent(RefCell<Vec<(String, Value)>>);
        impl Transport for Sent {
            fn request(&self, req: Req) -> LocalBoxFuture<'_, Res<Vec<u8>>> {
                Box::pin(async move {
                    let body: Value =
                        serde_json::from_slice(req.payload.as_deref().map(Vec::as_slice).unwrap_or(b"{}")).unwrap_or_default();
                    self.0.borrow_mut().push((req.url.clone(), body));
                    Ok(br#"{"ok":true,"result":true}"#.to_vec())
                })
            }
        }
        let sent = Rc::new(Sent::default());
        let tg =
            Rc::new(crate::telegram::Telegram::new("111:notify", &[(-100, 0)], 42, true, true, "222:commands", sent.clone()));
        let r = rig(start() - 3_600_000, &[]);
        let me = r.me.clone();
        *tg.handler.borrow_mut() = Some(Rc::new(move |c: String, a: String| {
            let me = me.clone();
            Box::pin(async move { control::command(&me, &c, &a).await })
        }));
        // /id from anyone; /status from the admin alone; the replies through the commands' own bot
        tg.on_update(&json!({"update_id": 1, "message": {"text": "/id", "chat": {"id": 5}, "from": {"id": 9}}}));
        tg.on_update(&json!({"update_id": 2, "message": {"text": "/status", "chat": {"id": 5}, "from": {"id": 9}}}));
        tg.on_update(&json!({"update_id": 3, "message": {"text": "/status@bot", "chat": {"id": 5}, "from": {"id": 42}}}));
        tokio::task::yield_now().await;
        tokio::task::yield_now().await;
        tg.drain(2.0).await;
        {
            let sent = sent.0.borrow();
            assert_eq!(sent.len(), 2, "{sent:?}");
            assert!(sent[0].0.contains("/bot222:commands/sendMessage"));
            assert!(sent[0].1["text"].as_str().unwrap().contains("你的用户 ID：9"));
            assert!(sent[1].1["text"].as_str().unwrap().contains("规则吃单"));
        }
        // its name known: a command named for another bot in the same group (huice's, say) is that bot's — not even /id
        sent.0.borrow_mut().clear();
        *tg.bot_name.borrow_mut() = "@Rule_Bot".into();
        for text in ["/pause@huice_bot", "/id@huice_bot", "/status@rule_botx"] {
            tg.on_update(&json!({"update_id": 4, "message": {"text": text, "chat": {"id": 5}, "from": {"id": 42}}}));
        }
        tokio::task::yield_now().await;
        tg.drain(2.0).await;
        assert!(sent.0.borrow().is_empty(), "{:?}", sent.0.borrow());
        assert!(r.me.borrow().paused.is_empty());
        tg.on_update(&json!({"update_id": 5, "message": {"text": "/status@rule_bot", "chat": {"id": 5}, "from": {"id": 42}}}));
        tokio::task::yield_now().await;
        tokio::task::yield_now().await;
        tg.drain(2.0).await;
        assert_eq!(sent.0.borrow().len(), 1);
        assert!(sent.0.borrow()[0].1["text"].as_str().unwrap().contains("规则吃单"));
        // a command sent before the process began (while it was down, or the last before a restart): told, never run
        sent.0.borrow_mut().clear();
        let began = tg.started_s.get();
        for (text, from) in [("/status", 42), ("/status", 9)] {
            tg.on_update(&json!({"update_id": 6, "message": {"text": text, "date": began - 30, "chat": {"id": from}, "from": {"id": from}}}));
        }
        tokio::task::yield_now().await;
        tokio::task::yield_now().await;
        tg.drain(2.0).await;
        {
            let sent = sent.0.borrow();
            assert_eq!(sent.len(), 1, "{sent:?}");
            assert!(sent[0].1["text"].as_str().unwrap().contains("服务启动前发的 /status 没有执行"), "{sent:?}");
        }
        // one dated from its start on: run
        tg.on_update(
            &json!({"update_id": 7, "message": {"text": "/pause", "date": began, "chat": {"id": 42}, "from": {"id": 42}}}),
        );
        for _ in 0..4 {
            tokio::task::yield_now().await;
        }
        tg.drain(2.0).await;
        assert!(!r.me.borrow().paused.is_empty());
    });
}

/// Telegram's side for the tests: every call recorded (its method and body), answered by ``answer`` from the method's name.
struct FakeTelegram {
    calls: RefCell<Vec<(String, Value)>>,
    answer: Box<dyn Fn(&str) -> Res<Vec<u8>>>,
}

impl FakeTelegram {
    fn new(answer: impl Fn(&str) -> Res<Vec<u8>> + 'static) -> Rc<FakeTelegram> {
        Rc::new(FakeTelegram { calls: RefCell::new(vec![]), answer: Box::new(answer) })
    }

    fn methods(&self) -> Vec<String> {
        self.calls.borrow().iter().map(|(m, _)| m.clone()).collect()
    }

    fn last(&self, method: &str) -> Value {
        self.calls.borrow().iter().rev().find(|(m, _)| m == method).map(|(_, b)| b.clone()).unwrap_or_default()
    }
}

impl Transport for FakeTelegram {
    fn request(&self, req: Req) -> LocalBoxFuture<'_, Res<Vec<u8>>> {
        Box::pin(async move {
            let method = req.url.rsplit('/').next().unwrap_or("").to_string();
            let body: Value =
                serde_json::from_slice(req.payload.as_deref().map(Vec::as_slice).unwrap_or(b"{}")).unwrap_or_default();
            self.calls.borrow_mut().push((method.clone(), body));
            (self.answer)(&method)
        })
    }
}

async fn settle_tasks() {
    crate::sync::sleep(0.05).await; // (a command's own awaits: the withdrawal, the wait for the disk)
}

#[test]
fn telegram_menu_buttons_and_their_yes() {
    run(async {
        let fake = FakeTelegram::new(|_| Ok(br#"{"ok":true,"result":true}"#.to_vec()));
        let tg = Rc::new(crate::telegram::Telegram::new("", &[], 42, true, true, "222:commands", fake.clone()));
        let r = rig(start() - 3_600_000, &[]);
        let me = r.me.clone();
        *tg.handler.borrow_mut() = Some(Rc::new(move |c: String, a: String| {
            let me = me.clone();
            Box::pin(async move { control::command(&me, &c, &a).await })
        }));
        let me = r.me.clone();
        *tg.menu_head.borrow_mut() = Some(Rc::new(move || me.borrow().menu_head()));
        let tap = |data: &str, user: i64| {
            json!({"update_id": 1, "callback_query": {"id": "q1", "data": data, "from": {"id": user},
                   "message": {"message_id": 77, "chat": {"id": 42}}}})
        };
        // /menu: a card with the buttons, the mode in force ticked
        tg.on_update(&json!({"update_id": 1, "message": {"text": "/menu", "chat": {"id": 42}, "from": {"id": 42}}}));
        tg.drain(1.0).await;
        let card = fake.last("sendMessage");
        assert!(card["text"].as_str().unwrap().contains("规则吃单菜单"), "{card}");
        let keys = card["reply_markup"]["inline_keyboard"].to_string();
        assert!(keys.contains("✅ 真实吃单") && keys.contains("c:/pause") && keys.contains("c:/test"), "{keys}");
        // pause: done at once, its answer sent, the card brought up to date
        tg.on_update(&tap("c:/pause", 42));
        settle_tasks().await;
        tg.drain(1.0).await;
        assert!(!r.me.borrow().paused.is_empty());
        assert!(fake.methods().contains(&"answerCallbackQuery".to_string()));
        assert!(fake.last("sendMessage")["text"].as_str().unwrap().contains("已暂停"));
        assert_eq!(fake.last("editMessageText")["message_id"], 77);
        // resume starts real orders again: asked first, nothing done yet
        tg.on_update(&tap("c:/resume", 42));
        settle_tasks().await;
        let ask = fake.last("editMessageText");
        assert!(ask["text"].as_str().unwrap().contains("确定要恢复开新单吗"), "{ask}");
        assert!(!r.me.borrow().paused.is_empty());
        // a "yes" older than a minute: not taken
        let old = crate::util::now_ms() / 1000 - crate::telegram::CONFIRM_S - 5;
        tg.on_update(&tap(&format!("y:{old}:/resume"), 42));
        settle_tasks().await;
        assert!(!r.me.borrow().paused.is_empty());
        assert_eq!(fake.last("answerCallbackQuery")["text"], "确认已过期，请重新点一次");
        // the "yes" in time: resumed
        let yes = ask["reply_markup"]["inline_keyboard"][0][0]["callback_data"].as_str().unwrap().to_string();
        tg.on_update(&tap(&yes, 42));
        settle_tasks().await;
        assert!(r.me.borrow().paused.is_empty());
        // live trading and the order test ask too; someone not the admin, or a made-up button, does nothing
        tg.on_update(&tap("c:/mode on", 42));
        settle_tasks().await;
        assert!(fake.last("editMessageText")["text"].as_str().unwrap().contains("确定要切到真实吃单吗"));
        tg.on_update(&tap("c:/pause", 9));
        settle_tasks().await;
        assert!(r.me.borrow().paused.is_empty());
        assert_eq!(fake.last("answerCallbackQuery")["text"], "这个机器人只听管理员的");
        // made-up buttons: a disguised "live trading" or "resume" (an extra space) never gets past the "yes"
        tg.on_update(&tap("c:/mode paper", 42));
        settle_tasks().await;
        assert_eq!(r.me.borrow().settings.mode, "paper");
        tg.on_update(&tap("c:/mode  on", 42));
        tg.on_update(&tap("y:9999999999:/mode on", 42));
        settle_tasks().await;
        assert_eq!(r.me.borrow().settings.mode, "paper");
        tg.on_update(&tap("c:/pause", 42));
        settle_tasks().await;
        tg.on_update(&tap("c:/resume ", 42));
        settle_tasks().await;
        assert!(!r.me.borrow().paused.is_empty());
    });
}

#[test]
fn telegram_settings_and_review() {
    run(async {
        let fake = FakeTelegram::new(|_| Ok(br#"{"ok":true,"result":true}"#.to_vec()));
        let tg = Rc::new(crate::telegram::Telegram::new("", &[], 42, true, true, "222:commands", fake.clone()));
        let r = rig(start() - 3_600_000, &[]);
        let me = r.me.clone();
        *tg.handler.borrow_mut() = Some(Rc::new(move |c: String, a: String| {
            let me = me.clone();
            Box::pin(async move { control::command(&me, &c, &a).await })
        }));
        let me = r.me.clone();
        *tg.settings_view.borrow_mut() = Some(Rc::new(move || me.borrow().settings_view()));
        let tap = |data: &str| {
            json!({"update_id": 1, "callback_query": {"id": "q1", "data": data, "from": {"id": 42},
                   "message": {"message_id": 78, "chat": {"id": 42}}}})
        };
        // /settings: a card, a button a field
        tg.on_update(&json!({"update_id": 1, "message": {"text": "/settings", "chat": {"id": 42}, "from": {"id": 42}}}));
        tg.drain(1.0).await;
        let card = fake.last("sendMessage");
        assert!(card["text"].as_str().unwrap().contains("⚙️ 设置"), "{card}");
        assert!(card["reply_markup"].to_string().contains("f:RULE_MAX_DAILY_LOSS_USD"));
        // a field: what it does, a button a preset
        tg.on_update(&tap("f:RULE_MAX_DAILY_LOSS_USD"));
        settle_tasks().await;
        let field = fake.last("editMessageText");
        assert!(
            field["text"].as_str().unwrap().contains("今日亏损停机线") && field["text"].as_str().unwrap().contains("现在：不限")
        );
        assert!(field["reply_markup"].to_string().contains("s:RULE_MAX_DAILY_LOSS_USD:50"));
        // a preset: in force, said, the card shows it ticked
        tg.on_update(&tap("s:RULE_MAX_DAILY_LOSS_USD:50"));
        settle_tasks().await;
        tg.drain(1.0).await;
        assert_eq!(r.me.borrow().loss_cap, 50.0);
        assert!(fake.last("sendMessage")["text"].as_str().unwrap().contains("✅ 已保存"));
        assert!(fake.last("editMessageText")["reply_markup"].to_string().contains("✅ $50"));
        // made-up buttons: a value no button offers, a field the page has not — nothing changes
        tg.on_update(&tap("s:RULE_MAX_DAILY_LOSS_USD:999999"));
        tg.on_update(&tap("s:PREDICT_PRIVATE_KEY:0x00"));
        settle_tasks().await;
        assert_eq!(r.me.borrow().loss_cap, 50.0);
        assert_eq!(fake.last("answerCallbackQuery")["text"], "这个按钮已经过时，重新打开设置");
        // back to the settings file's value (nothing wired to say what it loosens: done at once — tests/confirm.rs has the asking)
        tg.on_update(&tap("r:RULE_MAX_DAILY_LOSS_USD"));
        settle_tasks().await;
        assert_eq!(r.me.borrow().loss_cap, 0.0);
        // typed: any value the settings file would take
        assert!(control::command(&r.me, "/set", "RULE_GOLD_SHARES 120").await.contains("✅"));
        assert_eq!(r.me.borrow().settings.shares_of("gold"), 120);
        assert!(control::command(&r.me, "/set", "NOPE 1").await.contains("❌ 没改"));
        assert!(control::command(&r.me, "/set", "RULE_GOLD_SHARES").await.contains("用法"));
        assert!(control::command(&r.me, "/reset", "RULE_GOLD_SHARES").await.contains("✅"));
        assert!(control::command(&r.me, "/settings", "").await.contains("RULE_GOLD_SHARES"));
        // the review
        tg.on_update(&tap("v:30"));
        settle_tasks().await;
        tg.drain(1.0).await;
        assert!(fake.last("sendMessage")["text"].as_str().unwrap().contains("📈 复盘（近 30 天"));
        history(&r, 30, 3 * 3_600_000);
        let text = control::command(&r.me, "/review", "all").await;
        assert!(text.contains("📈 复盘（全部") && text.contains("按规则："), "{text}");
    });
}

#[test]
fn telegram_says_why_the_bot_is_silent() {
    run(async {
        let ok = || Ok(br#"{"ok":true,"result":true}"#.to_vec());
        // commands off: notifications only
        let fake = FakeTelegram::new(move |_| ok());
        let tg = Rc::new(crate::telegram::Telegram::new("", &[], 42, false, true, "222:x", fake.clone()));
        assert!(tg.health().1.contains("TELEGRAM_COMMANDS 不是 on"), "{}", tg.health().1);
        // a wrong token: getMe refused — told, and logged
        let fake = FakeTelegram::new(|m| {
            if m == "getMe" {
                Err(RemoteError::new("HTTP 401: Unauthorized"))
            } else {
                Ok(br#"{"ok":true,"result":[]}"#.to_vec())
            }
        });
        let tg = Rc::new(crate::telegram::Telegram::new("", &[], 42, true, true, "222:x", fake.clone()));
        let task = tokio::task::spawn_local(tg.clone().run());
        crate::sync::sleep(0.05).await;
        let (fine, text) = tg.health();
        assert!(!fine && text.contains("Token 不对"), "{text}");
        tg.stop();
        let _ = task.await;
        // the token in another program's hands: a webhook set on it
        let fake = FakeTelegram::new(|m| match m {
            "getMe" => Ok(br#"{"ok":true,"result":{"username":"rt_tokyo_bot"}}"#.to_vec()),
            "getWebhookInfo" => Ok(br#"{"ok":true,"result":{"url":"https://other.example.com/hook/secret"}}"#.to_vec()),
            "getUpdates" => Err(RemoteError::new("HTTP 409: Conflict: can't use getUpdates method while webhook is active")),
            _ => Ok(br#"{"ok":true,"result":true}"#.to_vec()),
        });
        let tg = Rc::new(crate::telegram::Telegram::new("", &[], 42, true, true, "222:x", fake.clone()));
        let task = tokio::task::spawn_local(tg.clone().run());
        crate::sync::sleep(0.05).await;
        let text = tg.health().1;
        assert!(text.contains("@rt_tokyo_bot") && text.contains("webhook（other.example.com）"), "{text}");
        assert!(!text.contains("secret"));
        tg.stop();
        let _ = task.await;
        // a command from someone not the admin (the admin's id mistyped): they are told their id; the self-check says it
        let fake = FakeTelegram::new(move |m| match m {
            "getMe" => Ok(br#"{"ok":true,"result":{"username":"rt_tokyo_bot"}}"#.to_vec()),
            _ => Ok(br#"{"ok":true,"result":true}"#.to_vec()),
        });
        let tg = Rc::new(crate::telegram::Telegram::new("", &[], 42, true, true, "222:x", fake.clone()));
        *tg.bot_name.borrow_mut() = "@rt_tokyo_bot".into();
        tg.on_update(&json!({"update_id": 1, "message": {"text": "/status", "chat": {"id": 9}, "from": {"id": 9}}}));
        tg.drain(1.0).await;
        assert!(fake.last("sendMessage")["text"].as_str().unwrap().contains("你的用户 ID 是 9"));
        let text = tg.health().1;
        assert!(text.contains("用户 9 发过 /status") && text.contains("ADMIN_USER_ID 是 42"), "{text}");
        // ... and the self-check shows the line
        let r = rig(start() - 3_600_000, &[]);
        r.me.borrow_mut().telegram = Some(tg.clone());
        let check = control::self_check(&r.me).await;
        assert!(check.contains("Telegram：用户 9 发过"), "{check}");
        // many others writing to the bot (anyone may): answered STRANGER_GAP_S apart in all — the queue the alarms wait in is
        // never filled by them, nor held up — and the self-check names none of them
        tg.reply("⛔ 告警", (42, 0));
        for k in 0..300 {
            let (text, from) = (if k % 2 == 0 { "/id" } else { "/status" }, 1000 + k);
            tg.on_update(&json!({"update_id": 10 + k, "message": {"text": text, "chat": {"id": from}, "from": {"id": from}}}));
        }
        assert_eq!(tg.queue.borrow().len(), 1, "{:?}", tg.queue.borrow());
        assert_eq!(tg.strangers.borrow().len(), crate::telegram::STRANGERS_KEPT);
        let text = tg.health().1;
        assert!(text.contains("有 16 个不是 ADMIN_USER_ID（42）的用户发过命令") && !text.contains("改成"), "{text}");
        // the admin's own /id: answered whenever
        tg.on_update(&json!({"update_id": 400, "message": {"text": "/id", "chat": {"id": 42}, "from": {"id": 42}}}));
        assert_eq!(tg.queue.borrow().len(), 2);
        // no admin id yet: only /id answered, and said so
        let tg = Rc::new(crate::telegram::Telegram::new("", &[], 0, true, true, "222:x", fake.clone()));
        *tg.bot_name.borrow_mut() = "@rt_tokyo_bot".into();
        assert!(tg.health().1.contains("ADMIN_USER_ID 没填"));
    });
}

#[test]
fn the_loop_runs_reads_fills_and_stops_cleanly() {
    run(async {
        let r = rig(start() - 3_600_000, &[]);
        r.me.borrow_mut().running = false;
        r.api.list(MID, &slug_of(start()), "OPEN");
        let task = tokio::task::spawn_local(flow::run(r.me.clone()));
        crate::sync::sleep(0.05).await;
        assert!(r.me.borrow().track.get(&slug_of(start())).is_some_and(|w| w.borrow().market.is_some()));
        r.api.fill_on_create.set(50.0);
        r.push(MID, book(&[("0.55", "100")], &[]));
        r.advance(taker::FILL_READ_MS + 10);
        crate::sync::sleep(1.2).await;
        assert_eq!(r.order(0).f("filled"), 50.0);
        assert_eq!(r.order(0).state(), "final");
        r.me.borrow().stop.set();
        let _ = tokio::time::timeout(std::time::Duration::from_secs(10), task).await.expect("stops");
        assert!(!r.me.borrow().running);
    });
}

fn dec(s: &str) -> rust_decimal::Decimal {
    s.parse().unwrap()
}

fn live_rig(clock_ms: i64) -> (Rig, Rc<crate::index::IndexFeed>) {
    let feed =
        Rc::new(crate::index::IndexFeed::new(&["XAUUSDT"], "https://fapi.binance.test", "wss://fstream.binance.test/market"));
    let r = rig_full(clock_ms, Store::memory(), FakePredict::new(), &[("RULE_GOLD_SHUT_LIVE_CENTS", "80")], Some(feed.clone()));
    (r, feed)
}

#[test]
fn course_buys_only_with_the_index_ahead() {
    run(async {
        let (r, feed) = live_rig(start() - 60_000);
        r.found().await;
        r.clock.set(start() + 90_000); // a minute and a half into the window
        r.me.borrow().track.get(&slug_of(start())).unwrap().borrow_mut().look_ms = 0;
        feed.candles.borrow_mut().insert(("XAUUSDT".into(), start() - 60_000), dec("4000"));
        let now = r.clock.get();
        feed.push_index("XAUUSDT", dec("4000.1"), now - 100, now); // +0.0025%: not the 0.005% the rule asks
        r.push(MID, book(&[("0.70", "100")], &[]));
        assert!(r.created().is_empty());
        assert!(r.word().contains("还没领先"), "{}", r.word());
        feed.push_index("XAUUSDT", dec("4000.4"), now - 50, now); // +0.01%: ahead — the index's arrival is the look
        assert_eq!(r.created().len(), 1, "{}", r.word());
        let body = &r.created()[0]["data"];
        assert_eq!(body["pricePerShare"], (80 * 10u128.pow(16)).to_string());
        assert_eq!(body["order"]["expiration"], ((start() + 15 * 60_000) / 1000 - taker::EXPIRY_BEFORE_S).to_string());
        r.sends().await;
        let o = r.order(0);
        assert!(o.is_true("live"));
        assert!(o.t("index_wall"));
    });
}

// --- 原油休市 4 档 on Binance's premium (a follow rule) ------------------------------------------------------------------------
const OIL_MID: &str = "77003";

fn oil_slug() -> String {
    format!("cl-updown-15m-{}", start() / 1000)
}

/// The oil break rule on Binance's premium (gold off, oil's other rules off; RULE_OIL_SHUT_CENTS 60), CLUSDT's feed, oil's
/// 17:00 window (start()) listed and found at ``clock_ms``.
async fn follow_rig(clock_ms: i64, pairs: &[(&str, &str)]) -> (Rig, Rc<crate::index::IndexFeed>) {
    let feed =
        Rc::new(crate::index::IndexFeed::new(&["CLUSDT"], "https://fapi.binance.test", "wss://fstream.binance.test/market"));
    let mut all = vec![("RULE_GOLD", "off"), ("RULE_OIL_SHUT_CENTS", "60"), ("RULE_OIL_OPEN_CENTS", "0")];
    all.extend_from_slice(pairs);
    let r = rig_full(clock_ms, Store::memory(), FakePredict::new(), &all, Some(feed.clone()));
    {
        let mut t = r.me.borrow_mut();
        let now = t.now();
        t.plan(now);
        t.planned_ms = now;
    }
    r.api.list(OIL_MID, &oil_slug(), "OPEN");
    flow::turn(&r.me).await;
    {
        let t = r.me.borrow();
        let w = t.track.get(&oil_slug()).expect("oil's window is followed").borrow();
        assert!(w.market.is_some(), "{}", w.word);
    }
    (r, feed)
}

/// Binance's CLUSDT now: the index and the mark price, of one moment (100 ms ago) — the clock moved on 100 ms first, so each is
/// newer than the last (the feed takes nothing older than what it holds).
fn binance(r: &Rig, feed: &crate::index::IndexFeed, index: &str, mark: &str) {
    r.advance(100);
    let now = r.clock.get();
    if feed.price("CLUSDT").is_none() {
        // (the feed's first index is no move: one a second before, a hair off — as Binance's pushes come)
        feed.push_index("CLUSDT", dec(index) - dec("0.001"), now - 1_100, now - 1_000);
    }
    feed.push_mark("CLUSDT", dec(mark), now - 100);
    feed.push_index("CLUSDT", dec(index), now - 100, now);
}

/// book(), sure to be newer than the frame before it (its version is the wall clock's ms: two in one ms are one frame).
fn next_book(asks: &[(&str, &str)], bids: &[(&str, &str)]) -> Value {
    std::thread::sleep(std::time::Duration::from_millis(2));
    book(asks, bids)
}

fn oil_word(r: &Rig) -> String {
    r.me.borrow().track.get(&oil_slug()).map(|w| w.borrow().word.clone()).unwrap_or_default()
}

fn oil_rec(r: &Rig, mode: &str) -> Obj {
    r.me.borrow().record(&oil_slug(), Some(mode)).cloned().expect("oil's record")
}

/// The oil window's Lean now.
fn oil_lean(r: &Rig) -> taker::Lean {
    let t = r.me.borrow();
    let w = t.track.get(&oil_slug()).unwrap().borrow();
    t.lean(&oil_slug(), &w, t.now())
}

#[test]
fn the_oil_break_rule_buys_the_side_binance_s_premium_points_to() {
    run(async {
        // 400 s before the start: its seconds (RULE_OIL_SHUT_FROM_S 300) not begun — nothing bought, however good the premium
        // (RULE_LEAD_MINUTES 300: the other rules' makers' moment set — none the less this rule's)
        let (r, feed) = follow_rig(start() - 400_000, &[("RULE_LEAD_MINUTES", "300")]).await;
        binance(&r, &feed, "60.000", "60.060");
        r.push(OIL_MID, next_book(&[("0.55", "100")], &[]));
        assert!(r.created().is_empty());
        assert!(oil_word(&r).contains("开场前 300 秒起才按币安价差看"), "{}", oil_word(&r));
        // (looked at: the next look by its pace, not at every turn; no read beside the pushes this early — its book is nothing
        // it would buy hours before its seconds)
        assert_eq!(r.me.borrow().track.get(&oil_slug()).unwrap().borrow().look_ms, r.clock.get());
        let earlier = r.me.borrow_mut().verifying.take();
        if let Some(task) = earlier {
            let _ = task.await;
        }
        {
            let mut t = r.me.borrow_mut();
            t.fast = true;
            t.verify_at = -1e9; // (not held by the reads' own pace, nor any window's)
            for w in t.track.values() {
                w.borrow_mut().rest_at = Some(-1e9);
            }
        }
        flow::verify_tick(&r.me);
        assert!(r.me.borrow().verifying.is_none(), "an oil window's book read hours before its seconds");
        r.me.borrow_mut().fast = false;
        assert!(r.me.borrow().status().contains("｜币安指数 "), "{}", r.me.borrow().status());
        {
            let t = r.me.borrow();
            let w = t.track.get(&oil_slug()).unwrap().borrow();
            assert_eq!(t.moment(&w), 0); // (no makers' moment: no sprint, no pre-sent orders of its own)
            assert!(t.index_wanted()); // (a price before the start alone wants Binance's feed)
            assert_eq!(t.follow_from(&w), start() - 300_000);
            assert!(!t.follow_ahead(&w, start() - 300_001));
            assert!(t.follow_ahead(&w, start() - 300_000));
            assert!(!t.follow_ahead(&w, start() - taker::STOP_MS));
        }
        // two minutes before: the mark price 10 basis points over the index (11 from where it stands still, −1): Up
        r.clock.set(start() - 120_000);
        assert!(r.me.borrow().index_needed()); // (Binance's index read beside its pushes from a minute before its seconds)
        binance(&r, &feed, "60.001", "60.061");
        r.push(OIL_MID, next_book(&[("0.55", "100")], &[]));
        let created = r.created();
        assert_eq!(created.len(), 1, "{}", oil_word(&r));
        assert_eq!(created[0]["data"]["order"]["tokenId"], TOKEN_UP);
        assert_eq!(created[0]["data"]["pricePerShare"], (60 * 10u128.pow(16)).to_string());
        r.sends().await;
        let rec = oil_rec(&r, "on");
        assert_eq!((rec.s("side"), rec.t("follow"), rec.i("index_set")), ("up".to_string(), true, 1));
        let o = crate::rules::orders(&rec).next().unwrap().clone();
        assert!((o.f("premium") - 10.0).abs() < 0.01 && (o.f("edge") - 11.0).abs() < 0.01, "{o:?}");
        assert!(!o.t("live"));
        // its race: the side and what the order went out on
        let rows = crate::rules::races(&r.me.borrow().recs, "on", 0);
        let text = crate::rules::race_text(&rows[0]);
        assert!(text.contains("原油休市 4 档·按价差买涨：按币安 CLUSDT 标记价相对指数的溢价选边"), "{text}");
        assert!(text.contains("开场前 119.90 秒发出（溢价 +10.0 基点、预期领先 11.0 基点）"), "{text}");
        // set off by Binance's push: timed from it — Predict's book's delays say nothing of such an order
        assert!(text.contains("、币安指数到达→发出 ") && !text.contains("到达→开始处理") && !text.contains("推送 "), "{text}");
        // /status: the rule as it buys now, the side of what it bought
        let status = r.me.borrow().status();
        assert!(status.contains("· 原油休市 4 档 按币安 CLUSDT 价差买涨或跌 ≤60¢（开场前 300 秒起）"), "{status}");
        assert!(status.contains("溢价（标记价比指数高多少）减去 -1 基点后 ≥5 买涨、≤−5 买跌"), "{status}");
        // the mark price 10 under the index: Down — the Up token's book quoted from its bids (Down for sale at 1 − bid)
        let (r, feed) = follow_rig(start() - 120_000, &[]).await;
        binance(&r, &feed, "60.000", "59.940");
        r.push(OIL_MID, next_book(&[], &[("0.45", "100")]));
        let created = r.created();
        assert_eq!(created.len(), 1, "{}", oil_word(&r));
        assert_eq!(created[0]["data"]["order"]["tokenId"], TOKEN_DOWN);
        r.sends().await;
        assert_eq!(oil_rec(&r, "on").s("side"), "down");
    });
}

#[test]
fn the_oil_break_rule_buys_nothing_between_the_two_thresholds() {
    run(async {
        let (r, feed) = follow_rig(start() - 120_000, &[]).await;
        // +3 over the index: 4 from where it stands still — under RULE_OIL_SHUT_BPS 5 (the course's RULE_OIL_SHUT_LIVE_BPS, 2,
        // is not the one before the start)
        binance(&r, &feed, "60.000", "60.018");
        r.push(OIL_MID, next_book(&[("0.55", "100")], &[("0.45", "100")]));
        assert!(r.created().is_empty());
        assert!(oil_word(&r).contains("溢价 +3.0 基点，预期领先 4.0 基点，不到门槛 5 基点，不买"), "{}", oil_word(&r));
        // +4.2: 5.2 — Up, the index's move the look (the book as it stands)
        binance(&r, &feed, "60.001", "60.0262");
        assert_eq!(r.created().len(), 1, "{}", oil_word(&r));
        assert_eq!(r.created()[0]["data"]["order"]["tokenId"], TOKEN_UP);
        // the threshold, the point it stands still and the seconds are the settings' (the bot's /set)
        let (r, feed) = follow_rig(start() - 120_000, &[("RULE_OIL_SHUT_MID_BPS", "3.5"), ("RULE_OIL_SHUT_BPS", "1")]).await;
        binance(&r, &feed, "60.000", "60.018"); // +3: 0.5 under 3.5 — Down by 0.5, not 1
        r.push(OIL_MID, next_book(&[("0.55", "100")], &[("0.45", "100")]));
        assert!(r.created().is_empty(), "{}", oil_word(&r));
        binance(&r, &feed, "60.001", "60.0154"); // +2.4: Down by 1.1
        r.push(OIL_MID, next_book(&[("0.55", "100")], &[("0.45", "100")]));
        assert_eq!(r.created().len(), 1, "{}", oil_word(&r));
        assert_eq!(r.created()[0]["data"]["order"]["tokenId"], TOKEN_DOWN);
    });
}

#[test]
fn an_oil_break_window_keeps_the_side_it_bought_to_the_last_moment() {
    run(async {
        // (10 on offer — under SWEEP_SHARES: an order of 10, the window not full)
        let (r, feed) = follow_rig(start() - 120_000, &[("RULE_OIL_SHARES", "200")]).await;
        binance(&r, &feed, "60.000", "60.060");
        r.push(OIL_MID, next_book(&[("0.55", "10")], &[]));
        assert_eq!(r.created().len(), 1);
        r.sends().await;
        // the premium turns: Down now by its numbers — never the other side once one went out
        r.advance(1_000);
        binance(&r, &feed, "60.001", "59.941");
        let lean = oil_lean(&r);
        assert_eq!(lean.side, "");
        assert!(lean.why.contains("这一场已经买了涨，现在按价差该买跌"), "{}", lean.why);
        r.push(OIL_MID, next_book(&[("0.55", "100")], &[("0.45", "100")]));
        assert_eq!(r.created().len(), 1, "{}", oil_word(&r));
        assert!(oil_word(&r).contains("不换边"), "{}", oil_word(&r));
        // the last check before an order of the window's goes out: the premium still says its side, by the threshold
        let hash = crate::rules::orders(&oil_rec(&r, "on")).next().unwrap().s("hash");
        r.me.borrow_mut().sending.insert(hash.clone(), oil_slug());
        let why = r.me.borrow().before_send(&hash);
        assert!(why.starts_with("按价差：这一场已经买了涨"), "{why}");
        r.advance(1_000);
        binance(&r, &feed, "60.002", "60.0128"); // +1.8: 2.8 from where it stands still — under the threshold
        let why = r.me.borrow().before_send(&hash);
        assert!(why.starts_with("按价差：溢价 +1.8 基点") && why.contains("不到门槛"), "{why}");
        r.advance(1_000);
        binance(&r, &feed, "60.003", "60.063");
        assert_eq!(r.me.borrow().before_send(&hash), "");
        // a window whose orders all came to nothing (never placed) takes the side the premium chooses now
        let mut rec = oil_rec(&r, "on");
        if let Some(Value::Array(os)) = rec.get_mut("orders") {
            for o in os.iter_mut() {
                o["state"] = json!("rejected");
            }
        }
        crate::taker::look::follow_side_of(&mut rec, "down", 2);
        assert_eq!((rec.s("side"), rec.i("index_set")), ("down".to_string(), 2));
    });
}

#[test]
fn in_the_course_the_oil_break_rule_counts_what_the_index_already_did() {
    run(async {
        let (r, feed) = follow_rig(
            start() + 120_000,
            &[("RULE_OIL_SHUT_LIVE_CENTS", "80"), ("RULE_OIL_SHUT_CENTS", "0"), ("RULE_OIL_SHUT_LIVE_BPS", "5")],
        )
        .await;
        feed.candles.borrow_mut().insert(("CLUSDT".into(), start() - 60_000), dec("60.00"));
        // Predict's own start a hair over the candle's: Down is judged from the lower line, Up from the higher
        r.me.borrow().track.get(&oil_slug()).unwrap().borrow_mut().strike = Some(dec("60.02"));
        // 8.3 under the start, the mark price 10 over the index (11 from where it stands still), 13 minutes left: it creeps back
        // 11 × (1 − e^(−13/31)) = 3.8 — Down by 4.6, under RULE_OIL_SHUT_LIVE_BPS 5
        binance(&r, &feed, "59.95", "60.00995");
        r.push(OIL_MID, next_book(&[("0.40", "100")], &[("0.30", "100")]));
        assert!(r.created().is_empty());
        assert!(
            oil_word(&r).contains("盘中：溢价 +10.0 基点、指数比起点 -8.3 基点，预期领先 4.6 基点，不到盘中门槛 5 基点"),
            "{}",
            oil_word(&r)
        );
        // the threshold before the start is not the course's: RULE_OIL_SHUT_BPS 4 buys nothing here (and the status says the
        // course's 5)
        r.me.borrow_mut().settings.follow.bps = 4.0;
        let status = r.me.borrow().status();
        assert!(status.contains("｜盘中 ≤80¢（按已走的和价差算，预期领先 ≥5 基点才买）"), "{status}");
        r.advance(100);
        binance(&r, &feed, "59.9502", "60.00995");
        r.push(OIL_MID, next_book(&[("0.40", "100")], &[("0.30", "100")]));
        assert!(r.created().is_empty(), "{}", oil_word(&r));
        // RULE_OIL_SHUT_LIVE_BPS 4: Down, at the course's price
        r.me.borrow_mut().settings.follow.live_bps = 4.0;
        r.advance(100);
        binance(&r, &feed, "59.9501", "60.00995");
        r.push(OIL_MID, next_book(&[("0.40", "100")], &[("0.30", "100")]));
        let created = r.created();
        assert_eq!(created.len(), 1, "{}", oil_word(&r));
        assert_eq!(created[0]["data"]["order"]["tokenId"], TOKEN_DOWN);
        assert_eq!(created[0]["data"]["pricePerShare"], (80 * 10u128.pow(16)).to_string());
        r.sends().await;
        let o = crate::rules::orders(&oil_rec(&r, "on")).next().unwrap().clone();
        assert!(o.t("live") && (o.f("edge") - 4.557).abs() < 0.001, "{o:?}");
    });
}

#[test]
fn the_oil_break_rule_stands_down_on_a_stale_or_a_still_index() {
    run(async {
        let (r, feed) = follow_rig(start() - 120_000, &[]).await;
        assert_eq!(oil_lean(&r).why, "还没有币安实时指数");
        let now = r.clock.get();
        feed.push_index("CLUSDT", dec("60.01"), now - 1_100, now - 1_000);
        assert_eq!(oil_lean(&r).why, "还没有币安标记价");
        // the mark price of another moment than the index
        feed.push_mark("CLUSDT", dec("60.06"), now - 4_300);
        assert!(oil_lean(&r).why.starts_with("标记价和指数不是同一刻的"), "{}", oil_lean(&r).why);
        // the index's first value is no move: one taken just after a start may be one standing still
        feed.push_mark("CLUSDT", dec("60.06"), now - 1_100);
        assert!(oil_lean(&r).why.starts_with("币安指数刚连上、还没见它动过"), "{}", oil_lean(&r).why);
        feed.push_index("CLUSDT", dec("60.00"), now - 100, now);
        assert_eq!(oil_lean(&r).side, "up");
        // nothing from Binance for 6 seconds
        r.advance(6_000);
        assert!(oil_lean(&r).why.starts_with("币安指数 7 秒没更新"), "{}", oil_lean(&r).why);
        // fresh, but standing still for over a minute (as it did in CME's break before 2026-05-11)
        r.advance(55_000);
        let now = r.clock.get();
        feed.push_mark("CLUSDT", dec("60.06"), now - 100);
        feed.push_index("CLUSDT", dec("60.00"), now - 100, now);
        let lean = oil_lean(&r);
        assert!(lean.side.is_empty() && lean.why.contains("没动"), "{lean:?}");
        r.push(OIL_MID, next_book(&[("0.55", "100")], &[]));
        assert!(r.created().is_empty(), "{}", oil_word(&r));
        // it moves again: Up
        r.advance(1_000);
        binance(&r, &feed, "60.001", "60.061");
        assert_eq!(oil_lean(&r).side, "up");
    });
}

#[test]
fn the_oil_break_rule_records_its_side_only_record_too() {
    run(async {
        let (r, feed) = follow_rig(start() - 120_000, &[("RULE_TAKER", "paper")]).await;
        binance(&r, &feed, "60.000", "59.940");
        r.push(OIL_MID, next_book(&[("0.62", "100")], &[("0.45", "100")]));
        assert!(r.created().is_empty());
        let rec = oil_rec(&r, "paper");
        assert_eq!((rec.s("side"), rec.t("follow"), rec.i("index_set")), ("down".to_string(), true, 2));
        let o = crate::rules::orders(&rec).next().unwrap().clone();
        assert!(o.t("paper") && (o.f("avg") - 0.55).abs() < 1e-9 && (o.f("premium") + 10.0).abs() < 0.01, "{o:?}");
        assert!(oil_word(&r).starts_with("只记录：跌 55.0¢"), "{}", oil_word(&r));
        // Up as well — the side the premium chose, not the one the rule's table names (Down, from the version that always bought
        // it)
        let (r, feed) = follow_rig(start() - 120_000, &[("RULE_TAKER", "paper")]).await;
        binance(&r, &feed, "60.000", "60.060");
        r.push(OIL_MID, next_book(&[("0.57", "100")], &[("0.30", "100")]));
        let rec = oil_rec(&r, "paper");
        assert_eq!((rec.s("side"), rec.i("index_set")), ("up".to_string(), 1));
        assert!(oil_word(&r).starts_with("只记录：涨 57.0¢"), "{}", oil_word(&r));
    });
}

#[test]
fn the_oil_break_rule_reviews_each_window_bought_or_not() {
    run(async {
        // 5 minutes before the start: the first mark, on a record made for it (nothing bought: +3, 4 from where it stands still)
        let (r, feed) = follow_rig(start() - 300_000, &[]).await;
        binance(&r, &feed, "60.000", "60.018");
        r.me.borrow_mut().follow_marks(r.clock.get());
        let marks = |r: &Rig| oil_rec(r, "on").obj("lean").map(|l| l.arr("marks").to_vec()).unwrap_or_default();
        let rec = oil_rec(&r, "on");
        assert!(rec.t("follow") && crate::rules::filled(&rec) == 0.0 && rec.arr("orders").is_empty(), "{rec:?}");
        let m = &marks(&r)[0];
        assert_eq!((m["before"].as_i64(), m["side"].as_str(), m["toward"].as_str()), (Some(300_000), Some(""), Some("up")));
        assert!((m["premium"].as_f64().unwrap() - 3.0).abs() < 0.01, "{m}");
        // each mark once
        r.me.borrow_mut().follow_marks(r.clock.get());
        assert_eq!(marks(&r).len(), 1);
        // 2 minutes before: +10 — Up chosen; the cheapest Up offer 62¢, over the 60¢: chosen, not bought
        r.clock.set(start() - 120_000);
        binance(&r, &feed, "60.001", "60.061");
        r.me.borrow_mut().follow_marks(r.clock.get());
        r.push(OIL_MID, next_book(&[("0.62", "100")], &[]));
        assert!(r.created().is_empty());
        let chose = oil_rec(&r, "on").obj("lean").unwrap().obj("chose").unwrap().clone();
        assert_eq!((chose.s("side"), chose.f("best"), chose.f("limit")), ("up".to_string(), 0.62, 0.6), "{chose:?}");
        // (once: a later look on a cheaper book leaves the first choice as it was)
        r.push(OIL_MID, next_book(&[("0.63", "100")], &[]));
        assert_eq!(oil_rec(&r, "on").obj("lean").unwrap().obj("chose").unwrap().f("best"), 0.62);
        // the premium back between the thresholds, nothing bought on the side chosen: that side is no longer the window's
        binance(&r, &feed, "60.002", "60.020");
        assert_eq!(r.me.borrow().track.get(&oil_slug()).unwrap().borrow().side(), "");
        // the 15 s mark missed by more than FOLLOW_MARK_LATE_MS is not taken late
        r.clock.set(start() - 15_000 + taker::FOLLOW_MARK_LATE_MS + 1_000);
        binance(&r, &feed, "60.002", "60.062");
        r.me.borrow_mut().follow_marks(r.clock.get());
        assert_eq!(marks(&r).len(), 2);
        // settled Up: a window that bought nothing learns which way — no P&L of its own
        r.api.markets.borrow_mut().insert(OIL_MID.into(), settled(OIL_MID, ["Up", "Down"], 1));
        r.clock.set(start() + 15 * 60_000 + taker::SETTLE_AFTER_MS + 1_000);
        orders::settle(&r.me).await;
        let rec = oil_rec(&r, "on");
        assert_eq!(rec.s("result"), "up");
        assert!(rec.none("pnl"), "{rec:?}");
        assert!(!crate::taker::orders::review_due(&rec));
        // its review: what the premium said, what it chose, why nothing was bought, how it settled
        let line = crate::rules::follow_review(&rec);
        assert!(line.contains("：前 5 分钟 溢价 +3.0→不买、前 2 分钟 溢价 +10.0→买涨、前 15 秒 没记到｜"), "{line}");
        assert!(
            line.ends_with(
                "｜开场前 120 秒第一次选涨，涨当时最低 62¢，高于 60¢｜没买到：涨高于 60¢（最低到过 62¢）；\
                 开场前 120 秒时不再选边（溢价 +3.0 基点，预期领先 4.0 基点，不到门槛 5 基点，不买）｜结果涨（买了会赢）"
            ),
            "{line}"
        );
        let status = r.me.borrow().status();
        assert!(status.contains("原油按价差逐场（最近 1 场，北京时间；溢价 = 标记价比指数高多少，基点）：\n  "), "{status}");
    });
}

#[test]
fn the_oil_review_line_says_what_each_window_did() {
    let mark = |before: i64, premium: f64, side: &str, toward: &str| {
        json!({"before": before, "at": -before, "premium": premium, "side": side, "toward": toward, "edge": 1.0})
    };
    let obj = |v: Value| v.as_object().cloned().unwrap();
    let day = crate::util::bj(start(), true);
    // bought, settled
    let rec = obj(json!({"start_ms": start(), "follow": true, "side": "down", "result": "down", "pnl": 41.5,
        "lean": {"marks": [mark(300_000, -6.0, "down", "down"), mark(120_000, -8.2, "down", "down"), mark(15_000, -7.1, "down", "down")],
                 "chose": {"at": -290_100, "side": "down", "premium": -6.0, "edge": 5.0, "best": 0.55, "limit": 0.6}},
        "orders": [{"state": "final", "shares": 100.0, "filled": 100.0, "limit": 0.6, "avg": 0.551, "at": start() - 290_000, "edge": 5.0}]}));
    assert_eq!(
        crate::rules::follow_review(&rec),
        format!(
            "{day}：前 5 分钟 溢价 -6.0→买跌、前 2 分钟 溢价 -8.2→买跌、前 15 秒 溢价 -7.1→买跌｜开场前 291 秒第一次选跌，跌当时最低 55¢｜\
             实际买跌：开场前 290 秒 100 份 @55.1¢（预期领先 5.0 基点）｜结果跌，+$41.50"
        )
    );
    // 12-18 06:30's: Down chosen first in the course but too dear, then Up bought on another look — two orders, the side kept
    // said apart from the one chosen first; an order with no time of its own says the fill alone
    let rec = obj(json!({"start_ms": start(), "follow": true, "side": "up", "result": "down", "pnl": -95.68,
        "lean": {"marks": [], "chose": {"at": 83_000, "side": "down", "best": 0.95, "limit": 0.53, "live": true}},
        "orders": [{"state": "final", "shares": 81.4, "filled": 81.4, "limit": 0.53, "avg": 0.523, "at": start() + 100_200, "edge": 2.9, "live": true},
                   {"state": "final", "shares": 118.0, "filled": 118.0, "limit": 0.53, "avg": 0.45},
                   {"state": "final", "shares": 50.0, "filled": 0.0, "limit": 0.53, "avg": 0.0, "at": start() + 200_000}]}));
    assert_eq!(
        crate::rules::follow_review(&rec),
        format!(
            "{day}：前 5 分钟 没记到、前 2 分钟 没记到、前 15 秒 没记到｜开场后 83 秒第一次选跌，跌当时最低 95¢，高于 53¢｜\
             实际买涨（和第一次选的相反）：开场后 100 秒（盘中）81.4 份 @52.3¢（预期领先 2.9 基点）、118 份 @45.0¢，共 199.4 份 均价 48.0¢｜结果跌，−$95.68"
        )
    );
    // never chose: the last mark's lean against the result; a mark that could not be judged says why
    let rec = obj(json!({"start_ms": start(), "follow": true, "side": "", "result": "down",
        "lean": {"marks": [mark(300_000, 1.0, "", "up"), {"before": 120_000, "at": -120_000, "why": "币安指数 7 秒没更新，不按价差买"},
                           mark(15_000, 2.0, "", "up")]},
        "orders": []}));
    assert_eq!(
        crate::rules::follow_review(&rec),
        format!(
            "{day}：前 5 分钟 溢价 +1.0→不买、前 2 分钟 没算（币安指数 7 秒没更新，不按价差买）、前 15 秒 溢价 +2.0→不买｜\
             一直没到门槛，没选边｜结果跌（前 15 秒偏涨，方向错）"
        )
    );
    // chosen in the course, nobody selling it, not settled yet
    let rec = obj(json!({"start_ms": start(), "follow": true, "side": "up",
        "lean": {"marks": [], "chose": {"at": 130_500, "side": "up", "best": null, "limit": 0.75, "live": true}}, "orders": []}));
    assert_eq!(
        crate::rules::follow_review(&rec),
        format!("{day}：前 5 分钟 没记到、前 2 分钟 没记到、前 15 秒 没记到｜开场后 130 秒第一次选涨，当时没人卖涨｜没买到｜结果待定")
    );
}

#[test]
fn a_replay_of_an_oil_window_on_the_premium_looks_around_its_order_on_the_side_it_chose() {
    let s = start();
    let head = |t: i64, side: &str| {
        json!({"e": "window", "t": t, "name": "原油 15分涨跌 06:00–06:15", "rule": "oil_shut", "rule_name": "原油休市 4 档",
               "side": side, "follow": true, "start": s, "moment": 0, "limit": 60, "live": 75, "shares": 100, "slug": "cl-x",
               "market": OIL_MID})
    };
    let book = |t: i64, asks: Value, bids: Value| json!({"e": "book", "t": t, "src": "push", "ts": t - 5, "asks": asks, "bids": bids});
    let lines = vec![
        head(s - 86_400_000, ""),
        book(s - 3_600_000, json!([["0.58", "40"]]), json!([])), // (an hour before: outside the stretch)
        head(s - 119_000, "up"),
        book(s - 118_950, json!([["0.55", "100"]]), json!([["0.40", "100"]])),
        json!({"e": "order", "t": s - 118_900, "hash": "0xab", "shares": 100.0, "limit": 0.6}),
    ];
    let text = crate::replay::timeline(&lines, &crate::replay::Opts::default());
    assert!(text.starts_with("原油 15分涨跌 06:00–06:15｜原油休市 4 档·按价差 买涨（≤60¢，盘中 ≤75¢）｜开场 "), "{text}");
    // (the Up side's offers — 55¢ — told around the order: not the hour-before book's 58¢)
    assert!(text.contains("卖 55¢×100") && !text.contains("58¢"), "{text}");
    // a window it never chose: told so, the Up side looked at
    let lines = vec![head(s - 86_400_000, ""), book(s - 100_000, json!([["0.52", "10"]]), json!([]))];
    let text = crate::replay::timeline(&lines, &crate::replay::Opts::default());
    assert!(text.contains("原油休市 4 档·按价差 还没选边，下面看的是涨（≤60¢，盘中 ≤75¢）"), "{text}");
}

#[test]
fn an_oil_window_s_recording_says_the_side_the_premium_chose() {
    run(async {
        let feed =
            Rc::new(crate::index::IndexFeed::new(&["CLUSDT"], "https://fapi.binance.test", "wss://fstream.binance.test/market"));
        let (dir, path) = store_at("follow-record");
        let pairs = [("RULE_GOLD", "off"), ("RULE_OIL_SHUT_CENTS", "60"), ("RULE_OIL_OPEN_CENTS", "0")];
        let r = rig_full(start() - 120_000, Store::open(&path).unwrap(), FakePredict::new(), &pairs, Some(feed.clone()));
        {
            let mut t = r.me.borrow_mut();
            let now = t.now();
            t.plan(now);
            t.planned_ms = now;
        }
        r.api.list(OIL_MID, &oil_slug(), "OPEN");
        flow::turn(&r.me).await;
        binance(&r, &feed, "60.000", "60.060");
        r.push(OIL_MID, next_book(&[("0.55", "100")], &[]));
        assert_eq!(r.created().len(), 1, "{}", oil_word(&r));
        r.sends().await;
        let rec = r.me.borrow().recorder.clone().expect("a state on disk: its books recorded beside it");
        assert!(rec.flush(5.0));
        let lines = crate::replay::read(&dir.join("books").join(format!("{}.jsonl", oil_slug())));
        let heads: Vec<(String, bool)> = lines
            .iter()
            .filter(|l| l["e"] == "window")
            .map(|l| (l["side"].as_str().unwrap_or("?").to_string(), l["follow"] == true))
            .collect();
        // (found with no side yet; written again once the premium chose Up)
        assert_eq!(heads, [("".to_string(), true), ("up".to_string(), true)]);
        let text = crate::replay::timeline(&lines, &crate::replay::Opts::default());
        assert!(text.contains("原油休市 4 档·按价差 买涨（≤60¢）｜开场"), "{text}");
    });
}

#[test]
fn the_oil_break_rule_s_guards_pass_only_on_a_side_the_premium_points_to_now() {
    run(async {
        let (r, feed) =
            follow_rig(start() + 120_000, &[("RULE_OIL_SHUT_LIVE_CENTS", "80"), ("RULE_OIL_SHUT_CENTS", "0")]).await;
        feed.candles.borrow_mut().insert(("CLUSDT".into(), start() - 60_000), dec("60.00"));
        let rule = crate::rules::rule_of("oil_shut").unwrap();
        let guards = |side: &str| {
            let t = r.me.borrow();
            let now = t.now();
            (t.live_guard(&oil_slug(), rule, now), t.follow_guard(&oil_slug(), side, now))
        };
        // no side chosen, the premium in its dead zone: neither passes (no side is no match for none)
        binance(&r, &feed, "60.00", "60.00");
        let (live, follow) = guards("");
        assert!(live.contains("不到盘中门槛 2 基点") && follow.contains("不到盘中门槛 2 基点"), "{live} / {follow}");
        // the premium pointing Up now, before any look chose it (looks held off): the course may buy — by the premium now, not
        // by a side the window chose earlier; an order must name its side
        r.me.borrow().track.get(&oil_slug()).unwrap().borrow_mut().look_ms = r.clock.get() + 60_000;
        binance(&r, &feed, "60.03", "60.10");
        assert_eq!(r.me.borrow().track.get(&oil_slug()).unwrap().borrow().side(), "");
        assert_eq!(guards("up"), (String::new(), String::new()));
        assert_eq!(guards("").1, "这一场还没定买哪一边");
        assert!(guards("down").1.starts_with("现在该买涨，不是跌"), "{}", guards("down").1);
    });
    // (an order held back at the last moment by the premium is looked at again at once — not paused as a refusal)
    assert!(taker::RECHECKED.iter().any(|p| "按价差：溢价 +1.0 基点，预期领先 1.4 基点，不到门槛 5 基点，不买".starts_with(p)));
}

#[test]
fn a_move_of_binance_s_mark_price_alone_wakes_the_oil_break_rule() {
    run(async {
        let (r, feed) = follow_rig(start() - 120_000, &[]).await;
        binance(&r, &feed, "60.000", "60.018"); // (+3: 4 from where it stands still, under 5)
        r.push(OIL_MID, next_book(&[("0.55", "100")], &[]));
        assert!(r.created().is_empty());
        // a second on, as Binance pushes it: the index the same, the mark price up — the premium over the threshold
        r.advance(1_000);
        let at = r.clock.get() - 100;
        feed.take(&format!(r#"{{"stream":"x","data":{{"e":"markPriceUpdate","s":"CLUSDT","i":"60.000","p":"60.0262","E":{at}}}}}"#));
        assert_eq!(r.created().len(), 1, "{}", oil_word(&r));
    });
}

#[test]
fn a_pre_sent_order_s_fate_is_heard_after_pre_sending_was_switched_off() {
    run(async {
        let r = presend_rig(2_000, &[]).await;
        presend_turn(&r).await;
        assert_eq!(r.me.borrow().presend_live.len(), 1);
        // switched off with it on its way (the bot's /set RULE_PRESEND_MS 0): its fate still heard — its shares freed by it
        r.me.borrow_mut().settings.presend.ms = 0.0;
        r.advance(300);
        r.api.trip();
        presend_turn(&r).await;
        assert!(r.me.borrow().presend_live.is_empty());
        assert_eq!(r.created().len(), 1, "none more sent");
    });
}

#[test]
fn switching_pre_sending_off_keeps_the_wallet_s_events_while_a_pre_sent_order_is_out() {
    let r = rig(start(), &[("RULE_PRESEND_MS", "50")]);
    let mut t = r.me.borrow_mut();
    let now = t.now();
    t.settings.presend.ms = 0.0; // (the bot's /set RULE_PRESEND_MS 0)
    assert!(!t.presend_feed_wanted(now));
    t.presend_live.insert("0xab".into(), slug_of(start()));
    assert!(t.presend_feed_wanted(now), "its fate is still to be told");
}

#[test]
fn a_sparse_pre_sent_order_under_predict_s_dollar_is_not_sent() {
    run(async {
        // one share a window at 58¢: the sparse slice cut to it is $0.58
        let pairs = [("RULE_GOLD_SHARES", "1"), ("RULE_PRESEND_TAIL_S", "20"), ("RULE_PRESEND_TAIL_SHARES", "5")];
        let r = presend_rig(10_600, &pairs).await;
        presend_turn(&r).await;
        assert!(r.created().is_empty(), "{}", r.word());
        assert!(r.word().contains("一张预发单不到 1 美元"), "{}", r.word());
    });
}

#[test]
fn the_review_shows_the_oil_break_rule_s_sides_apart() {
    use crate::config::RuleSettings;
    let settings =
        RuleSettings::parse(&env_of(&[("RULE_TAKER", "on"), ("RULE_OIL_SHUT_CENTS", "60")]), None).unwrap();
    let now = start() + 86_400_000;
    let rec = |slug: &str, side: &str, start_ms: i64, avg: f64, pnl: f64| -> (String, Obj) {
        let o = json!({"hash": format!("0x{slug}"), "state": "final", "shares": 10.0, "filled": 10.0, "limit": 0.6, "avg": avg,
                       "premium": 10.0, "edge": 11.0, "sent_wall": start_ms - 90_000});
        let r = crate::obj! {"slug" => slug, "rule" => "oil_shut", "mode" => "on", "side" => side, "follow" => true,
            "name" => "原油 15分涨跌 06:00–06:15", "start_ms" => start_ms, "end_ms" => start_ms + 900_000,
            "orders" => json!([o]), "result" => if pnl > 0.0 { side } else { "x" }, "pnl" => pnl};
        (slug.to_string(), r)
    };
    let recs: crate::rules::Recs =
        [rec("cl-1", "up", start(), 0.55, 4.4), rec("cl-2", "down", start() + 900_000, 0.6, -6.0)].into_iter().collect();
    let got = crate::review::review(&recs, &settings, now, 30);
    let rows: Vec<&Value> = got["rules"].as_array().unwrap().iter().filter(|x| x["rule"] == "oil_shut").collect();
    let sides: Vec<(&str, i64, f64)> =
        rows.iter().map(|x| (x["side"].as_str().unwrap(), x["windows"].as_i64().unwrap(), x["pnl"].as_f64().unwrap())).collect();
    assert_eq!(sides, vec![("up", 1, 4.4), ("down", 1, -6.0)]);
    let text = crate::taker::control::review_text(&got, 30);
    assert!(text.contains("· 原油休市 4 档·买涨（真实）：1 场，赢 1 输 0") && text.contains("· 原油休市 4 档·买跌（真实）：1 场"), "{text}");
    let names: Vec<String> = got["races"].as_array().unwrap().iter().map(|x| x["name"].as_str().unwrap().to_string()).collect();
    assert_eq!(names, ["原油休市 4 档·按价差买跌", "原油休市 4 档·按价差买涨"]);
    // with no window bought, a rule that may buy shows both sides
    let got = crate::review::review(&crate::rules::Recs::new(), &settings, now, 30);
    let sides: Vec<&str> =
        got["rules"].as_array().unwrap().iter().filter(|x| x["rule"] == "oil_shut").map(|x| x["side"].as_str().unwrap()).collect();
    assert_eq!(sides, ["up", "down"]);
}

#[test]
fn the_oil_break_rule_s_settings_are_checked_and_set_from_the_bot() {
    use crate::config::{Env, Follow, RuleSettings};
    let s = RuleSettings::parse(&Env::new(), None).unwrap();
    assert_eq!(s.follow, Follow { bps: 5.0, live_bps: 2.0, mid_bps: -1.0, from_s: 300.0, from_each: [None; 4] });
    assert_eq!(s.live_price("oil_shut"), 0);
    for (k, v, want) in [
        ("RULE_OIL_SHUT_BPS", "0.2", "RULE_OIL_SHUT_BPS 应在 0.5～100 之间，现在是 0.2"),
        ("RULE_OIL_SHUT_LIVE_BPS", "0.4", "RULE_OIL_SHUT_LIVE_BPS 应在 0.5～100 之间，现在是 0.4"),
        ("RULE_OIL_SHUT_MID_BPS", "abc", "RULE_OIL_SHUT_MID_BPS 应为数字，现在是“abc”"),
        ("RULE_OIL_SHUT_FROM_S", "10", "RULE_OIL_SHUT_FROM_S 应在 20～3600 之间，现在是 10"),
        ("RULE_OIL_SHUT_LIVE_CENTS", "98", "RULE_*_LIVE_CENTS 是 0（盘中不做）或 1～97（¢，开场后的最高买价）"),
    ] {
        assert_eq!(RuleSettings::parse(&env_of(&[(k, v)]), None).unwrap_err(), want);
    }
    // the bot's /set: each a field of the oil group, saved over the settings file and written back as it would be
    let fields: Vec<&str> = crate::console::groups()
        .into_iter()
        .find(|(name, _)| *name == "原油")
        .unwrap()
        .1
        .iter()
        .map(|f| f.key)
        .collect();
    for k in [
        "RULE_OIL_SHUT_CENTS",
        "RULE_OIL_SHUT_LIVE_CENTS",
        "RULE_OIL_SHUT_BPS",
        "RULE_OIL_SHUT_LIVE_BPS",
        "RULE_OIL_SHUT_MID_BPS",
        "RULE_OIL_SHUT_FROM_S",
    ] {
        assert!(fields.contains(&k), "{k}");
    }
    let saved: crate::console::Saved = [
        ("RULE_OIL_SHUT_BPS", "8"),
        ("RULE_OIL_SHUT_LIVE_BPS", "1.5"),
        ("RULE_OIL_SHUT_MID_BPS", "3.5"),
        ("RULE_OIL_SHUT_FROM_S", "120"),
        ("RULE_OIL_SHUT_LIVE_CENTS", "75"),
    ]
    .iter()
    .map(|(k, v)| (k.to_string(), v.to_string()))
    .collect();
    let (s, _) = crate::console::build(&Env::new(), &saved, "paper").unwrap();
    assert_eq!(
        (s.follow.clone(), s.live_price("oil_shut")),
        (Follow { bps: 8.0, live_bps: 1.5, mid_bps: 3.5, from_s: 120.0, from_each: [None; 4] }, 75)
    );
    let now = crate::console::current(&s, 0.0);
    for (k, v) in &saved {
        assert_eq!(now.get(k), Some(v), "{k}");
    }
}

/// gold's course judged by Binance's premium (RULE_GOLD_LIVE_JUDGE premium): live_rig's rig so set, XAUUSDT's feed.
fn gold_premium_rig(clock_ms: i64, pairs: &[(&str, &str)]) -> (Rig, Rc<crate::index::IndexFeed>) {
    let feed =
        Rc::new(crate::index::IndexFeed::new(&["XAUUSDT"], "https://fapi.binance.test", "wss://fstream.binance.test/market"));
    let mut all = vec![("RULE_GOLD_SHUT_LIVE_CENTS", "80"), ("RULE_GOLD_LIVE_JUDGE", "premium")];
    all.extend_from_slice(pairs);
    let r = rig_full(clock_ms, Store::memory(), FakePredict::new(), &all, Some(feed.clone()));
    (r, feed)
}

/// XAUUSDT now: the index and the mark price, of one moment (100 ms ago), the clock 100 ms on first (each newer than the last).
fn gold_binance(r: &Rig, feed: &crate::index::IndexFeed, index: &str, mark: &str) {
    r.advance(100);
    let now = r.clock.get();
    if feed.price("XAUUSDT").is_none() {
        feed.push_index("XAUUSDT", dec(index) - dec("0.01"), now - 1_100, now - 1_000); // (as binance(): a first index)
    }
    feed.push_mark("XAUUSDT", dec(mark), now - 100);
    feed.push_index("XAUUSDT", dec(index), now - 100, now);
}

#[test]
fn gold_s_course_can_be_judged_by_binance_s_premium() {
    run(async {
        let (r, feed) = gold_premium_rig(start() - 60_000, &[]);
        r.found().await;
        r.clock.set(start() + 90_000); // a minute and a half into the window
        r.me.borrow().track.get(&slug_of(start())).unwrap().borrow_mut().look_ms = 0;
        feed.candles.borrow_mut().insert(("XAUUSDT".into(), start() - 60_000), dec("4000"));
        // the index 1 basis point ahead — what the old judge (0.5) buys on —, the mark price 10 under it: the creep back takes
        // 10.6 × (1 − e^(−13.5/31)) = 3.7 of it — Up expected 2.7 behind
        gold_binance(&r, &feed, "4000.4", "3996.4");
        r.push(MID, book(&[("0.70", "100")], &[]));
        assert!(r.created().is_empty(), "{}", r.word());
        assert!(r.word().starts_with("盘中：按价差：溢价 -10.0 基点、指数比起点 +1.0 基点，涨预期领先 -2.7 基点，不到门槛 3 基点"), "{}", r.word());
        // the mark price 10 over it: Up expected 4.3 ahead — bought, at the course's price
        gold_binance(&r, &feed, "4000.41", "4004.41");
        let created = r.created();
        assert_eq!(created.len(), 1, "{}", r.word());
        assert_eq!(created[0]["data"]["order"]["tokenId"], TOKEN_UP);
        assert_eq!(created[0]["data"]["pricePerShare"], (80 * 10u128.pow(16)).to_string());
        r.sends().await;
        assert!(r.order(0).is_true("live"));
        // the last check before an order goes out: on the premium as well — turned, the order would not go
        let hash = r.order(0).s("hash");
        r.me.borrow_mut().sending.insert(hash.clone(), slug_of(start()));
        assert_eq!(r.me.borrow().before_send(&hash), "");
        gold_binance(&r, &feed, "4000.42", "3996.42");
        let why = r.me.borrow().before_send(&hash);
        assert!(why.starts_with("盘中：按价差：溢价 -10.0 基点"), "{why}");
        // a stale feed: no judging at all
        r.advance(6_000);
        assert!(r.me.borrow().before_send(&hash).starts_with("盘中：币安指数 7 秒没更新"), "{}", r.me.borrow().before_send(&hash));
        // /status says how the course is judged
        let status = r.me.borrow().status();
        assert!(status.contains("｜盘中 ≤80¢（按币安价差：已走的加上价差还会拉的，预期领先 ≥3 基点才买，中性 0.6 基点）"), "{status}");
    });
}

#[test]
fn gold_s_reopen_judged_by_the_premium_buys_down_on_its_own_side() {
    run(async {
        let (r, feed) = gold_premium_rig(start() + 3_600_000 + 120_000, &[("RULE_GOLD_OPEN_LIVE_CENTS", "80")]);
        let at = start() + 3_600_000; // 18:00 New York: the reopen's first window
        let w = r.me.borrow_mut().new_win("gold_open", at);
        feed.candles.borrow_mut().insert(("XAUUSDT".into(), at - 60_000), dec("4000"));
        let rule = crate::rules::rule_of("gold_open").unwrap();
        let guard = || {
            let t = r.me.borrow();
            let now = t.now();
            t.premium_guard(rule, &w.borrow(), now)
        };
        // 2 basis points under the start, the mark price 5 under the index (5.6 from where it stands still): Down 3.9 ahead
        gold_binance(&r, &feed, "3999.2", "3997.2");
        assert_eq!(guard(), "");
        // the mark price 5 over it: the creep up eats the lead — Down 0.5 ahead, not 3
        gold_binance(&r, &feed, "3999.21", "4001.21");
        assert!(guard().contains("指数比起点 -2.0 基点，跌预期领先 0.5 基点，不到门槛 3 基点"), "{}", guard());
        // RULE_GOLD_LIVE_BPS and RULE_GOLD_LIVE_MID_BPS are the settings': a threshold of 0.3 — bought; the index standing still
        // at 5 over it — nothing pulls back: Down 2.0 ahead
        r.me.borrow_mut().settings.gold_live.bps = 0.3;
        assert_eq!(guard(), "");
        r.me.borrow_mut().settings.gold_live.bps = 3.0;
        r.me.borrow_mut().settings.gold_live.mid_bps = 5.0;
        assert!(guard().contains("跌预期领先 2.0 基点"), "{}", guard());
    });
}

#[test]
fn gold_s_course_judge_is_a_setting_the_old_one_the_default() {
    use crate::config::{Env, GoldLive, RuleSettings};
    let s = RuleSettings::parse(&Env::new(), None).unwrap();
    assert_eq!(s.gold_live, GoldLive { judge: "lead".into(), bps: 3.0, mid_bps: 0.6 });
    assert!(!s.gold_live.by_premium());
    // (the settings a Config falls back on are the ones an empty settings file parses to — the oil break rule's as well)
    assert_eq!((RuleSettings::default().gold_live, RuleSettings::default().follow), (s.gold_live.clone(), s.follow.clone()));
    assert_eq!(
        RuleSettings::parse(&env_of(&[("RULE_GOLD_LIVE_JUDGE", "spread")]), None).unwrap_err(),
        "RULE_GOLD_LIVE_JUDGE 只能是 lead（指数比起点领先才买，原来的）或 premium（按币安价差算预期领先，和原油一样）"
    );
    assert!(RuleSettings::parse(&env_of(&[("RULE_GOLD_LIVE_JUDGE", " Premium ")]), None).unwrap().gold_live.by_premium());
    assert_eq!(
        RuleSettings::parse(&env_of(&[("RULE_GOLD_LIVE_BPS", "0.1")]), None).unwrap_err(),
        "RULE_GOLD_LIVE_BPS 应在 0.5～100 之间，现在是 0.1"
    );
    // the bot's /set: fields of the gold group, saved over the settings file and written back as it would be
    let fields: Vec<&str> =
        crate::console::groups().into_iter().find(|(name, _)| *name == "黄金").unwrap().1.iter().map(|f| f.key).collect();
    for k in ["RULE_GOLD_LIVE_JUDGE", "RULE_GOLD_LIVE_BPS", "RULE_GOLD_LIVE_MID_BPS"] {
        assert!(fields.contains(&k), "{k}");
    }
    let values: serde_json::Map<String, Value> =
        [("RULE_GOLD_LIVE_JUDGE", "PREMIUM"), ("RULE_GOLD_LIVE_BPS", "5"), ("RULE_GOLD_LIVE_MID_BPS", "-1")]
            .iter()
            .map(|(k, v)| (k.to_string(), json!(v)))
            .collect();
    let saved = crate::console::clean(&values).unwrap();
    let (s, _) = crate::console::build(&Env::new(), &saved, "paper").unwrap();
    assert_eq!(s.gold_live, GoldLive { judge: "premium".into(), bps: 5.0, mid_bps: -1.0 });
    let now = crate::console::current(&s, 0.0);
    assert_eq!(
        ["RULE_GOLD_LIVE_JUDGE", "RULE_GOLD_LIVE_BPS", "RULE_GOLD_LIVE_MID_BPS"].map(|k| now.get(k).cloned().unwrap_or_default()),
        ["premium".to_string(), "5".to_string(), "-1".to_string()]
    );
}

#[test]
fn an_order_in_the_last_two_minutes_is_signed_to_expire_where_predict_takes_it() {
    use crate::taker::look::expiry_for;
    let s = start();
    let line = s / 1000;
    assert_eq!(expiry_for(s, taker::STOP_MS, s - 3_600_000), line - taker::EXPIRY_BEFORE_S);
    assert_eq!(expiry_for(s, taker::STOP_MS, s - 136_000), line - taker::EXPIRY_BEFORE_S);
    assert_eq!(expiry_for(s, taker::STOP_MS, s - 134_000), line + 115);
    for now in [s - 134_000, s - 60_000, s - taker::STOP_MS] {
        // (one value for the whole stretch, two minutes and ten seconds clear of the last order that may go out)
        assert_eq!(expiry_for(s, taker::STOP_MS, now), line + 115);
        assert!(expiry_for(s, taker::STOP_MS, now) * 1000 - now >= 130_000, "{now}");
    }
    run(async {
        // an offer a minute before the start (as 11-24 18:15's, which Predict refused: "expiry is too soon"): bought — signed
        // to expire past the start, where Predict takes it; the order signed beforehand is the one sent; what rests withdrawn
        let r = rig(start() - 60_000, &[("RULE_FAST_HOURS", "00:00-24:00")]);
        r.found().await;
        {
            let mut t = r.me.borrow_mut();
            let now = t.now();
            let _ = t.pace(now);
            look::presign(&mut t, now);
        }
        r.push(MID, book(&[("0.55", "100")], &[]));
        assert_eq!(r.created().len(), 1, "{}", r.word());
        assert_eq!(r.created()[0]["data"]["order"]["expiration"], (start() / 1000 + 115).to_string());
        r.sends().await;
        let o = r.order(0);
        assert_eq!((o.state(), o.i("expires")), ("open", start() / 1000 + 115), "{o:?}");
        assert_eq!(r.me.borrow().presign_hits, 1);
        r.advance(taker::FILL_READ_MS);
        orders::follow(&r.me).await;
        r.advance(1_000);
        orders::follow(&r.me).await;
        assert!(r.order(0).t("removed"), "{:?}", r.order(0));
    });
    run(async {
        // the course's last two minutes alike: signed to expire past the end
        let (r, feed) = live_rig(start() - 60_000);
        r.found().await;
        r.clock.set(start() + 14 * 60_000); // a minute before the end
        r.me.borrow().track.get(&slug_of(start())).unwrap().borrow_mut().look_ms = 0;
        feed.candles.borrow_mut().insert(("XAUUSDT".into(), start() - 60_000), dec("4000"));
        let now = r.clock.get();
        feed.push_index("XAUUSDT", dec("4000.4"), now - 50, now);
        r.push(MID, book(&[("0.70", "100")], &[]));
        assert_eq!(r.created().len(), 1, "{}", r.word());
        assert_eq!(r.created()[0]["data"]["order"]["expiration"], ((start() + 15 * 60_000) / 1000 + 115).to_string());
        r.sends().await;
        assert_eq!(r.order(0).state(), "open");
    });
}

#[test]
fn first_minute_no_dearer_than_before() {
    run(async {
        let (r, feed) = live_rig(start() - 60_000);
        r.found().await;
        r.clock.set(start() + 20_000);
        r.me.borrow().track.get(&slug_of(start())).unwrap().borrow_mut().look_ms = 0;
        feed.candles.borrow_mut().insert(("XAUUSDT".into(), start() - 60_000), dec("4000"));
        let now = r.clock.get();
        feed.push_index("XAUUSDT", dec("4001"), now - 100, now);
        r.push(MID, book(&[("0.70", "100")], &[]));
        assert!(r.created().is_empty()); // 70¢ is above the 58¢ before the window: not in the first minute
        r.push(MID, book(&[("0.57", "10")], &[]));
        assert_eq!(r.created().len(), 1, "{}", r.word());
        assert_eq!(r.created()[0]["data"]["pricePerShare"], (58 * 10u128.pow(16)).to_string());
        r.sends().await;
    });
}

/// ``n`` windows ``every`` ms apart already on the records (settled, an order each), as a service that has run a while has them.
fn history(r: &Rig, n: i64, every: i64) {
    let mut t = r.me.borrow_mut();
    let now = t.now();
    for i in 0..n {
        let at = now - (i + 1) * every;
        let slug = format!("xau-updown-15m-{}", at / 1000);
        let rec = json!({"slug": slug, "rule": "gold_shut", "card": "XAU-15M", "side": "up", "mode": "on", "name": "黄金 15分涨跌",
            "start_ms": at, "end_ms": at + 900_000, "market_id": format!("{i}"), "index_set": 1, "cents": 58, "result": "up", "pnl": 1.5,
            "settled_day": day_of(at), "orders": [{"hash": format!("0x{i:064x}"), "id": format!("o{i}"), "state": "final", "shares": 50.0,
            "limit": 0.58, "filled": 50.0, "avg": 0.55, "fee_bps": 200, "at": at - 60_000, "expires": at / 1000 - 5,
            "sent_wall": at - 60_000, "seen_wall": at - 60_001, "answered_wall": at - 59_950}]});
        t.recs.insert(slug, rec.as_object().cloned().unwrap());
    }
}

/// The hot path's own time: a pushed frame taken (parsed, merged) to the order's request handed to the transport — the
/// window's look, the sizing, the signing (or the presigned order), the record, the journal. Not in it: the frame's
/// decompression, TLS, the system's send, the writes of the recorder's and the store's threads (README “快了多少” says so).
/// `cargo test --release bench -- --ignored --nocapture`
#[test]
#[ignore]
fn bench_hot_path() {
    run(async {
        for presign in [false, true] {
            let mut took = vec![];
            for round in 0..200 {
                let r = rig(start() - 3_600_000, if presign { &[("RULE_FAST_HOURS", "00:00-24:00")] } else { &[] });
                history(&r, 600, 3 * 3_600_000);
                r.found().await;
                r.api.create_delay.set(0.001); // (the answer later, as from the network: the time is the way out alone)
                // (signed in and the allowance read beforehand, as the warm-up does before a busy stretch)
                let api = r.me.borrow().api.clone();
                api.ensure_auth().await.unwrap();
                flow::read_allowance(&r.me, "CTF_EXCHANGE").await.unwrap();
                if presign {
                    let mut t = r.me.borrow_mut();
                    let now = t.now();
                    let _ = t.pace(now);
                    look::presign(&mut t, now);
                }
                let frame = serde_json::to_string(&json!({"type": "M", "topic": format!("predictOrderbook/{MID}"),
                    "data": book(&[("0.55", "100"), ("0.56", "40"), ("0.60", "300")], &[("0.40", "50"), ("0.39", "80")])}))
                .unwrap();
                let began = std::time::Instant::now();
                let msg: Value = serde_json::from_str(&frame).unwrap();
                r.stream.take(MID, &msg["data"]);
                let elapsed = began.elapsed().as_secs_f64() * 1e6;
                if r.created().len() != 1 {
                    let t = r.me.borrow();
                    let w = t.track.get(&slug_of(start())).unwrap().borrow();
                    panic!(
                        "round {round} presign {presign}: {} | busy {} look_ms {} now {} first_ticks {} changed {:?} running {} mode {}",
                        w.word,
                        w.busy,
                        w.look_ms,
                        t.now(),
                        t.first_ticks,
                        t.stream.changed.borrow(),
                        t.running,
                        t.settings.mode
                    );
                }
                if round >= 20 {
                    took.push(elapsed);
                }
                r.sends().await;
            }
            took.sort_by(|a, b| a.partial_cmp(b).unwrap());
            println!(
                "{}（记录里已有 600 场）：推送到达→请求交给网络 中位 {:.0} µs（最快 {:.0} µs，p90 {:.0} µs）",
                if presign { "预先签好" } else { "当场签名" },
                took[took.len() / 2],
                took[0],
                took[took.len() * 9 / 10]
            );
        }
    });
}

#[test]
#[ignore]
fn bench_hot_path_parts() {
    run(async {
        let (mut parse, mut look_ms, mut sign) = (vec![], vec![], vec![]);
        for round in 0..200 {
            let r = rig(start() - 3_600_000, &[]);
            r.found().await;
            r.api.create_delay.set(0.001);
            let api = r.me.borrow().api.clone();
            api.ensure_auth().await.unwrap();
            flow::read_allowance(&r.me, "CTF_EXCHANGE").await.unwrap();
            let hook = r.stream.on_change.borrow_mut().take();
            let data = book(&[("0.55", "100"), ("0.56", "40"), ("0.60", "300")], &[("0.40", "50"), ("0.39", "80")]);
            let began = std::time::Instant::now();
            r.stream.take(MID, &data);
            let a = began.elapsed().as_secs_f64() * 1e6;
            *r.stream.on_change.borrow_mut() = hook;
            let began = std::time::Instant::now();
            flow::on_change(&r.me, MID);
            let b = began.elapsed().as_secs_f64() * 1e6;
            assert_eq!(r.created().len(), 1);
            let wallet = r.me.borrow().wallet.clone().unwrap();
            let order = crate::wallet::build_order(&wallet, "CTF_EXCHANGE", TOKEN_UP, 29 * WEI, 50 * WEI, 200, 1_800_000_000, round as u64);
            let began = std::time::Instant::now();
            let _ = wallet.sign_order(&order).unwrap();
            let c = began.elapsed().as_secs_f64() * 1e6;
            if round >= 20 {
                parse.push(a);
                look_ms.push(b);
                sign.push(c);
            }
            r.sends().await;
        }
        for (name, xs) in [("收盘口（解析+存）", &mut parse), ("看盘+下单（到交给网络）", &mut look_ms), ("签名一张", &mut sign)]
        {
            xs.sort_by(|a, b| a.partial_cmp(b).unwrap());
            println!("{name}：中位 {:.1} µs（最快 {:.1}）", xs[xs.len() / 2], xs[0]);
        }
        // a deep book taken with the books' recording off, then on (a state on disk): what writing it down adds — after the
        // look, so never on an order's way
        let asks: Vec<(String, String)> = (0..30).map(|i| (format!("0.{}", 60 + i), format!("{}", 100 + i))).collect();
        let bids: Vec<(String, String)> = (0..30).map(|i| (format!("0.{}", 40 - i), format!("{}", 100 + i))).collect();
        let mut took = [vec![], vec![]];
        for (recorded, times) in took.iter_mut().enumerate() {
            let r = if recorded == 1 { recording_rig("bench-record", &[]).0 } else { rig(start() - 3_600_000, &[]) };
            r.found().await;
            assert_eq!(r.me.borrow().recorder.is_some(), recorded == 1);
            let _hook = r.stream.on_change.borrow_mut().take();
            let base = crate::util::now_ms();
            for round in 0..2_200i64 {
                let size = (100 + round).to_string();
                let mut offers: Vec<(&str, &str)> = asks.iter().map(|(p, q)| (p.as_str(), q.as_str())).collect();
                offers[0].1 = &size;
                let wanted: Vec<(&str, &str)> = bids.iter().map(|(p, q)| (p.as_str(), q.as_str())).collect();
                let mut data = book(&offers, &wanted);
                data["version"] = json!(base + round);
                let began = std::time::Instant::now();
                r.stream.take(MID, &data);
                if round >= 200 {
                    times.push(began.elapsed().as_secs_f64() * 1e6);
                }
            }
            times.sort_by(|a, b| a.partial_cmp(b).unwrap());
            if let Some(recorder) = r.me.borrow().recorder.as_ref() {
                assert!(recorder.flush(10.0) && recorder.lost.get() == 0 && recorder.lines.get() >= 2_200);
            }
        }
        println!("收一份 30 档的盘口：中位 {:.1} µs；开着录制：中位 {:.1} µs（多出来的在订单发出之后）", took[0][took[0].len() / 2], took[1][took[1].len() / 2]);
    });
}

#[test]
fn with_no_journal_an_order_waits_for_its_own_record() {
    run(async {
        // no journal (it did not open, or the disk refused its line) and a database that takes no write: the order's own record
        // must reach the disk before its request leaves — it never does here, so nothing is sent
        let dir = std::env::temp_dir().join(format!("ruletaker-nojournal-{}-{}", std::process::id(), crate::util::now_ms()));
        let path = dir.join("t.sqlite3").to_string_lossy().to_string();
        let r = rig_with(start() - 3_600_000, Store::open(&path).unwrap(), FakePredict::new(), &[]);
        r.found().await;
        assert!(r.me.borrow().store.flush(10.0));
        {
            let mut t = r.me.borrow_mut();
            t.journal.file = None;
            t.flush_wait_s = 0.3;
        }
        let lock = rusqlite::Connection::open(&path).unwrap();
        lock.execute_batch("BEGIN EXCLUSIVE").unwrap();
        r.push(MID, book(&[("0.55", "100")], &[]));
        r.sends().await;
        assert!(r.created().is_empty(), "sent with its record not on disk");
        let o = r.order(0);
        assert_eq!(o.state(), "not_sent");
        assert!(o.s("error").contains("数据库写入未完成"), "{}", o.s("error"));
        drop(lock);
    });
}

fn store_at(name: &str) -> (std::path::PathBuf, String) {
    let dir = std::env::temp_dir().join(format!("ruletaker-{name}-{}-{}", std::process::id(), crate::util::now_ms()));
    let path = dir.join("t.sqlite3").to_string_lossy().to_string();
    (dir, path)
}

#[test]
fn a_row_the_store_cannot_read_pauses_the_start_and_is_kept_aside() {
    run(async {
        // the operator's pause saved, then its row damaged on the disk (a record's too, and a row of no weight): the start
        // pauses — never takes the pause as lifted — keeps each row aside as it was, and says so
        let (dir, path) = store_at("damaged");
        {
            let mut store = Store::open(&path).unwrap();
            store.put("control:paused", &json!("手动暂停"));
            assert!(store.flush(10.0));
        }
        let db = rusqlite::Connection::open(&path).unwrap();
        db.execute("UPDATE kv SET value = '{\"broken' WHERE key = 'control:paused'", []).unwrap();
        db.execute("INSERT INTO kv (key, value, updated) VALUES ('rule:x', '{\"slug\": NaN}', 0)", []).unwrap();
        db.execute("INSERT INTO kv (key, value, updated) VALUES ('note:x', 'not json', 0)", []).unwrap();
        drop(db);
        let r = rig_with(start() - 3_600_000, Store::open(&path).unwrap(), FakePredict::new(), &[]);
        {
            let t = r.me.borrow();
            assert!(t.paused.contains("control:paused、rule:x") && !t.paused.contains("note:x"), "{}", t.paused);
            assert!(t.block(0.0, None).starts_with("已暂停（数据库里"), "{}", t.block(0.0, None));
            assert_eq!(t.store.get_str("unreadable:control:paused"), "{\"broken");
            assert_eq!(t.store.get_str("unreadable:note:x"), "not json");
            assert!(t.store.flush(10.0));
        }
        drop(r);
        // the next start: nothing unreadable any more, and paused still (the pause saved) until /resume
        assert!(Store::open(&path).unwrap().unreadable.is_empty());
        let again = rig_with(start() - 3_600_000, Store::open(&path).unwrap(), FakePredict::new(), &[]);
        assert!(again.me.borrow().paused.contains("control:paused"), "{}", again.me.borrow().paused);
        assert!(again.me.borrow().store.get_str("unreadable:rule:x").contains("NaN"));
        assert!(again.me.borrow().store.flush(10.0));
        drop(again);
        // a row the database cannot give at all: nothing starts
        let db = rusqlite::Connection::open(&path).unwrap();
        db.execute("INSERT INTO kv (key, value, updated) VALUES (NULL, '1', 0)", []).unwrap();
        drop(db);
        let failed = Store::open(&path).err().unwrap_or_default();
        assert!(failed.contains("数据库读不了"), "{failed}");
        let _ = std::fs::remove_dir_all(dir);
    });
}

#[test]
fn a_journal_that_cannot_be_read_is_kept_and_pauses_the_start() {
    run(async {
        let (dir, path) = store_at("journal-unread");
        let journal = format!("{path}{}", taker::journal::JOURNAL_SUFFIX);
        std::fs::create_dir_all(&journal).unwrap(); // (a read of it fails — and not for want of it)
        let r = rig_with(start() - 3_600_000, Store::open(&path).unwrap(), FakePredict::new(), &[]);
        let paused = r.me.borrow().paused.clone();
        assert!(paused.contains("订单日志") && paused.contains("读不出来") && paused.ends_with("/resume"), "{paused}");
        assert!(std::path::Path::new(&journal).is_dir());
        let _ = std::fs::remove_dir_all(dir);
    });
}

#[test]
fn a_mode_switched_while_a_save_waits_for_the_disk_stays() {
    run(async {
        // a save of the control page's settings waits for the database; the mode switched off meanwhile must stay off
        let (_dir, path) = store_at("save-race");
        let r = rig_with(start() - 3_600_000, Store::open(&path).unwrap(), FakePredict::new(), &[]);
        assert!(r.me.borrow().store.flush(10.0));
        r.me.borrow_mut().flush_wait_s = 5.0;
        let lock = rusqlite::Connection::open(&path).unwrap();
        lock.execute_batch("BEGIN EXCLUSIVE").unwrap();
        let me = r.me.clone();
        let save = tokio::task::spawn_local(async move {
            let mut values = serde_json::Map::new();
            values.insert("RULE_GOLD_SHUT_CENTS".into(), json!("61"));
            control::save_settings(&me, &values, control::By::Page).await
        });
        crate::sync::sleep(0.05).await;
        let me = r.me.clone();
        let stop = tokio::task::spawn_local(async move { control::control(&me, "mode", "off").await });
        crate::sync::sleep(0.05).await;
        assert_eq!(r.me.borrow().settings.mode, "off");
        drop(lock); // (the database takes the writes again)
        let saved = save.await.unwrap();
        assert!(matches!(&saved, control::SaveResult::Done(m) if m.contains("已保存")), "{saved:?}");
        assert!(stop.await.unwrap().contains("规则吃单改成：关"));
        let t = r.me.borrow();
        assert_eq!(t.settings.mode, "off", "the save put the mode back");
        assert_eq!(t.settings.price("gold_shut"), 61);
        assert!(!t.block(0.0, None).is_empty());
    });
}

#[test]
fn a_save_the_disk_did_not_take_is_never_told_as_saved() {
    run(async {
        let (_dir, path) = store_at("save-late");
        let r = rig_with(start() - 3_600_000, Store::open(&path).unwrap(), FakePredict::new(), &[]);
        assert!(r.me.borrow().store.flush(10.0));
        r.me.borrow_mut().flush_wait_s = 0.3;
        let lock = rusqlite::Connection::open(&path).unwrap();
        lock.execute_batch("BEGIN EXCLUSIVE").unwrap();
        let q = HashMap::new();
        let mut h = HashMap::new();
        h.insert("x-rt".to_string(), "1".to_string());
        let body = br#"{"values":{"RULE_GOLD_SHUT_CENTS":"62"},"sure":true}"#;
        let reply = crate::server::route(&r.me, "", "POST", "/api/settings", &q, &h, body).await;
        let v: Value = serde_json::from_str(&reply.body).unwrap();
        assert_eq!(v["ok"], false, "{v}");
        assert_eq!(v["applied"], true, "{v}");
        assert!(v["message"].as_str().unwrap().contains("还没写进数据库"), "{v}");
        assert_eq!(r.me.borrow().settings.price("gold_shut"), 62); // (in force now, said so)
        // the pause the same: in force, and said when it is not on disk yet
        let reply = control::control(&r.me, "pause", "test").await;
        assert!(reply.contains("已暂停") && reply.contains("还没写进数据库"), "{reply}");
        drop(lock);
    });
}

#[test]
fn the_order_test_holds_to_the_hard_switch_and_the_pause() {
    run(async {
        let r = rig(start() - 3_600_000, &[("LIVE_TRADING_ALLOWED", "off")]);
        // (a market ready for the test, as it would be: the switch alone holds it)
        r.api.list(MID, &format!("btc-updown-15m-{}", (r.clock.get() - r.clock.get() % 900_000) / 1000), "OPEN");
        r.api.books.borrow_mut().insert(MID.into(), json!({"bids": [["0.40", "10"]], "asks": [["0.60", "10"]]}));
        let text = control::order_test(&r.me).await;
        assert!(text.contains("LIVE_TRADING_ALLOWED"), "{text}");
        assert!(r.created().is_empty());
        let r = rig(start() - 3_600_000, &[]);
        r.found().await;
        r.api.books.borrow_mut().insert(MID.into(), json!({"bids": [["0.40", "10"]], "asks": [["0.60", "10"]]}));
        control::control(&r.me, "pause", "test").await;
        let text = control::order_test(&r.me).await;
        assert!(text.contains("已暂停"), "{text}");
        assert!(r.created().is_empty());
        // … and the day's loss stop, as the pause
        let r = rig(start() - 3_600_000, &[("RULE_MAX_DAILY_LOSS_USD", "25")]);
        r.found().await;
        r.api.books.borrow_mut().insert(MID.into(), json!({"bids": [["0.40", "10"]], "asks": [["0.60", "10"]]}));
        {
            let mut t = r.me.borrow_mut();
            let now = t.now();
            t.loss_stop = crate::obj! {"day" => crate::util::day_of(now), "pnl" => -30.0, "floor" => -25.0, "at" => now};
        }
        let text = control::order_test(&r.me).await;
        assert!(text.contains("今天不再开新单") && text.contains("也是真实的单，也不做"), "{text}");
        assert!(r.created().is_empty());
    });
}

#[test]
fn a_pause_during_a_new_connection_holds_the_order() {
    run(async {
        // the order passed its checks, then waits for a new connection's handshake: the pause that comes meanwhile holds it
        let r = rig(start() - 3_600_000, &[]);
        r.found().await;
        r.api.connect_delay.set(0.05);
        r.push(MID, book(&[("0.55", "100")], &[]));
        let me = r.me.clone();
        tokio::task::spawn_local(async move {
            control::control(&me, "pause", "test").await;
        });
        r.sends().await;
        assert!(r.created().is_empty(), "the order went out after the pause");
        let o = r.order(0);
        assert_eq!(o.state(), "not_sent");
        assert!(o.s("error").contains("已暂停"), "{}", o.s("error"));
    });
}

#[test]
fn an_order_test_whose_answer_is_lost_is_found_by_its_hash_and_withdrawn() {
    run(async {
        let r = rig(start() - 3_600_000, &[]);
        r.found().await;
        r.api.books.borrow_mut().insert(MID.into(), json!({"bids": [["0.40", "10"]], "asks": [["0.60", "10"]]}));
        r.api.lose_answer.set(true);
        let text = control::order_test(&r.me).await;
        assert!(text.contains("应答没收到"), "{text}");
        assert!(text.contains("按哈希找到了：订单 #id1"), "{text}");
        assert!(text.contains("3/4 撤单成功"), "{text}");
        assert_eq!(*r.api.removed.borrow(), vec!["id1".to_string()]);
        // and when Predict has no such order: said as unknown, never as not placed
        let r = rig(start() - 3_600_000, &[]);
        r.found().await;
        r.api.books.borrow_mut().insert(MID.into(), json!({"bids": [["0.40", "10"]], "asks": [["0.60", "10"]]}));
        r.me.borrow_mut().lookup_s = 0.01;
        *r.api.create_error.borrow_mut() = Some(RemoteError::new("网络错误 (TimeoutError: timed out)"));
        let text = control::order_test(&r.me).await;
        assert!(text.contains("下单结果未知"), "{text}");
        assert!(!text.contains("结论：❌") && !text.contains("这张测试单没下成"), "{text}");
    });
}

// -- the second review --

#[test]
fn the_day_s_loss_stop_holds_after_a_later_profit_until_resume() {
    run(async {
        let (_dir, path) = store_at("loss-stop");
        let pairs = [("RULE_MAX_DAILY_LOSS_USD", "10")];
        let r = rig_with(start() - 3_600_000, Store::open(&path).unwrap(), FakePredict::new(), &pairs);
        r.found().await;
        let settle = |t: &mut Taker, key: &str, pnl: f64| {
            let day = t.now();
            let rec = json!({"slug": key, "mode": "on", "rule": "gold_shut", "side": "up", "pnl": pnl, "orders": [],
                             "settled_day": day_of(day), "start_ms": day});
            t.recs.insert(key.into(), rec.as_object().cloned().unwrap());
            t.hold_loss_stop(); // (as a settlement does)
        };
        settle(&mut r.me.borrow_mut(), "a", -12.0); // -$12 settled: the $10 line passed
        assert!(r.me.borrow().block(0.0, None).contains("停机线"));
        // a profit settled later the same day (-$7 now, over the line again): the stop holds all the same
        settle(&mut r.me.borrow_mut(), "b", 5.0);
        let why = r.me.borrow().block(0.0, None);
        assert!(why.contains("之后的盈利不解除"), "{why}");
        assert!(r.me.borrow().halted());
        r.push(MID, book(&[("0.55", "100")], &[]));
        assert!(r.created().is_empty(), "{}", r.word());
        assert!(r.me.borrow().status().contains("今天已停机"));
        // ... over a restart too
        assert!(r.me.borrow().store.flush(10.0));
        let again = rig_with(start() - 3_600_000, Store::open(&path).unwrap(), FakePredict::new(), &pairs);
        assert!(again.me.borrow().block(0.0, None).contains("之后的盈利不解除"));
        // /resume lifts it: another $10 from the P&L now (-$7 -> the line at -$17)
        let reply = control::control(&r.me, "resume", "").await;
        assert!(reply.contains("停机线移到 −$17.00"), "{reply}");
        assert_eq!(r.me.borrow().block(0.0, None), "");
        flow::turn(&r.me).await; // (a turn latches nothing over the new line)
        assert_eq!(r.me.borrow().block(0.0, None), "");
        // and the next day starts free
        let (_dir2, path2) = store_at("loss-stop-2");
        let r = rig_with(start() - 3_600_000, Store::open(&path2).unwrap(), FakePredict::new(), &pairs);
        settle(&mut r.me.borrow_mut(), "a", -12.0);
        r.advance(crate::util::DAY_MS);
        assert_eq!(r.me.borrow().loss_stop_why(), "");
    });
}

#[test]
fn a_resumed_day_s_floor_follows_the_cap_and_may_be_zero() {
    run(async {
        let r = rig(start() - 3_600_000, &[("RULE_MAX_DAILY_LOSS_USD", "10")]);
        r.found().await;
        let settle = |t: &mut Taker, key: &str, pnl: f64| {
            let day = t.now();
            let rec = json!({"slug": key, "mode": "on", "rule": "gold_shut", "side": "up", "pnl": pnl, "orders": [],
                             "settled_day": day_of(day), "start_ms": day});
            t.recs.insert(key.into(), rec.as_object().cloned().unwrap());
            t.hold_loss_stop();
        };
        settle(&mut r.me.borrow_mut(), "a", -12.0);
        settle(&mut r.me.borrow_mut(), "b", 22.0); // +$10 now: the stop held all the same
        assert!(!r.me.borrow().loss_stop_why().is_empty());
        assert!(r.me.borrow().state()["loss_stop"].as_str().is_some_and(|w| w.contains("停机线")), "the console's resume");
        // resumed at exactly the cap: the line at $0 — a line, not a missing one
        let reply = control::control(&r.me, "resume", "").await;
        assert!(reply.contains("停机线移到 +$0.00"), "{reply}");
        assert_eq!(r.me.borrow().loss_floor(), Some(0.0));
        assert_eq!(r.me.borrow().state()["loss_stop"], json!(""));
        settle(&mut r.me.borrow_mut(), "c", -10.5); // -$0.50: under it
        assert!(r.me.borrow().block(0.0, None).contains("停机线"), "{}", r.me.borrow().block(0.0, None));
    });
    run(async {
        let r = rig(start() - 3_600_000, &[("RULE_MAX_DAILY_LOSS_USD", "10")]);
        r.found().await;
        let settle = |t: &mut Taker, key: &str, pnl: f64| {
            let day = t.now();
            let rec = json!({"slug": key, "mode": "on", "rule": "gold_shut", "side": "up", "pnl": pnl, "orders": [],
                             "settled_day": day_of(day), "start_ms": day});
            t.recs.insert(key.into(), rec.as_object().cloned().unwrap());
            t.hold_loss_stop();
        };
        settle(&mut r.me.borrow_mut(), "a", -12.0);
        let reply = control::control(&r.me, "resume", "").await; // -$12 -> the line at -$22
        assert!(reply.contains("停机线移到 −$22.00"), "{reply}");
        settle(&mut r.me.borrow_mut(), "b", -7.0); // -$19: over the line
        assert_eq!(r.me.borrow().block(0.0, None), "");
        // the cap tightened to $5 the same day: counted from the P&L at the resume, -$17 — under it now, stopped at once
        let mut values = serde_json::Map::new();
        values.insert("RULE_MAX_DAILY_LOSS_USD".into(), json!("5"));
        assert!(matches!(control::save_settings(&r.me, &values, control::By::Page).await, control::SaveResult::Done(_)));
        assert_eq!(r.me.borrow().loss_floor(), Some(-17.0));
        assert!(r.me.borrow().block(0.0, None).contains("停机线"), "{}", r.me.borrow().block(0.0, None));
        // and back to the deploy's $10: -$22 again (the stop reached meanwhile holds until /resume)
        assert!(matches!(control::reset_settings(&r.me, None, control::By::Page).await, control::SaveResult::Done(_)));
        assert_eq!(r.me.borrow().loss_floor(), Some(-22.0));
    });
    // the console's button resumes a loss stop as well as a pause, asked first
    assert!(crate::server::PAGE.contains("held=!!(s.paused||s.loss_stop)"));
    assert!(crate::server::PAGE.contains("if(s.loss_stop){if(confirm("));
}

#[test]
fn a_failed_renewal_with_the_token_still_good_holds_nothing_up() {
    run(async {
        let r = rig(start() - 3_600_000, &[]);
        r.found().await;
        flow::prepare(&r.me).await;
        assert!(r.me.borrow().ready());
        let api = r.me.borrow().api.clone();
        let now_s = crate::util::now_ms() / 1000;
        api.jwt_exp.set(now_s + 200); // good 200 s more: to be renewed ahead, still good for an order
        assert!(api.usable() && !api.fresh());
        *r.api.auth_error.borrow_mut() = Some("HTTP 502: Bad Gateway".into());
        flow::prepare(&r.me).await;
        assert!(r.me.borrow().ready(), "{}", r.me.borrow().not_ready_why());
        assert_eq!(r.me.borrow().block(0.0, None), "");
        // the token run out with the sign-in still down: that holds the orders
        api.jwt_exp.set(now_s + 20);
        flow::prepare(&r.me).await;
        assert!(r.me.borrow().not_ready_why().contains("502"), "{}", r.me.borrow().not_ready_why());
        // signed in again: free
        *r.api.auth_error.borrow_mut() = None;
        flow::prepare(&r.me).await;
        assert!(r.me.borrow().ready(), "{}", r.me.borrow().not_ready_why());
    });
}

#[test]
fn a_chain_node_s_empty_answer_is_an_error_never_a_zero() {
    run(async {
        let r = rig(start() - 3_600_000, &[]);
        r.found().await;
        flow::refresh_balance(&r.me).await;
        let before = r.me.borrow().usdt;
        assert!(before.is_some_and(|u| u > 0));
        let chain = r.me.borrow().chain.clone().unwrap();
        let account = format!("0x{}", "ab".repeat(20));
        for slip in [json!("0x"), Value::Null, json!("0x123"), json!("0xzz"), json!(format!("0x{}", "00".repeat(31)))] {
            *r.api.chain_slip.borrow_mut() = Some(slip.clone());
            assert!(chain.usdt_balance().await.is_err(), "{slip}");
            assert!(chain.allowance("CTF_EXCHANGE").await.is_err(), "{slip}");
            assert!(chain.account_owner(&account).await.is_err(), "{slip}");
            flow::refresh_balance(&r.me).await;
            assert_eq!(r.me.borrow().usdt, before, "{slip}: the balance read before kept");
            assert!(!r.me.borrow().balance_error.is_empty(), "{slip}");
        }
        // BNB's balance: a quantity, "0x0" for none
        *r.api.chain_slip.borrow_mut() = Some(json!("0x"));
        assert!(chain.bnb_balance().await.is_err());
        *r.api.chain_slip.borrow_mut() = Some(json!("0x0"));
        assert_eq!(chain.bnb_balance().await.unwrap(), 0);
        // a whole word of zeros is a zero: nothing there, an account the validator does not know
        *r.api.chain_slip.borrow_mut() = Some(json!(format!("0x{}", "00".repeat(32))));
        assert_eq!(chain.usdt_balance().await.unwrap(), 0);
        assert_eq!(chain.account_owner(&account).await.unwrap(), format!("0x{}", "0".repeat(40)));
    });
}

#[test]
fn a_failed_balance_read_backs_off_on_its_own_clock_in_a_busy_stretch() {
    run(async {
        let r = rig(start() - 50_000, &[]); // (busy: the start within a minute — the balance read every 20 s)
        r.found().await;
        flow::refresh_balance(&r.me).await;
        let due = |r: &Rig| {
            let t = r.me.borrow();
            flow::balance_due(&t, t.now(), taker::BALANCE_BUSY_MS)
        };
        r.advance(taker::BALANCE_BUSY_MS);
        assert!(due(&r));
        *r.api.chain_slip.borrow_mut() = Some(json!("0x"));
        flow::refresh_balance(&r.me).await;
        // its last good read 20 s and more old, yet no read again before 15 s are out — then 30, then every minute
        for wait in [taker::BALANCE_RETRY_MS, 2 * taker::BALANCE_RETRY_MS, taker::BALANCE_RETRY_MAX_MS, taker::BALANCE_RETRY_MAX_MS] {
            r.advance(2_000);
            assert!(!due(&r), "a read 2 s after a failure");
            r.advance(wait - 2_000);
            assert!(due(&r), "{wait}");
            flow::refresh_balance(&r.me).await;
        }
        // read again: the backoff gone
        *r.api.chain_slip.borrow_mut() = None;
        r.advance(taker::BALANCE_RETRY_MAX_MS);
        flow::refresh_balance(&r.me).await;
        assert_eq!(r.me.borrow().balance_error, "");
        r.advance(taker::BALANCE_BUSY_MS);
        assert!(due(&r));
    });
}

#[test]
fn the_kept_reviews_and_order_tests_never_pile_up() {
    run(async {
        let r = rig(start() - 3_600_000, &[]);
        for days in 1..=12 {
            r.me.borrow_mut().review_data(days);
            r.advance(1_000);
        }
        let held: Vec<i64> = {
            let t = r.me.borrow();
            let mut d: Vec<i64> = t.review_held.keys().copied().collect();
            d.sort();
            d
        };
        assert_eq!(held, (5..=12).collect::<Vec<i64>>(), "the spans asked longest ago let go");
        // an order test's record goes KEEP_DAYS after it, as the windows' records do
        let now = r.me.borrow().now();
        {
            let mut t = r.me.borrow_mut();
            t.store.put("test:0xold", &json!({"at": now - taker::KEEP_DAYS * crate::util::DAY_MS - 1, "hash": "0xold"}));
            t.store.put("test:0xnew", &json!({"at": now - crate::util::DAY_MS, "hash": "0xnew"}));
            // … and a trial's
            t.store.put("trial:1", &json!({"at": now - taker::KEEP_DAYS * crate::util::DAY_MS - 1, "steps": []}));
            t.store.put("trial:2", &json!({"at": now - taker::KEEP_DAYS * crate::util::DAY_MS + 1, "steps": []}));
            t.plan(now);
        }
        let t = r.me.borrow();
        assert!(t.store.get("test:0xold").is_none());
        assert!(t.store.get("test:0xnew").is_some());
        assert!(t.store.get("trial:1").is_none());
        assert!(t.store.get("trial:2").is_some());
    });
}

#[test]
fn the_balance_keeps_what_an_unconfirmed_order_may_still_take() {
    run(async {
        let r = rig(start() - 3_600_000, &[]);
        r.found().await;
        r.me.borrow_mut().usdt = Some(100 * WEI);
        *r.api.create_error.borrow_mut() = Some(RemoteError::new("网络错误 (TimeoutError: timed out)"));
        r.push(MID, book(&[("0.55", "100")], &[]));
        r.sends().await;
        assert_eq!(r.order(0).state(), "unknown");
        // read again 20 s on, the chain still at $100 (nothing taken yet): the $29 the order may take stays aside
        r.advance(20_000);
        let read_again = |r: &Rig| {
            let mut t = r.me.borrow_mut();
            t.balance_asked_ms = t.now();
        };
        read_again(&r);
        let left = r.me.borrow().usd(None).unwrap();
        assert!((left - 71.0).abs() < 1e-9, "{left}");
        // resting on the book with 20 of its 50 matched (the chain has those): the unfilled 30 at 58¢ aside
        let key = crate::rules::rid(&slug_of(start()), "on");
        let hash = r.order(0).s("hash");
        let set = |r: &Rig, state: &str, filled: f64, filled_ms: i64| {
            let mut t = r.me.borrow_mut();
            let o = t.order_mut(&key, &hash).unwrap();
            o.insert("state".into(), json!(state));
            o.insert("filled".into(), json!(filled));
            o.insert("filled_ms".into(), json!(filled_ms));
        };
        let now = r.me.borrow().now();
        set(&r, "open", 20.0, now - 60_000);
        let left = r.me.borrow().usd(None).unwrap();
        assert!((left - (100.0 - 30.0 * 0.58)).abs() < 1e-9, "{left}");
        // filled since the read began (the chain may not have it yet): the whole order aside
        set(&r, "open", 20.0, now - 1_000);
        let left = r.me.borrow().usd(None).unwrap();
        assert!((left - 71.0).abs() < 1e-9, "{left}");
        // done, its fills older than the read: nothing aside (the chain has them)
        set(&r, "final", 50.0, now - 60_000);
        assert!((r.me.borrow().usd(None).unwrap() - 100.0).abs() < 1e-9);
    });
}

#[test]
fn an_order_whose_expiry_came_too_near_on_its_way_is_signed_again_at_once() {
    run(async {
        let r = rig(start() - 3_600_000, &[]);
        r.found().await;
        // on its way, the clock comes to within two minutes of the expiry it was signed with: held back at the last check
        let (me, clock, moved) = (Rc::downgrade(&r.me), r.clock.clone(), Rc::new(Cell::new(false)));
        let api = r.me.borrow().api.clone();
        let hook = moved.clone();
        *api.pre_send.borrow_mut() = Some(Rc::new(move || {
            if hook.replace(true) {
                return;
            }
            let Some(me) = me.upgrade() else { return };
            let expires = {
                let t = me.borrow();
                let rec = t.record(&slug_of(start()), Some("on")).unwrap();
                crate::rules::orders(rec).map(|o| o.i("expires")).max().unwrap()
            };
            clock.set(expires * 1000 - taker::SEND_MIN_LEFT_MS + 1);
        }));
        r.push(MID, book(&[("0.55", "100")], &[]));
        r.sends().await;
        assert!(moved.get());
        let o = r.order(0);
        assert!(o.state() == "not_sent" && o.s("error").starts_with("距订单签的到期时间不足"), "{o:?}");
        {
            let t = r.me.borrow();
            let w = t.track.get(&slug_of(start())).unwrap().borrow();
            assert_eq!((w.look_ms, w.held_back), (0, 1)); // looked at again at once, not half a minute on
        }
        // the next look: signed again, with an expiry Predict takes — and out
        r.push(MID, book(&[("0.54", "100")], &[]));
        r.sends().await;
        assert_eq!(r.created().len(), 1, "{}", r.word());
        let (sent, now) = (r.order(1), r.me.borrow().now());
        assert!(sent.i("expires") * 1000 - now >= taker::SEND_MIN_LEFT_MS, "{sent:?}");
    });
}

#[test]
fn an_order_that_got_no_connection_holds_nothing_and_is_tried_again_soon() {
    run(async {
        let r = rig(start() - 3_600_000, &[]);
        r.found().await;
        r.api.refuse_connect.set(true);
        r.push(MID, book(&[("0.55", "100")], &[]));
        r.sends().await;
        let o = r.order(0);
        assert_eq!(o.state(), "not_sent", "{}", o.s("error"));
        assert!(o.s("error").starts_with("连接没建立"));
        {
            let t = r.me.borrow();
            assert_eq!(held(t.record(&slug_of(start()), Some("on")).unwrap()), 0.0); // the window's shares all still free
            let w = t.track.get(&slug_of(start())).unwrap().borrow();
            assert_eq!(w.look_ms, t.now() + taker::CONNECT_RETRY_MS); // looked at again in a moment, not half a minute
        }
        r.api.refuse_connect.set(false);
        r.advance(taker::CONNECT_RETRY_MS + 1);
        r.push(MID, book(&[("0.54", "100")], &[]));
        r.sends().await;
        assert_eq!(r.created().len(), 1);
        assert_eq!(r.taker_amount(0), 50 * WEI); // the whole window, as if nothing had happened
    });
}

#[test]
fn an_empty_answer_never_closes_an_order_with_an_id() {
    run(async {
        let r = rig(start() - 3_600_000, &[]);
        r.found().await;
        r.push(MID, book(&[("0.55", "100")], &[]));
        r.sends().await;
        let o = r.order(0);
        assert_eq!((o.state(), o.s("id").as_str()), ("open", "id1"));
        // long past its end, Predict's read answers 200 with nothing in it: no word on the order — asked off the book all the
        // same, read again, not closed
        r.clock.set(o.i("expires") * 1000 + taker::GIVE_UP_MS + 1_000);
        r.api.order_reads.borrow_mut().push_back("empty");
        orders::follow(&r.me).await;
        let o = r.order(0);
        assert_eq!((o.state(), r.api.removed.borrow().len()), ("cancelling", 1), "{}", o.s("error"));
        assert!(o.s("error").contains("查单应答里没有"), "{}", o.s("error"));
        // the read back: its fills taken
        {
            let hash = o.s("hash");
            let mut orders = r.api.orders.borrow_mut();
            let row = orders.get_mut(&hash).unwrap();
            row.insert("status".into(), json!("FILLED"));
            row.insert("amountFilled".into(), json!((50 * WEI).to_string()));
        }
        r.advance(taker::UNKNOWN_EVERY_MS + 1);
        orders::follow(&r.me).await;
        let o = r.order(0);
        assert_eq!((o.state(), o.f("filled")), ("final", 50.0));
        // an order Predict never gave an id to: an empty answer is as good as its 404 (the API's own word for none)
        let api = r.me.borrow().api.clone();
        r.api.order_reads.borrow_mut().push_back("empty");
        assert!(api.order(Protocol::Legacy, "", &o.s("hash")).await.unwrap().is_none());
        r.api.order_reads.borrow_mut().push_back("empty");
        assert!(api.order(Protocol::Legacy, "id1", &o.s("hash")).await.is_err());
    });
}

#[test]
fn an_order_test_keeps_the_fills_an_earlier_step_read() {
    run(async {
        let r = rig(start() - 3_600_000, &[]);
        r.found().await;
        r.api.books.borrow_mut().insert(MID.into(), json!({"bids": [["0.40", "10"]], "asks": [["0.60", "10"]]}));
        r.api.fill_on_create.set(10.0); // 10 of its 50 shares matched before the cancel
        r.api.order_reads.borrow_mut().extend(["", "timeout"]); // the last read lost
        let text = control::order_test(&r.me).await;
        assert!(text.contains("2/4 按哈希查到：OPEN，成交 10/50"), "{text}");
        assert!(text.contains("3/4 撤单成功"), "{text}");
        assert!(text.contains("4/4 最终状态没读到") && text.contains("成交按前面查到的 10 份记"), "{text}");
        assert!(!text.contains("结论：✅") && text.contains("最后一次查询没读到"), "{text}");
        let hash = r.created()[0]["data"]["order"]["hash"].as_str().unwrap().to_lowercase();
        let saved = r.me.borrow().store.get(&format!("test:{hash}")).unwrap();
        assert_eq!((saved["filled"].as_f64(), saved["final_read"].as_bool()), (Some(10.0), Some(false)));
    });
}

#[test]
fn a_reset_of_the_wrong_shape_resets_nothing() {
    run(async {
        let r = rig(start() - 3_600_000, &[]);
        let mut values = serde_json::Map::new();
        values.insert("RULE_GOLD_SHUT_CENTS".into(), json!("61"));
        values.insert("RULE_MAX_DAY_USD".into(), json!("100"));
        assert!(matches!(control::save_settings(&r.me, &values, control::By::Page).await, control::SaveResult::Done(_)));
        let q = HashMap::new();
        let mut h = HashMap::new();
        h.insert("x-rt".to_string(), "1".to_string());
        let bodies: [&[u8]; 6] = [
            br#"{"reset":"RULE_GOLD_SHUT_CENTS"}"#,
            br#"{"reset":[]}"#,
            br#"{"reset":["NOPE"]}"#,
            br#"{"reset":[1]}"#,
            br#"{"reset":null}"#,
            br#"{"reset":{"RULE_GOLD_SHUT_CENTS":true}}"#,
        ];
        for body in bodies {
            let reply = crate::server::route(&r.me, "", "POST", "/api/settings", &q, &h, body).await;
            assert_eq!(reply.status, 400, "{}", reply.body);
            let t = r.me.borrow();
            assert_eq!((t.saved_settings.len(), t.settings.max_day_usd), (2, 100.0), "{}", String::from_utf8_lossy(body));
        }
        let reply =
            crate::server::route(&r.me, "", "POST", "/api/settings", &q, &h, br#"{"reset":["RULE_GOLD_SHUT_CENTS"]}"#).await;
        assert_eq!(reply.status, 200, "{}", reply.body);
        assert_eq!((r.me.borrow().saved_settings.len(), r.me.borrow().settings.max_day_usd), (1, 100.0));
        let reply = crate::server::route(&r.me, "", "POST", "/api/settings", &q, &h, br#"{"reset":"all","sure":true}"#).await;
        assert_eq!(reply.status, 200, "{}", reply.body);
        assert!(r.me.borrow().saved_settings.is_empty());
    });
}

#[test]
fn paper_records_nothing_past_the_15_second_line() {
    run(async {
        // the look begins 16 s before the start; Predict's book takes 2 s to read: no real order could go now, so no
        // paper one is recorded either
        let r = rig(start() - 3_600_000, &[("RULE_TAKER", "paper")]);
        r.found().await;
        r.api.books.borrow_mut().insert(MID.into(), json!({"asks": [["0.55", "100"]], "bids": []}));
        r.stream.fake_alive.set(Some(false)); // (no push to go by: the book read from REST)
        r.clock.set(start() - 16_000);
        r.api.book_ms.set(2_000);
        flow::turn(&r.me).await;
        let bought = r.me.borrow().record(&slug_of(start()), Some("paper")).map(crate::rules::filled).unwrap_or(0.0);
        assert_eq!(bought, 0.0, "{}", r.word()); // (the window itself is over by then: nothing more to look at)
        // the same read done quickly: recorded
        let r = rig(start() - 3_600_000, &[("RULE_TAKER", "paper")]);
        r.found().await;
        r.api.books.borrow_mut().insert(MID.into(), json!({"asks": [["0.55", "100"]], "bids": []}));
        r.stream.fake_alive.set(Some(false));
        r.clock.set(start() - 16_000);
        flow::turn(&r.me).await;
        let bought = r.me.borrow().record(&slug_of(start()), Some("paper")).map(crate::rules::filled).unwrap_or(0.0);
        assert_eq!(bought, 50.0, "{}", r.word());
    });
}

#[test]
fn an_order_test_whose_cancel_answer_names_nothing_reads_the_order_itself() {
    run(async {
        for (mode, done) in [("silent", true), ("ignored", false)] {
            let r = rig(start() - 3_600_000, &[]);
            r.found().await;
            r.api.books.borrow_mut().insert(MID.into(), json!({"bids": [["0.40", "10"]], "asks": [["0.60", "10"]]}));
            r.api.remove_mode.set(mode);
            r.me.borrow_mut().lookup_s = 0.03;
            let text = control::order_test(&r.me).await;
            assert!(
                text.contains("应答里没有它") && text.contains(r#"{"success":true,"data":{"removed":[],"noop":[]}}"#),
                "{text}"
            );
            if done {
                assert!(text.contains("已经是 CANCELLED，撤单生效了") && text.contains("结论：✅"), "{text}");
            } else {
                assert!(text.contains("仍是挂着") && text.contains("撤单没确认"), "{text}");
                assert_eq!(r.api.removed.borrow().len(), 2, "{text}"); // (asked once more)
            }
        }
    });
}

#[test]
fn the_status_text_waits_out_the_race_seconds() {
    run(async {
        // the makers' moment (5 minutes before the start): the race's seconds — /status is worked out once they are over
        let r = rig(start() - 300_000, &[("RULE_LEAD_MINUTES", "5")]);
        r.found().await;
        assert!(r.me.borrow().quiet_ms(start() - 300_000) > 0);
        let me = r.me.clone();
        let asked = tokio::task::spawn_local(async move { control::command(&me, "/status", "").await });
        crate::sync::sleep(0.3).await;
        assert!(!asked.is_finished(), "worked out in the race's seconds");
        r.advance(taker::QUIET_AFTER_MS + 1_000); // the race's seconds over
        let text = tokio::time::timeout(std::time::Duration::from_secs(2), asked).await.unwrap().unwrap();
        assert!(text.contains("规则吃单"), "{text}");
        // out of them: at once
        let text = tokio::time::timeout(std::time::Duration::from_millis(100), control::command(&r.me, "/status", "")).await;
        assert!(text.is_ok());
    });
}

/// What the console, the review page and the Telegram bot cost the one thread that also sends the orders: each of them runs
/// there between two frames, so a frame that arrives meanwhile waits this long at the most (600 windows on record).
#[test]
#[ignore]
fn bench_side_tasks() {
    run(async {
        let r = rig(start() - 3_600_000, &[]);
        history(&r, 600, 3 * 3_600_000);
        r.found().await;
        let time = |name: &str, n: usize, f: &mut dyn FnMut()| {
            let mut took: Vec<f64> = (0..n)
                .map(|_| {
                    let began = std::time::Instant::now();
                    f();
                    began.elapsed().as_secs_f64() * 1e6
                })
                .collect();
            took.sort_by(|a, b| a.partial_cmp(b).unwrap());
            println!(
                "{name}：中位 {:.0} µs，p99 {:.0} µs，最慢 {:.0} µs",
                took[took.len() / 2],
                took[took.len() * 99 / 100],
                took[took.len() - 1]
            );
        };
        time("控制台刷新一次（/api/state，页面开着时每 3 秒）", 200, &mut || {
            let _ = serde_json::to_string(&r.me.borrow().state()).unwrap();
        });
        time("状态文字（Telegram /status、rt.sh status）", 200, &mut || {
            let _ = r.me.borrow().status();
        });
        time("复盘计算一次（全部记录；30 秒内用缓存，抢单那几秒不算）", 50, &mut || {
            let t = r.me.borrow();
            let _ = serde_json::to_string(&crate::review::review(&t.recs, &t.settings, t.now(), 0)).unwrap();
        });
        time("导出 CSV（全部记录）", 50, &mut || {
            let _ = crate::review::records_csv(&r.me.borrow().recs);
        });
        let text = r.me.borrow().status();
        time("Telegram 消息排队（切段、入队）", 200, &mut || {
            let _ = crate::telegram::chunks(&text, crate::telegram::LIMIT);
        });
    });
}

/// A real record of a finished window, its shares bought and its order final: ``index_set`` the outcome it bought.
fn bought(t: &mut Taker, key: &str, side: &str, index_set: i64, end_ms: i64, mid: &str) {
    let rec = json!({"slug": key, "name": key, "mode": "on", "rule": "gold_shut", "side": side, "index_set": index_set,
        "market_id": mid, "start_ms": end_ms - 900_000, "end_ms": end_ms,
        "orders": [{"hash": format!("0x{key}"), "id": "", "state": "final", "shares": 10.0, "filled": 10.0, "limit": 0.55,
                    "avg": 0.55, "fee_bps": 0, "at": end_ms - 1_000_000}]});
    t.recs.insert(key.into(), rec.as_object().cloned().unwrap());
}

/// A market settled: the outcome with ``won`` its indexSet marked WON, under the names given.
fn settled(mid: &str, names: [&str; 2], won: i64) -> Obj {
    let row = |i: i64, name: &str| {
        json!({"name": name, "indexSet": i, "onChainId": format!("{i}{i}{i}"),
                                         "status": if i == won { "WON" } else { "LOST" }})
    };
    json!({"id": mid, "status": "RESOLVED", "outcomes": [row(1, names[0]), row(2, names[1])]}).as_object().cloned().unwrap()
}

#[test]
fn a_window_settles_on_the_outcome_it_bought_whatever_its_name() {
    run(async {
        let r = rig(start(), &[]);
        let end = start() - 3_600_000;
        {
            let mut t = r.me.borrow_mut();
            // "Up or Flat" / "Down": the order bought outcome 1 for Up (named by its partner), outcome 2 for Down
            bought(&mut t, "up-won", "up", 1, end, "m1");
            bought(&mut t, "down-lost", "down", 2, end, "m1");
            bought(&mut t, "old-unnamed", "up", 0, end, "m1"); // (written before records kept the outcome)
        }
        r.api.markets.borrow_mut().insert("m1".into(), settled("m1", ["Up or Flat", "Down"], 1));
        orders::settle(&r.me).await;
        let t = r.me.borrow();
        let (won, lost, old) = (&t.recs["up-won"], &t.recs["down-lost"], &t.recs["old-unnamed"]);
        assert_eq!((won.f("pnl"), won.s("result").as_str()), (4.5, "up"), "{won:?}");
        assert_eq!((lost.f("pnl"), lost.s("result").as_str()), (-5.5, "up"), "{lost:?}");
        // a record without the outcome it bought, on a name not understood: told once, never settled on a guess
        assert!(old.none("pnl") && old.t("settle_alarmed"), "{old:?}");
        assert!(old.s("settle_error").contains("结果名称认不出：Up or Flat"));
        // the day's loss counts the lost window (the loss stop sees it)
        assert!((t.today_pnl() - (4.5 - 5.5)).abs() < 1e-9);
    });
}

#[test]
fn a_window_predict_is_slow_to_settle_is_read_less_and_less_often() {
    run(async {
        let r = rig(start(), &[]);
        let reads = |r: &Rig| r.api.calls.borrow().iter().filter(|c| *c == "GET /markets/m2").count();
        bought(&mut r.me.borrow_mut(), "slow", "up", 1, start() - 5 * 60_000, "m2");
        r.api.markets.borrow_mut().insert("m2".into(), market_of("m2", "slow", "CLOSED")); // (not settled yet)
        orders::settle(&r.me).await;
        r.advance(taker::SETTLE_EVERY_MS);
        orders::settle(&r.me).await;
        assert_eq!(reads(&r), 2); // every minute while it is fresh
        r.advance(2 * 3_600_000); // two hours past its end: every ten minutes
        orders::settle(&r.me).await;
        r.advance(5 * 60_000);
        orders::settle(&r.me).await;
        assert_eq!(reads(&r), 3);
        r.advance(5 * 60_000);
        orders::settle(&r.me).await;
        assert_eq!(reads(&r), 4);
        r.advance(crate::util::DAY_MS); // a day past it: every hour
        orders::settle(&r.me).await;
        r.advance(30 * 60_000);
        orders::settle(&r.me).await;
        assert_eq!(reads(&r), 5);
        r.advance(30 * 60_000);
        orders::settle(&r.me).await;
        assert_eq!(reads(&r), 6);
    });
}

#[test]
fn an_order_past_its_expiry_holds_nothing_once_a_read_has_seen_it() {
    run(async {
        let r = rig(start() - 3_600_000, &[]);
        r.found().await;
        r.me.borrow_mut().usdt = Some(100 * WEI);
        *r.api.create_error.borrow_mut() = Some(RemoteError::new("网络错误 (TimeoutError: timed out)"));
        r.push(MID, book(&[("0.55", "100")], &[]));
        r.sends().await;
        let o = r.order(0);
        assert_eq!(o.state(), "unknown"); // (its answer lost: it may be on the book)
        let read_at = |r: &Rig, at: i64| {
            let mut t = r.me.borrow_mut();
            r.clock.set(at);
            t.balance_asked_ms = at;
            t.usd(None).unwrap()
        };
        let expiry = o.i("expires") * 1000;
        // a read a minute past its expiry may not have what it matched just before: still aside
        assert!((read_at(&r, expiry + 60_000) - 71.0).abs() < 1e-9);
        // a read begun well past it has everything it ever took: nothing aside, however long its answer stays lost
        assert!((read_at(&r, expiry + taker::GIVE_UP_MS + taker::BALANCE_LAG_MS + 1) - 100.0).abs() < 1e-9);
        assert_eq!(r.order(0).state(), "unknown");
    });
}

#[test]
fn one_order_test_at_a_time() {
    run(async {
        let r = rig(start() - 3_600_000, &[]);
        r.found().await;
        r.api.books.borrow_mut().insert(MID.into(), json!({"bids": [["0.40", "10"]], "asks": [["0.60", "10"]]}));
        r.api.create_delay.set(0.05); // (the first one's order on its way when the second is asked)
        let (a, b) = tokio::join!(control::order_test(&r.me), control::order_test(&r.me));
        assert!(a.contains("1/4"), "{a}");
        assert!(b.contains("挂单测试正在进行"), "{b}");
        assert_eq!(r.created().len(), 1);
        assert!(!r.me.borrow().testing);
        let again = control::order_test(&r.me).await; // (done: the next one runs)
        assert!(again.contains("1/4"), "{again}");
        assert_eq!(r.created().len(), 2);
    });
}

#[test]
fn a_yes_tapped_twice_runs_its_command_once() {
    run(async {
        let fake = FakeTelegram::new(|_| Ok(br#"{"ok":true,"result":true}"#.to_vec()));
        let tg = Rc::new(crate::telegram::Telegram::new("", &[], 42, true, true, "222:commands", fake.clone()));
        let runs = Rc::new(Cell::new(0));
        let counted = runs.clone();
        *tg.handler.borrow_mut() = Some(Rc::new(move |_c: String, _a: String| {
            counted.set(counted.get() + 1);
            Box::pin(async {
                crate::sync::sleep(0.02).await;
                "做完了".to_string()
            })
        }));
        let tap = |data: String| {
            json!({"update_id": 1, "callback_query": {"id": "q", "data": data, "from": {"id": 42},
                   "message": {"message_id": 77, "chat": {"id": 42}}}})
        };
        let now = crate::util::now_ms() / 1000;
        tg.on_update(&tap(format!("y:{now}:/test")));
        tg.on_update(&tap(format!("y:{now}:/test"))); // (tapped again before the card changed)
        settle_tasks().await;
        assert_eq!(runs.get(), 1);
        assert!(
            fake.calls.borrow().iter().any(|(m, p)| m == "answerCallbackQuery" && p["text"] == "已经确认过，正在执行或已执行完")
        );
        // the card's buttons replaced before the command ran (then the menu brought up to date again)
        assert!(fake.methods().iter().filter(|m| *m == "editMessageText").count() >= 2);
        // a new card on the same message (its own time): its yes runs
        tg.on_update(&tap(format!("y:{}:/test", now - 1)));
        settle_tasks().await;
        assert_eq!(runs.get(), 2);
    });
}

#[test]
fn an_order_already_filled_when_the_pause_withdraws_it_is_not_withdrawn_twice() {
    run(async {
        let r = rig(start() - 3_600_000, &[]);
        r.found().await;
        r.api.create_delay.set(0.02);
        r.api.remove_mode.set("noop"); // (Predict: nothing to withdraw — it is filled)
        r.push(MID, book(&[("0.55", "100")], &[]));
        r.me.borrow().stop.set(); // the service stops while the answer is on its way
        r.sends().await;
        let o = r.order(0);
        assert_eq!(o.state(), "cancelling", "{o:?}");
        assert!(o.t("removed"));
        assert_eq!(*r.api.removed.borrow(), vec!["id1".to_string()]);
        let told = orders::withdraw_all(&r.me, "服务停止").await;
        assert_eq!(*r.api.removed.borrow(), vec!["id1".to_string()], "{told}"); // (asked once, not again)
    });
}

#[test]
fn an_order_predict_cancelled_itself_is_said_so_one_we_withdrew_is_not() {
    run(async {
        let r = rig(start() - 3_600_000, &[]);
        r.found().await;
        r.api.stp_cancel.set(true); // (the offer was this account's own: Predict cancels the taker)
        r.push(MID, book(&[("0.55", "100")], &[]));
        r.sends().await;
        r.advance(taker::FILL_READ_MS);
        orders::follow(&r.me).await;
        let o = r.order(0);
        assert_eq!((o.s("closed_as").as_str(), o.f("filled")), ("CANCELLED", 0.0), "{o:?}");
        assert!(r.api.removed.borrow().is_empty(), "nothing of ours to withdraw");
        let text = {
            let t = r.me.borrow();
            let rows = crate::rules::races(&t.recs, "on", 0);
            crate::rules::race_text(&rows[0])
        };
        // (word for word as the Python version says it: tests/test_lost_races.py)
        assert!(text.contains("Predict 当场就撤了这张单（它记的状态 CANCELLED），不是我们撤的——多半是对面正是这个账户自己的挂单（比如 huice 的预挂），自成交保护撤掉吃单的一方"), "{text}");
    });
    run(async {
        // a rest that waited on the book, withdrawn by us: nothing of the kind said
        let r = rig(start() - 3_600_000, &[]);
        r.found().await;
        r.push(MID, book(&[("0.55", "100")], &[]));
        r.sends().await;
        r.advance(taker::FILL_READ_MS);
        orders::follow(&r.me).await;
        r.advance(1_000);
        orders::follow(&r.me).await;
        let o = r.order(0);
        assert!(o.t("removed") && !o.t("closed_as"), "{o:?}");
        let t = r.me.borrow();
        let rows = crate::rules::races(&t.recs, "on", 0);
        assert!(!crate::rules::race_text(&rows[0]).contains("当场就撤了"));
    });
}

#[test]
fn an_order_left_on_the_book_after_its_withdrawal_waits_for_late_fills_from_when_it_does_leave() {
    run(async {
        let r = rig(start() - 3_600_000, &[]);
        r.found().await;
        r.api.remove_mode.set("phantom"); // (named as withdrawn, left on the book all the same)
        r.push(MID, book(&[("0.55", "100")], &[]));
        r.sends().await;
        r.advance(taker::FILL_READ_MS);
        orders::follow(&r.me).await;
        assert_eq!(r.order(0).state(), "cancelling");
        // past the settling time, still open: on the book again — asked again, an answer that names nothing
        r.api.remove_mode.set("ignored");
        r.advance(taker::REMOVE_SETTLE_MS);
        orders::follow(&r.me).await;
        assert_eq!(r.order(0).state(), "open", "{:?}", r.order(0));
        // more than a minute on it leaves the book: its late fills waited for from now, not from the first answer
        let hash = r.order(0).s("hash").to_lowercase();
        r.api.orders.borrow_mut().get_mut(&hash).unwrap().insert("status".into(), json!("CANCELLED"));
        r.advance(taker::LATE_FILL_MS);
        orders::follow(&r.me).await;
        let o = r.order(0);
        assert_eq!((o.state(), o.i("left_ms")), ("closing", r.me.borrow().now()), "{o:?}");
        r.advance(taker::LATE_FILL_MS);
        orders::follow(&r.me).await;
        assert_eq!(r.order(0).state(), "final");
    });
}

#[test]
fn a_withdrawal_predict_confirmed_but_did_not_carry_out_is_asked_again_and_followed() {
    run(async {
        let r = rig(start() - 3_600_000, &[]);
        r.found().await;
        r.api.remove_mode.set("phantom"); // (named as withdrawn, left on the book all the same)
        r.push(MID, book(&[("0.55", "100")], &[]));
        r.sends().await;
        r.advance(taker::FILL_READ_MS);
        orders::follow(&r.me).await;
        assert_eq!((r.order(0).state(), r.api.removed.borrow().len()), ("cancelling", 1));
        // a moment on, Predict's record still open: read again, not asked again yet
        r.advance(taker::FOLLOW_EVERY_MS);
        orders::follow(&r.me).await;
        assert_eq!((r.order(0).state(), r.api.removed.borrow().len()), ("cancelling", 1));
        // past the settling time it is on the book: asked again — and never final while Predict says it is open
        for _ in 0..30 {
            r.advance(taker::REMOVE_SETTLE_MS);
            orders::follow(&r.me).await;
            assert_ne!(r.order(0).state(), "final", "{:?}", r.order(0));
        }
        let asked = r.api.removed.borrow().len();
        assert!(asked > taker::REMOVE_TRIES as usize, "{asked}");
        // (past REMOVE_TRIES, every UNKNOWN_EVERY_MS: 90 s of it are not 30 asks)
        assert!(asked < 20, "{asked}");
        // a fill well over a minute after the first withdrawal: still taken
        let hash = r.order(0).s("hash").to_lowercase();
        {
            let mut rows = r.api.orders.borrow_mut();
            let row = rows.get_mut(&hash).unwrap();
            let amount: u128 = row.s("amount").parse().unwrap();
            row.insert("amountFilled".into(), json!((amount / 2).to_string()));
        }
        r.advance(taker::UNKNOWN_EVERY_MS);
        orders::follow(&r.me).await;
        assert!((r.order(0).f("filled") - r.order(0).f("shares") / 2.0).abs() < 1e-9, "{:?}", r.order(0));
        // the withdrawal carried out at last: off the book, final a minute on, never said to be Predict's own doing
        r.api.remove_mode.set("");
        for _ in 0..3 {
            r.advance(taker::UNKNOWN_EVERY_MS);
            orders::follow(&r.me).await;
        }
        assert_eq!(r.order(0).state(), "closing", "{:?}", r.order(0));
        r.advance(taker::LATE_FILL_MS);
        orders::follow(&r.me).await;
        let o = r.order(0);
        assert_eq!(o.state(), "final");
        assert!(!o.t("closed_as"), "{o:?}");
    });
}

#[test]
fn a_withdrawal_predict_does_not_confirm_keeps_the_order_counted_as_open() {
    run(async {
        let r = rig(start() - 3_600_000, &[]);
        r.found().await;
        r.api.remove_mode.set("ignored"); // (the answer names nothing; the order stays on the book)
        r.push(MID, book(&[("0.55", "100")], &[]));
        r.sends().await;
        r.advance(taker::FILL_READ_MS);
        orders::follow(&r.me).await;
        let o = r.order(0);
        assert_eq!(o.state(), "open", "{o:?}");
        {
            let t = r.me.borrow();
            let rec = t.record(&slug_of(start()), Some("on")).unwrap();
            assert_eq!(crate::rules::open_orders(rec).len(), 1);
            assert!((crate::rules::claims(rec) - o.f("shares")).abs() < 1e-9, "its shares still claimed");
        }
        r.advance(taker::FOLLOW_EVERY_MS);
        orders::follow(&r.me).await;
        assert_eq!(r.api.removed.borrow().len(), 2, "asked again at the next follow");
        // carried out at last (it was asked): closed by us, not by Predict on its own
        r.api.remove_mode.set("silent");
        r.advance(taker::FOLLOW_EVERY_MS);
        orders::follow(&r.me).await;
        r.advance(taker::FOLLOW_EVERY_MS);
        orders::follow(&r.me).await;
        let o = r.order(0);
        assert_eq!(o.state(), "closing", "{o:?}");
        assert!(!o.t("closed_as"), "{o:?}");
    });
}

#[test]
fn an_order_predict_does_not_find_is_read_again_at_once_a_few_times_then_slowly_and_ends_once_off_the_book() {
    run(async {
        let r = rig(start() - 3_600_000, &[]);
        r.found().await;
        r.push(MID, book(&[("0.55", "100")], &[]));
        r.sends().await;
        let hash = r.order(0).s("hash").to_lowercase();
        assert!(r.order(0).t("id"), "{:?}", r.order(0));
        let row = r.api.orders.borrow_mut().remove(&hash).unwrap();
        // not found (a read just behind it): read again at FOLLOW_EVERY_MS UNSEEN_FAST times, then at UNKNOWN_EVERY_MS — not
        // a read a second to its expiry
        r.advance(taker::FILL_READ_MS);
        let mut gaps = vec![];
        for _ in 0..taker::UNSEEN_FAST + 2 {
            orders::follow(&r.me).await;
            let gap = r.order(0).i("next_ms") - r.clock.get();
            gaps.push(gap);
            r.advance(gap.max(0));
        }
        let fast = taker::UNSEEN_FAST as usize;
        assert_eq!(gaps[..fast], vec![taker::FOLLOW_EVERY_MS; fast][..], "{gaps:?}");
        assert_eq!(gaps[fast..], [taker::UNKNOWN_EVERY_MS; 2], "{gaps:?}");
        assert_eq!(r.order(0).state(), "open");
        // found again: followed as any order (resting: withdrawn), its misses forgotten
        r.api.orders.borrow_mut().insert(hash.clone(), row);
        orders::follow(&r.me).await;
        let o = r.order(0);
        assert!(!o.t("unseen") && o.t("removed"), "{o:?}");
        for _ in 0..3 {
            if r.order(0).state() == "closing" {
                break;
            }
            r.advance(taker::FOLLOW_EVERY_MS);
            orders::follow(&r.me).await;
        }
        assert_eq!(r.order(0).state(), "closing", "{:?}", r.order(0));
        // off the book and then no longer found: done LATE_FILL_MS after it left, not read on to its expiry — not before
        // (read early, its late fills not waited for yet: still closing)
        r.api.orders.borrow_mut().remove(&hash);
        r.advance(taker::FOLLOW_EVERY_MS);
        let key = crate::rules::rid(&slug_of(start()), "on");
        r.me.borrow_mut().order_mut(&key, &hash).unwrap().insert("next_ms".into(), json!(0));
        orders::follow(&r.me).await;
        assert_eq!(r.order(0).state(), "closing");
        r.advance(taker::LATE_FILL_MS);
        orders::follow(&r.me).await;
        assert_eq!(r.order(0).state(), "final", "{:?}", r.order(0));
    });
}

#[test]
fn only_an_order_on_the_offer_s_first_showing_is_timed_against_the_fastest_hand() {
    run(async {
        let r = rig(start() - 3_600_000, &[]);
        r.found().await;
        let v0 = crate::util::now_ms();
        // the offer first shows on a book Predict stamped 5 s ago: the order goes out on that very book
        let mut first = book(&[("0.55", "100")], &[]);
        first["version"] = json!(v0);
        first["updateTimestampMs"] = json!(v0 - 5_000);
        r.push(MID, first);
        r.sends().await;
        r.advance(taker::FILL_READ_MS);
        orders::follow(&r.me).await;
        r.advance(1_000);
        orders::follow(&r.me).await; // (it rested on the book: withdrawn)
        assert!(r.order(0).t("removed"), "{:?}", r.order(0));
        r.advance(taker::LATE_FILL_MS + 1_000);
        orders::follow(&r.me).await; // (no late fill: its shares free again)
        let mut gone = book(&[], &[]);
        gone["version"] = json!(v0 + 1);
        r.push(MID, gone);
        let mut again = book(&[("0.55", "100")], &[]); // back on a later book (stamped now): a second order
        again["version"] = json!(v0 + 2);
        r.push(MID, again);
        r.sends().await;
        let t = r.me.borrow();
        let rows = crate::rules::races(&t.recs, "on", 0);
        let ords: Vec<&Obj> = rows[0].arr("orders").iter().filter_map(Value::as_object).collect();
        assert_eq!(ords.len(), 2, "{}", r.word());
        assert_eq!((ords[0].get("first"), ords[1].get("first")), (Some(&json!(true)), Some(&json!(false))));
        let (a0, a1) = (ords[0].i("after"), ords[1].i("after"));
        assert!(a0 >= 5_000 && a1 >= a0, "{a0} {a1}");
        let text = crate::rules::race_text(&rows[0]);
        assert!(text.contains(&format!("出现后 {a0} ms 发出")), "{text}");
        assert!(text.contains(&format!("首次出现 {}后才发出（跟的是后来的盘口）", crate::rules::ago(a1))), "{text}");
        let second = text.split("｜第 2 张").nth(1).unwrap_or_default();
        assert!(!second.contains("出现后") && second.contains("首次出现"), "{text}");
        // (the second order's hours-or-seconds wait kept out of the comparison: only the first is timed)
        let summary = crate::rules::race_summary(&rows);
        assert!(summary.contains(&format!("我们的单在出现后 中位 {a0} ms 发出（最快 {a0}）")), "{summary}");
    });
}

#[test]
fn a_stretch_of_time_reads_in_its_own_unit() {
    use crate::rules::ago;
    assert_eq!(ago(370), "0.37 秒");
    assert_eq!(ago(59_994), "59.99 秒");
    assert_eq!(ago(60_000), "1 分钟");
    assert_eq!(ago(1_322_675), "22 分钟");
    assert_eq!(ago(3_600_000), "1 小时");
    assert_eq!(ago(26_236_610), "7.3 小时");
    assert_eq!(ago(68_404_200), "19 小时");
}

#[test]
fn a_record_from_before_the_status_was_kept_is_read_the_same_way() {
    let order = |extra: &[(&str, Value)]| -> Obj {
        let mut o: Obj = serde_json::from_value(json!({"state": "final", "id": "id1", "shares": 30.0, "filled": 0.0})).unwrap();
        for (k, v) in extra {
            o.insert(k.to_string(), v.clone());
        }
        o
    };
    assert_eq!(crate::rules::closed_by_predict(&order(&[])), json!("?"));
    assert_eq!(crate::rules::closed_by_predict(&order(&[("state", json!("closing"))])), json!("?"));
    assert_eq!(crate::rules::closed_by_predict(&order(&[("closed_as", json!("CANCELLED"))])), json!("CANCELLED"));
    for not_so in [
        order(&[("removed", json!(5))]),    // withdrawn by us
        order(&[("filled", json!(30.0))]),  // bought in full
        order(&[("state", json!("open"))]), // not over
        order(&[("paper", json!(true))]),   // never sent
        order(&[("id", json!(""))]),        // never placed
        order(&[("error", json!("到期后仍显示挂着：按已知成交记"))]),
    ] {
        assert_eq!(crate::rules::closed_by_predict(&not_so), Value::Null, "{not_so:?}");
    }
}

#[test]
fn another_program_on_the_same_key_is_seen_in_predict_s_figures() {
    let shared = "ratelimit-remaining: 1236; ratelimit-limit: 5000; ratelimit-reset: 15; ratelimit-policy: \"rpm\";q=5000;w=60";
    assert_eq!(crate::http::budget_of(shared), Some((5000, 1236)));
    assert_eq!(crate::http::budget_of("x-ratelimit-limit: 240; x-ratelimit-remaining: 200"), Some((240, 200)));
    assert_eq!(crate::http::budget_of("ratelimit-limit: 5000"), None);
    assert_eq!(crate::http::budget_of(""), None);
    // Predict names its per-second policy now and then (the trial of 12-10: 160 a second, 2000 a minute): nothing of the
    // minute's budget — never read as it; its minute policy named, read
    let second = "ratelimit-remaining: 159; ratelimit-limit: 160; ratelimit-reset: 1; ratelimit-policy: \"rps\";q=160;w=1, \"rpm\";q=2000;w=60";
    assert_eq!(crate::http::budget_of(second), None);
    assert_eq!(control::key_budget_line(second, 3), None);
    let minute = "ratelimit-remaining: 1873; ratelimit-limit: 2000; ratelimit-reset: 31; ratelimit-policy: \"rps\";q=160;w=1, \"rpm\";q=2000;w=60";
    assert_eq!(crate::http::budget_of(minute), Some((2000, 1873)));
    // the policies stated first, the figures after them; an x- prefix
    let first = "ratelimit-policy: \"rps\";q=160;w=1, \"rpm\";q=2000;w=60; ratelimit-limit: 160; ratelimit-remaining: 150";
    assert_eq!(crate::http::budget_of(first), None);
    let first =
        "x-ratelimit-policy: \"rpm\";q=2000;w=60, \"rps\";q=160;w=1; x-ratelimit-limit: 2000; x-ratelimit-remaining: 1500";
    assert_eq!(crate::http::budget_of(first), Some((2000, 1500)));
    // the per-second policy listed second, and the one named
    let first = "ratelimit-policy: \"rpm\";q=2000;w=60, \"rps\";q=160;w=1; ratelimit-limit: 160; ratelimit-remaining: 150";
    assert_eq!(crate::http::budget_of(first), None);
    // a policy of its own window named only by a limit no policy lists: read as before
    let unnamed = "ratelimit-limit: 600; ratelimit-remaining: 500; ratelimit-policy: \"rpm\";q=2000;w=60";
    assert_eq!(crate::http::budget_of(unnamed), Some((600, 500)));
    let (warn, line) = control::key_budget_line(shared, 120).unwrap();
    assert!(warn, "{line}");
    assert!(line.contains("用了 3764 次（上限 5000），我们这一分钟发了 120 次"), "{line}");
    // (word for word as the Python version says it: tests/test_lost_races.py — both cases huice's: its main key the same one,
    // or its RULE_API_KEY lent out)
    assert_eq!(line, "API Key 额度：Predict 记这一分钟用了 3764 次（上限 5000），我们这一分钟发了 120 次：另外约 3644 次是别的程序在用同一把 Key（多半是 Railway 上的 huice：它的主 Key 就是这把的话，这边换一把别的程序不用的——先 rt.sh set PREDICT_RATE_PER_MIN 220，再 rt.sh set RULE_API_KEY；是它的 RULE_API_KEY 借用这把的话，删掉那边的 RULE_API_KEY，或那边设 RULE_KEY_LEND=off）——一撞上限流，这里所有请求停 20 秒以上，赶上抢单时刻就下不了单");
    let (warn, line) = control::key_budget_line("ratelimit-limit: 5000; ratelimit-remaining: 4880", 110).unwrap();
    assert!(!warn && !line.contains("别的程序"), "{line}");
    assert_eq!(control::key_budget_line("", 3), None);
}

#[test]
fn self_check_counts_the_rate_limits_of_the_last_day() {
    run(async {
        let r = rig(start() - 3_600_000, &[]);
        r.found().await;
        assert!(!control::self_check(&r.me).await.contains("限流（429）"));
        let api = r.me.borrow().api.clone();
        api.limited.borrow_mut().push_back(crate::util::mono() - 3_600.0);
        api.limited.borrow_mut().push_back(crate::util::mono() - 90_000.0); // (more than a day ago: not counted)
        let text = control::self_check(&r.me).await;
        assert!(text.contains("⚠️ 最近一天被 Predict 限流（429）1 次"), "{text}");
    });
}

#[test]
fn the_extra_push_connections_are_timed_against_the_first() {
    let s = crate::stream::BookStream::with_url("", 3, "wss://unused");
    s.want(&["m1".to_string()].into_iter().collect());
    // (frames as Predict sends them: one version for every book — a book is the one Predict stamped so)
    let t0 = crate::util::now_ms() - 1_000;
    let book = |at: i64, size: &str| json!({"version": 1, "updateTimestampMs": t0 + at, "bids": [], "asks": [["0.55", size]]});
    let pause = || std::thread::sleep(std::time::Duration::from_millis(5));
    s.take_from(0, "m1", &book(0, "10"));
    s.take_from(0, "m1", &book(0, "10")); // (the one that brought it first, again: no copy of its own book)
    pause();
    s.take_from(1, "m1", &book(0, "10")); // the same book, 5 ms on, through connection 1
    s.take_from(1, "m1", &book(0, "10")); // (again through it: counted once)
    s.take_from(2, "m1", &book(50, "8")); // a newer one, first through connection 2
    s.take_from(0, "m1", &book(50, "8"));
    let (firsts, behind, copies) = s.hedge().unwrap();
    assert_eq!((firsts, copies), (vec![1, 0, 1], 2));
    assert!(behind.is_some_and(|b| b >= 0.0));
    // (in milliseconds: the pause and a little, a few seconds on the slowest machine)
    assert!((4.0..5_000.0).contains(&s.conns[1].behind.borrow()[0]), "{:?}", s.conns[1].behind.borrow());
    // a copy that comes when a newer book is in hand is dropped — and says how late its connection was all the same
    s.take_from(0, "m1", &book(90, "6"));
    pause();
    s.take_from(1, "m1", &book(50, "8"));
    assert_eq!(s.held("m1").unwrap().1[0].1.to_string(), "6");
    let (firsts, _, copies) = s.hedge().unwrap();
    assert_eq!((firsts, copies), (vec![2, 0, 1], 3));
    assert!(s.conns[1].behind.borrow()[1] >= 4.0, "{:?}", s.conns[1].behind.borrow());
    // eight books are remembered: a copy of one before them says nothing any more, one of the eighth back still does
    for i in 0..8 {
        s.take_from(0, "m1", &book(100 + 10 * i, &format!("{}", 20 + i)));
    }
    s.take_from(1, "m1", &book(90, "6"));
    assert_eq!(s.hedge().unwrap(), (vec![10, 0, 1], s.hedge().unwrap().1, 3));
    s.take_from(1, "m1", &book(100, "20"));
    assert_eq!(s.hedge().unwrap().2, 4);
    assert_eq!(s.held("m1").unwrap().1[0].1.to_string(), "27");
    // (a frame that states no time is no copy of a book told by its stamp, whatever its version)
    s.take_from(1, "m1", &json!({"version": 1, "bids": [], "asks": [["0.55", "27"]]}));
    assert_eq!((s.hedge().unwrap().0, s.hedge().unwrap().2), (vec![10, 1, 1], 4));
    assert!(crate::stream::BookStream::with_url("", 1, "wss://unused").hedge().is_none()); // (one: nothing to compare)
    // one connection: nothing is timed (and a second stream's frames of the same stamps are its own)
    let one = crate::stream::BookStream::with_url("", 1, "wss://unused");
    one.want(&["m1".to_string()].into_iter().collect());
    one.take_from(0, "m1", &book(0, "10"));
    assert_eq!(one.conns[0].firsts.get(), 0);
    // frames that state no time: the book is the one of its version; frames that state neither count for nothing
    let s = crate::stream::BookStream::with_url("", 2, "wss://unused");
    s.want(&["m1".to_string()].into_iter().collect());
    let bare = |version: Option<i64>, size: &str| match version {
        Some(v) => json!({"version": v, "bids": [], "asks": [["0.55", size]]}),
        None => json!({"bids": [], "asks": [["0.55", size]]}),
    };
    s.take_from(0, "m1", &bare(Some(5), "10"));
    s.take_from(1, "m1", &bare(Some(5), "10"));
    s.take_from(1, "m1", &bare(Some(6), "9"));
    s.take_from(0, "m1", &bare(Some(6), "9"));
    let (firsts, _, copies) = s.hedge().unwrap();
    assert_eq!((firsts, copies), (vec![1, 1], 2));
    s.take_from(0, "m1", &bare(None, "8"));
    s.take_from(1, "m1", &bare(None, "8"));
    let (firsts, _, copies) = s.hedge().unwrap();
    assert_eq!((firsts, copies), (vec![1, 1], 2));
    assert_eq!(s.held("m1").unwrap().1[0].1.to_string(), "8");
    // (nor is a frame told by its stamp a copy of one that stated none)
    s.take_from(0, "m1", &json!({"version": 6, "updateTimestampMs": t0, "bids": [], "asks": [["0.55", "8"]]}));
    assert_eq!((s.hedge().unwrap().0, s.hedge().unwrap().2), (vec![2, 1], 2));
}

#[test]
fn an_older_book_another_connection_brings_late_is_not_taken_for_the_offers_going() {
    run(async {
        let (r, dir) = recording_rig("stale", &[]);
        r.found().await;
        {
            let t = r.me.borrow();
            t.track.get(&slug_of(start())).unwrap().borrow_mut().open_ms = t.now();
        }
        // (frames as Predict sends them: one version for every book, the book told by its stamp)
        let t0 = crate::util::now_ms() - 1_000;
        let frame = |at: i64, asks: &[(&str, &str)]| {
            let mut b = book(asks, &[("0.40", "5")]);
            b["version"] = json!(1);
            b["updateTimestampMs"] = json!(t0 + at);
            b
        };
        let seen = |name: &str| {
            let t = r.me.borrow();
            let w = t.track.get(&slug_of(start())).unwrap().borrow();
            w.seen.as_ref().map(|s| s.i(name)).unwrap_or(0)
        };
        r.stream.take_from(0, MID, &frame(0, &[])); // the book before the makers' ladder
        r.stream.take_from(0, MID, &frame(100, &[("0.55", "30")])); // the ladder shows: the order goes out
        r.sends().await;
        assert_eq!(r.created().len(), 1, "{}", r.word());
        assert_eq!(seen("offer_ts"), t0 + 100);
        // the other connection, late with the book before: not the offers gone — the window's clock and its word as they were
        r.stream.take_from(1, MID, &frame(0, &[]));
        assert_eq!((seen("gone_ms"), seen("cut_ms")), (0, 0), "{}", r.word());
        assert!(!r.word().contains("没有"), "{}", r.word());
        r.stream.take_from(1, MID, &frame(100, &[("0.55", "30")]));
        r.sends().await;
        assert_eq!(r.created().len(), 1, "{}", r.word());
        // the offers do go, on a later book: clocked by that book's own stamp
        r.stream.take_from(1, MID, &frame(350, &[]));
        assert_eq!(seen("gone_ts"), t0 + 350);
        // the recording says which frame was dropped, and the replay prints it so
        let rec = r.me.borrow().recorder.clone().unwrap();
        assert!(rec.flush(5.0));
        let lines = crate::replay::read(&dir.join("books").join(format!("{}.jsonl", slug_of(start()))));
        let text = crate::replay::timeline(&lines, &crate::replay::Opts { all: true, ..Default::default() });
        assert!(text.contains("  推送2 旧盘口（-100 ms），丢弃\n"), "{text}");
        let old: Vec<&Value> = lines.iter().filter(|l| l["e"] == "seen" && l.get("old") == Some(&json!(true))).collect();
        assert_eq!(old.len(), 1, "{lines:?}");
        assert_eq!((old[0]["src"].as_str(), old[0]["ts"].as_i64()), (Some("ws1"), Some(t0)));
        let books = lines.iter().filter(|l| l["e"] == "book" && l["src"] != "rest").count();
        assert_eq!(books, 3, "{lines:?}");
    });
}

#[test]
fn rest_is_judged_against_the_push_only_from_reads_dense_enough() {
    use crate::rest_verdict;
    // read every 1.09 s (a 220-a-minute key's quarter): the push comes first nearly always, whichever is fresher
    let sparse = rest_verdict(1.09, &[41.0; 5], &[13.0], 7, 34);
    assert!(sparse.contains("太稀") && sparse.contains("rt.sh latency 4000"), "{sparse}");
    assert!(rest_verdict(0.06, &[20.0; 5], &[60.0], 0, 0).contains("REST 的盘口比推送新"));
    assert!(rest_verdict(0.06, &[80.0; 5], &[20.0], 1, 10).contains("REST 不比推送新"));
    assert!(rest_verdict(0.06, &[], &[20.0], 1, 1).contains("样本太少"));
}

#[test]
fn speed_test_keeps_out_of_the_races_and_runs_one_at_a_time() {
    run(async {
        // a per-second stretch all day: never measured in it
        let r = rig(start() - 10 * 3_600_000, &[("RULE_FAST_HOURS", "00:00-23:59")]);
        let said = control::speed_test(&r.me, "").await;
        assert!(said.contains("正在抢单时段") && said.contains("/speed"), "{said}");
        assert!(!r.me.borrow().speeding);
        // clear of the races: a rate that is not one is refused before anything is measured
        let r = rig(start() - 10 * 3_600_000, &[]);
        for bad in ["abc", "0", "9000"] {
            assert!(control::speed_test(&r.me, bad).await.contains("用法：/speed"), "{bad}");
        }
        // one at a time: asked while one is under way, told so (nothing measured)
        r.me.borrow_mut().speeding = true;
        assert!(control::speed_test(&r.me, "4000").await.contains("测速正在进行"));
        assert!(control::command(&r.me, "/help", "").await.contains("/speed 测速"));
        // never while the main key cools (refused, and its refusals add on), nor as the service stops
        r.me.borrow_mut().speeding = false;
        let api = r.me.borrow().api.clone();
        api.cool_key(0);
        assert!(api.key_cooling(0) > 0.0);
        let said = control::speed_test(&r.me, "").await;
        assert!(said.contains("正在限流冷却"), "{said}");
        assert!(!r.me.borrow().speeding);
        let r = rig(start() - 10 * 3_600_000, &[]);
        r.me.borrow().stop.set();
        assert!(control::speed_test(&r.me, "").await.contains("服务正在停止"));
    });
}

#[test]
fn the_menu_has_the_speed_test() {
    let fake = FakeTelegram::new(|_| Ok(br#"{"ok":true,"result":true}"#.to_vec()));
    let tg = Rc::new(crate::telegram::Telegram::new("", &[], 42, true, true, "222:commands", fake));
    let (_, keyboard) = tg.menu_card();
    let buttons: Vec<String> = keyboard["inline_keyboard"]
        .as_array()
        .unwrap()
        .iter()
        .flat_map(|row| row.as_array().unwrap().iter().map(|b| b["callback_data"].as_str().unwrap_or("").to_string()))
        .collect();
    assert!(buttons.contains(&"c:/speed".to_string()), "{buttons:?}");
    assert!(buttons.contains(&"c:/test".to_string()) && buttons.contains(&"m:".to_string()));
    // (and the replay: beside the refresh, on the last row)
    assert_eq!(buttons[buttons.len() - 2..], ["c:/replay".to_string(), "m:".to_string()], "{buttons:?}");
    assert_eq!(keyboard["inline_keyboard"].as_array().unwrap().last().unwrap().as_array().unwrap().len(), 2);
}

#[test]
fn a_429_on_the_key_in_use_sends_the_request_again_through_a_spare() {
    run(async {
        let r = rig(start() - 3_600_000, &[("RULE_API_KEY_2", "B"), ("RULE_API_KEY_3", "C")]);
        r.found().await;
        let api = r.me.borrow().api.clone();
        assert_eq!(api.keys, vec!["k", "B", "C"]);
        r.api.limited_keys.borrow_mut().insert("k".into()); // (the main key's budget spent by someone else)
        // a read: refused on the main key, answered through the first spare — no pause
        assert!(api.orderbook(MID).await.is_ok());
        assert_eq!(api.active.get(), 1);
        assert!(api.cooling() <= 0.0 && api.key_cooling(0) > 0.0);
        assert_eq!(api.switches.borrow().len(), 1);
        assert_eq!(api.limited.borrow().len(), 1);
        // an order at the race: refused on its key too, sent again through the next free one — placed once
        r.api.limited_keys.borrow_mut().insert("B".into());
        r.push(MID, book(&[("0.55", "100")], &[]));
        r.sends().await;
        assert_eq!(r.created().len(), 1, "{:?}", r.created());
        assert_eq!(api.active.get(), 2);
        assert!(!crate::rules::never_placed(r.order(0).state()), "{:?}", r.order(0));
        let status = r.me.borrow().status();
        assert!(status.contains("API Key 在用第 3 把（共 3 把"), "{status}");
        // every key spent: the pause as before (no new order meanwhile)
        r.api.limited_keys.borrow_mut().insert("C".into());
        assert!(api.key_cooling(2) <= 0.0, "C free until it is refused too");
        assert!(api.orderbook(MID).await.is_err());
        assert!(api.cooling() > 0.0);
        assert!(r.me.borrow().block(0.0, None).contains("限流冷却中"));
    });
}

#[test]
fn the_main_key_is_used_again_once_it_is_free_and_its_figures_are_its_own() {
    run(async {
        let r = rig(start() - 3_600_000, &[("RULE_API_KEY_2", "B")]);
        r.found().await;
        let api = r.me.borrow().api.clone();
        // each key's answers state its own budget this minute
        r.api.key_limits.borrow_mut().extend([
            ("k".to_string(), "ratelimit-limit: 5000; ratelimit-remaining: 4000".to_string()),
            ("B".to_string(), "ratelimit-limit: 500; ratelimit-remaining: 100".to_string()),
        ]);
        assert!(api.orderbook(MID).await.is_ok());
        assert_eq!((api.active.get(), r.me.borrow().key_left()), (0, Some(4000)));
        // the main key's budget spent (by someone else): refused, sent again through the spare — whose answer states the
        // spare's budget, not the main key's
        r.api.limited_keys.borrow_mut().insert("k".into());
        r.api.key_limits.borrow_mut().insert("k".into(), "ratelimit-limit: 5000; ratelimit-remaining: 0".into());
        assert!(api.orderbook(MID).await.is_ok());
        assert_eq!(api.active.get(), 1);
        assert_eq!((api.key_budget(1), r.me.borrow().key_left()), (Some((500, 100)), Some(0)));
        assert!(r.me.borrow().snipe_held().contains("限流冷却中"));
        // the main key free again (its cooling over, a new minute): the requests back on it at once — the spare's budget is
        // not kept in use (it may be another program's)
        r.api.limited_keys.borrow_mut().clear();
        r.api.key_limits.borrow_mut().insert("k".into(), "ratelimit-limit: 5000; ratelimit-remaining: 4990".into());
        api.warm();
        assert!(api.orderbook(MID).await.is_ok());
        assert_eq!((api.active.get(), r.me.borrow().key_left()), (0, Some(4990)));
        assert_eq!(api.switches.borrow().len(), 1, "the way back is no 429's move");
        let status = r.me.borrow().status();
        assert!(status.contains("API Key 在用第 1 把（共 2 把，被限流就换下一把，主用的冷却完就换回来）"), "{status}");
        // a burst read's answer is the main key's too
        r.api.key_limits.borrow_mut().insert("k".into(), "ratelimit-limit: 5000; ratelimit-remaining: 3000".into());
        assert!(api.orderbook_burst(MID).await.is_ok());
        assert_eq!(r.me.borrow().key_left(), Some(3000));
    });
}

#[test]
fn a_window_in_its_sniping_seconds_is_read_at_the_usual_pace_while_the_burst_is_held() {
    run(async {
        let pairs = [("RULE_SNIPE_MS", "20"), ("PREDICT_RATE_PER_MIN", "6000"), ("RULE_VERIFY_MS", "100")];
        let r = at_the_moment(2_000, &pairs).await;
        assert!(r.me.borrow().in_snipe(&r.me.borrow().track.get(&slug_of(start())).unwrap().borrow(), r.clock.get()));
        // the main key's budget down to the reserve: the burst held — and the window still read, at RULE_VERIFY_MS
        main_key_states(&r.me.borrow().api, "ratelimit-limit: 5000; ratelimit-remaining: 299");
        let (snipes, verifies) = (r.me.borrow().snipes, r.me.borrow().verifies);
        let task = crate::sync::spawn(flow::verify_loop(Rc::downgrade(&r.me)));
        crate::sync::sleep(0.55).await;
        task.abort();
        let t = r.me.borrow();
        assert_eq!(t.snipes, snipes, "the burst held");
        let reads = t.verifies - verifies;
        assert!((4..=7).contains(&reads), "{reads} reads in 0.55 s at 100 ms");
    });
}

#[test]
fn an_order_sent_again_through_a_spare_is_judged_again_first() {
    run(async {
        let r = rig(start() - 3_600_000, &[("RULE_API_KEY_2", "B")]);
        r.found().await;
        // the main key's budget spent as the order goes out (no read refused before it: the order's own try is on it)
        let fake = r.api.clone();
        let api = r.me.borrow().api.clone();
        *api.pre_send.borrow_mut() = Some(Rc::new(move || {
            fake.limited_keys.borrow_mut().insert("k".into());
        }));
        // the order's 429 on the main key took its round trip: the start's 15-second line passed meanwhile
        let clock = r.clock.clone();
        *r.api.on_429.borrow_mut() = Some(Rc::new(move |path: &str| {
            if path == "/orders" {
                clock.set(start() - taker::STOP_MS + 10);
            }
        }));
        r.push(MID, book(&[("0.55", "100")], &[]));
        r.sends().await;
        assert!(r.created().is_empty(), "the spare's try held: {:?}", r.created());
        let o = r.order(0);
        assert_eq!(o.state(), "not_sent", "{o:?}");
        assert!(o.s("error").contains("离开场不足 15 秒"), "{}", o.s("error"));
        assert!(r.me.borrow().api.key_cooling(0) > 0.0, "the main key cools as before");
    });
}

#[test]
fn the_self_check_tries_each_spare_key() {
    run(async {
        let r = rig(start() - 3_600_000, &[("RULE_API_KEY_2", "B"), ("RULE_API_KEY_3", "WRONGKEY")]);
        r.found().await;
        r.api.unknown_keys.borrow_mut().insert("WRONGKEY".into());
        let text = control::self_check(&r.me).await;
        assert!(text.contains("API Key：主用 + 备用 2 把，现在用第 1 把｜第 2 把（…B）可用"), "{text}");
        assert!(text.contains("❌ 备用 API Key 被 Predict 拒绝：第 3 把（…GKEY）"), "{text}");
        assert!(!text.contains("WRONGKEY"), "never the whole key: {text}");
        // one at a time: another asked while one is under way is told so; the mark taken off once it is done
        r.me.borrow_mut().checking = true;
        assert_eq!(control::self_check(&r.me).await, "⏳ 自检正在进行，等它的结果（同一时间只做一次）");
        r.me.borrow_mut().checking = false;
        assert!(control::self_check(&r.me).await.contains("API Key："));
        assert!(!r.me.borrow().checking);
        // a spare whose budget is spent this minute (429): a good key — said so, and cooled, never told to be taken out
        let r = rig(start() - 3_600_000, &[("RULE_API_KEY_2", "B")]);
        r.found().await;
        r.api.limited_keys.borrow_mut().insert("B".into());
        let text = control::self_check(&r.me).await;
        assert!(text.contains("第 2 把（…B）可用，这一分钟的额度用完了（429，先冷却"), "{text}");
        assert!(!text.contains("被 Predict 拒绝"), "{text}");
        assert!(r.me.borrow().api.key_cooling(1) > 0.0 && r.me.borrow().api.key_cooling(0) <= 0.0);
    });
}

#[test]
fn the_self_check_shows_each_key_s_budget_and_the_one_to_put_first() {
    run(async {
        let pairs = [("RULE_API_KEY", "k"), ("PREDICT_API_KEY", "OLDKEY"), ("RULE_API_KEY_2", "BIGKEY")];
        let r = rig(start() - 3_600_000, &pairs);
        r.found().await;
        r.api.key_limits.borrow_mut().extend([
            ("k".to_string(), "ratelimit-limit: 240; ratelimit-remaining: 230".to_string()),
            ("BIGKEY".to_string(), "ratelimit-limit: 5000; ratelimit-remaining: 4998".to_string()),
            ("OLDKEY".to_string(), "ratelimit-limit: 5000; ratelimit-remaining: 800".to_string()),
        ]);
        let text = control::self_check(&r.me).await;
        // the spare: usable, its own budget (nobody else on it)
        assert!(text.contains("第 2 把（…GKEY）可用，额度每分钟 5000，这一分钟已用 2"), "{text}");
        // the settings' PREDICT_API_KEY RULE_API_KEY stands in for: read once — huice on it
        assert!(
            text.contains("原来那把 Key（PREDICT_API_KEY，…DKEY）：这边没在用（RULE_API_KEY 优先）｜可用，额度每分钟 5000，这一分钟已用 4200（别的程序在用）——别的程序在用（多半是 huice），留给它"),
            "{text}"
        );
        // the spare's budget is bigger than the main one's: put it first (never the one huice is on)
        assert!(text.contains("第 2 把（…GKEY）（每分钟 5000）的额度比主用那把（每分钟 240）大"), "{text}");
        assert!(!text.contains("原来那把 Key（PREDICT_API_KEY，…DKEY）（每分钟"), "{text}");
        assert!(!text.contains("OLDKEY") && !text.contains("BIGKEY"), "never a whole key: {text}");
        // the main key cooling: the check's read goes through the spare — the main key's line, and what it is held against,
        // still its own figures (its last answer's)
        r.me.borrow().api.cool_key(0);
        let text = control::self_check(&r.me).await;
        assert!(text.contains("（上限 240），我们这一分钟发了"), "{text}");
        assert!(text.contains("第 2 把（…GKEY）（每分钟 5000）的额度比主用那把（每分钟 240）大"), "{text}");
        r.me.borrow().api.warm();
        // the main key the biggest: no such word
        r.api.key_limits.borrow_mut().insert("k".into(), "ratelimit-limit: 5000; ratelimit-remaining: 4990".into());
        assert!(!control::self_check(&r.me).await.contains("换成主用更好"));
    });
    // only RULE_API_KEY, or only PREDICT_API_KEY, or the same key in both: nothing "原来" to read
    for pairs in [vec![("RULE_API_KEY", "k")], vec![("PREDICT_API_KEY", "k")], vec![("RULE_API_KEY", "k"), ("PREDICT_API_KEY", "k")]] {
        assert_eq!(Config::from_env(&env_of(&pairs)).unwrap().other_api_key, "");
    }
    let c = Config::from_env(&env_of(&[("RULE_API_KEY", "k"), ("PREDICT_API_KEY", "OLDKEY")])).unwrap();
    assert_eq!(c.other_api_key, "OLDKEY");
    assert!(!format!("{c:?}").contains("OLDKEY"));
    // (a spare already: read with the spares, not again)
    let c = Config::from_env(&env_of(&[("RULE_API_KEY", "k"), ("PREDICT_API_KEY", "OLDKEY"), ("RULE_API_KEY_2", "OLDKEY")])).unwrap();
    assert_eq!(c.other_api_key, "");
}

#[test]
fn the_spare_keys_are_read_from_the_settings() {
    let c = Config::from_env(&env_of(&[
        ("RULE_API_KEY_2", " B "),
        ("RULE_API_KEY_3", ""),
        ("RULE_API_KEY_4", "k"), // (the main key again: left out)
        ("RULE_API_KEY_5", "B"), // (a repeat: left out)
        ("RULE_API_KEY_9", "C"),
    ]))
    .unwrap();
    assert_eq!(c.api_spares, vec!["B", "C"]);
    assert!(c.secrets_line().contains("spare_api_keys=2"), "{}", c.secrets_line());
    assert!(!format!("{c:?}").contains("\"B\""));
}

#[test]
fn the_record_keeps_the_shares_as_signed() {
    run(async {
        let r = rig(start() - 3_600_000, &[]);
        r.found().await;
        {
            let mut t = r.me.borrow_mut();
            t.usdt = Some(1_000_000 * WEI);
            t.settings.shares = vec![("gold".into(), 123_456), ("oil".into(), 50)]; // (past the settings' 100 000)
        }
        r.push(MID, book(&[("0.55", "200000")], &[]));
        r.sends().await;
        assert_eq!(r.taker_amount(0), 123_450 * WEI); // Predict's 5 significant digits
        assert_eq!(r.order(0).f("shares"), 123_450.0); // ... and the record's, so a fill is read against it
    });
}

#[test]
fn the_check_asks_for_the_exchange_the_markets_settle_on() {
    run(async {
        let r = rig(start() - 3_600_000, &[]);
        r.found().await;
        {
            let t = r.me.borrow();
            let mut w = t.track.get(&slug_of(start())).unwrap().borrow_mut();
            w.market.as_mut().unwrap().insert("isNegRisk".into(), json!(true));
        }
        r.api.allowed_by.borrow_mut().insert("NEG_RISK_CTF_EXCHANGE", 0);
        let text = control::self_check(&r.me).await;
        assert!(text.contains("❌ 授权：多结果交易所 没有 USDT 额度"), "{text}");
        assert!(!text.contains("标准交易所") && text.contains("结论：❌"), "{text}");
        r.api.allowed_by.borrow_mut().clear();
        let text = control::self_check(&r.me).await;
        assert!(text.contains("✅ 授权：多结果交易所 USDT 额度已授权") && text.contains("结论：✅"), "{text}");
    });
}

#[test]
fn a_calendar_run_out_holds_every_real_order() {
    run(async {
        let r = rig(start() - 3_600_000, &[]);
        r.found().await;
        let today = crate::util::Date(r.clock.get().div_euclid(crate::util::DAY_MS));
        r.me.borrow_mut().cal_last = Some(today.add(10)); // ten days left: told, still trading
        assert!(r.me.borrow().status().contains("还剩 11 天"), "{}", r.me.borrow().status());
        let now = r.me.borrow().now();
        r.me.borrow_mut().plan(now);
        assert_eq!(r.me.borrow().cal_told, day_of(now));
        assert_eq!(r.me.borrow().block(0.0, None), "");
        let text = control::self_check(&r.me).await;
        assert!(text.contains("⚠️ CME 休市日历只排到") && text.contains("结论：✅"), "{text}");
        r.me.borrow_mut().cal_last = Some(today.add(-1)); // over: no real order
        assert!(r.me.borrow().block(0.0, None).contains("CME 休市日历只排到"));
        r.push(MID, book(&[("0.55", "100")], &[]));
        r.sends().await;
        assert!(r.created().is_empty(), "{}", r.word());
        let text = control::self_check(&r.me).await;
        assert!(text.contains("❌ CME 休市日历只排到") && text.contains("结论：❌"), "{text}");
    });
}

#[test]
fn the_journal_is_made_durable_behind_the_order() {
    run(async {
        let (_dir, path) = store_at("journal-sync");
        let r = rig_with(start() - 3_600_000, Store::open(&path).unwrap(), FakePredict::new(), &[]);
        r.found().await;
        let before = r.me.borrow().journal.synced.done.load(std::sync::atomic::Ordering::SeqCst);
        r.push(MID, book(&[("0.55", "100")], &[]));
        r.sends().await;
        let mut synced = false;
        for _ in 0..200 {
            if r.me.borrow().journal.synced.done.load(std::sync::atomic::Ordering::SeqCst) > before {
                synced = true;
                break;
            }
            crate::sync::sleep(0.005).await;
        }
        assert!(synced);
    });
}

#[test]
fn the_empty_order_s_answer_is_read_for_what_it_says_of_the_region() {
    use crate::taker::control::{Probe, order_probe};
    let of = |msg: &str| order_probe(&RemoteError::new(msg)).0;
    // refused as invalid: the endpoint takes orders here
    assert_eq!(of("HTTP 400: order is invalid"), Probe::Usable);
    assert_eq!(of("HTTP 422: unprocessable"), Probe::Usable);
    // not from this region (451: for legal reasons); the sign-in refused
    assert_eq!(of("HTTP 403: Forbidden"), Probe::Refused);
    assert_eq!(of("HTTP 451: Unavailable For Legal Reasons"), Probe::Refused);
    assert_eq!(of("HTTP 401: Unauthorized"), Probe::Refused);
    // nothing told: limited before it was tried, the server's trouble, no answer
    assert_eq!(of("HTTP 429: Too many requests"), Probe::Unclear);
    assert_eq!(of("HTTP 503: down"), Probe::Unclear);
    assert_eq!(of("timed out"), Probe::Unclear);
}

#[test]
fn the_console_refuses_on_the_head_and_takes_no_flood() {
    use tokio::io::{AsyncReadExt, AsyncWriteExt};
    use tokio::net::TcpStream;
    run(async {
        let r = rig(start() - 3_600_000, &[]);
        let port = std::net::TcpListener::bind("127.0.0.1:0").unwrap().local_addr().unwrap().port();
        crate::server::serve(r.me.clone(), "127.0.0.1".into(), port, "secret-key-123".into()).await.unwrap();
        let answer = |mut sock: TcpStream| async move {
            let mut got = Vec::new();
            let read = tokio::time::timeout(std::time::Duration::from_secs(2), sock.read_to_end(&mut got)).await;
            (read.is_ok(), String::from_utf8_lossy(&got).to_string())
        };
        // a POST without the key: refused on its head — the body it promises is never waited for
        let mut sock = TcpStream::connect(("127.0.0.1", port)).await.unwrap();
        sock.write_all(b"POST /pause HTTP/1.1\r\nX-RT: 1\r\nContent-Length: 60000\r\n\r\n").await.unwrap();
        let (in_time, text) = answer(sock).await;
        assert!(in_time && text.starts_with("HTTP/1.1 403"), "{text}");
        assert!(r.me.borrow().paused.is_empty());
        // as many idle connections as it serves at once: the next one is closed at once
        let mut idle = vec![];
        for _ in 0..crate::server::MAX_CONNECTIONS {
            idle.push(TcpStream::connect(("127.0.0.1", port)).await.unwrap());
        }
        crate::sync::sleep(0.05).await;
        let (in_time, text) = answer(TcpStream::connect(("127.0.0.1", port)).await.unwrap()).await;
        assert!(in_time && text.is_empty(), "{text}");
        // one of them gone: served again
        drop(idle.pop());
        crate::sync::sleep(0.05).await;
        let mut sock = TcpStream::connect(("127.0.0.1", port)).await.unwrap();
        sock.write_all(b"GET /healthz HTTP/1.1\r\n\r\n").await.unwrap();
        let (in_time, text) = answer(sock).await;
        assert!(in_time && text.starts_with("HTTP/1.1 "), "{text}");
        // the page, and every answer: never shown inside another site's frame
        drop(idle);
        let mut sock = TcpStream::connect(("127.0.0.1", port)).await.unwrap();
        sock.write_all(b"GET / HTTP/1.1\r\n\r\n").await.unwrap();
        let (_, text) = answer(sock).await;
        let head = text.split("\r\n\r\n").next().unwrap_or_default().to_string();
        assert!(head.starts_with("HTTP/1.1 200"), "{head}");
        assert!(head.contains("\r\nX-Frame-Options: DENY\r\n"), "{head}");
        assert!(head.contains("\r\nContent-Security-Policy: frame-ancestors 'none'\r\n"), "{head}");
        // a head in pieces — a byte at a time, its blank line cut across two reads — read all the same (each piece looked
        // through once)
        for cut in [1usize, 3, 2] {
            let mut sock = TcpStream::connect(("127.0.0.1", port)).await.unwrap();
            sock.set_nodelay(true).unwrap();
            let head = b"GET /healthz HTTP/1.1\r\nHost: x\r\n\r\n";
            for piece in head.chunks(cut) {
                sock.write_all(piece).await.unwrap();
                sock.flush().await.unwrap();
                crate::sync::sleep(0.002).await;
            }
            let (in_time, text) = answer(sock).await;
            assert!(in_time && text.starts_with("HTTP/1.1 200"), "{cut}: {text}");
        }
    });
}

/// The probe's stand-in book: the state Predict has now (its number, when it changed); the push of each state goes out 40 ms
/// after it changed, so a REST read in between shows it first.
static PROBE_STATE: std::sync::atomic::AtomicI64 = std::sync::atomic::AtomicI64::new(-1);
static PROBE_STAMP: std::sync::atomic::AtomicI64 = std::sync::atomic::AtomicI64::new(0);
static PROBE_HITS: std::sync::atomic::AtomicUsize = std::sync::atomic::AtomicUsize::new(0);

fn probe_book(k: i64, stamp: i64) -> Value {
    json!({"updateTimestampMs": stamp, "bids": [["0.40", "10"]], "asks": [[format!("0.{}", 50 + k.rem_euclid(40)), "5"]]})
}

/// The probe's stand-in API: a quarter hour's BTC market (and the next one's), and the book as it stands.
fn probe_api(_method: &str, path: &str, _body: &[u8]) -> Vec<u8> {
    use std::sync::atomic::Ordering::SeqCst;
    PROBE_HITS.fetch_add(1, SeqCst);
    let data = match path.rsplit_once("btc-updown-15m-") {
        Some((_, quarter)) => {
            let q: i64 = quarter.parse().unwrap_or(0);
            json!({"markets": [{"id": format!("m{}", q % 1800 / 900), "conditionId": "0x01", "title": "BTC Up or Down"}]})
        }
        None => probe_book(PROBE_STATE.load(SeqCst), PROBE_STAMP.load(SeqCst)),
    };
    let body = json!({"success": true, "data": data}).to_string();
    // (the key's minute as Predict counts it: 500 of 600 gone — far more than the probe's own reads: another program's)
    format!(
        "HTTP/1.1 200 OK\r\nContent-Length: {}\r\nX-RateLimit-Limit: 600\r\nX-RateLimit-Remaining: 100\r\n\r\n{body}",
        body.len()
    )
    .into_bytes()
}

#[test]
fn the_probe_times_each_pushed_change_and_answers_the_heartbeat() {
    use futures_util::{SinkExt, StreamExt};
    use std::sync::atomic::Ordering::SeqCst;
    use tokio_tungstenite::tungstenite::Message;
    run(async {
        let (api_port, _) = crate::http::tests::serve(probe_api, 0).await;
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let ws_port = listener.local_addr().unwrap().port();
        let echoed = Rc::new(RefCell::new(vec![]));
        let heard = echoed.clone();
        tokio::task::spawn_local(async move {
            let (tcp, _) = listener.accept().await.unwrap();
            let mut ws = tokio_tungstenite::accept_async(tcp).await.unwrap();
            let send = |v: Value| Message::text(v.to_string());
            let mut topics = vec![];
            // both subscriptions: each answered, its book as it stands (5 s old), a heartbeat
            while topics.len() < 2 {
                let Some(Ok(frame)) = ws.next().await else { return };
                let Message::Text(text) = frame else { continue }; // (the probe's pings first: answered by the library)
                let msg: Value = serde_json::from_str(text.as_str()).unwrap();
                let topic = msg["params"][0].as_str().unwrap_or("").to_string();
                ws.send(send(json!({"type": "R", "requestId": msg["requestId"], "success": true}))).await.unwrap();
                let old = probe_book(-1, crate::util::now_ms() - 5000);
                ws.send(send(json!({"type": "M", "topic": topic, "data": old}))).await.unwrap();
                ws.send(send(json!({"type": "M", "topic": "heartbeat", "data": 7}))).await.unwrap();
                topics.push(topic);
            }
            // eight changes, one every 60 ms, each pushed to both 40 ms after Predict has it (a REST read in between shows
            // it first). Not one every 100 ms, the rhythm of the REST reads: in step with them every read meets the same
            // point of a change's course — all of them just before a change or all just after it, as a few milliseconds
            // fall. Out of step they meet its every part.
            for k in 0..8 {
                let stamp = crate::util::now_ms();
                PROBE_STAMP.store(stamp, SeqCst);
                PROBE_STATE.store(k, SeqCst);
                crate::sync::sleep(0.04).await;
                for topic in &topics {
                    ws.send(send(json!({"type": "M", "topic": topic, "data": probe_book(k, stamp)}))).await.unwrap();
                }
                crate::sync::sleep(0.02).await;
            }
            while let Ok(Some(Ok(frame))) = tokio::time::timeout(std::time::Duration::from_secs(2), ws.next()).await {
                if let Message::Text(text) = frame {
                    let msg: Value = serde_json::from_str(text.as_str()).unwrap_or_default();
                    if msg["method"] == "heartbeat" {
                        heard.borrow_mut().push(msg["data"].clone());
                    }
                }
            }
        });
        // Binance's index: a markPrice push every 50 ms, each 3 ms after Binance's own event time
        let binance = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let binance_port = binance.local_addr().unwrap().port();
        tokio::task::spawn_local(async move {
            let (tcp, _) = binance.accept().await.unwrap();
            let mut ws = tokio_tungstenite::accept_async(tcp).await.unwrap();
            loop {
                let e = crate::util::now_ms() - 3;
                let frame = json!({"stream": "xauusdt@markPrice@1s",
                                   "data": {"e": "markPriceUpdate", "E": e, "s": "XAUUSDT", "i": "4000.5"}});
                if ws.send(Message::text(frame.to_string())).await.is_err() {
                    break;
                }
                crate::sync::sleep(0.05).await;
            }
        });
        let binance_url = format!("ws://127.0.0.1:{binance_port}");
        let pairs = [
            ("RULE_TAKER", "off"),
            ("RULE_REGION", "test"),
            ("BINANCE_WS_URL", binance_url.as_str()),
            ("PREDICT_RATE_PER_MIN", "6000"), // (REST read every 0.1 s)
        ];
        let config = Config::from_env(&env_of(&pairs)).unwrap();
        let base = format!("http://127.0.0.1:{api_port}/v1");
        let say = crate::Say::keeping();
        let p = crate::probe(config, 2, &base, &format!("ws://127.0.0.1:{ws_port}/ws"), 1.0, &say).await;
        assert_eq!(p.reads.len(), 2);
        assert_eq!(p.lags.len(), 16, "{:?}", p.lags); // two markets × eight changes; the books as they stood (5 s old) not counted
        assert!(p.lags.iter().all(|l| (35.0..400.0).contains(l)), "{:?}", p.lags);
        assert_eq!(*echoed.borrow(), vec![json!(7), json!(7)]);
        assert!(p.index.len() >= 5, "{:?}", p.index); // (the index watched over the same seconds)
        assert!(p.index.iter().all(|l| (0.0..200.0).contains(l)), "{:?}", p.index);
        // REST beside the pushes: the changes it caught in their 40 ms are ahead by at most that; the others behind
        assert!(p.rest_ahead.len() + p.push_ahead.len() >= 3, "{p:?}");
        assert!(!p.rest_ahead.is_empty(), "{p:?}");
        assert!(p.rest_ahead.iter().all(|l| *l <= 60.0), "{p:?}");
        assert!(!p.rest_ages.is_empty() && p.rest_ages.iter().all(|a| (0.0..200.0).contains(a)), "{p:?}");
        assert_eq!(crate::http::http().net_of("127.0.0.1").limits, "x-ratelimit-limit: 600; x-ratelimit-remaining: 100");
        // the key shared: said, with this measurement's own count, and the denser measurement held back
        let hits = PROBE_HITS.load(SeqCst);
        let said = say.lines.borrow().join("\n");
        assert!(said.contains(&format!("用了 500 次（上限 600），我们这一分钟发了 {hits} 次：另外约 {} 次是别的程序", 500 - hits)), "{said}");
        assert!(said.contains("先别跑 rt.sh latency 4000"), "{said}");
    });
}

fn probe_429(_method: &str, _path: &str, _body: &[u8]) -> Vec<u8> {
    let body = r#"{"success":false,"message":"Rate limit exceeded"}"#;
    format!("HTTP/1.1 429 Too Many Requests\r\nContent-Length: {}\r\nRetry-After: 30\r\n\r\n{body}", body.len()).into_bytes()
}

#[test]
fn the_probe_counts_the_429s_of_its_own_requests() {
    run(async {
        let (api_port, _) = crate::http::tests::serve(probe_429, 0).await;
        let pairs = [("RULE_TAKER", "off"), ("RULE_REGION", "test"), ("BINANCE_WS_URL", "ws://127.0.0.1:9")];
        let config = Config::from_env(&env_of(&pairs)).unwrap();
        let base = format!("http://127.0.0.1:{api_port}/v1");
        let say = crate::Say::keeping();
        let p = crate::probe(config, 2, &base, "ws://127.0.0.1:9/ws", 0.2, &say).await;
        assert!(p.limited >= 3, "the markets' read and the two rounds: {}", p.limited);
    });
}

static PROBE_BOOKS_ASKED: std::sync::atomic::AtomicUsize = std::sync::atomic::AtomicUsize::new(0);

/// The probe's stand-in API with the key's minute spent: the markets read, every book read refused (429), and counted.
fn probe_books_429(method: &str, path: &str, body: &[u8]) -> Vec<u8> {
    if path.ends_with("/orderbook") {
        PROBE_BOOKS_ASKED.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
        return probe_429(method, path, body);
    }
    let q: i64 = path.rsplit_once("btc-updown-15m-").and_then(|(_, q)| q.parse().ok()).unwrap_or(0);
    let data = json!({"markets": [{"id": format!("m{}", q % 1800 / 900), "conditionId": "0x01", "title": "BTC Up or Down"}]});
    let body = json!({"success": true, "data": data}).to_string();
    format!("HTTP/1.1 200 OK\r\nContent-Length: {}\r\n\r\n{body}", body.len()).into_bytes()
}

#[test]
fn the_probe_reads_no_more_books_beside_the_pushes_once_the_key_is_limited() {
    use futures_util::{SinkExt, StreamExt};
    use tokio_tungstenite::tungstenite::Message;
    run(async {
        let (api_port, _) = crate::http::tests::serve(probe_books_429, 0).await;
        // the pushes: subscriptions answered, the connection kept until the probe ends it
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let ws_port = listener.local_addr().unwrap().port();
        tokio::task::spawn_local(async move {
            let (tcp, _) = listener.accept().await.unwrap();
            let mut ws = tokio_tungstenite::accept_async(tcp).await.unwrap();
            while let Some(Ok(frame)) = ws.next().await {
                if let Message::Text(text) = frame {
                    let msg: Value = serde_json::from_str(text.as_str()).unwrap_or_default();
                    if msg["method"] == "subscribe" {
                        let answer = json!({"type": "R", "requestId": msg["requestId"], "success": true});
                        let _ = ws.send(Message::text(answer.to_string())).await;
                    }
                }
            }
        });
        let pairs = [
            ("RULE_TAKER", "off"),
            ("RULE_REGION", "test"),
            ("BINANCE_WS_URL", "ws://127.0.0.1:9"),
            ("PREDICT_RATE_PER_MIN", "6000"),
        ];
        let config = Config::from_env(&env_of(&pairs)).unwrap();
        let base = format!("http://127.0.0.1:{api_port}/v1");
        let say = crate::Say::keeping();
        let p = crate::probe(config, 2, &base, &format!("ws://127.0.0.1:{ws_port}/ws"), 1.0, &say).await;
        // the two rounds' reads, then the reads beside the pushes (one every 0.1 s for 1 s) — stopped at the first 429: the
        // key's budget is the service's own
        assert_eq!(PROBE_BOOKS_ASKED.load(std::sync::atomic::Ordering::SeqCst), 2 + 1);
        assert_eq!(p.limited, 2 + 1);
    });
}

#[test]
fn the_rest_reads_at_the_moment_keep_within_the_key_s_budget() {
    let every = |pairs: &[(&str, &str)]| rig(start(), pairs).me.borrow().verify_every();
    assert!((every(&[]) - 60.0 / (0.8 * 220.0)).abs() < 1e-9); // three a second on the standard key, as before
    assert!((every(&[("RULE_VERIFY_MS", "100")]) - 60.0 / (0.8 * 220.0)).abs() < 1e-9); // (asked faster: the budget holds it)
    assert!((every(&[("RULE_VERIFY_MS", "100"), ("PREDICT_RATE_PER_MIN", "1100")]) - 0.1).abs() < 1e-9);
    assert!((every(&[("PREDICT_RATE_PER_MIN", "1100")]) - 0.34).abs() < 1e-9); // (a bigger budget alone changes nothing)
}

/// A rig at ``after_ms`` past the soonest window's makers' moment, the window found, its market open for matching and the
/// taker checking every second.
async fn at_the_moment(after_ms: i64, pairs: &[(&str, &str)]) -> Rig {
    let lead = 300 * 60_000; // (RULE_LEAD_MINUTES' default; the rig's own is 0)
    let mut all = vec![("RULE_LEAD_MINUTES", "300")];
    all.extend_from_slice(pairs);
    let r = rig(start() - lead + after_ms, &all);
    r.found().await;
    {
        let t = r.me.borrow();
        let w = t.track.get(&slug_of(start())).unwrap();
        w.borrow_mut().open_ms = t.now();
        assert!(t.fast, "checking every second at the makers' moment");
    }
    r
}

#[test]
fn the_rest_reads_keep_their_own_pace_with_no_push_coming() {
    run(async {
        // a quiet book at the makers' moment: no push wakes a turn — the reads go at RULE_VERIFY_MS all the same
        let r = at_the_moment(5_000, &[("RULE_VERIFY_MS", "100"), ("PREDICT_RATE_PER_MIN", "1100")]).await;
        let before = r.me.borrow().verifies;
        let task = crate::sync::spawn(flow::verify_loop(Rc::downgrade(&r.me)));
        crate::sync::sleep(0.55).await;
        task.abort();
        let reads = r.me.borrow().verifies - before;
        assert!((4..=7).contains(&reads), "{reads} reads in 0.55 s at 100 ms");
    });
}

#[test]
fn the_snipe_reads_run_dense_just_after_the_moment_within_the_key_s_budget() {
    run(async {
        let pairs = [("RULE_SNIPE_MS", "20"), ("PREDICT_RATE_PER_MIN", "6000")];
        let r = at_the_moment(2_000, &pairs).await;
        assert_eq!(r.me.borrow().snipe_every(), Some(0.02));
        let task = crate::sync::spawn(flow::verify_loop(Rc::downgrade(&r.me)));
        crate::sync::sleep(0.3).await;
        let snipes = r.me.borrow().snipes;
        assert!((10..=16).contains(&snipes), "{snipes} reads in 0.3 s at 20 ms");
        // the key's own budget this minute down to the reserve: no more of them (an order is never refused for reads spent)
        main_key_states(&r.me.borrow().api, "ratelimit-limit: 5000; ratelimit-remaining: 299");
        let held = r.me.borrow().snipes;
        crate::sync::sleep(0.1).await;
        assert_eq!(r.me.borrow().snipes, held);
        assert!(r.me.borrow().fast_line(r.me.borrow().now()).contains("剩的额度太少，暂停"));
        main_key_states(&r.me.borrow().api, "ratelimit-limit: 5000; ratelimit-remaining: 4000");
        crate::sync::sleep(0.1).await;
        assert!(r.me.borrow().snipes > held);
        // past the sniping seconds: none (the usual pace from then on)
        r.advance(taker::SNIPE_UNTIL_MS);
        crate::sync::sleep(0.03).await;
        let after = r.me.borrow().snipes;
        crate::sync::sleep(0.1).await;
        assert_eq!(r.me.borrow().snipes, after);
        task.abort();
        // off by default; a burst never past SNIPE_SHARE of a minute's budget (220 a minute: 110 reads in its 14.5 s)
        assert_eq!(rig(start(), &[]).me.borrow().snipe_every(), None);
        let every = rig(start(), &[("RULE_SNIPE_MS", "20"), ("PREDICT_RATE_PER_MIN", "220")]).me.borrow().snipe_every();
        assert!((every.unwrap() - 14.5 / (taker::SNIPE_SHARE * 220.0)).abs() < 1e-9);
        // a 2000 key at 1800 a minute: 20 ms, as asked (900 reads would fit; 725 are taken)
        let every = rig(start(), &[("RULE_SNIPE_MS", "20"), ("PREDICT_RATE_PER_MIN", "1800")]).me.borrow().snipe_every();
        assert_eq!(every, Some(0.02));
        assert!(Config::from_env(&env_of(&[("RULE_SNIPE_MS", "5")])).is_err());
    });
}

#[test]
fn the_snipe_reads_go_through_the_main_key_alone_outside_the_steady_pace() {
    run(async {
        let pairs = [("RULE_SNIPE_MS", "20"), ("PREDICT_RATE_PER_MIN", "1800"), ("RULE_API_KEY_2", "B")];
        let r = at_the_moment(2_000, &pairs).await;
        let api = r.me.borrow().api.clone();
        assert_eq!(api.keys, vec!["k", "B"]);
        // the other requests' steady pace down to one a minute, none in hand: a read waiting for it would wait a minute
        {
            let mut p = api.pacer.borrow_mut();
            p.per_min = 1.0;
            p.tokens = 0.0;
            p.at = crate::util::mono();
        }
        let books = || r.api.calls.borrow().iter().filter(|c| c.ends_with("/orderbook")).count();
        let (snipes, read) = (r.me.borrow().snipes, books());
        let task = crate::sync::spawn(flow::verify_loop(Rc::downgrade(&r.me)));
        crate::sync::sleep(0.3).await;
        let (snipes, read) = (r.me.borrow().snipes - snipes, books() - read);
        assert!((10..=16).contains(&snipes) && read as i64 + 3 >= snipes as i64, "{snipes} reads asked for, {read} answered in 0.3 s");
        assert!(api.pacer.borrow().last_minute() >= read, "counted with the other requests");
        // the main key's budget spent: one 429, the main key cooled — never tried again through the spare (another program's
        // too, maybe), and no more of them until the main key is free
        r.api.limited_keys.borrow_mut().insert("k".into());
        for _ in 0..200 {
            if api.key_cooling(0) > 0.0 {
                break;
            }
            crate::sync::sleep(0.01).await;
        }
        let state = || (api.key_cooling(0), api.key_cooling(1), api.active.get(), api.limited.borrow().len());
        assert!(api.key_cooling(0) > 0.0 && api.key_cooling(1) <= 0.0, "{:?}", state());
        let read = books();
        let held = r.me.borrow().snipes;
        crate::sync::sleep(0.1).await;
        assert_eq!((r.me.borrow().snipes, books()), (held, read), "held while the main key cools");
        assert_eq!(api.active.get(), 0, "the spare not taken up for them: {:?}", state());
        assert!(r.me.borrow().fast_line(r.me.borrow().now()).contains("主用 Key 限流冷却中，暂停"));
        task.abort();
    });
}

/// A rig at ``after_ms`` past the soonest window's makers' moment (and ``pairs``), signed in, RULE_PRESEND_MS at 50 ms from
/// the test's first turn on: set up with the pre-sending off and the setup's own work in the background (the warm-up's
/// sign-in, a REST read) awaited — whichever of them came first in the setup's turn, the first turn starts from the same place.
async fn presend_bare_rig(after_ms: i64, pairs: &[(&str, &str)]) -> Rig {
    presend_quiet(at_the_moment(after_ms, pairs).await).await
}

/// Rig ``r`` (its window found) quiet as presend_bare_rig has it: the setup's own work awaited, signed in, RULE_PRESEND_MS 50.
async fn presend_quiet(r: Rig) -> Rig {
    let tasks: Vec<_> = {
        let mut t = r.me.borrow_mut();
        let mut tasks: Vec<_> =
            [t.warming.take(), t.verifying.take(), t.prewarming.take(), t.allowance_task.take()].into_iter().flatten().collect();
        tasks.append(&mut t.sniping);
        tasks
    };
    for task in tasks {
        let _ = task.await;
    }
    r.me.borrow().api.clone().ensure_auth().await.unwrap();
    r.me.borrow_mut().settings.presend.ms = 50.0;
    r
}

/// presend_bare_rig with the wallet's events subscribed — a feed the fake fills as Predict would — and nothing on offer.
async fn presend_rig(after_ms: i64, pairs: &[(&str, &str)]) -> Rig {
    with_feed(presend_bare_rig(after_ms, pairs).await)
}

/// The main key's last answer stated ``limits`` (its rate-limit headers; "": none) — as the network layer keeps them for the
/// host too.
fn main_key_states(api: &PredictApi, limits: &str) {
    crate::http::http().net.borrow_mut().entry("api.predict.fun".into()).or_default().limits = limits.to_string();
    api.key_limits.borrow_mut()[0] = limits.to_string();
}

fn with_feed(r: Rig) -> Rig {
    let feed = crate::stream::WalletFeed::detached("ok");
    *r.api.feed.borrow_mut() = Some(feed.clone());
    *r.stream.fake_feed.borrow_mut() = Some(feed);
    r
}

/// One turn of the pre-sent orders' clock, the requests it started answered.
async fn presend_turn(r: &Rig) {
    taker::presend::presend_tick(&r.me);
    r.sends().await;
}

/// The soonest window's makers' moment (RULE_LEAD_MINUTES 300).
fn moment() -> i64 {
    start() - 300 * 60_000
}

/// A number on the window's real record (0 without one).
fn rec_i(r: &Rig, name: &str) -> i64 {
    r.me.borrow().record(&slug_of(start()), Some("on")).map(|rec| rec.i(name)).unwrap_or(0)
}

/// The window's real record's orders: (pre-sent?, state, shares) each.
fn rec_orders(r: &Rig) -> Vec<(bool, String, f64)> {
    let t = r.me.borrow();
    let Some(rec) = t.record(&slug_of(start()), Some("on")) else { return vec![] };
    crate::rules::orders(rec).map(|o| (o.t("presend"), o.state().to_string(), o.f("shares"))).collect()
}

fn presend_over(r: &Rig) -> bool {
    r.me.borrow().track.get(&slug_of(start())).map(|w| w.borrow().presend_over).unwrap_or(false)
}

#[test]
fn pre_sending_is_off_unless_set_and_its_settings_are_checked() {
    run(async {
        let r = at_the_moment(2_000, &[]).await;
        *r.stream.fake_feed.borrow_mut() = Some(crate::stream::WalletFeed::detached("ok"));
        r.me.borrow().api.clone().ensure_auth().await.unwrap();
        presend_turn(&r).await;
        assert!(r.created().is_empty());
        {
            let t = r.me.borrow();
            assert_eq!((t.presend_every(), t.presend_feed.is_some(), t.presend_text()), (None, false, String::new()));
            assert!(t.state()["presend"].is_null());
        }
        let c = Config::from_env(&env_of(&[])).unwrap();
        let p = c.rules.presend.clone();
        assert_eq!((p.ms, p.from_s, p.until_s, p.part), (0.0, 1.5, 10.5, 5));
        assert_eq!(p, crate::config::Presend::default());
        assert_eq!(p.shares, 0, "RULE_PRESEND_SHARES: none of its own unless set");
        assert_eq!((p.tail_s, p.tail_ms, p.tail_shares), (0.0, 200.0, 0), "no sparse ones unless RULE_PRESEND_TAIL_S is set");
        let shares = |v: &str| Config::from_env(&env_of(&[("RULE_PRESEND_SHARES", v)])).unwrap().rules.presend.shares;
        assert_eq!((shares("300"), shares("100000")), (300, 100_000));
        let over = |v: &str| Config::from_env(&env_of(&[("RULE_PRESEND_OVER_SHARES", v)])).unwrap().rules.presend.over;
        assert_eq!((p.over, over(""), over(" "), over("0"), over("100000")), (None, None, None, Some(0), Some(100_000)));
        let tail = [("RULE_PRESEND_TAIL_S", "60"), ("RULE_PRESEND_TAIL_MS", "150.5"), ("RULE_PRESEND_TAIL_SHARES", "300")];
        let p = Config::from_env(&env_of(&tail)).unwrap().rules.presend;
        assert_eq!((p.tail_s, p.tail_ms, p.tail_shares), (60.0, 150.5, 300));
        let p =
            Config::from_env(&env_of(&[("RULE_PRESEND_TAIL_S", "900"), ("RULE_PRESEND_TAIL_MS", "5000")])).unwrap().rules.presend;
        assert_eq!((p.tail_s, p.tail_ms), (900.0, 5000.0));
        assert_eq!(Config::from_env(&env_of(&[("RULE_PRESEND_TAIL_MS", "20")])).unwrap().rules.presend.tail_ms, 20.0);
        let set = [
            ("RULE_PRESEND_MS", "40"),
            ("RULE_PRESEND_FROM_S", "2"),
            ("RULE_PRESEND_UNTIL_S", "12.5"),
            ("RULE_PRESEND_PART", "4"),
        ];
        let c = Config::from_env(&env_of(&set)).unwrap();
        let p = c.rules.presend.clone();
        assert_eq!((p.ms, p.from_s, p.until_s, p.part), (40.0, 2.0, 12.5, 4));
        for bad in [
            ("RULE_PRESEND_MS", "19"),
            ("RULE_PRESEND_MS", "1001"),
            ("RULE_PRESEND_PART", "0"),
            ("RULE_PRESEND_PART", "21"),
            ("RULE_PRESEND_PART", "2.5"),
            ("RULE_PRESEND_FROM_S", "61"),
            ("RULE_PRESEND_UNTIL_S", "1.5"),
            ("RULE_PRESEND_SHARES", "-1"),
            ("RULE_PRESEND_SHARES", "100001"),
            ("RULE_PRESEND_SHARES", "2.5"),
            ("RULE_PRESEND_OVER_SHARES", "-1"),
            ("RULE_PRESEND_OVER_SHARES", "100001"),
            ("RULE_PRESEND_OVER_SHARES", "2.5"),
            ("RULE_PRESEND_TAIL_S", "10.5"), // (not past RULE_PRESEND_UNTIL_S: no sparse seconds in it)
            ("RULE_PRESEND_TAIL_S", "5"),
            ("RULE_PRESEND_TAIL_S", "901"),
            ("RULE_PRESEND_TAIL_S", "-1"),
            ("RULE_PRESEND_TAIL_MS", "19"),
            ("RULE_PRESEND_TAIL_MS", "5001"),
            ("RULE_PRESEND_TAIL_SHARES", "-1"),
            ("RULE_PRESEND_TAIL_SHARES", "100001"),
            ("RULE_PRESEND_TAIL_SHARES", "1.5"),
        ] {
            assert!(Config::from_env(&env_of(&[bad])).is_err(), "{bad:?}");
        }
        assert!(Config::from_env(&env_of(&[("RULE_PRESEND_MS", "20")])).is_ok());
        // only real orders are pre-sent: the paper mode sends none, and subscribes to nothing
        let r = presend_rig(2_000, &[("RULE_TAKER", "paper")]).await;
        presend_turn(&r).await;
        assert!(r.created().is_empty());
        assert!(r.me.borrow().presend_feed.is_none());
    });
}

/// A market switched off (RULE_GOLD off) while its window is followed: let go at once — no order more for it from the
/// pre-sending, a look or an order on its way — not at the next turn's plan, a minute on.
#[test]
fn a_market_switched_off_sends_nothing_more_at_once() {
    run(async {
        let mut off = serde_json::Map::new();
        off.insert("RULE_GOLD".into(), json!("off"));
        // pre-sending: one order out, then gold switched off — the window let go there and then, nothing more pre-sent
        let r = presend_rig(2_000, &[]).await;
        presend_turn(&r).await;
        assert_eq!(r.created().len(), 1, "{}", r.word());
        assert!(matches!(control::save_settings(&r.me, &off, control::By::Page).await, control::SaveResult::Done(_)));
        assert!(!r.me.borrow().settings.on("gold"));
        assert!(r.me.borrow().track.get(&slug_of(start())).is_none(), "let go at once, not at the next plan");
        for _ in 0..5 {
            r.advance(60);
            presend_turn(&r).await;
        }
        assert_eq!(r.created().len(), 1);
        // switched back on: followed again there and then
        let mut on = serde_json::Map::new();
        on.insert("RULE_GOLD".into(), json!("on"));
        assert!(matches!(control::save_settings(&r.me, &on, control::By::Page).await, control::SaveResult::Done(_)));
        assert!(r.me.borrow().track.get(&slug_of(start())).is_some());
        // the pre-sending's own check: a window followed still when the switch went off (as a save without the plan made);
        // and the order signed ahead for it, the same
        let r = presend_rig(2_000, &[]).await;
        let presign = |r: &Rig| {
            let mut t = r.me.borrow_mut();
            let now = t.now();
            taker::look::presign(&mut t, now);
            std::mem::take(&mut t.signed).len()
        };
        assert_eq!(presign(&r), 1, "signed ahead while gold is on");
        r.me.borrow_mut().settings.markets.remove("gold");
        assert_eq!(presign(&r), 0);
        presend_turn(&r).await;
        assert!(r.created().is_empty(), "{}", r.word());
        assert_eq!(r.word(), taker::RULE_OFF_WORD);
        // a look at such a window: an offer at the rule's price, nothing bought
        let r = rig(start() - 3_600_000, &[]);
        r.found().await;
        r.me.borrow_mut().settings.markets.remove("gold");
        r.push(MID, book(&[("0.55", "100")], &[]));
        assert!(r.created().is_empty(), "{}", r.word());
        assert_eq!(r.word(), taker::RULE_OFF_WORD);
        // an order on its way (a new connection's handshake) when gold went off, decided under settings that had it off (a
        // path that missed the switch): refused at its last check, nothing of it written
        let r = rig(start() - 3_600_000, &[]);
        r.found().await;
        r.api.connect_delay.set(0.05);
        r.push(MID, book(&[("0.55", "100")], &[]));
        let hash = r.order(0).s("hash");
        {
            let mut t = r.me.borrow_mut();
            t.settings.markets.remove("gold");
            let s = t.settings.clone();
            t.decided.insert(hash, s);
        }
        r.sends().await;
        assert!(r.created().is_empty(), "the order went out with gold off");
        let o = r.order(0);
        assert_eq!(o.state(), "not_sent");
        assert!(o.s("error").contains(taker::RULE_OFF), "{}", o.s("error"));
        // an order in a window's course alike (its in-play price on; gold switched off while it is on its way)
        let (r, feed) = live_rig(start() - 60_000);
        r.found().await;
        r.clock.set(start() + 90_000);
        r.me.borrow().track.get(&slug_of(start())).unwrap().borrow_mut().look_ms = 0;
        feed.candles.borrow_mut().insert(("XAUUSDT".into(), start() - 60_000), dec("4000"));
        let now = r.clock.get();
        feed.push_index("XAUUSDT", dec("4000.1"), now - 100, now);
        r.push(MID, book(&[("0.70", "100")], &[]));
        r.api.connect_delay.set(0.05);
        feed.push_index("XAUUSDT", dec("4000.4"), now - 50, now);
        let hash = r.order(0).s("hash");
        assert!(r.order(0).t("live"));
        {
            let mut t = r.me.borrow_mut();
            t.settings.markets.remove("gold");
            let s = t.settings.clone();
            t.decided.insert(hash, s);
        }
        r.sends().await;
        assert!(r.created().is_empty(), "the order in the course went out with gold off");
        let o = r.order(0);
        assert_eq!(o.state(), "not_sent");
        assert!(o.s("error").contains(taker::RULE_OFF), "{}", o.s("error"));
    });
}

#[test]
fn the_wallet_s_feed_is_closed_once_the_mode_is_off_and_keeps_no_event_it_was_read() {
    run(async {
        let r = presend_rig(1_000, &[]).await;
        presend_turn(&r).await;
        let feed = r.me.borrow().presend_feed.clone().expect("subscribed ahead of the pre-send seconds");
        // another order of the account's told (huice's, say): read, and taken out — none kept while the feed stays open
        let other = json!({"type": "orderNotAccepted", "orderHash": "0xother", "reason": "noMarketMatch"});
        feed.events.borrow_mut().push((1, other.clone()));
        presend_turn(&r).await;
        assert!(feed.events.borrow().is_empty());
        feed.events.borrow_mut().push((2, other));
        flow::turn(&r.me).await;
        assert!(feed.events.borrow().is_empty(), "the main loop's turn takes them too");
        // the mode off: the fast reads (and their pre-send ticks) stop — the main loop's next turn closes the feed
        {
            let mut t = r.me.borrow_mut();
            let s = t.settings.with_mode("off");
            t.configure(s);
        }
        flow::turn(&r.me).await;
        assert!(r.me.borrow().presend_feed.is_none());
    });
}

#[test]
fn pre_sent_orders_go_out_in_their_seconds_every_gap_and_never_past_the_rule_s_shares() {
    run(async {
        let r = presend_rig(1_000, &[]).await;
        presend_turn(&r).await;
        assert!(r.created().is_empty(), "before RULE_PRESEND_FROM_S: none");
        assert!(r.me.borrow().presend_feed.is_some(), "the wallet's events subscribed ahead of them");
        r.advance(500);
        presend_turn(&r).await;
        assert_eq!(r.created().len(), 1, "{}", r.word());
        let data = r.created()[0]["data"].clone();
        // a MARKET buy of a fifth of the rule's 50 shares at its 58¢ at the most — nothing held back for the other orders
        assert_eq!((data.sv("strategy"), data.sv("slippageBps"), &data["isMinAmountOut"]), ("MARKET", "0", &json!(false)));
        assert_eq!(data.sv("reservedBalancePolicy"), crate::wallet::SKIP_RESERVED);
        assert_eq!(data.sv("pricePerShare"), (58 * 10u128.pow(16)).to_string());
        assert_eq!(data["order"]["tokenId"], TOKEN_UP);
        assert_eq!(r.taker_amount(0), 10 * WEI);
        let o = r.order(0);
        assert_eq!((o.state(), o.f("shares"), o.f("limit"), o.i("presend")), ("open", 10.0, 0.58, 1));
        assert_eq!(o.s("hash"), data["order"]["hash"].as_str().unwrap().to_lowercase());
        assert_eq!(o.i("next_ms"), r.clock.get() + taker::PRESEND_READ_MS);
        // signed to expire PRESEND_EXPIRY_S on — never resting to the window's start, hours away
        let expires = r.clock.get() / 1000 + taker::PRESEND_EXPIRY_S;
        assert_eq!((data["order"].sv("expiration"), o.i("expires")), (expires.to_string().as_str(), expires));
        assert_eq!(rec_i(&r, "presend_sent"), 1);
        assert!(r.word().contains("预发中：已发 1 张（每张 10 份，≤58¢）"), "{}", r.word());
        // within RULE_PRESEND_MS of it: none; at it: the next, a salt of its own
        r.advance(30);
        presend_turn(&r).await;
        assert_eq!(r.created().len(), 1);
        r.advance(20);
        presend_turn(&r).await;
        assert_eq!(r.created().len(), 2);
        assert_ne!(r.created()[0]["data"]["order"]["salt"], r.created()[1]["data"]["order"]["salt"]);
        // five on their way are the rule's 50 shares, held as bought: no sixth until one is known to have bought nothing
        for _ in 0..6 {
            r.advance(50);
            presend_turn(&r).await;
        }
        assert_eq!(r.created().len(), 5, "{}", r.word());
        assert!(r.word().contains("这一场的 50 份都在预发单上，等它们的结果"), "{}", r.word());
        assert_eq!(r.me.borrow().record(&slug_of(start()), Some("on")).map(held), Some(50.0));
        // Predict's word on each: nothing on offer when its wait was over — not taken. Dropped from the record (counted),
        // their shares free again: the next goes out at once
        r.advance(300);
        r.api.trip();
        presend_turn(&r).await;
        assert_eq!(r.created().len(), 6);
        assert_eq!((rec_i(&r, "presend_sent"), rec_i(&r, "presend_gone")), (6, 5));
        assert_eq!(rec_orders(&r), vec![(true, "open".to_string(), 10.0)], "the dropped ones are off the record");
        assert_eq!(r.me.borrow().presends, 6);
        assert!(r.api.removed.borrow().is_empty(), "none asked to be withdrawn: a market order never rests");
        // past RULE_PRESEND_UNTIL_S: none
        r.clock.set(moment() + 10_500);
        presend_turn(&r).await;
        assert_eq!(r.created().len(), 6);
        r.clock.set(moment() + 10_499);
        presend_turn(&r).await;
        assert_eq!(r.created().len(), 7);
        // the status says what it does and did
        let text = r.me.borrow().fast_line(r.me.borrow().now());
        assert!(
            text.contains("｜预发单（RULE_PRESEND_MS）：对手挂单时刻后 1.5～10.5 秒、卖单出现之前，每 50 ms 发一张市价买单（不高于规则价，每张买规则份数的 1/5）；已发 7 张，买到 0 张"),
            "{text}"
        );
        let state = r.me.borrow().state();
        assert_eq!((state["presend"]["sent"].as_i64(), state["presend"]["feed"].as_str()), (Some(7), Some("ok")));
    });
}

/// RULE_PRESEND_SHARES: each pre-sent order buys that many (the rule's 50 here — where a fifth of them each had five come to
/// 50), RULE_PRESEND_PART of them on their way at once where RULE_PRESEND_OVER_SHARES allows; the window's own order, an offer
/// seen, still keeps to the rule's shares.
#[test]
fn pre_sent_orders_of_their_own_size_go_out_part_at_once_and_the_window_s_own_order_keeps_to_its_shares() {
    run(async {
        let r = presend_rig(2_000, &[("RULE_PRESEND_SHARES", "50"), ("RULE_PRESEND_OVER_SHARES", "200")]).await;
        presend_turn(&r).await;
        assert_eq!(r.created().len(), 1, "{}", r.word());
        assert_eq!(r.taker_amount(0), 50 * WEI);
        assert!(r.word().contains("预发中：已发 1 张（每张 50 份，≤58¢）"), "{}", r.word());
        // the window's 50 shares all on the first: the next still goes out at its gap — the pre-sending counts the window's
        // fills, not its orders on their way — up to five of them (250 shares)
        for _ in 0..6 {
            r.advance(50);
            presend_turn(&r).await;
        }
        assert_eq!(r.created().len(), 5, "{}", r.word());
        assert!((0..5).all(|i| r.taker_amount(i) == 50 * WEI));
        assert!(r.word().contains("在路上的预发单已到上限（5 张 × 50 份），等它们的结果"), "{}", r.word());
        assert_eq!(r.me.borrow().record(&slug_of(start()), Some("on")).map(held), Some(250.0));
        // the status says what each buys and the most a window may come to
        let text = r.me.borrow().fast_line(r.me.borrow().now());
        assert!(
            text.contains(
                "每张 50 份（不超过每场份数）、同一时间最多 5 张在路上：几张同时碰上一笔大卖单时，一场最多可能买到 250 份"
            ),
            "{text}"
        );
        assert_eq!(r.me.borrow().state()["presend"]["shares"].as_i64(), Some(50));
        // one known to have bought nothing frees its place: the next goes out at once
        r.advance(300);
        r.api.trip();
        presend_turn(&r).await;
        assert_eq!(r.created().len(), 6, "{}", r.word());
        // an offer shows with that one on its way: the pre-sending over, the window's own order waits for it...
        r.push(MID, book(&[("0.55", "100")], &[]));
        assert!(presend_over(&r));
        assert_eq!(r.created().len(), 6, "{}", r.word());
        assert!(r.word().contains("这一场的 50 份都在预发单上"), "{}", r.word());
        // ...and, it having bought nothing, takes the rule's 50 shares off the offer — not the 250 the pre-sent ones held
        r.advance(300);
        r.api.trip();
        presend_turn(&r).await;
        let created = r.created();
        assert_eq!(created.len(), 7, "{}", r.word());
        assert_ne!(created[6]["data"].sv("strategy"), "MARKET");
        assert_eq!(r.taker_amount(6), 50 * WEI);
    });
}

/// RULE_PRESEND_OVER_SHARES: every pre-sent order on its way filled whole, a window never comes to more than that past the
/// rule's shares — as many again when it is not set, none past them at 0 —, however many RULE_PRESEND_PART would let out
/// (12-23 07:00: 300 + 300 + 86.8 bought for 300).
#[test]
fn a_window_s_pre_sent_orders_never_come_to_more_than_its_shares_and_the_overbuy_allowed() {
    run(async {
        // (each order's shares, what RULE_PRESEND_OVER_SHARES says, how many of ten go out, the most a window of 50 may come to)
        for (each, over, out, most) in
            [("50", None, 2, 100), ("50", Some("0"), 1, 50), ("50", Some("49"), 1, 99), ("50", Some("50"), 2, 100), ("20", Some("10"), 3, 60)]
        {
            let mut pairs = vec![("RULE_PRESEND_SHARES", each), ("RULE_PRESEND_PART", "10")];
            pairs.extend(over.map(|n| ("RULE_PRESEND_OVER_SHARES", n)));
            let r = presend_rig(2_000, &pairs).await;
            for _ in 0..20 {
                presend_turn(&r).await;
                r.advance(50);
            }
            assert_eq!(r.created().len(), out, "{each} each, {over:?}: {}", r.word());
            let slug = slug_of(start());
            let on_the_way = r.me.borrow().record(&slug, Some("on")).map(held).unwrap();
            assert!(on_the_way <= most as f64, "{on_the_way} of {most}");
            let said = format!("在路上的预发单已到一场的上限（{most} 份：每场 50 份，最多再多 {} 份），等它们的结果", most - 50);
            assert!(r.word().contains(&said), "{}", r.word());
            // all of them met one large offer: that is what the window has bought, and nothing more goes out for it
            {
                let mut t = r.me.borrow_mut();
                let key = crate::rules::rid(&slug, "on");
                let hashes: Vec<String> = t.recs[&key].arr("orders").iter().map(|o| o.s("hash")).collect();
                for hash in hashes {
                    let o = t.order_mut(&key, &hash).unwrap();
                    let shares = o.f("shares");
                    o.insert("state".into(), json!("final"));
                    o.insert("filled".into(), json!(shares));
                }
            }
            r.advance(50);
            presend_turn(&r).await;
            assert_eq!(r.created().len(), out, "{}", r.word());
            assert!(r.word().contains("这一场已买满 50 份"), "{}", r.word());
        }
        // the status: the most a window may come to, and the pace that leaves when it is well short of the one set
        let text = |pairs: &[(&str, &str)]| {
            let mut all = vec![("RULE_PRESEND_MS", "40"), ("RULE_PRESEND_PART", "10"), ("RULE_LEAD_MINUTES", "300")];
            all.extend_from_slice(pairs);
            let r = rig(start(), &all);
            let t = r.me.borrow();
            let pace = t.presend_pace_text();
            assert_eq!(t.status().contains(&format!("\n⚠️ {pace}\n")), !pace.is_empty(), "{}", t.status());
            format!("{}\n{pace}", t.presend_text())
        };
        let own = |more: &[(&'static str, &'static str)]| {
            let mut all = vec![("RULE_GOLD_SHARES", "300"), ("RULE_OIL_SHARES", "200"), ("RULE_PRESEND_SHARES", "300")];
            all.extend_from_slice(more);
            text(&all)
        };
        let said = own(&[]);
        assert!(said.contains("一场最多可能买到 黄金 600 份、原油 400 份，RULE_PRESEND_OVER_SHARES 没设＝最多到每场份数的 2 倍"), "{said}");
        assert!(said.contains("同一时间只能有 2 张在路上，实际约每 140 ms 一张"), "{said}");
        let said = own(&[("RULE_PRESEND_OVER_SHARES", "0")]);
        assert!(said.contains("一场最多可能买到 黄金 300 份、原油 200 份，RULE_PRESEND_OVER_SHARES=0＝不超过每场份数"), "{said}");
        assert!(said.contains("同一时间只能有 1 张在路上，实际约每 280 ms 一张"), "{said}");
        let said = own(&[("RULE_PRESEND_OVER_SHARES", "50"), ("RULE_PRESEND_SHARES", "50"), ("RULE_OIL", "off")]);
        assert!(said.contains("一场最多可能买到 350 份，RULE_PRESEND_OVER_SHARES=50＝最多比每场份数多 50 份"), "{said}");
        assert!(!said.contains("张在路上，实际约每"), "seven at once keep the 40 ms: {said}");
        // the last value a setting takes wins (the shares of each order: 50)
        let said = text(&[("RULE_GOLD_SHARES", "50"), ("RULE_OIL_SHARES", "50")]);
        assert!(said.contains("每张买规则份数的 1/10") && !said.contains("RULE_PRESEND_OVER_SHARES"), "{said}");
    });
}

#[test]
fn a_pre_sent_order_of_its_own_size_is_never_past_the_rule_s_shares_and_none_goes_out_once_they_are_bought() {
    let r = rig(start(), &[("RULE_PRESEND_MS", "50"), ("RULE_PRESEND_SHARES", "300"), ("RULE_LEAD_MINUTES", "300")]);
    {
        let t = r.me.borrow();
        let d = |s: &str| s.parse::<rust_decimal::Decimal>().unwrap();
        // RULE_PRESEND_SHARES, the rule's shares at the most, a dollar's at the least
        for (shares, limit, want) in [(1500, "0.65", "300"), (300, "0.65", "300"), (50, "0.58", "50"), (1, "0.58", "2")] {
            assert_eq!(t.presend_slice(shares, d(limit)), d(want), "{shares} at {limit}");
        }
        // what the window's orders on their way and its fills may come to: five of them, twice the rule's shares at the most
        assert_eq!(t.presend_ceiling(300, d("300")), d("600"));
        assert_eq!(t.presend_ceiling(1500, d("300")), d("1500"));
        assert_eq!(t.presend_ceiling(50, d("50")), d("100"));
        assert_eq!(t.presend_ceiling(300, d("20")), d("100"));
    }
    // without it: a fifth of the rule's shares each, the rule's shares in all
    let r = rig(start(), &[("RULE_PRESEND_MS", "50"), ("RULE_LEAD_MINUTES", "300")]);
    {
        let t = r.me.borrow();
        let d = |s: &str| s.parse::<rust_decimal::Decimal>().unwrap();
        assert_eq!(t.presend_slice(1500, d("0.65")), d("300"));
        assert_eq!(t.presend_ceiling(1500, d("300")), d("1500"));
        assert_eq!(t.presend_ceiling(300, d("60")), d("300"));
    }
    run(async {
        // the window's fills come to its shares (the first one bought them all): no more pre-sent orders — none on its way
        let r = presend_rig(2_000, &[("RULE_PRESEND_SHARES", "50")]).await;
        presend_turn(&r).await;
        assert_eq!(r.created().len(), 1, "{}", r.word());
        let hash = r.order(0).s("hash");
        {
            let mut t = r.me.borrow_mut();
            let key = crate::rules::rid(&slug_of(start()), "on");
            let o = t.order_mut(&key, &hash).unwrap();
            o.insert("state".into(), json!("final"));
            o.insert("filled".into(), json!(50.0));
        }
        for _ in 0..3 {
            r.advance(50);
            presend_turn(&r).await;
        }
        assert_eq!(r.created().len(), 1, "{}", r.word());
        assert!(r.word().contains("这一场已买满 50 份"), "{}", r.word());
        // bought part of them: the next goes out — it may take the rest and more (the operator's RULE_PRESEND_SHARES)
        let r = presend_rig(2_000, &[("RULE_PRESEND_SHARES", "50")]).await;
        presend_turn(&r).await;
        let hash = r.order(0).s("hash");
        {
            let mut t = r.me.borrow_mut();
            let key = crate::rules::rid(&slug_of(start()), "on");
            let o = t.order_mut(&key, &hash).unwrap();
            o.insert("state".into(), json!("final"));
            o.insert("filled".into(), json!(20.0));
        }
        r.advance(50);
        presend_turn(&r).await;
        assert_eq!(r.created().len(), 2, "{}", r.word());
        assert_eq!(r.taker_amount(1), 50 * WEI);
    });
}

/// The pre-sent orders' settings are rule settings: changed by the bot's /set (or the console) while the service runs, in
/// force at once, checked as a start checks them, saved over the settings file's.
#[test]
fn the_pre_sent_orders_settings_are_changed_while_the_service_runs() {
    run(async {
        let r = presend_rig(2_000, &[]).await;
        // a save builds the settings anew from the settings file's and the saved ones: off, as the file has it
        assert!(control::command(&r.me, "/set", "RULE_PRESEND_MS 0").await.contains("✅"));
        presend_turn(&r).await;
        assert!(r.created().is_empty());
        assert!(r.me.borrow().presend_text().is_empty() && r.me.borrow().state()["presend"].is_null());
        // switched on from the bot: in force at once — an order out in the very next turn, the wallet's events subscribed
        let said = control::command(&r.me, "/set", "RULE_PRESEND_MS 40").await;
        assert!(said.contains("✅") && said.contains("每隔多久发一张＝40"), "{said}");
        assert_eq!(r.me.borrow().settings.presend.ms, 40.0);
        presend_turn(&r).await;
        assert_eq!(r.created().len(), 1, "{}", r.word());
        assert!(r.me.borrow().presend_feed.is_some());
        assert_eq!(r.taker_amount(0), 10 * WEI);
        r.advance(39);
        presend_turn(&r).await;
        assert_eq!(r.created().len(), 1);
        r.advance(1);
        presend_turn(&r).await;
        assert_eq!(r.created().len(), 2, "the interval set: 40 ms");
        // each order's shares and how many at once, the same way
        assert!(control::command(&r.me, "/set", "RULE_PRESEND_SHARES 20").await.contains("✅"));
        assert!(control::command(&r.me, "/set", "RULE_PRESEND_PART 3").await.contains("✅"));
        r.advance(40);
        presend_turn(&r).await;
        assert_eq!((r.created().len(), r.taker_amount(2)), (3, 20 * WEI), "{}", r.word());
        r.advance(40);
        presend_turn(&r).await;
        assert_eq!(r.created().len(), 4, "{}", r.word());
        assert_eq!(r.me.borrow().record(&slug_of(start()), Some("on")).map(held), Some(60.0)); // (10 + 10 + 20 + 20: three of 20 at the most)
        r.advance(40);
        presend_turn(&r).await;
        assert_eq!(r.created().len(), 4, "{}", r.word());
        assert!(r.word().contains("在路上的预发单已到上限（3 张 × 20 份）"), "{}", r.word());
        // the seconds
        assert!(control::command(&r.me, "/set", "RULE_PRESEND_UNTIL_S 25").await.contains("✅"));
        assert!(control::command(&r.me, "/set", "RULE_PRESEND_FROM_S 1").await.contains("✅"));
        assert_eq!(r.me.borrow().presend_span(), (1_000, 25_000));
        // a value a start would refuse: nothing changed, and why
        for (bad, why) in [
            ("RULE_PRESEND_MS 10", "RULE_PRESEND_MS 是 0（不开）或 20～1000 毫秒，现在是 10"),
            ("RULE_PRESEND_UNTIL_S 0.5", "要大于 RULE_PRESEND_FROM_S（1）"),
            ("RULE_PRESEND_PART 21", "RULE_PRESEND_PART 应在 1～20 之间"),
            ("RULE_PRESEND_SHARES 1.5", "RULE_PRESEND_SHARES 应为数字"),
            ("RULE_PRESEND_TAIL_S 25", "是 0（不发稀疏的预发单）或大于 RULE_PRESEND_UNTIL_S（25）"),
            ("RULE_PRESEND_TAIL_MS 19", "RULE_PRESEND_TAIL_MS 应在 20～5000 之间"),
        ] {
            let said = control::command(&r.me, "/set", bad).await;
            assert!(said.contains("❌ 没改") && said.contains(why), "{bad}: {said}");
        }
        let p = r.me.borrow().settings.presend.clone();
        assert_eq!((p.ms, p.from_s, p.until_s, p.part, p.shares, p.tail_s), (40.0, 1.0, 25.0, 3, 20, 0.0));
        // the settings card lists them, each with its value in force
        let listed = control::command(&r.me, "/settings", "").await;
        for key in ["RULE_PRESEND_MS", "RULE_PRESEND_UNTIL_S", "RULE_PRESEND_PART", "RULE_PRESEND_SHARES", "RULE_PRESEND_TAIL_S"]
        {
            assert!(listed.contains(key), "{key}: {listed}");
        }
        let view = r.me.borrow().settings_view();
        let field = |key: &str| -> Value {
            view.as_array()
                .unwrap()
                .iter()
                .flat_map(|g| g["fields"].as_array().unwrap().iter())
                .find(|f| f["key"] == key)
                .cloned()
                .unwrap()
        };
        assert_eq!(
            (field("RULE_PRESEND_MS")["value"].as_str(), field("RULE_PRESEND_MS")["saved"].as_bool()),
            (Some("40"), Some(true))
        );
        assert_eq!(
            (field("RULE_PRESEND_TAIL_MS")["value"].as_str(), field("RULE_PRESEND_TAIL_MS")["saved"].as_bool()),
            (Some("200"), Some(false))
        );
        assert_eq!(r.me.borrow().state()["presend"]["every_ms"].as_f64(), Some(40.0));
        // back to the settings file's (none there: off) — no more orders, the wallet's events let go of at the next turn's upkeep
        assert!(control::command(&r.me, "/reset", "RULE_PRESEND_MS").await.contains("✅"));
        assert_eq!(r.me.borrow().settings.presend.ms, 0.0);
        r.advance(300);
        r.api.trip();
        presend_turn(&r).await;
        assert_eq!(r.created().len(), 4);
        {
            let mut t = r.me.borrow_mut();
            let now = t.now();
            t.feed_upkeep(now);
            assert!(t.presend_feed.is_none());
        }
    });
}

/// The values saved from the bot hold over a restart; one the settings file no longer goes with is dropped alone.
#[test]
fn the_pre_sent_orders_saved_settings_hold_over_a_restart() {
    let mut store = Store::memory();
    let saved =
        json!({"RULE_PRESEND_MS": "40", "RULE_PRESEND_PART": "10", "RULE_PRESEND_SHARES": "150", "RULE_PRESEND_TAIL_S": "11"});
    store.put(crate::console::SAVED, &saved);
    // the settings file's RULE_PRESEND_UNTIL_S 12: a tail to 11 s is none — dropped; the others in force
    let r = rig_with(start(), store, FakePredict::new(), &[("RULE_PRESEND_UNTIL_S", "12"), ("RULE_PRESEND_TAIL_MS", "150")]);
    let t = r.me.borrow();
    let p = &t.settings.presend;
    assert_eq!((p.ms, p.until_s, p.part, p.shares, p.tail_s, p.tail_ms), (40.0, 12.0, 10, 150, 0.0, 150.0));
    let kept: Vec<&str> = t.saved_settings.keys().map(String::as_str).collect();
    assert_eq!(kept, vec!["RULE_PRESEND_MS", "RULE_PRESEND_PART", "RULE_PRESEND_SHARES"]);
}

/// RULE_PRESEND_TAIL_S: past the dense seconds an order every RULE_PRESEND_TAIL_MS, each RULE_PRESEND_TAIL_SHARES, within
/// what the dense ones may come to — for the maker who posts late that day.
#[test]
fn sparse_pre_sent_orders_go_on_past_the_dense_seconds_until_their_own_end() {
    run(async {
        let pairs = [("RULE_PRESEND_SHARES", "10"), ("RULE_PRESEND_TAIL_S", "20"), ("RULE_PRESEND_TAIL_SHARES", "30")];
        let r = presend_rig(10_400, &pairs).await;
        presend_turn(&r).await;
        r.advance(50);
        presend_turn(&r).await;
        assert_eq!((r.created().len(), r.taker_amount(0), r.taker_amount(1)), (2, 10 * WEI, 10 * WEI), "the dense ones");
        assert!(r.word().contains("预发中：已发 2 张（每张 10 份"), "{}", r.word());
        // past RULE_PRESEND_UNTIL_S: none at the dense interval — one RULE_PRESEND_TAIL_MS (200 ms) after the last
        r.advance(50);
        presend_turn(&r).await;
        r.advance(149);
        presend_turn(&r).await;
        assert_eq!(r.created().len(), 2, "{}", r.word());
        r.advance(1);
        presend_turn(&r).await;
        assert_eq!((r.created().len(), r.taker_amount(2)), (3, 30 * WEI), "{}", r.word());
        assert!(r.word().contains("预发中（稀疏）：已发 3 张（每张 30 份，≤58¢）"), "{}", r.word());
        assert_eq!(r.order(2).i("presend"), 3);
        // the ceiling is the dense ones' (five of 10): 10 + 10 + 30 on their way leave no room for another of 30
        r.advance(200);
        presend_turn(&r).await;
        assert_eq!(r.created().len(), 3);
        assert!(r.word().contains("在路上的预发单已到上限（5 张 × 10 份）"), "{}", r.word());
        // those known to have bought nothing: the next sparse one, and the next 200 ms on
        r.advance(300);
        r.api.trip();
        presend_turn(&r).await;
        assert_eq!((r.created().len(), r.taker_amount(3)), (4, 30 * WEI), "{}", r.word());
        r.advance(199);
        presend_turn(&r).await;
        assert_eq!(r.created().len(), 4);
        r.advance(1);
        presend_turn(&r).await;
        assert_eq!(r.created().len(), 4, "30 on its way and 30 more would pass the 50: {}", r.word());
        // the wallet's events stay subscribed through the sparse seconds and PRESEND_FEED_TAIL_MS past them
        {
            let t = r.me.borrow();
            assert_eq!((t.presend_span(), t.presend_end()), ((1_500, 10_500), 20_000));
            let w = taker::Win { start: start(), rule: "gold_shut", market: Some(Obj::new()), open_ms: 1, ..Default::default() };
            let phase = |after: i64| t.presend_phase(&w, moment() + after);
            assert_eq!((phase(1_499), phase(1_500), phase(10_499)), (None, Some(false), Some(false)));
            assert_eq!((phase(10_500), phase(19_999), phase(20_000)), (Some(true), Some(true), None));
            assert_eq!((t.presend_gap(false), t.presend_gap(true)), (50, 200));
        }
        // the status says them
        let text = r.me.borrow().presend_text();
        assert!(
            text.contains("一场最多可能买到 50 份）；之后到 20 秒每 200 ms 一张（每张 30 份）；已发 4 张，买到 0 张"),
            "{text}"
        );
        let state = r.me.borrow().state();
        assert_eq!((state["presend"]["tail_s"].as_f64(), state["presend"]["tail_ms"].as_f64()), (Some(20.0), Some(200.0)));
        assert_eq!(state["presend"]["tail_shares"].as_i64(), Some(30));
        // to RULE_PRESEND_TAIL_S, not past it
        r.advance(300);
        r.api.trip();
        r.clock.set(moment() + 19_999);
        presend_turn(&r).await;
        assert_eq!(r.created().len(), 5, "{}", r.word());
        r.advance(300);
        r.api.trip();
        r.clock.set(moment() + 20_000);
        presend_turn(&r).await;
        assert_eq!(r.created().len(), 5);
        {
            let t = r.me.borrow();
            assert!(t.presend_live.is_empty());
            assert!(t.presend_feed_wanted(moment() + 20_000 + taker::PRESEND_FEED_TAIL_MS - 1));
            assert!(!t.presend_feed_wanted(moment() + 20_000 + taker::PRESEND_FEED_TAIL_MS));
        }
        // an offer seen in the sparse seconds ends them, as it ends the dense ones
        let r = presend_rig(12_000, &pairs).await;
        presend_turn(&r).await;
        assert_eq!((r.created().len(), r.taker_amount(0)), (1, 30 * WEI));
        r.push(MID, book(&[("0.55", "100")], &[]));
        assert!(presend_over(&r));
        r.advance(300);
        r.api.trip();
        presend_turn(&r).await;
        r.advance(200);
        presend_turn(&r).await;
        assert!(r.created().iter().skip(1).all(|b| b["data"]["strategy"] != "MARKET"), "no pre-sent order more");
        // a sparse one asked larger than all the dense ones may come to (two of 10): that much, not more
        let pairs = [
            ("RULE_PRESEND_SHARES", "10"),
            ("RULE_PRESEND_PART", "2"),
            ("RULE_PRESEND_TAIL_S", "20"),
            ("RULE_PRESEND_TAIL_SHARES", "30"),
        ];
        let r = presend_rig(12_000, &pairs).await;
        presend_turn(&r).await;
        assert_eq!((r.created().len(), r.taker_amount(0)), (1, 20 * WEI), "{}", r.word());
    });
}

#[test]
fn a_sparse_pre_sent_order_s_shares() {
    let d = |s: &str| s.parse::<rust_decimal::Decimal>().unwrap();
    // none of their own: as the dense ones' (a fifth of the rule's; RULE_PRESEND_SHARES)
    let r = rig(start(), &[("RULE_PRESEND_MS", "50"), ("RULE_PRESEND_TAIL_S", "30")]);
    assert_eq!(r.me.borrow().presend_tail_slice(50, d("0.58")), d("10"));
    let r = rig(start(), &[("RULE_PRESEND_MS", "50"), ("RULE_PRESEND_SHARES", "150"), ("RULE_PRESEND_TAIL_S", "30")]);
    assert_eq!(r.me.borrow().presend_tail_slice(500, d("0.6")), d("150"));
    // RULE_PRESEND_TAIL_SHARES: that many, the rule's shares at the most, a dollar's at the least
    let r = rig(
        start(),
        &[
            ("RULE_PRESEND_MS", "50"),
            ("RULE_PRESEND_SHARES", "150"),
            ("RULE_PRESEND_TAIL_S", "30"),
            ("RULE_PRESEND_TAIL_SHARES", "300"),
        ],
    );
    let t = r.me.borrow();
    for (shares, limit, want) in [(500, "0.6", "300"), (300, "0.6", "300"), (200, "0.6", "200"), (1, "0.58", "2")] {
        assert_eq!(t.presend_tail_slice(shares, d(limit)), d(want), "{shares} at {limit}");
    }
    assert_eq!(t.presend_slice(500, d("0.6")), d("150"), "the dense ones keep theirs");
    // no sparse seconds without RULE_PRESEND_TAIL_S: the end is RULE_PRESEND_UNTIL_S
    let r = rig(start(), &[("RULE_PRESEND_MS", "50"), ("RULE_LEAD_MINUTES", "300")]);
    let t = r.me.borrow();
    assert_eq!(t.presend_end(), 10_500);
    let w = taker::Win { start: start(), rule: "gold_shut", market: Some(Obj::new()), open_ms: 1, ..Default::default() };
    assert_eq!((t.presend_phase(&w, moment() + 10_499), t.presend_phase(&w, moment() + 10_500)), (Some(false), None));
    assert!(!t.presend_text().contains("之后到"));
}

/// RULE_PRESEND_MS is the interval on the average: the clock turns every 11 ms or so, and an order a few ms late is not
/// followed by one a whole turn later still.
#[test]
fn the_pre_sent_orders_keep_their_interval_on_the_average() {
    run(async {
        // (2 shares each, twenty at once: none waits for room in this second)
        let r = presend_rig(2_000, &[("RULE_PRESEND_SHARES", "2"), ("RULE_PRESEND_PART", "20")]).await;
        for _ in 0..=90 {
            presend_turn(&r).await;
            r.advance(11);
        }
        // turns at 0, 11, … 990 ms: due at 0, 50, … 950 — twenty (each sent at the first turn past its due moment; counted
        // from the one before, a turn late each time, there would be nineteen: one every 55 ms)
        assert_eq!(r.created().len(), 20, "{}", r.word());
        // one late by two intervals or more (it waited for room): the next is counted from it — no burst to make up
        let r = presend_rig(2_000, &[("RULE_PRESEND_SHARES", "2"), ("RULE_PRESEND_PART", "20")]).await;
        presend_turn(&r).await;
        r.advance(500);
        presend_turn(&r).await;
        assert_eq!(r.created().len(), 2);
        for _ in 0..4 {
            r.advance(11);
            presend_turn(&r).await;
        }
        assert_eq!(r.created().len(), 2, "44 ms on: none yet");
        r.advance(11);
        presend_turn(&r).await;
        assert_eq!(r.created().len(), 3);
    });
}

/// Predict slow to answer (a POST took 0.3 to 1.2 s in the windows of 12-15 and 12-16): the pre-sent orders go out on slots of
/// their own — none waits for another's answer, and a read (the window's own order, a cancel) never waits behind them.
#[test]
fn pre_sent_orders_wait_for_no_slot_and_hold_none_of_the_others() {
    run(async {
        assert_eq!(PredictApi::PRESEND_PARALLEL as i64, crate::config::PRESEND_PART_MAX, "as many slots as may be on their way");
        let r = presend_rig(2_000, &[("RULE_PRESEND_SHARES", "2"), ("RULE_PRESEND_PART", "20")]).await;
        r.api.create_delay.set(0.3); // (each order's answer 0.3 s on)
        for _ in 0..12 {
            taker::presend::presend_tick(&r.me);
            r.advance(50);
        }
        crate::sync::sleep(0.03).await;
        assert_eq!(r.created().len(), 12, "twelve on their way at once, where six slots held the rest back: {}", r.word());
        // a read meanwhile: answered at once — the slots the pre-sent orders wait on are not the reads' and the orders'
        let api = r.me.borrow().api.clone();
        let read = tokio::time::timeout(std::time::Duration::from_millis(100), api.orderbook(MID)).await;
        assert!(read.is_ok_and(|got| got.is_ok()), "a read behind none of them");
        r.sends().await;
        assert_eq!(rec_orders(&r).iter().filter(|(pre, state, _)| *pre && state == "open").count(), 12);
        // the windows' own orders have slots of their own too (a dozen US stock windows send at one moment): ORDER_PARALLEL at
        // once, the next one waits its turn — never on the pre-sent orders' twenty, nor on the reads' six
        let body = Rc::new(r.api.created.borrow()[0].clone());
        let landed = r.created().len();
        let tasks: Vec<_> = (0..PredictApi::ORDER_PARALLEL + 2)
            .map(|_| {
                let (api, body) = (api.clone(), body.clone());
                tokio::task::spawn_local(async move {
                    let _ = api.create_order(Protocol::Legacy, body, None).await;
                })
            })
            .collect();
        crate::sync::sleep(0.03).await;
        assert_eq!(r.created().len() - landed, PredictApi::ORDER_PARALLEL);
        let read = tokio::time::timeout(std::time::Duration::from_millis(100), api.orderbook(MID)).await;
        assert!(read.is_ok_and(|got| got.is_ok()), "a read behind none of them");
        for task in tasks {
            let _ = task.await;
        }
        assert_eq!(r.created().len() - landed, PredictApi::ORDER_PARALLEL + 2);
    });
}

/// presend_rig's setup at gold's and oil's reopen windows (18:00 New York: one makers' moment; RULE_GOLD_OPEN_CENTS and
/// RULE_OIL_OPEN_CENTS 58), both markets listed: two windows due a pre-sent order in each turn. Also their slugs (gold, oil).
/// (Oil's shut window was the second one before its side followed Binance's premium: it has no makers' moment since.)
async fn presend_two(after_ms: i64, pairs: &[(&str, &str)]) -> (Rig, String, String) {
    let at = start() + 3_600_000;
    let (gold, oil) = (slug_of(at), format!("cl-updown-15m-{}", at / 1000));
    let mut all = vec![("RULE_LEAD_MINUTES", "300"), ("RULE_GOLD_OPEN_CENTS", "58"), ("RULE_OIL_OPEN_CENTS", "58")];
    all.extend_from_slice(pairs);
    let r = rig(at - 300 * 60_000 + after_ms, &all);
    {
        let mut t = r.me.borrow_mut();
        let now = t.now();
        t.plan(now);
        t.planned_ms = now;
    }
    r.api.list(MID, &gold, "OPEN");
    r.api.list("77003", &oil, "OPEN");
    flow::turn(&r.me).await;
    {
        let t = r.me.borrow();
        let now = t.now();
        for slug in [&gold, &oil] {
            let w = t.track.get(slug).expect("both windows followed");
            assert!(w.borrow().market.is_some(), "{}", w.borrow().word);
            w.borrow_mut().open_ms = now;
        }
    }
    (with_feed(presend_quiet(r).await), gold, oil)
}

#[test]
fn two_windows_pre_sending_in_the_same_turn_keep_to_the_day_s_cap_and_the_key_s_floor() {
    run(async {
        // $10 a day: one order of 10 at 58¢ ($5.80) goes out — the other window's, made in the same turn, would pass it
        let (r, gold, oil) = presend_two(2_000, &[("RULE_MAX_DAY_USD", "10")]).await;
        presend_turn(&r).await;
        let words = || -> Vec<String> {
            let t = r.me.borrow();
            [gold.clone(), oil.clone()].iter().map(|s| t.track.get(s).unwrap().borrow().word.clone()).collect()
        };
        assert_eq!(r.created().len(), 1, "{:?}", words());
        assert!(words().iter().any(|w| w.contains("USDT 余额、每天上限或日亏损停机线剩的额度不够一张预发单")), "{:?}", words());
        // both windows' (no cap): two
        let (r, _, _) = presend_two(2_000, &[]).await;
        presend_turn(&r).await;
        assert_eq!(r.created().len(), 2);
        // the key's tokens half a request above the floor: one goes out, the other waits — its request counted before it is made
        let (r, _, _) = presend_two(2_000, &[]).await;
        {
            let api = r.me.borrow().api.clone();
            let mut p = api.pacer.borrow_mut();
            p.per_min = 1.0;
            p.tokens = taker::PRESEND_FLOOR + 0.5;
            p.at = crate::util::mono();
        }
        presend_turn(&r).await;
        assert_eq!((r.created().len(), r.me.borrow().presend_waits), (1, 1));
    });
}

#[test]
fn an_offer_seen_while_every_share_is_on_a_pre_sent_order_ends_the_pre_sending_and_is_bought_once_they_come_free() {
    run(async {
        let r = presend_rig(2_000, &[]).await;
        presend_turn(&r).await;
        for _ in 0..4 {
            r.advance(50);
            presend_turn(&r).await;
        }
        assert_eq!(r.created().len(), 5);
        // the offer shows while the rule's 50 shares are all on their way: on the record from its first sight, no more of them
        r.push(MID, book(&[("0.55", "100")], &[]));
        assert!(presend_over(&r));
        assert!(r.word().contains("这一场的 50 份都在预发单上"), "{}", r.word());
        let seen = {
            let t = r.me.borrow();
            let mut b = t.track.get(&slug_of(start())).unwrap().borrow_mut();
            b.watch().i("offer_ms")
        };
        assert_eq!(seen, r.clock.get());
        // Predict's word on them: none matched (their wait was over before it showed) — the shares free and bought at once off
        // the offer still in the book's last sight, not at the next push
        r.advance(300);
        r.api.trip();
        presend_turn(&r).await;
        let created = r.created();
        assert_eq!(created.len(), 6, "{}", r.word());
        assert_ne!(created[5]["data"].sv("strategy"), "MARKET");
        assert_eq!(r.taker_amount(5), 50 * WEI);
    });
}

#[test]
fn a_pre_sent_order_that_matched_ends_the_pre_sending_and_is_followed_to_its_fills() {
    run(async {
        let r = presend_rig(2_000, &[]).await;
        r.api.market_ask.set(55 * 10u128.pow(16)); // (the makers' ladder there by the time its wait is over)
        presend_turn(&r).await;
        assert_eq!(r.created().len(), 1);
        r.advance(300);
        r.api.trip();
        presend_turn(&r).await;
        assert_eq!(r.created().len(), 1, "matched: no more of them");
        let o = r.order(0);
        assert_eq!((o.f("matched"), o.i("next_ms")), (10.0, r.clock.get() + taker::FILL_READ_MS));
        assert_eq!(r.me.borrow().presend_matched, 1);
        assert!(presend_over(&r));
        r.advance(100);
        presend_turn(&r).await;
        assert_eq!(r.created().len(), 1);
        // followed as any order: read, its fills taken — and never asked to be withdrawn (a market order never rests)
        r.advance(taker::FILL_READ_MS);
        orders::follow(&r.me).await;
        let o = r.order(0);
        assert_eq!((o.state(), o.f("filled")), ("final", 10.0));
        assert!(r.api.removed.borrow().is_empty());
        assert_eq!(rec_i(&r, "presend_gone"), 0);
        // the race tells it as sent before the offer showed
        let text = {
            let t = r.me.borrow();
            crate::rules::race_text(&crate::rules::races(&t.recs, "on", 0)[0])
        };
        assert!(text.contains("买到 10/10 份；预发 1 张｜第 1 张（预发） 要 10 成交 10"), "{text}");
        assert!(!text.contains("自成交"), "{text}");
    });
}

#[test]
fn an_offer_ends_pre_sending_and_the_window_s_own_order_counts_the_pre_sent_ones_as_bought() {
    run(async {
        let r = presend_rig(2_000, &[]).await;
        for _ in 0..3 {
            presend_turn(&r).await;
            r.advance(50);
        }
        assert_eq!(r.created().len(), 3);
        // the makers' ladder on the push: the window's own order goes out on it at once — for the 20 shares the three pre-sent
        // ones on their way (30) leave, though three orders of the window are open
        r.push(MID, book(&[("0.55", "100")], &[]));
        assert_eq!(r.created().len(), 4, "{}", r.word());
        assert_eq!(r.created()[3]["data"].sv("strategy"), "LIMIT");
        assert_eq!(r.taker_amount(3), 20 * WEI);
        r.sends().await;
        // its salt is the one it would have had with no pre-sent order before it (they never count toward it)
        let made = {
            let t = r.me.borrow();
            let b = t.track.get(&slug_of(start())).unwrap().clone();
            let b = b.borrow();
            let rule = b.rule();
            t.order_for(&b, rule, rust_decimal::Decimal::from(20), rust_decimal::Decimal::new(58, 2), false, 0).unwrap().0
        };
        assert_eq!(r.created()[3]["data"]["order"]["salt"], made.salt.to_string());
        // and no more pre-sent ones: the window's own order took it from there
        r.advance(50);
        presend_turn(&r).await;
        assert_eq!(r.created().len(), 4);
        assert!(presend_over(&r));
    });
}

#[test]
fn an_early_small_offer_hours_before_the_moment_never_locks_out_pre_sending() {
    run(async {
        // Reproduces the 2026-12-22 gold incident: a 10-share ask @ 57.5c appears 7 hours before the T-300m moment,
        // fills 10/300 shares, and clears. Pre-sending MUST NOT be locked out when the T-300m pre-send window opens.
        let r = rig(
            moment() - 7 * 3_600_000,
            &[
                ("RULE_LEAD_MINUTES", "300"),
                ("RULE_GOLD_SHARES", "300"),
                ("RULE_PRESEND_SHARES", "300"),
                ("RULE_PRESEND_PART", "10"),
            ],
        );
        r.found().await;
        {
            let t = r.me.borrow();
            let w = t.track.get(&slug_of(start())).unwrap();
            w.borrow_mut().open_ms = t.now();
        }
        let r = with_feed(presend_quiet(r).await);
        r.api.fill_on_create.set(10.0);
        r.push(MID, next_book(&[("0.575", "10")], &[]));
        r.sends().await;
        assert_eq!(r.created().len(), 1, "early 10-share offer taken by normal LIMIT order");
        assert_eq!(r.created()[0]["data"].sv("strategy"), "LIMIT");
        assert!(!presend_over(&r), "early offer before the pre-send window must NOT set presend_over");
        // Finalize the 10-share fill (still 290/300 shares remaining)
        let hash = r.order(0).s("hash");
        {
            let mut t = r.me.borrow_mut();
            let key = crate::rules::rid(&slug_of(start()), "on");
            let o = t.order_mut(&key, &hash).unwrap();
            o.insert("state".into(), json!("final"));
            o.insert("filled".into(), json!(10.0));
        }
        // If an offer is still visibly resting on the book as from_s arrives (b.offer == true), pre-send waits rather than spamming
        r.clock.set(moment() + 1_500);
        presend_turn(&r).await;
        assert_eq!(r.created().len(), 1, "no blind MARKET pre-send while b.offer is still true");
        // Once the early offer clears from the book, pre-sending starts normally at T-300m!
        r.push(MID, next_book(&[("0.99", "100")], &[]));
        assert!(!presend_over(&r));
        presend_turn(&r).await;
        assert_eq!(r.created().len(), 2, "{}", r.word());
        assert_eq!(r.created()[1]["data"].sv("strategy"), "MARKET");
        // An offer appearing INSIDE the pre-send window still ends pre-sending as designed
        r.advance(50);
        r.push(MID, next_book(&[("0.55", "100")], &[]));
        assert!(presend_over(&r));
        let count_after_offer = r.created().len();
        r.advance(50);
        presend_turn(&r).await;
        assert_eq!(r.created().len(), count_after_offer, "no more pre-sent orders after in-window offer");
    });
}

#[test]
fn a_pause_withdraws_the_resting_order_and_leaves_a_pre_sent_one_to_predict() {
    run(async {
        let r = presend_rig(2_000, &[]).await;
        presend_turn(&r).await;
        r.push(MID, book(&[("0.55", "100")], &[]));
        r.sends().await;
        let made: Vec<String> = r.created().iter().map(|c| c["data"].sv("strategy").to_string()).collect();
        assert_eq!(made, ["MARKET", "LIMIT"]);
        let id_of = |presend: bool| {
            let t = r.me.borrow();
            let rec = t.record(&slug_of(start()), Some("on")).unwrap();
            crate::rules::orders(rec).find(|o| o.t("presend") == presend).unwrap().s("id")
        };
        let (resting, pre_sent) = (id_of(false), id_of(true));
        // paused at once: the resting LIMIT order withdrawn on its own, the MARKET one (Predict ends it, its removal maybe
        // locked) never asked beside it
        let reply = control::control(&r.me, "pause", "test").await;
        assert!(reply.contains("1 张挂着的单已请求撤回"), "{reply}");
        assert_eq!(*r.api.removed.borrow(), vec![resting.clone()]);
        // past its read window, open still (resting, as a MARKET order should not): withdrawn as any other
        r.advance(taker::PRESEND_READ_MS);
        control::control(&r.me, "resume", "test").await;
        control::control(&r.me, "pause", "test").await;
        assert_eq!(*r.api.removed.borrow(), vec![resting, pre_sent]);
    });
}

#[test]
fn no_pre_sent_order_goes_while_the_allowance_last_read_is_short() {
    run(async {
        let r = presend_rig(2_000, &[]).await;
        // (the exchange's allowance read a moment ago: short of a pre-sent order's cost)
        let exchange = {
            let t = r.me.borrow();
            let w = t.track.get(&slug_of(start())).unwrap().borrow();
            let info = crate::predict::parse_market(w.market.as_ref().unwrap(), 0);
            crate::wallet::exchange_key(info.neg_risk, info.yield_bearing).to_string()
        };
        let now = r.clock.get();
        r.me.borrow_mut().allowance.insert(exchange.clone(), (now, WEI));
        presend_turn(&r).await;
        assert!(r.created().is_empty());
        assert!(r.word().contains("授权额度不足"), "{}", r.word());
        // enough: sent
        r.me.borrow_mut().allowance.insert(exchange, (now, u128::MAX));
        r.advance(50);
        presend_turn(&r).await;
        assert_eq!(r.created().len(), 1, "{}", r.word());
    });
}

#[test]
fn a_pre_sent_order_predict_refuses_ends_the_window_s_pre_sending_and_is_told() {
    run(async {
        let r = presend_rig(2_000, &[]).await;
        r.api.market_closed.set(true);
        presend_turn(&r).await;
        assert_eq!(r.created().len(), 1);
        assert!(rec_orders(&r).is_empty(), "refused: off the record");
        assert_eq!(rec_i(&r, "presend_gone"), 1);
        assert!(presend_over(&r));
        let error = r.me.borrow().error.clone();
        assert!(error.contains("Predict 拒收预发单") && error.ends_with("：这一场不再预发"), "{error}");
        r.advance(50);
        presend_turn(&r).await;
        assert_eq!(r.created().len(), 1, "none after it");
        // an event saying one was not taken for anything but an empty book: the same
        let r = presend_rig(2_000, &[]).await;
        presend_turn(&r).await;
        let hash = r.order(0).s("hash");
        let now = r.clock.get();
        let event = json!({"type": "orderNotAccepted", "orderHash": hash.to_uppercase(), "reason": "insufficientCollateral"});
        r.me.borrow_mut().presend_event(&event, now);
        assert!(rec_orders(&r).is_empty());
        assert!(presend_over(&r));
        assert!(r.me.borrow().error.contains("Predict 没接预发单（insufficientCollateral）"), "{}", r.me.borrow().error);
        // nothing on offer is no such reason: the window keeps pre-sending
        let r = presend_rig(2_000, &[]).await;
        presend_turn(&r).await;
        let hash = r.order(0).s("hash");
        r.me.borrow_mut().presend_event(&json!({"type": "orderNotAccepted", "orderHash": hash, "reason": "noMarketMatch"}), now);
        assert!(rec_orders(&r).is_empty() && !presend_over(&r));
        // a plan naming nothing filled, and the events of other orders: left to the reads
        r.advance(50);
        presend_turn(&r).await;
        r.advance(50);
        presend_turn(&r).await;
        let (a, b) = (r.order(0).s("hash"), r.order(1).s("hash"));
        r.me.borrow_mut().presend_event(&json!({"type": "orderMarketMatchPlan", "orderHash": a, "plannedFill": "0"}), now);
        r.me.borrow_mut().presend_event(&json!({"type": "orderNotAccepted", "orderHash": "0xother", "reason": "noMarketMatch"}), now);
        r.me.borrow_mut().presend_event(&json!({"type": "orderCancelled", "orderHash": b}), now);
        assert_eq!(rec_orders(&r).len(), 2);
        // a match told after the order's word: the word stands no more — never dropped on a later "not taken"
        r.me.borrow_mut().presend_event(&json!({"type": "orderMarketMatchPlan", "orderHash": b, "plannedFill": "4000000000000000000"}), now);
        r.me.borrow_mut().presend_event(&json!({"type": "orderNotAccepted", "orderHash": b, "reason": "noMarketMatch"}), now);
        assert_eq!(rec_orders(&r).len(), 2);
        assert_eq!(r.order(1).f("matched"), 4.0);
    });
}

#[test]
fn pre_sending_waits_for_the_wallet_s_events_and_keeps_the_key_s_budget() {
    run(async {
        // no events to be had: none sent (an order's fate unknown would hold the window's shares), and said why
        let r = at_the_moment(2_000, &[("RULE_PRESEND_MS", "50")]).await;
        presend_turn(&r).await;
        assert!(r.me.borrow().presend_feed.is_none(), "not signed in yet: nothing to subscribe with");
        r.me.borrow().api.clone().ensure_auth().await.unwrap();
        presend_turn(&r).await;
        assert!(r.created().is_empty());
        let text = r.me.borrow().presend_text();
        assert!(text.contains("；暂停：钱包事件推送没有推送连接，5 秒后重连"), "{text}");
        assert!(r.word().starts_with("预发暂停：钱包事件推送"), "{}", r.word());
        // tried again PRESEND_FEED_RETRY_MS on, not before
        let feed = crate::stream::WalletFeed::detached("");
        *r.stream.fake_feed.borrow_mut() = Some(feed.clone());
        *r.api.feed.borrow_mut() = Some(feed.clone());
        r.advance(taker::PRESEND_FEED_RETRY_MS - 1);
        presend_turn(&r).await;
        assert!(!Rc::ptr_eq(r.me.borrow().presend_feed.as_ref().unwrap(), &feed));
        r.advance(1);
        presend_turn(&r).await;
        assert!(Rc::ptr_eq(r.me.borrow().presend_feed.as_ref().unwrap(), &feed));
        assert!(r.created().is_empty());
        assert!(r.me.borrow().presend_text().contains("暂停：钱包事件推送连接中"));
        *feed.state.borrow_mut() = "ok".into();
        presend_turn(&r).await;
        assert_eq!(r.created().len(), 1);
        assert!(!r.me.borrow().presend_text().contains("暂停"));
        // the key's tokens down to the floor: skipped (counted), none sent; above it: sent
        let api = r.me.borrow().api.clone();
        {
            let mut p = api.pacer.borrow_mut();
            p.per_min = 1.0;
            p.tokens = taker::PRESEND_FLOOR - 0.01;
            p.at = crate::util::mono();
        }
        r.advance(50);
        presend_turn(&r).await;
        assert_eq!((r.created().len(), r.me.borrow().presend_waits), (1, 1));
        assert!(r.me.borrow().presend_text().contains("等额度跳过 1 次（PREDICT_RATE_PER_MIN）"));
        api.pacer.borrow_mut().tokens = taker::PRESEND_FLOOR + 0.01;
        presend_turn(&r).await;
        assert_eq!(r.created().len(), 2);
        api.pacer.borrow_mut().per_min = 0.0;
        // the key's budget left this minute under the reserve: held
        let set = |left: i64| main_key_states(&api, &format!("ratelimit-limit: 2000; ratelimit-remaining: {left}"));
        set(taker::PRESEND_RESERVE - 1);
        r.advance(50);
        presend_turn(&r).await;
        assert_eq!(r.created().len(), 2);
        assert!(r.me.borrow().presend_text().contains("暂停：这把 Key 这一分钟剩的额度太少"));
        set(taker::PRESEND_RESERVE);
        presend_turn(&r).await;
        assert_eq!(r.created().len(), 3);
        // the last answer naming Predict's per-second policy (159 of 160 left this second): nothing of the minute's — not held
        main_key_states(
            &api,
            "ratelimit-remaining: 159; ratelimit-limit: 160; ratelimit-reset: 1; ratelimit-policy: \"rps\";q=160;w=1, \"rpm\";q=2000;w=60",
        );
        r.advance(50);
        presend_turn(&r).await;
        assert_eq!(r.created().len(), 4, "{}", r.me.borrow().presend_text());
        set(4000);
        // paused: none, and said so
        r.me.borrow_mut().paused = "测试".into();
        r.advance(50);
        presend_turn(&r).await;
        assert_eq!(r.created().len(), 4);
        assert!(r.me.borrow().presend_text().contains("暂停：已暂停（测试）"));
        r.me.borrow_mut().paused.clear();
        // out of the windows' seconds (and the feed's): the feed let go of, once no order's fate is left to tell
        r.clock.set(moment() + 10_500 + taker::PRESEND_FEED_TAIL_MS);
        presend_turn(&r).await;
        assert!(r.me.borrow().presend_feed.is_some(), "four orders' fates still to tell");
        r.advance(300);
        r.api.trip();
        presend_turn(&r).await;
        assert!(r.me.borrow().presend_live.is_empty());
        presend_turn(&r).await;
        assert!(r.me.borrow().presend_feed.is_none());
        assert_eq!(r.me.borrow().presend_held, "");
    });
}

#[test]
fn a_pre_sent_order_read_cancelled_with_nothing_filled_is_dropped_once_a_match_would_show() {
    run(async {
        let r = presend_rig(2_000, &[]).await;
        *r.api.feed.borrow_mut() = None; // (no event comes: its fate is the reads')
        presend_turn(&r).await;
        let at = r.order(0).i("at");
        assert_eq!(r.order(0).i("next_ms"), at + taker::PRESEND_READ_MS);
        // read early (as after a lost answer's 409): cancelled, nothing filled — kept until PRESEND_READ_MS (a match not shown
        // yet would be lost)
        r.advance(1_000);
        let hash = r.order(0).s("hash");
        r.me.borrow_mut().order_mut(&slug_of(start()), &hash).unwrap().insert("next_ms".into(), json!(0));
        orders::follow(&r.me).await;
        assert_eq!(rec_orders(&r).len(), 1);
        assert_eq!(r.order(0).i("next_ms"), at + taker::PRESEND_READ_MS);
        r.clock.set(at + taker::PRESEND_READ_MS);
        orders::follow(&r.me).await;
        assert!(rec_orders(&r).is_empty(), "nothing bought: dropped");
        assert_eq!(rec_i(&r, "presend_gone"), 1);
        assert!(r.me.borrow().presend_live.is_empty());
        // read while open within PRESEND_READ_MS (its match being settled): read again a second on — not withdrawn
        let r = presend_rig(2_000, &[]).await;
        *r.api.feed.borrow_mut() = None;
        r.api.market_rests.set(true);
        presend_turn(&r).await;
        let at = r.order(0).i("at");
        r.advance(1_000);
        let hash = r.order(0).s("hash");
        r.me.borrow_mut().order_mut(&slug_of(start()), &hash).unwrap().insert("next_ms".into(), json!(0));
        orders::follow(&r.me).await;
        assert_eq!(r.order(0).i("next_ms"), r.clock.get() + taker::FOLLOW_EVERY_MS);
        assert!(r.api.removed.borrow().is_empty());
        // open still PRESEND_READ_MS after it went out: resting on the book, as a MARKET order should not — withdrawn, as
        // any order, and never dropped as one that bought nothing while it rests
        r.clock.set(at + taker::PRESEND_READ_MS);
        orders::follow(&r.me).await;
        assert_eq!(r.api.removed.borrow().len(), 1);
        assert_eq!((rec_orders(&r).len(), r.order(0).state()), (1, "cancelling"));
        // filled after all (its match shown late): as any order, its fills held
        let hash = r.order(0).s("hash");
        if let Some(row) = r.api.orders.borrow_mut().get_mut(&hash) {
            row.insert("status".into(), json!("CANCELLED"));
            row.insert("amountFilled".into(), json!((4 * WEI).to_string()));
        }
        r.advance(taker::FOLLOW_EVERY_MS);
        orders::follow(&r.me).await;
        let o = r.order(0);
        assert_eq!((o.state(), o.f("filled")), ("closing", 4.0));
    });
}

#[test]
fn a_restart_looks_for_the_pre_sent_orders_in_the_journal_but_those_done_with() {
    run(async {
        let dir = std::env::temp_dir().join(format!("ruletaker-presend-{}-{}", std::process::id(), crate::util::now_ms()));
        let path = dir.join("t.sqlite3").to_string_lossy().to_string();
        let api = FakePredict::new();
        let lead = [("RULE_LEAD_MINUTES", "300"), ("RULE_PRESEND_MS", "50")];
        let r = rig_with(moment() + 2_000, Store::open(&path).unwrap(), api.clone(), &lead);
        r.found().await;
        {
            let t = r.me.borrow();
            let w = t.track.get(&slug_of(start())).unwrap();
            w.borrow_mut().open_ms = t.now();
        }
        let feed = crate::stream::WalletFeed::detached("ok");
        *r.api.feed.borrow_mut() = Some(feed.clone());
        *r.stream.fake_feed.borrow_mut() = Some(feed);
        r.me.borrow().api.clone().ensure_auth().await.unwrap();
        presend_turn(&r).await;
        r.advance(50);
        presend_turn(&r).await;
        let (first, second) = (r.order(0).s("hash"), r.order(1).s("hash"));
        // the first known to have bought nothing (dropped: a line says so), the second's fate not known when the process ends
        r.me.borrow_mut().presend_event(&json!({"type": "orderNotAccepted", "orderHash": first, "reason": "noMarketMatch"}), 0);
        let journal = r.me.borrow().journal_path();
        let lines: Vec<Value> =
            std::fs::read_to_string(&journal).unwrap().lines().filter_map(|l| serde_json::from_str(l).ok()).collect();
        let named = |key: &str| lines.iter().filter(|l| l.get(key).is_some()).count();
        assert_eq!((named("order"), named("gone")), (2, 1));
        assert_eq!(lines[2]["gone"], json!(first));
        assert!(r.me.borrow().store.flush(10.0));
        let mut store = Store::open(&path).unwrap();
        let stored = store.take_prefix("rule:");
        // the record as written: the first off it, counted
        let rec = stored.iter().map(|(_, v)| v).find(|v| v.s("slug") == slug_of(start())).expect("written");
        let hashes: Vec<String> = crate::rules::orders(rec.as_object().unwrap()).map(|o| o.s("hash")).collect();
        assert_eq!((hashes, rec.i("presend_gone")), (vec![second.clone()], 1));
        // the store lost the record: the journal brings back the second alone
        let keys: Vec<String> = stored.into_iter().map(|(k, _)| k).collect();
        store.delete_keys(&keys);
        assert!(store.flush(10.0));
        drop(store);
        drop(r);
        let again = rig_with(moment() + 2_000, Store::open(&path).unwrap(), api, &lead);
        let back: Vec<(String, String)> = {
            let t = again.me.borrow();
            let rec = t.record(&slug_of(start()), Some("on")).expect("brought back");
            crate::rules::orders(rec).map(|o| (o.s("hash"), o.state().to_string())).collect()
        };
        assert_eq!(back, vec![(second, "unknown".to_string())]);
        let _ = std::fs::remove_dir_all(dir);
    });
}

#[test]
fn a_restart_takes_off_a_let_go_pre_sent_order_its_record_still_holds() {
    run(async {
        // the record written with both orders on it, the first then let go (its line in the journal) and the process ended
        // before the record was written again: the restart takes the first off as it was, the second kept
        let (dir, path) = store_at("presend-gone");
        let api = FakePredict::new();
        let lead = [("RULE_LEAD_MINUTES", "300"), ("RULE_PRESEND_MS", "50")];
        let r = rig_with(moment() + 2_000, Store::open(&path).unwrap(), api.clone(), &lead);
        r.found().await;
        {
            let t = r.me.borrow();
            let w = t.track.get(&slug_of(start())).unwrap();
            w.borrow_mut().open_ms = t.now();
        }
        let r = presend_quiet(with_feed(r)).await;
        presend_turn(&r).await;
        r.advance(50);
        presend_turn(&r).await;
        let (first, second) = (r.order(0).s("hash"), r.order(1).s("hash"));
        let key = crate::rules::rid(&slug_of(start()), "on");
        let mut written = r.me.borrow().recs.get(&key).cloned().unwrap();
        r.me.borrow_mut().presend_event(&json!({"type": "orderNotAccepted", "orderHash": first, "reason": "noMarketMatch"}), 0);
        assert!(r.me.borrow().store.flush(10.0));
        drop(r);
        // (and lines a let-go order's record would never be: for the second, filled after all, and for an order that is no
        // pre-sent one — each kept)
        let third = format!("0x{}", "cd".repeat(32));
        if let Some(Value::Array(list)) = written.get_mut("orders") {
            let mut other = list[1].as_object().cloned().unwrap();
            other.remove("presend");
            other.insert("hash".into(), json!(third));
            list.push(Value::Object(other));
            list[1]["filled"] = json!(4.0);
        }
        {
            use std::io::Write;
            let mut journal = std::fs::OpenOptions::new().append(true).open(format!("{path}{}", taker::journal::JOURNAL_SUFFIX)).unwrap();
            for hash in [&second, &third] {
                writeln!(journal, "{}", json!({"key": key, "gone": hash})).unwrap();
            }
        }
        let mut store = Store::open(&path).unwrap();
        store.put_record(&format!("rule:{key}"), &written); // (the record as it was before the first was let go)
        assert!(store.flush(10.0));
        drop(store);
        let again = rig_with(moment() + 2_000, Store::open(&path).unwrap(), api, &lead);
        let held = |rec: &Obj| (crate::rules::orders(rec).map(|o| o.s("hash")).collect::<Vec<_>>(), rec.i("presend_gone"));
        assert_eq!(held(again.me.borrow().recs.get(&key).unwrap()), (vec![second.clone(), third.clone()], 1));
        // and written so
        assert!(again.me.borrow().store.flush(10.0));
        drop(again);
        let mut store = Store::open(&path).unwrap();
        let stored = store.take_prefix("rule:");
        let rec = stored.iter().find(|(k, _)| *k == format!("rule:{key}")).and_then(|(_, v)| v.as_object()).unwrap();
        assert_eq!(held(rec), (vec![second, third], 1));
        let _ = std::fs::remove_dir_all(dir);
    });
}

/// The sandbox trial of 12-24: the service killed in a race's pre-send seconds and begun again. Its window's shares were
/// all on the pre-sent orders found in the record, so each look of it ended there, before its market was found: its book
/// not followed nor recorded and the offer on it never seen until those orders' shares came free ten seconds on — the replay
/// had the offer two seconds late, and our order before it.
#[test]
fn a_window_begun_again_with_its_shares_on_their_way_finds_its_market_all_the_same() {
    run(async {
        let (dir, path) = store_at("restart-held");
        let api = FakePredict::new();
        let lead = [("RULE_LEAD_MINUTES", "300"), ("RULE_PRESEND_MS", "50")];
        let slug = slug_of(start());
        let r = rig_with(moment() + 2_000, Store::open(&path).unwrap(), api.clone(), &lead);
        r.found().await;
        {
            let t = r.me.borrow();
            let w = t.track.get(&slug).unwrap();
            w.borrow_mut().open_ms = t.now();
        }
        let r = presend_quiet(with_feed(r)).await;
        for _ in 0..7 {
            presend_turn(&r).await;
            r.advance(50);
        }
        // the window's 50 shares all on pre-sent orders on their way when the process ends
        let held = "这一场的 50 份都在预发单上，等它们的结果（没碰到卖单的被 Predict 撤掉，份数空出来再发）";
        assert_eq!(rec_orders(&r), vec![(true, "open".to_string(), 10.0); 5]);
        assert_eq!(r.word(), held);
        let file = dir.join("books").join(format!("{slug}.jsonl"));
        let lines = |rig: &Rig| {
            assert!(rig.me.borrow().recorder.clone().expect("books recorded beside the state").flush(5.0));
            let all = crate::replay::read(&file);
            let count = |e: &str| all.iter().filter(|l| l["e"] == e).count();
            (count("window"), count("book"))
        };
        let before = lines(&r);
        assert_eq!(before.0, 1, "the window named to the recording when its market was found");
        assert!(r.me.borrow().store.flush(10.0));
        drop(r);
        // begun again half a second on: the record back, its orders' fates not known, the window's market not found yet
        let asked = api.calls.borrow().len();
        let again = with_feed(rig_with(moment() + 2_500, Store::open(&path).unwrap(), api.clone(), &lead));
        {
            let mut t = again.me.borrow_mut();
            let now = t.now();
            t.plan(now);
            t.planned_ms = now;
            assert!(t.track.get(&slug).expect("followed").borrow().market.is_none());
            assert!(t.by_market.is_empty());
        }
        assert_eq!(rec_orders(&again), vec![(true, "open".to_string(), 10.0); 5]);
        flow::turn(&again.me).await;
        let again = presend_quiet(again).await;
        let category = format!("GET /categories/{slug}");
        let reads = |api: &FakePredict| api.calls.borrow()[asked..].iter().filter(|c| **c == category).count();
        {
            let t = again.me.borrow();
            let w = t.track.get(&slug).unwrap().borrow();
            // found, followed and named to the recording — and nothing bought on that look, as its word says
            assert!(w.market.is_some(), "{}", w.word);
            assert_eq!(w.word, held);
            assert_eq!(t.by_market.get(MID), Some(&slug));
            assert!(again.stream.wanted.borrow().contains(MID));
        }
        assert_eq!((reads(&api), again.created().len()), (1, 5));
        // (…its book read once beside the pushes, as any window's just found: recorded too)
        let found = lines(&again);
        assert_eq!((found.0, found.1 >= before.1), (before.0 + 1, true));
        // the offer comes onto the book: seen on its first push — on the record, and the pre-sending ended — and recorded
        again.advance(400);
        again.push(MID, book(&[("0.55", "30")], &[("0.40", "5")]));
        again.sends().await;
        {
            let t = again.me.borrow();
            let mut w = t.track.get(&slug).unwrap().borrow_mut();
            assert!(w.offer && w.presend_over, "{}", w.word);
            assert_eq!(w.watch().i("offer_ms"), t.now());
            assert_eq!(w.word, held);
        }
        assert_eq!(again.created().len(), 5, "its shares still on the pre-sent orders: no order of its own");
        assert_eq!(lines(&again), (found.0, found.1 + 1));
        // their shares come free — no word of an order comes to a process begun after it went out: each is read ten seconds
        // after it left —: the offer is ordered at once, with no read of the market first
        *again.api.feed.borrow_mut() = None;
        again.clock.set(again.order(4).i("at") + taker::PRESEND_READ_MS);
        orders::follow(&again.me).await;
        assert!(rec_orders(&again).is_empty(), "nothing bought by the five: dropped");
        flow::turn(&again.me).await;
        again.sends().await;
        assert_eq!(rec_orders(&again), vec![(false, "open".to_string(), 50.0)], "{}", again.word());
        assert_eq!((again.created().len(), reads(&api)), (6, 1));
        let _ = std::fs::remove_dir_all(dir);
    });
}

/// …only a window that will buy again, and only while orders are made: one bought whole reads nothing (as before), nor one
/// whose orders are on their way while the taker is paused, nor a US stock window (bought once at its second).
#[test]
fn a_window_begun_again_that_buys_nothing_more_reads_nothing() {
    run(async {
        let order = |state: &str, shares: f64, filled: f64, at: i64| {
            json!({"hash": format!("0x{:064x}", 7), "id": "o7", "state": state, "shares": shares, "limit": 0.58, "filled": filled,
                "avg": 0.55, "fee_bps": 200, "at": at, "expires": at / 1000 + 600, "next_ms": at + 3_600_000})
        };
        // (the window as a process just begun has it: its market not found — off the index, a look of it due)
        let forget = |r: &Rig, slug: &str| {
            let mut t = r.me.borrow_mut();
            t.by_market.clear();
            let w = t.track.get(slug).cloned().expect("followed");
            let mut b = w.borrow_mut();
            (b.market, b.probe_ms, b.look_ms) = (None, 0, 0);
        };
        let found = |r: &Rig, slug: &str| r.me.borrow().track.get(slug).is_some_and(|w| w.borrow().market.is_some());
        let word = |r: &Rig, slug: &str| r.me.borrow().track.get(slug).map(|w| w.borrow().word.clone()).unwrap_or_default();
        let reads = |r: &Rig, slug: &str| r.api.calls.borrow().iter().filter(|c| **c == format!("GET /categories/{slug}")).count();
        let gold = slug_of(start());
        let record = |r: &Rig, o: Value| {
            let mut t = r.me.borrow_mut();
            let at = t.now();
            let rec = json!({"slug": gold, "rule": "gold_shut", "card": "XAU-15M", "side": "up", "mode": "on", "name": "黄金 15分涨跌",
                "start_ms": start(), "end_ms": start() + 900_000, "market_id": MID, "index_set": 1, "cents": 58, "day": day_of(at),
                "orders": [o]});
            t.recs.insert(gold.clone(), rec.as_object().cloned().unwrap());
        };
        // bought whole: nothing more to buy, nothing read
        let r = at_the_moment(2_000, &[]).await;
        let at = r.clock.get();
        record(&r, order("final", 50.0, 50.0, at));
        forget(&r, &gold);
        let before = reads(&r, &gold);
        flow::turn(&r.me).await;
        assert_eq!((found(&r, &gold), word(&r, &gold), reads(&r, &gold) - before), (false, "这一场已买满 50 份".to_string(), 0));
        // its shares on an order on its way, the taker paused: nothing is ordered anyway, nothing read
        let waiting = "这一场的 50 份已全部下单，等结果（撤回的部分 60 秒后确认没有晚到的成交才算空出来）";
        record(&r, order("open", 50.0, 0.0, at));
        r.me.borrow_mut().paused = "测试".into();
        forget(&r, &gold);
        flow::turn(&r.me).await;
        assert_eq!((found(&r, &gold), word(&r, &gold), reads(&r, &gold) - before), (false, waiting.to_string(), 0));
        // …resumed: found on the next look, the order still on its way and nothing bought
        r.me.borrow_mut().paused.clear();
        flow::turn(&r.me).await;
        assert_eq!((found(&r, &gold), word(&r, &gold), reads(&r, &gold) - before), (true, waiting.to_string(), 1));
        assert!(r.created().is_empty());
        // a US stock window, its 25 shares on an order on its way: left as it was
        let t0 = start();
        let (feed, _asked) = stock_feed(t0, 100.1, 100.12);
        let r = stock_rig(t0, feed, &[("RULE_STOCK", "on")]).await;
        let avgo = avgo_slug(t0);
        assert!(found(&r, &avgo), "{}", word(&r, &avgo));
        {
            let mut t = r.me.borrow_mut();
            let at = t.now();
            let rec = json!({"slug": avgo, "rule": "stock_avgo", "side": "up", "mode": "on", "start_ms": t0, "end_ms": t0 + 900_000,
                "market_id": STOCK_MID, "index_set": 1, "day": day_of(at), "orders": [order("open", 25.0, 0.0, at)]});
            t.recs.insert(avgo.clone(), rec.as_object().cloned().unwrap());
            assert!(t.block(0.0, None).is_empty(), "orders are made: {}", t.block(0.0, None));
        }
        forget(&r, &avgo);
        let before = reads(&r, &avgo);
        let w = stock_win(&r);
        taker::look::look(&r.me, &avgo, &w).await.unwrap();
        let waiting = "这一场的 25 份已全部下单，等结果（撤回的部分 60 秒后确认没有晚到的成交才算空出来）";
        assert_eq!((found(&r, &avgo), word(&r, &avgo), reads(&r, &avgo) - before), (false, waiting.to_string(), 0));
    });
}

#[test]
fn a_pre_sent_order_on_its_way_counts_against_the_balance() {
    run(async {
        let r = presend_rig(2_000, &[]).await;
        r.api.create_delay.set(0.05); // (Predict takes 50 ms to answer)
        let before = r.me.borrow().usd(None).unwrap();
        taker::presend::presend_tick(&r.me);
        {
            let t = r.me.borrow();
            assert_eq!(t.record(&slug_of(start()), Some("on")).map(|rec| crate::rules::orders(rec).count()), Some(1));
            let spent = before - t.usd(None).unwrap();
            assert!((spent - 5.8).abs() < 1e-9, "its 10 shares at 58¢ held from the balance while it is on its way: {spent}");
        }
        r.sends().await;
        assert_eq!(r.order(0).state(), "open");
    });
}

#[test]
fn a_pre_sent_order_s_slice_salt_and_seconds() {
    let r = rig(start(), &[("RULE_PRESEND_MS", "50"), ("RULE_LEAD_MINUTES", "300")]);
    let t = r.me.borrow();
    let d = |s: &str| s.parse::<rust_decimal::Decimal>().unwrap();
    // a fifth of the shares, whole; at least what makes a dollar
    for (shares, limit, want) in [(50, "0.58", "10"), (52, "0.58", "10"), (3, "0.58", "2"), (5, "0.33", "4"), (5, "0.5", "2"), (100, "0.01", "100")] {
        assert_eq!(t.presend_slice(shares, d(limit)), d(want), "{shares} at {limit}");
    }
    assert_eq!(t.presend_span(), (1_500, 10_500));
    let mut w = taker::Win { start: start(), rule: "gold_shut", ..Default::default() };
    assert!(!t.in_presend(&w, moment() + 1_500), "no market");
    w.market = Some(Obj::new());
    assert!(!t.in_presend(&w, moment() + 1_500), "not open for matching");
    w.open_ms = 1;
    assert!(!t.in_presend(&w, moment() + 1_499));
    assert!(t.in_presend(&w, moment() + 1_500));
    assert!(t.in_presend(&w, moment() + 10_499));
    assert!(!t.in_presend(&w, moment() + 10_500));
    // a salt for each order and moment
    let salt = |n: i64, now: i64| t.presend_salt(&w, "77001", TOKEN_UP, n, now);
    assert_ne!(salt(0, 1), salt(1, 1));
    assert_ne!(salt(0, 1), salt(0, 2));
    assert_eq!(salt(3, 7), salt(3, 7));
    assert!(salt(0, 1) < crate::wallet::MAX_SALT);
}

#[test]
fn no_pre_sent_order_goes_out_in_the_last_seconds_the_window_takes_none() {
    run(async {
        // RULE_LEAD_MINUTES 1, RULE_PRESEND_UNTIL_S 60: the pre-send seconds run up to the start — past the moment the window
        // stops sending orders (STOP_MS before it): none goes out from there
        let r = rig(start() - 60_000 + 2_000, &[("RULE_LEAD_MINUTES", "1"), ("RULE_PRESEND_UNTIL_S", "60")]);
        r.found().await;
        {
            let t = r.me.borrow();
            t.track.get(&slug_of(start())).unwrap().borrow_mut().open_ms = t.now();
        }
        let r = with_feed(presend_quiet(r).await);
        r.clock.set(start() - taker::STOP_MS);
        presend_turn(&r).await;
        assert!(r.created().is_empty(), "{}", r.me.borrow().track.get(&slug_of(start())).unwrap().borrow().word);
        r.clock.set(start() - taker::STOP_MS - 1);
        presend_turn(&r).await;
        assert_eq!(r.created().len(), 1, "a millisecond before: one goes out");
    });
}

#[test]
fn the_rest_reads_clock_turns_the_pre_sending_too() {
    run(async {
        let r = presend_rig(2_000, &[]).await;
        flow::verify_tick(&r.me);
        r.sends().await;
        assert_eq!(r.created().iter().filter(|b| b["data"]["strategy"] == "MARKET").count(), 1);
    });
}

#[test]
fn a_pre_sent_order_is_recorded_as_one_and_its_fate_when_the_wallet_s_event_came() {
    run(async {
        let (r, dir) = recording_rig("record-presend", &[]);
        r.found().await;
        {
            let t = r.me.borrow();
            t.track.get(&slug_of(start())).unwrap().borrow_mut().open_ms = t.now();
        }
        let r = with_feed(presend_quiet(r).await);
        let file = dir.join("books").join(format!("{}.jsonl", slug_of(start())));
        let written = || {
            assert!(r.me.borrow().recorder.as_ref().unwrap().flush(5.0));
            crate::replay::read(&file)
        };
        let fates = |lines: &[Value]| -> Vec<Value> {
            lines.iter().filter(|l| l["e"] == "matched" || l["e"] == "gone").cloned().collect()
        };
        let whole = crate::replay::Opts { all: true, ..Default::default() };
        presend_turn(&r).await;
        let lines = written();
        let sent: Vec<&Value> = lines.iter().filter(|l| l["e"] == "order").collect();
        assert_eq!(sent.len(), 1, "{lines:?}");
        assert_eq!(sent[0]["presend"], json!(1), "{}", sent[0]);
        // taken, in a recording that tells no order's fate (as one of the version before those lines): one that met no offer
        let text = crate::replay::timeline(&lines, &whole);
        assert!(text.contains("  我们  预发第 1 张（10 份 ≤58¢）：没碰到卖单（往返 "), "{text}");
        // nothing on offer, as the wallet's event says: kept with the order's number and when it left — an event handed over
        // with no time of its own (presend_event), at the clock's now
        let (first, left) = (r.order(0).s("hash"), r.order(0).i("sent_wall"));
        let before = crate::util::now_ms();
        let now = r.clock.get();
        r.me.borrow_mut().presend_event(&json!({"type": "orderNotAccepted", "orderHash": first, "reason": "noMarketMatch"}), now);
        let lines = written();
        let told = fates(&lines);
        assert_eq!(told.len(), 1, "{lines:?}");
        let at = told[0]["t"].as_i64().unwrap();
        assert!(before <= at && at <= crate::util::now_ms(), "{}", told[0]);
        assert_eq!(
            told[0],
            json!({"e": "gone", "t": at, "hash": first, "reason": "noMarketMatch", "presend": 1, "sent_wall": left})
        );
        let text = crate::replay::timeline(&lines, &whole);
        assert!(text.contains("没碰到卖单（往返 ") && text.contains(" ms，Predict 撤单的消息 "), "{text}");
        // one come through the feed: at the moment the feed took it, whenever the taker turned to it
        r.advance(50);
        presend_turn(&r).await;
        let (second, left2) = (r.order(0).s("hash"), r.order(0).i("sent_wall"));
        // (till then — the recording telling the fates now —: sent and taken, not said to have met nothing)
        let text = crate::replay::timeline(&written(), &whole);
        assert!(text.contains("  我们  发单：10 份 ≤58¢（预发第 2 张）\n"), "{text}");
        assert!(text.contains("  我们  预发第 2 张应答：已接受（往返 "), "{text}");
        assert_eq!(text.matches("没碰到卖单").count(), 1, "{text}");
        let feed = r.me.borrow().presend_feed.clone().unwrap();
        let none = json!({"type": "orderNotAccepted", "orderHash": second.to_uppercase(), "reason": "noMarketMatch"});
        feed.events.borrow_mut().push((left2 + 424, none));
        presend_turn(&r).await;
        // a match: the shares Predict plans to fill — a plan of none, and another order's event, are no fate of ours
        r.advance(50);
        presend_turn(&r).await;
        let (third, left3) = (r.order(0).s("hash"), r.order(0).i("sent_wall"));
        feed.events.borrow_mut().extend([
            (left3 + 100, json!({"type": "orderMarketMatchPlan", "orderHash": third, "plannedFill": "0"})),
            (left3 + 110, json!({"type": "orderNotAccepted", "orderHash": "0xother", "reason": "noMarketMatch"})),
            (left3 + 150, json!({"type": "orderMarketMatchPlan", "orderHash": third, "plannedFill": "4000000000000000000"})),
        ]);
        presend_turn(&r).await;
        let lines = written();
        let told = fates(&lines);
        assert_eq!(
            told[1..],
            [
                json!({"e": "gone", "t": left2 + 424, "hash": second, "reason": "noMarketMatch", "presend": 2, "sent_wall": left2}),
                json!({"e": "matched", "t": left3 + 150, "hash": third, "planned": 4.0, "presend": 3, "sent_wall": left3}),
            ],
            "{told:?}"
        );
        // the replay: the two that met nothing as one line, the one that matched line by line
        let text = crate::replay::timeline(&lines, &whole);
        for part in [
            "  我们  预发第 1–2 张（2 张，每张 10 份 ≤58¢）：都没碰到卖单｜最后一张 ",
            "｜Predict 撤单的消息中位 ",
            "  我们  发单：10 份 ≤58¢（预发第 3 张）\n",
            "  我们  预发第 3 张应答：已接受（往返 ",
            "  我们  预发第 3 张碰到卖单：Predict 计划成交 4 份（发出后 150 ms 得知）\n",
        ] {
            assert!(text.contains(part), "{part}\n{text}");
        }
        // with recording off nothing is kept, and nothing asks for it
        r.me.borrow_mut().recorder = None;
        let key = crate::rules::rid(&slug_of(start()), "on");
        r.me.borrow().record_fate(&key, &third, "matched", left3 + 150, crate::obj! {"planned" => json!(4.0)}, [None, None]);
    });
}

#[test]
fn a_fate_s_line_keeps_predict_s_own_stamps_and_the_replay_says_where_the_wait_went() {
    run(async {
        let (r, dir) = recording_rig("record-stamps", &[]);
        // (found, as Rig::found() has it — the market stating its speed bump: the window's line keeps it, for the replay to
        // set Predict's own time beside)
        {
            let mut t = r.me.borrow_mut();
            let now = t.now();
            t.plan(now);
            t.planned_ms = now;
        }
        r.api.list(MID, &slug_of(start()), "OPEN");
        r.api.markets.borrow_mut().get_mut(MID).expect("the market listed").insert("speedBump".into(), json!({"delayMs": 150}));
        flow::turn(&r.me).await;
        {
            let t = r.me.borrow();
            t.track.get(&slug_of(start())).unwrap().borrow_mut().open_ms = t.now();
        }
        let r = with_feed(presend_quiet(r).await);
        *r.api.feed.borrow_mut() = None; // (the stand-in tells nothing of its own: the events here are handed over by hand)
        let file = dir.join("books").join(format!("{}.jsonl", slug_of(start())));
        let written = || {
            assert!(r.me.borrow().recorder.as_ref().unwrap().flush(5.0));
            crate::replay::read(&file)
        };
        let fates = |lines: &[Value]| -> Vec<Value> {
            lines.iter().filter(|l| l["e"] == "matched" || l["e"] == "gone").cloned().collect()
        };
        let whole = crate::replay::Opts { all: true, ..Default::default() };
        let feed = r.me.borrow().presend_feed.clone();
        let hand = |events: Vec<(i64, Value)>| {
            let feed = feed.clone().or_else(|| r.me.borrow().presend_feed.clone()).expect("the wallet's events open");
            feed.events.borrow_mut().extend(events);
        };
        // the first: taken 25 ms after it left and decided 151 ms on, by Predict's stamps — its word here 420 ms after it left
        presend_turn(&r).await;
        let (first, left) = (r.order(0).s("hash"), r.order(0).i("sent_wall"));
        hand(vec![
            (left + 60, json!({"type": "orderAccepted", "orderHash": first, "timestamp": left + 25})),
            (left + 420, json!({"type": "orderNotAccepted", "orderHash": first, "reason": "noMarketMatch", "timestamp": left + 176})),
        ]);
        r.advance(50);
        presend_turn(&r).await;
        let lines = written();
        assert_eq!(
            fates(&lines),
            [json!({"e": "gone", "t": left + 420, "hash": first, "reason": "noMarketMatch", "presend": 1, "sent_wall": left,
                    "taken": left + 25, "decided": left + 176})]
        );
        let heads: Vec<&Value> = lines.iter().filter(|l| l["e"] == "window").collect();
        assert!(!heads.is_empty() && heads.iter().all(|h| h["bump"] == json!(150)), "{heads:?}");
        // (alone in its run — the second has no fate yet —: its own numbers, no median named)
        let text = crate::replay::timeline(&lines, &whole);
        let said = "ms，Predict 撤单的消息 420 ms 后到［发出→Predict 出结果 176 ms（收下→出结果 151 ms，减速带 150 ms）、出结果→送到 244 ms］）\n";
        assert!(text.contains("  我们  预发第 1 张（10 份 ≤58¢）：没碰到卖单（往返 ") && text.contains(said), "{text}");
        assert!(!text.contains("各段中位"), "{text}");
        // the second (the turn above sent it): no event of its taking — the line keeps the stamp it has
        let (second, left2) = (r.order(0).s("hash"), r.order(0).i("sent_wall"));
        let word = json!({"type": "orderNotAccepted", "orderHash": second, "reason": "noMarketMatch", "timestamp": left2 + 190});
        hand(vec![(left2 + 440, word)]);
        r.advance(50);
        presend_turn(&r).await;
        // the third: taken, by an event that states when — its fate by one that states no time
        let (third, left3) = (r.order(0).s("hash"), r.order(0).i("sent_wall"));
        hand(vec![
            (left3 + 50, json!({"type": "orderAccepted", "orderHash": third, "timestamp": left3 + 20})),
            (left3 + 300, json!({"type": "orderNotAccepted", "orderHash": third, "reason": "noMarketMatch"})),
        ]);
        r.advance(50);
        presend_turn(&r).await;
        // the fourth matched: Predict's plan 880 ms after it took the order, its word 20 ms on the way
        let (fourth, left4) = (r.order(0).s("hash"), r.order(0).i("sent_wall"));
        hand(vec![
            (left4 + 45, json!({"type": "orderAccepted", "orderHash": fourth, "timestamp": left4 + 20})),
            (left4 + 920, json!({"type": "orderMarketMatchPlan", "orderHash": fourth, "plannedFill": "4000000000000000000",
                                 "timestamp": left4 + 900})),
        ]);
        r.advance(50);
        presend_turn(&r).await;
        let lines = written();
        assert_eq!(
            fates(&lines)[1..],
            [
                json!({"e": "gone", "t": left2 + 440, "hash": second, "reason": "noMarketMatch", "presend": 2, "sent_wall": left2,
                       "decided": left2 + 190}),
                json!({"e": "gone", "t": left3 + 300, "hash": third, "reason": "noMarketMatch", "presend": 3, "sent_wall": left3,
                       "taken": left3 + 20}),
                json!({"e": "matched", "t": left4 + 920, "hash": fourth, "planned": 4.0, "presend": 4, "sent_wall": left4,
                       "taken": left4 + 20, "decided": left4 + 900}),
            ]
        );
        assert!(r.me.borrow().presend_taken.is_empty());
        // the replay: the three that met nothing as one line — each part's own median, over those that have it (the waits'
        // 300, 420, 440: 420; up to the deciding 176, 190: 183; from there 244, 250: 247; Predict's own time: the first's)
        let text = crate::replay::timeline(&lines, &whole);
        for part in [
            "  我们  预发第 1–3 张（3 张，每张 10 份 ≤58¢）：都没碰到卖单｜最后一张 ",
            "｜Predict 撤单的消息中位 420 ms 后到［各段中位：发出→Predict 出结果 183 ms（收下→出结果 151 ms，减速带 150 ms）、出结果→送到 247 ms］\n",
            "  我们  预发第 4 张碰到卖单：Predict 计划成交 4 份（发出后 920 ms \
             得知［发出→Predict 出结果 900 ms（收下→出结果 880 ms，减速带 150 ms）、出结果→送到 20 ms］）\n",
        ] {
            assert!(text.contains(part), "{part}\n{text}");
        }
        // (the record: the counts and medians of the two that met nothing with a stamp of their fate, the one of them with
        // one of its taking — Predict's own 151 ms of its 420, and the rest of them: 269 — and the market's speed bump
        // beside; the race's line says them so)
        {
            let t = r.me.borrow();
            let rec = t.record(&slug_of(start()), Some("on")).expect("the record");
            assert_eq!(
                [rec.get("presend_told"), rec.get("presend_parts"), rec.get("presend_bump"), rec.get("speed_bump")],
                [Some(&json!([3, 420, 440])), Some(&json!([2, 183, 247])), Some(&json!([1, 151, 269])), Some(&json!(150))]
            );
            let line = crate::rules::race_text(&crate::rules::races(&t.recs, "on", 0)[0]);
            let said = "，撤单消息中位 420 ms［各段中位：发出→Predict 出结果 183 ms（收下→出结果 151 ms，减速带 150 ms）、出结果→送到 247 ms］";
            assert!(line.contains(said), "{line}");
        }
        // one Predict would not take, and stamps that fit no wait: each line says what its own stamps give — a line with
        // none, as ever
        let (m, s) = (moment(), start());
        let head = json!({"e": "window", "t": m - 5_000, "name": "黄金 15分涨跌 06:00–06:15", "rule": "gold_shut",
                          "rule_name": "黄金休市 4 档", "side": "up", "start": s, "moment": m, "limit": 58, "shares": 50});
        let order = |n: i64, at: i64| {
            json!({"e": "order", "t": at, "hash": format!("0x{n}"), "shares": 10.0, "limit": 0.58, "presend": n})
        };
        let fate = |n: i64, e: &str, at: i64, sent: i64, more: Value| {
            let mut l = json!({"e": e, "t": at, "hash": format!("0x{n}"), "presend": n, "sent_wall": sent});
            for (k, v) in more.as_object().unwrap() {
                l[k] = v.clone();
            }
            l
        };
        let lines = vec![
            head,
            order(1, m + 2_000),
            fate(1, "gone", m + 2_400, m + 2_000, json!({"reason": "insufficientCollateral", "taken": m + 2_030,
                                                         "decided": m + 2_100})),
            order(2, m + 2_050),
            fate(2, "matched", m + 2_500, m + 2_050, json!({"planned": 10.0, "decided": m + 2_300})),
            order(3, m + 2_100),
            fate(3, "matched", m + 2_600, m + 2_100, json!({"planned": 10.0, "taken": m + 2_700, "decided": m + 2_900})),
            order(4, m + 2_150),
            fate(4, "matched", m + 2_700, m + 2_150, json!({"planned": 10.0, "taken": m + 2_180})),
            order(5, m + 2_200),
            fate(5, "gone", m + 2_650, m + 2_200, json!({"reason": "noMarketMatch", "taken": m + 2_700, "decided": m + 2_900})),
            // (Predict's clock behind this side's: taken, by its stamp, 10 ms before the order left — its deciding within the wait)
            order(6, m + 2_250),
            fate(6, "matched", m + 2_550, m + 2_250, json!({"planned": 10.0, "taken": m + 2_240, "decided": m + 2_490})),
            // (… and well ahead of it, for two that met nothing one after the other: one line, each part's own median)
            order(7, m + 2_300),
            fate(7, "gone", m + 2_700, m + 2_300, json!({"reason": "noMarketMatch", "taken": m + 2_800, "decided": m + 3_050})),
            order(8, m + 2_350),
            fate(8, "gone", m + 2_810, m + 2_350, json!({"reason": "noMarketMatch", "taken": m + 2_850, "decided": m + 3_110})),
        ];
        // (this window's line states no speed bump: none said)
        let text = crate::replay::timeline(&lines, &whole);
        assert!(!text.contains("减速带"), "{text}");
        for part in [
            "  我们  预发第 1 张没买到：Predict 没接（insufficientCollateral）（发出后 400 ms \
             得知［发出→Predict 出结果 100 ms（收下→出结果 70 ms）、出结果→送到 300 ms］）\n",
            "  我们  预发第 2 张碰到卖单：Predict 计划成交 10 份（发出后 450 ms 得知［发出→Predict 出结果 250 ms、出结果→送到 200 ms］）\n",
            // (the two clocks apart — a stamp past the word's coming, or before the order's leaving —: the wait is not broken
            // into its two ways; Predict's own time, and the rest of the wait beside it)
            "  我们  预发第 3 张碰到卖单：Predict 计划成交 10 份（发出后 500 ms \
             得知［Predict 收下→出结果 200 ms、其余 300 ms 在去和回的路上］）\n",
            "  我们  预发第 4 张碰到卖单：Predict 计划成交 10 份（发出后 550 ms 得知）\n",
            "  我们  预发第 5 张（10 份 ≤58¢）：没碰到卖单（Predict 撤单的消息 450 ms \
             后到［Predict 收下→出结果 200 ms、其余 250 ms 在去和回的路上］）\n",
            "  我们  预发第 6 张碰到卖单：Predict 计划成交 10 份（发出后 300 ms \
             得知［Predict 收下→出结果 250 ms、其余 50 ms 在去和回的路上］）\n",
            // (the waits' 400 and 460: 430; Predict's own 250 and 260: 255; the rests' 150 and 200: 175)
            "  我们  预发第 7–8 张（2 张，每张 10 份 ≤58¢）：都没碰到卖单｜",
            "｜Predict 撤单的消息中位 430 ms 后到［各段中位：Predict 收下→出结果 255 ms、其余 175 ms 在去和回的路上］\n",
        ] {
            assert!(text.contains(part), "{part}\n{text}");
        }
    });
}

#[test]
fn a_race_no_book_showed_an_offer_in_says_what_the_pre_sent_orders_met() {
    use crate::rules::race_text;
    let row = |more: Value| -> Obj {
        let mut row = json!({"start_ms": start(), "name": "黄金休市 4 档", "offer_at": 0, "lead_min": null, "peak": 0.0, "cut_ms": null,
            "gone_ms": null, "open": false, "cents": 58, "asked": 0.0, "bought": 0.0, "presend_sent": 0, "presend_gone": 0, "orders": []});
        for (k, v) in more.as_object().unwrap() {
            row[k] = v.clone();
        }
        row.as_object().unwrap().clone()
    };
    let order = |more: Value| -> Value {
        let mut o = json!({"shares": 60.0, "filled": 35.3, "paper": false, "presend": true, "seen": null, "fresh": null, "state": "final",
            "error": "", "after": null, "quarter": 7_150, "first": false, "lag": null, "own": null, "trip": 41});
        for (k, v) in more.as_object().unwrap() {
            o[k] = v.clone();
        }
        o
    };
    let bought = order(json!({}));
    // theirs bought it before any book showed it; none came that a book showed; and the taker not there to see
    let told = race_text(&row(json!({"asked": 60.0, "bought": 35.3, "presend_sent": 9, "presend_gone": 8, "orders": [bought]})));
    assert!(
        told.contains(
            "：≤58¢ 的卖单没在盘口上露面就被吃光了（预发单抢在盘口显示之前买到）；买到 35.3/60 份；预发 9 张，8 张没碰到卖单"
        ),
        "{told}"
    );
    assert!(told.contains("｜第 1 张（预发） 要 60 成交 35.3：整刻钟后 7.15 秒发出、往返 41 ms"), "{told}");
    let told = race_text(&row(json!({"presend_sent": 9, "presend_gone": 9})));
    assert!(told.contains("：盘口上没出现过≤58¢ 的卖单（没人挂，或没露面就被别人吃光了）；预发 9 张，9 张没碰到卖单"), "{told}");
    let told = race_text(&row(json!({})));
    assert!(told.contains("：卖单出现的时刻没有记到（重启前的，或没看到规则价以内的卖单）；没下单"), "{told}");
    // (a pre-sent order that bought nothing is no purchase; one of the window's own that bought is none of theirs)
    let told = race_text(&row(json!({"asked": 60.0, "presend_sent": 1, "orders": [order(json!({"filled": 0.0}))]})));
    assert!(told.contains("：盘口上没出现过≤58¢ 的卖单"), "{told}");
    let own = order(json!({"presend": false, "quarter": null}));
    let told = race_text(&row(json!({"asked": 60.0, "bought": 35.3, "orders": [own]})));
    assert!(told.contains("：卖单出现的时刻没有记到"), "{told}");
    // (a record with no price kept: said without one)
    let told = race_text(&row(json!({"cents": 0, "asked": 60.0, "bought": 35.3, "presend_sent": 1, "orders": [bought]})));
    assert!(told.contains("：规则价以内的卖单没在盘口上露面就被吃光了"), "{told}");
    let told = race_text(&row(json!({"cents": 0, "presend_sent": 2, "presend_gone": 2})));
    assert!(told.contains("：盘口上没出现过规则价以内的卖单（"), "{told}");
    // the offer's time known: a pre-sent order is set against it, never against the quarter-hour
    let shown = row(json!({"offer_at": start() - 18_000_000 + 7_000, "asked": 60.0, "bought": 35.3, "presend_sent": 1,
        "orders": [order(json!({"after": -120, "quarter": null}))]}));
    let told = race_text(&shown);
    assert!(told.contains("：卖单出现前 120 ms 就发出了、往返 41 ms") && !told.contains("整刻钟"), "{told}");
}

/// RULE_PRESEND_MS's runs for tests/vectors/presend-rust.json (presend.json the frozen Python version's): each a rig ``after`` ms
/// past the makers' moment, then its steps — what each left is the vector's.
const PRESEND_RUNS: &str = r#"[
  {"name": "goes_out", "after": 1000, "steps": [["turn"], ["advance", 500], ["turn"], ["advance", 30], ["turn"], ["advance", 20],
    ["turn"], ["advance", 50], ["turn"], ["advance", 50], ["turn"], ["advance", 50], ["turn"], ["advance", 50], ["turn"],
    ["advance", 50], ["turn"], ["advance", 300], ["trip"], ["turn"], ["at", 10500], ["turn"], ["at", 10499], ["turn"]]},
  {"name": "matched", "after": 2000, "steps": [["ask", "550000000000000000"], ["turn"], ["advance", 300], ["trip"], ["turn"],
    ["advance", 100], ["turn"], ["advance", 1500], ["follow"]]},
  {"name": "offer", "after": 2000, "steps": [["turn"], ["advance", 50], ["turn"], ["advance", 50], ["turn"], ["offer"],
    ["advance", 50], ["turn"]]},
  {"name": "refused", "after": 2000, "steps": [["closed"], ["turn"], ["advance", 50], ["turn"]]},
  {"name": "events", "after": 2000, "steps": [["turn"], ["advance", 50], ["turn"], ["advance", 50], ["turn"],
    ["event", {"type": "orderMarketMatchPlan", "order": 0, "plannedFill": "0"}],
    ["event", {"type": "orderNotAccepted", "orderHash": "0xother", "reason": "noMarketMatch"}],
    ["event", {"type": "orderCancelled", "order": 1}],
    ["event", {"type": "orderMarketMatchPlan", "order": 1, "plannedFill": "4000000000000000000"}],
    ["event", {"type": "orderNotAccepted", "order": 1, "reason": "noMarketMatch"}],
    ["event", {"type": "orderNotAccepted", "order": 2, "reason": "noMarketMatch"}],
    ["event", {"type": "orderNotAccepted", "order": 0, "upper": true, "reason": "insufficientCollateral"}],
    ["advance", 50], ["turn"]]},
  {"name": "odd_reason", "after": 2000, "steps": [["turn"], ["event", {"type": "orderNotAccepted", "order": 0, "reason": "no such word!"}],
    ["advance", 50], ["turn"]]},
  {"name": "waits", "after": 2000, "steps": [["tokens", -3.01], ["turn"], ["tokens", -2.99], ["turn"], ["unpaced"], ["left", 299],
    ["advance", 50], ["turn"], ["left", 300], ["turn"], ["left", null], ["pause", "测试"], ["advance", 50], ["turn"], ["pause", ""],
    ["turn"]]},
  {"name": "no_feed", "after": 2000, "feed": null, "steps": [["turn"], ["feed", ""], ["advance", 4999], ["turn"], ["advance", 1],
    ["turn"], ["feed_state", "ok"], ["turn"]]},
  {"name": "reads", "after": 2000, "steps": [["no_events"], ["turn"], ["advance", 1000], ["due", 0], ["follow"], ["at", 12000],
    ["follow"]]},
  {"name": "rests", "after": 2000, "steps": [["no_events"], ["rests"], ["turn"], ["at", 12000], ["follow"], ["fill", 0, 4],
    ["advance", 1000], ["follow"], ["advance", 60000], ["follow"], ["turn"]]},
  {"name": "tail", "after": 10400, "steps": [["turn"], ["advance", 300], ["trip"], ["turn"], ["at", 20499], ["turn"], ["at", 20500],
    ["turn"]]},
  {"name": "tail_live", "after": 10400, "steps": [["turn"], ["at", 20500], ["turn"], ["advance", 300], ["trip"], ["turn"], ["turn"]]},
  {"name": "cooled", "after": 2000, "env": {"RULE_API_KEY_2": "B"}, "steps": [["cool"], ["turn"], ["advance", 50], ["turn"]]},
  {"name": "room", "after": 2000, "env": {"RULE_GOLD_SHARES": "52"}, "steps": [["turn"], ["advance", 50], ["turn"], ["advance", 50],
    ["turn"], ["advance", 50], ["turn"], ["advance", 50], ["turn"], ["advance", 50], ["turn"]]},
  {"name": "cap", "after": 2000, "env": {"RULE_MAX_DAY_USD": "10"}, "steps": [["turn"], ["advance", 50], ["turn"]]},
  {"name": "paper", "after": 2000, "env": {"RULE_TAKER": "paper"}, "steps": [["turn"], ["advance", 50], ["turn"]]},
  {"name": "early_match", "after": 2000, "steps": [["slow", 0.05], ["tick"],
    ["event", {"type": "orderMarketMatchPlan", "order": 0, "plannedFill": "10000000000000000000"}], ["sends"]]},
  {"name": "told_match", "after": 2000, "steps": [["turn"],
    ["event", {"type": "orderMarketMatchPlan", "order": 0, "plannedFill": "10000000000000000000"}], ["fill", 0, 0], ["at", 12000],
    ["follow"]]},
  {"name": "unreachable", "after": 2000, "steps": [["unreachable", true], ["turn"], ["unreachable", false], ["advance", 50],
    ["turn"]]},
  {"name": "conflict", "after": 2000, "steps": [["conflict"], ["turn"], ["advance", 1500], ["turn"]]},
  {"name": "refill", "after": 2000, "steps": [["refill", -3.5, 60, 1.0], ["turn"]]},
  {"name": "presign", "after": 2000, "env": {"RULE_GOLD_SHARES": "100"}, "steps": [["presign"], ["turn"], ["advance", 50], ["turn"],
    ["advance", 50], ["turn"], ["presign"]]}
]"#;

/// A rig for a run of PRESEND_RUNS: at ``after`` ms past the makers' moment, RULE_PRESEND_MS 50 (and the run's ``env``), signed
/// in, the wallet's events subscribed — but for ``"feed": null`` (none to be had yet).
async fn presend_run_rig(run: &Value) -> Rig {
    let after = run["after"].as_i64().unwrap();
    let env: Vec<(String, String)> =
        run.get("env").and_then(Value::as_object).map(|m| m.iter().map(|(k, v)| (k.clone(), v.as_str().unwrap_or_default().to_string())).collect()).unwrap_or_default();
    let pairs: Vec<(&str, &str)> = env.iter().map(|(k, v)| (k.as_str(), v.as_str())).collect();
    if run.get("feed").is_some_and(Value::is_null) {
        return presend_bare_rig(after, &pairs).await;
    }
    presend_rig(after, &pairs).await
}

/// One step of a run of PRESEND_RUNS, then what it left: the requests made since the last step (their bodies' fields), the
/// window's record (each order: its number among the pre-sent ones, state, shares, filled, matched, next read from now), the
/// window's word, the status' line, the operator's last word, the counts (the orders signed ahead among them).
async fn presend_step(r: &Rig, step: &Value, seen: &mut usize) -> Value {
    let arg = |i: usize| step.get(i).cloned().unwrap_or(Value::Null);
    let api = r.me.borrow().api.clone();
    let set_limits = |text: String| main_key_states(&api, &text);
    match step[0].as_str().unwrap() {
        "turn" => presend_turn(r).await,
        "tick" => taker::presend::presend_tick(&r.me),
        "sends" => r.sends().await,
        "advance" => r.advance(arg(1).as_i64().unwrap()),
        "at" => r.clock.set(moment() + arg(1).as_i64().unwrap()),
        "trip" => r.api.trip(),
        "follow" => orders::follow(&r.me).await,
        "offer" => {
            r.push(MID, book(&[("0.55", "100")], &[]));
            r.sends().await;
        }
        "ask" => r.api.market_ask.set(arg(1).as_str().unwrap().parse().unwrap()),
        "slow" => r.api.create_delay.set(arg(1).as_f64().unwrap()),
        "unreachable" => r.api.refuse_connect.set(arg(1).as_bool().unwrap()),
        "conflict" => *r.api.create_error.borrow_mut() = Some(RemoteError::new("HTTP 409: Conflict")),
        "presign" => {
            let mut t = r.me.borrow_mut();
            let now = t.now();
            taker::look::presign(&mut t, now);
        }
        "closed" => r.api.market_closed.set(true),
        "rests" => r.api.market_rests.set(true),
        "no_events" => *r.api.feed.borrow_mut() = None,
        "feed" => {
            let feed = crate::stream::WalletFeed::detached(arg(1).as_str().unwrap());
            *r.stream.fake_feed.borrow_mut() = Some(feed.clone());
            *r.api.feed.borrow_mut() = Some(feed);
        }
        "feed_state" => {
            let feed = r.stream.fake_feed.borrow().clone().unwrap();
            *feed.state.borrow_mut() = arg(1).as_str().unwrap().to_string();
        }
        "due" => {
            let hash = r.order(arg(1).as_u64().unwrap() as usize).s("hash");
            r.me.borrow_mut().order_mut(&slug_of(start()), &hash).unwrap().insert("next_ms".into(), json!(0));
        }
        "fill" => {
            let hash = r.order(arg(1).as_u64().unwrap() as usize).s("hash");
            let shares = arg(2).as_u64().unwrap() as u128;
            let mut rows = r.api.orders.borrow_mut();
            let row = rows.get_mut(&hash).unwrap();
            row.insert("status".into(), json!("CANCELLED"));
            row.insert("amountFilled".into(), json!((shares * WEI).to_string()));
        }
        "event" => {
            let mut data = arg(1).as_object().unwrap().clone();
            if let Some(i) = data.remove("order") {
                let hash = r.order(i.as_u64().unwrap() as usize).s("hash");
                let upper = data.remove("upper").is_some_and(|u| u == json!(true));
                data.insert("orderHash".into(), json!(if upper { hash.to_uppercase() } else { hash }));
            }
            let now = r.clock.get();
            r.me.borrow_mut().presend_event(&Value::Object(data), now);
        }
        "pause" => r.me.borrow_mut().paused = arg(1).as_str().unwrap().to_string(),
        "tokens" => {
            let mut p = api.pacer.borrow_mut();
            p.per_min = 1.0;
            p.tokens = arg(1).as_f64().unwrap();
            p.at = crate::util::mono();
        }
        "unpaced" => api.pacer.borrow_mut().per_min = 0.0,
        "refill" => {
            let mut p = api.pacer.borrow_mut();
            (p.tokens, p.per_min) = (arg(1).as_f64().unwrap(), arg(2).as_f64().unwrap());
            p.at = crate::util::mono() - arg(3).as_f64().unwrap();
        }
        "cool" => api.cool_key(0),
        "left" => set_limits(match arg(1).as_i64() {
            Some(left) => format!("ratelimit-limit: 2000; ratelimit-remaining: {left}"),
            None => String::new(),
        }),
        other => panic!("no such step: {other}"),
    }
    let created = r.created();
    let bodies: Vec<Value> = created[*seen..]
        .iter()
        .map(|b| {
            let (d, o) = (&b["data"], &b["data"]["order"]);
            json!({"strategy": d["strategy"], "price": d["pricePerShare"], "reserved": d.get("reservedBalancePolicy").cloned().unwrap_or(Value::Null),
                   "salt": o["salt"], "maker": o["makerAmount"], "taker": o["takerAmount"], "expiration": o["expiration"],
                   "token": o["tokenId"], "hash": o["hash"]})
        })
        .collect();
    *seen = created.len();
    let t = r.me.borrow();
    let now = t.now();
    let rec = t.record(&slug_of(start()), Some("on"));
    let orders: Vec<Value> = rec
        .map(|rec| {
            crate::rules::orders(rec)
                .map(|o| {
                    let next = if o.has("next_ms") { json!(o.i("next_ms") - now) } else { Value::Null };
                    json!([o.i("presend"), o.state(), o.f("shares"), o.f("filled"), o.f("matched"), next])
                })
                .collect()
        })
        .unwrap_or_default();
    let w = t.track.get(&slug_of(start())).unwrap().borrow();
    json!({"bodies": bodies, "orders": orders, "sent": rec.map(|r| r.i("presend_sent")).unwrap_or(0),
           "gone": rec.map(|r| r.i("presend_gone")).unwrap_or(0), "word": w.word, "over": w.presend_over,
           "text": t.presend_text(), "error": t.error, "live": t.presend_live.len(),
           "counts": [t.presends, t.presend_matched, t.presend_waits, t.presigned],
           "feed": t.presend_feed.as_ref().map(|f| f.state.borrow().clone())})
}

/// A run of PRESEND_RUNS from its start: what each step left.
async fn presend_run(run: &Value) -> Vec<Value> {
    let r = presend_run_rig(run).await;
    let mut seen = 0;
    let mut out = vec![];
    for step in run.arr("steps") {
        out.push(presend_step(&r, step, &mut seen).await);
    }
    crate::http::http().net.borrow_mut().entry("api.predict.fun".into()).or_default().limits.clear();
    out
}

/// The small parts of RULE_PRESEND_MS for tests/vectors/presend-rust.json: a slice of a rule's shares (shares, limit, part), the
/// pre-send seconds (from, until), a salt (n, now), the status' line (the settings and the counts).
fn presend_units() -> Vec<Value> {
    let mut out = vec![];
    for (shares, limit, part) in [(50, "0.58", "5"), (52, "0.58", "5"), (3, "0.58", "5"), (5, "0.33", "5"), (5, "0.5", "5"),
        (100, "0.01", "5"), (50, "0.58", "1"), (50, "0.58", "20"), (7, "0.99", "3"), (1000, "0.05", "7")]
    {
        let t = rig(start(), &[("RULE_PRESEND_MS", "50"), ("RULE_PRESEND_PART", part)]);
        let got = t.me.borrow().presend_slice(shares, limit.parse().unwrap());
        out.push(json!(["slice", [shares, limit, part], got.normalize().to_string()]));
    }
    for (from, until) in [("1.5", "10.5"), ("0", "60"), ("0.25", "0.75"), ("2.0004", "2.0006"), ("3.0005", "4.0015")] {
        let t = rig(start(), &[("RULE_PRESEND_MS", "50"), ("RULE_PRESEND_FROM_S", from), ("RULE_PRESEND_UNTIL_S", until)]);
        let (a, b) = t.me.borrow().presend_span();
        out.push(json!(["span", [from, until], [a, b]]));
    }
    let r = rig(start(), &[("RULE_PRESEND_MS", "50"), ("RULE_LEAD_MINUTES", "300")]);
    let w = taker::Win { start: start(), rule: "gold_shut", ..Default::default() };
    for (n, now) in [(0, 0), (1, 0), (0, 1), (7, moment() + 2_000), (12_345, 9_999_999_999_999)] {
        let got = r.me.borrow().presend_salt(&w, "77001", TOKEN_UP, n, now);
        out.push(json!(["salt", [n, now], got.to_string()]));
    }
    for (market, open, after) in [(false, 0, 2_000), (false, 1, 2_000), (true, 0, 2_000), (true, 1, 1_499), (true, 1, 1_500),
        (true, 1, 10_499), (true, 1, 10_500), (true, 1, -1_000)]
    {
        let w = taker::Win { start: start(), rule: "gold_shut", market: market.then(Obj::new), open_ms: open, ..Default::default() };
        let got = r.me.borrow().in_presend(&w, moment() + after);
        out.push(json!(["in", [market, open, after], got]));
    }
    for (env, counts) in [
        (vec![("RULE_PRESEND_MS", "50")], (0, 0, 0, "")),
        (vec![("RULE_PRESEND_MS", "33.5"), ("RULE_PRESEND_FROM_S", "0.25"), ("RULE_PRESEND_UNTIL_S", "60")], (12, 1, 0, "")),
        (vec![("RULE_PRESEND_MS", "1000"), ("RULE_PRESEND_PART", "20")], (3, 0, 4, "主用 Key 限流冷却中")),
        (vec![("RULE_PRESEND_MS", "20"), ("RULE_PRESEND_FROM_S", "2.0004"), ("RULE_PRESEND_UNTIL_S", "2.0006")], (0, 0, 1, "x")),
        (vec![], (5, 5, 5, "y")),
    ] {
        let r = rig(start(), &env);
        let text = {
            let mut t = r.me.borrow_mut();
            (t.presends, t.presend_matched, t.presend_waits, t.presend_held) = (counts.0, counts.1, counts.2, counts.3.to_string());
            t.presend_text()
        };
        let env: serde_json::Map<String, Value> = env.iter().map(|(k, v)| (k.to_string(), json!(v))).collect();
        out.push(json!(["text", [env, [counts.0, counts.1, counts.2, counts.3]], text]));
    }
    out
}

/// tests/vectors/presend-rust.json written anew from what this version does: `cargo test write_the_pre_send_vector --
/// --ignored`, then read the difference. (The Python version, frozen at 12-09, keeps to tests/vectors/presend.json as it was
/// then: since, a pre-sent order is signed to expire 5 minutes on — PRESEND_EXPIRY_S —, its hash another.)
#[test]
#[ignore]
fn write_the_pre_send_vector() {
    run(async {
        let path = format!("{}/tests/vectors/presend-rust.json", env!("CARGO_MANIFEST_DIR"));
        let runs: Vec<Value> = serde_json::from_str(PRESEND_RUNS).unwrap();
        let mut out = vec![];
        for run in &runs {
            let mut run = run.clone();
            run["snaps"] = json!(presend_run(&run).await);
            out.push(run);
        }
        let all = json!({"runs": out, "units": presend_units()});
        std::fs::write(&path, serde_json::to_string(&all).unwrap() + "\n").unwrap();
    });
}

#[test]
fn the_pre_sending_does_what_its_vector_says() {
    run(async {
        let v = crate::parity::vectors("presend-rust.json");
        let runs: Vec<Value> = serde_json::from_str(PRESEND_RUNS).unwrap();
        assert_eq!(v.arr("runs").len(), runs.len());
        for (run, case) in runs.iter().zip(v.arr("runs")) {
            assert_eq!((&run["name"], &run["steps"]), (&case["name"], &case["steps"]), "the vector's runs are these");
            let snaps = presend_run(run).await;
            for (i, (got, want)) in snaps.iter().zip(case.arr("snaps")).enumerate() {
                assert_eq!(got, want, "{} step {i}: {}", run["name"], run["steps"][i]);
            }
            assert_eq!(snaps.len(), case.arr("snaps").len());
        }
        assert_eq!(json!(presend_units()), v["units"]);
    });
}

#[test]
fn an_offer_a_rest_read_brings_first_is_bought_and_told_so() {
    run(async {
        let r = at_the_moment(2_000, &[("RULE_SNIPE_MS", "20"), ("PREDICT_RATE_PER_MIN", "6000")]).await;
        // Predict's book has the offer (stamped 30 ms ago); no push has brought it
        let mut offer = book(&[("0.55", "100")], &[]);
        offer["updateTimestampMs"] = json!(crate::util::now_ms() - 30);
        r.api.books.borrow_mut().insert(MID.into(), offer);
        let task = crate::sync::spawn(flow::verify_loop(Rc::downgrade(&r.me)));
        crate::sync::sleep(0.1).await;
        task.abort();
        r.sends().await;
        assert_eq!(r.created().len(), 1, "{}", r.word());
        let o = r.order(0);
        assert_eq!(o.s("via"), "rest", "{o:?}");
        assert!((25..=200).contains(&(o.i("seen_wall") - o.i("book_ts"))), "{o:?}");
        let text = {
            let t = r.me.borrow();
            let rows = crate::rules::races(&t.recs, "on", 0);
            crate::rules::race_text(&rows[0])
        };
        assert!(text.contains("REST 读到 ") && !text.contains("推送 "), "{text}");
        let status = r.me.borrow().status();
        assert!(status.contains("（REST 先看到的 1 张：盘口变化→读到 中位 "), "{status}");
    });
}

#[test]
fn an_order_s_round_trip_is_told_in_parts() {
    run(async {
        let r = rig(start() - 3_600_000, &[]);
        r.found().await;
        r.api.create_delay.set(0.03); // (Predict takes 30 ms to answer)
        r.push(MID, book(&[("0.55", "100")], &[]));
        r.sends().await;
        let o = r.order(0);
        assert!(o.t("wrote_wall") && !o.t("connect_ms") && o.f("queued_ms") < 5.0, "{o:?}");
        assert!(o.i("answered_wall") - o.i("wrote_wall") >= 25, "{o:?}");
        let status = r.me.borrow().status();
        assert!(status.contains("［排队 0 ms、复用连接、写出→应答"), "{status}");
        // a new connection on the way: its handshake told
        let r = rig(start() - 3_600_000, &[]);
        r.found().await;
        r.api.connect_delay.set(0.02);
        r.push(MID, book(&[("0.55", "100")], &[]));
        r.sends().await;
        assert_eq!(r.order(0).f("connect_ms"), 20.0);
        assert!(r.me.borrow().status().contains("新建连接 20 ms"), "{}", r.me.borrow().status());
    });
}

#[test]
fn the_check_tells_a_speed_bump_on_a_market_followed() {
    let market: Obj = json!({"id": "1", "speedBump": {"delayMs": 500, "enabled": true}, "liveDelayMs": 3000, "title": "x",
                             "outcomes": [{"name": "Up", "delay": null}]})
    .as_object()
    .cloned()
    .unwrap();
    let mut found = crate::predict::delay_fields(&market);
    found.sort();
    assert_eq!(found, vec!["liveDelayMs=3000", "speedBump.delayMs=500", "speedBump.enabled=True"]); // (as Python writes it)
    run(async {
        let r = rig(start() - 3_600_000, &[]);
        r.found().await;
        let text = control::self_check(&r.me).await;
        assert!(text.contains("✅ 吃单延迟：跟踪的市场没有这类设置"), "{text}");
        {
            let t = r.me.borrow();
            let mut w = t.track.get(&slug_of(start())).unwrap().borrow_mut();
            w.market.as_mut().unwrap().insert("speedBump".into(), json!({"delayMs": 500}));
        }
        let text = control::self_check(&r.me).await;
        assert!(text.contains("⚠️ Predict 对这些市场的吃单有延迟设置") && text.contains("speedBump.delayMs=500"), "{text}");
    });
}

// --- the books recorded (record.rs) and looked at afterwards (replay.rs) ---------------------------------------------------
fn recording_rig(name: &str, pairs: &[(&str, &str)]) -> (Rig, std::path::PathBuf) {
    let (dir, path) = store_at(name);
    let mut all = vec![("RULE_LEAD_MINUTES", "300")];
    all.extend_from_slice(pairs);
    let r = rig_with(start() - 300 * 60_000 + 2_000, Store::open(&path).unwrap(), FakePredict::new(), &all);
    (r, dir)
}

#[test]
fn the_books_and_our_orders_are_recorded_as_they_happen_never_on_an_order_s_way() {
    run(async {
        let (r, dir) = recording_rig("record", &[]);
        r.found().await;
        {
            let t = r.me.borrow();
            t.track.get(&slug_of(start())).unwrap().borrow_mut().open_ms = t.now();
        }
        let rec = r.me.borrow().recorder.clone().expect("a state on disk: its books recorded beside it");
        assert_eq!(rec.dir, dir.join("books"));
        // the order goes out before the book that brought it is written down
        let api = r.me.borrow().api.clone();
        let at_send = Rc::new(Cell::new(u64::MAX));
        let (rec2, seen) = (rec.clone(), at_send.clone());
        *api.pre_send.borrow_mut() = Some(Rc::new(move || seen.set(rec2.lines.get())));
        let before = rec.lines.get();
        let mut offer = book(&[("0.55", "30")], &[("0.40", "5")]);
        offer["version"] = json!(7);
        r.stream.take_from(0, MID, &offer);
        assert_eq!(at_send.get(), before, "nothing written down on the order's way");
        r.sends().await;
        crate::sync::sleep(0.01).await;
        assert_eq!(r.created().len(), 1, "{}", r.word());
        // the same book from another connection, and a REST read that finds it too; an older frame; then a read with a change
        r.stream.take_from(1, MID, &offer);
        let (bids, asks) = (vec![(dec("0.40"), dec("5"))], vec![(dec("0.55"), dec("30"))]);
        r.stream.merge(MID, bids.clone(), asks, crate::util::mono(), 123);
        let mut old = offer.clone();
        old["version"] = json!(6);
        r.stream.take_from(2, MID, &old);
        let ts = offer["updateTimestampMs"].as_i64().unwrap();
        r.stream.merge(MID, bids.clone(), vec![], crate::util::mono(), 456); // (Predict's answer from an older book: dropped)
        r.stream.merge(MID, bids, vec![], crate::util::mono(), ts + 456);
        // a market this taker does not follow: not recorded
        r.stream.want(&[MID.to_string(), "999".to_string()].into_iter().collect());
        r.stream.take_from(0, "999", &offer);
        assert!(rec.flush(5.0));
        assert_eq!(rec.pending(), 0, "every line handed over is counted off as the writer takes it");
        let file = dir.join("books").join(format!("{}.jsonl", slug_of(start())));
        let lines = crate::replay::read(&file);
        let mut kinds: Vec<String> =
            lines.iter().map(|l| format!("{}:{}", l["e"].as_str().unwrap(), l.get("src").and_then(Value::as_str).unwrap_or(""))).collect();
        assert_eq!(kinds[0], "window:", "{kinds:?}");
        kinds.sort();
        kinds.dedup();
        // (the look's own first read of the book is recorded as well: a REST book before any push)
        assert_eq!(kinds, ["answer:", "book:rest", "book:ws0", "order:", "seen:rest", "seen:ws1", "seen:ws2", "window:"]);
        let count = |e: &str, src: &str| lines.iter().filter(|l| l["e"] == e && l.get("src").and_then(Value::as_str).unwrap_or("") == src).count();
        assert_eq!((count("book", "ws0"), count("seen", "ws1"), count("seen", "ws2"), count("order", ""), count("answer", "")), (1, 1, 1, 1, 1));
        assert_eq!(std::fs::read_dir(dir.join("books")).unwrap().count(), 1, "the market not followed has no file");
        let of = |e: &str, src: &str| {
            lines.iter().find(|l| l["e"] == e && l.get("src").and_then(Value::as_str).unwrap_or("") == src).cloned().unwrap()
        };
        let head = of("window", "");
        assert_eq!(head["slug"], json!(slug_of(start())));
        assert_eq!((head["market"].as_str(), head["side"].as_str(), head["limit"].as_i64()), (Some(MID), Some("up"), Some(58)));
        assert_eq!((head["start"].as_i64(), head["moment"].as_i64()), (Some(start()), Some(start() - 300 * 60_000)));
        let pushed = of("book", "ws0");
        assert_eq!(pushed["asks"], json!([["0.55", "30"]]));
        assert_eq!(pushed["bids"], json!([["0.4", "5"]]));
        assert_eq!(pushed["ver"], json!(7));
        assert_eq!(pushed["ts"], offer["updateTimestampMs"]);
        assert_eq!(of("seen", "ws1")["ver"], json!(7));
        assert_eq!(of("seen", "ws2")["old"], json!(true));
        let stamped = |e: &str, ts: i64| lines.iter().find(|l| l["e"] == e && l["src"] == "rest" && l["ts"] == json!(ts)).cloned().unwrap();
        let read = stamped("seen", 123);
        assert!(read["asked"].as_i64().unwrap() <= read["t"].as_i64().unwrap(), "{read}");
        assert_eq!(stamped("seen", 456)["old"], json!(true));
        let changed = stamped("book", ts + 456);
        assert!(changed["asks"] == json!([]) && changed["bids"] == json!([["0.4", "5"]]), "{changed}");
        let order = of("order", "");
        assert_eq!(order["hash"], json!(r.order(0).s("hash")));
        // (at the makers' moment an offer of 20 and more is swept: the order asks for the whole 50 of the window)
        assert!(order["shares"] == json!(50.0) && order["limit"] == json!(0.58) && order["seen_wall"].is_i64(), "{order}");
        let answer = of("answer", "");
        assert!(answer["state"] == json!("open") && answer["id"].is_string() && answer["sent_wall"].is_i64(), "{answer}");
        // its fill as Predict states it, written once; a price saved on the console: the window's line again
        let o = r.order(0);
        let (key, hash) = (slug_of(start()), o.s("hash"));
        let row: Obj = serde_json::from_value(json!({"id": o.s("id"), "status": "OPEN", "amount": (50 * WEI).to_string(),
            "amountFilled": (30 * WEI).to_string(), "averagePrice": "0.55"}))
        .unwrap();
        crate::taker::orders::take_fills(&mut r.me.borrow_mut(), &key, &hash, &row);
        crate::taker::orders::take_fills(&mut r.me.borrow_mut(), &key, &hash, &row);
        {
            let mut t = r.me.borrow_mut();
            let mut settings = t.settings.clone();
            for (key, cents) in settings.cents.iter_mut() {
                if key == "gold_shut" {
                    *cents = 61;
                }
            }
            t.configure(settings.clone());
            t.configure(settings); // (saved again with nothing changed: no line more)
        }
        assert!(rec.flush(5.0));
        let lines = crate::replay::read(&file);
        let statuses: Vec<&Value> = lines.iter().filter(|l| l["e"] == "status").collect();
        assert_eq!(statuses.len(), 1, "{statuses:?}");
        // (the record's own word of a price is not taken: what the fills cost is in the match events — a line of its own)
        assert!(statuses[0]["status"] == json!("OPEN") && statuses[0]["filled"] == json!(30.0) && statuses[0].get("avg").is_none());
        let heads: Vec<i64> = lines.iter().filter(|l| l["e"] == "window").map(|l| l["limit"].as_i64().unwrap()).collect();
        assert_eq!(heads, [58, 61]);
        // the self-check says it is on, and how much it took this run — and what did not get to the disk: a line that could
        // not be written (its file's name is a folder's), lines dropped with the writer behind
        let text = control::self_check(&r.me).await;
        assert!(text.contains(&format!("✅ 盘口录制：开，这次运行已录 {} 行；留 14 天", rec.lines.get())), "{text}");
        std::fs::create_dir(rec.dir.join("blocked.jsonl")).unwrap();
        rec.window("no-market", "blocked", serde_json::Map::new());
        assert!(rec.flush(5.0));
        rec.lost.set(5);
        let text = control::self_check(&r.me).await;
        assert!(text.contains(&format!("⚠️ 盘口录制：开，这次运行已录 {} 行，另有 6 行没录上", rec.lines.get() - 1)), "{text}");
    });
}

#[test]
fn a_fill_and_a_withdrawal_are_recorded_and_a_window_over_is_recorded_no_more() {
    run(async {
        let (r, dir) = recording_rig("record-follow", &[]);
        r.found().await;
        {
            let t = r.me.borrow();
            t.track.get(&slug_of(start())).unwrap().borrow_mut().open_ms = t.now();
        }
        // an order filled in part as it lands: read FILL_READ_MS on, its rest withdrawn
        r.api.fill_on_create.set(30.0);
        r.push(MID, book(&[("0.55", "100")], &[]));
        r.sends().await;
        r.advance(taker::FILL_READ_MS);
        orders::follow(&r.me).await;
        assert_eq!((r.order(0).f("filled"), r.order(0).state()), (30.0, "cancelling"));
        // what the fills cost — Predict's match events, read once the fill is seen (the sellers had asked 55¢): a line of its own
        r.api.exec_price.set(55 * WEI / 100);
        orders::executions(&r.me).await;
        let rec = r.me.borrow().recorder.clone().unwrap();
        assert!(rec.flush(5.0));
        let file = dir.join("books").join(format!("{}.jsonl", slug_of(start())));
        let lines = crate::replay::read(&file);
        let of = |e: &str| lines.iter().filter(|l| l["e"] == e).cloned().collect::<Vec<Value>>();
        let (statuses, cancels, prices) = (of("status"), of("cancel"), of("price"));
        assert_eq!((statuses.len(), cancels.len(), prices.len()), (1, 1, 1), "{lines:?}");
        let hash = json!(r.order(0).s("hash"));
        assert!(statuses[0]["hash"] == hash && statuses[0]["filled"] == json!(30.0), "{}", statuses[0]);
        assert!(cancels[0]["hash"] == hash && cancels[0]["id"] == json!("id1"), "{}", cancels[0]);
        assert!(statuses[0]["t"].as_i64() <= cancels[0]["t"].as_i64(), "the fill read, then the withdrawal");
        assert!(prices[0]["hash"] == hash && prices[0]["filled"] == json!(30.0) && prices[0]["avg"] == json!(0.55), "{}", prices[0]);
        assert!((prices[0]["fee"].as_f64().unwrap() - 30.0 * 0.02 * 0.45 / 0.55).abs() < 1e-9, "{}", prices[0]);
        assert!(cancels[0]["t"].as_i64() <= prices[0]["t"].as_i64(), "the price read after the fill was seen");
        let text = crate::replay::timeline(&lines, &crate::replay::Opts { all: true, ..Default::default() });
        assert!(text.contains("我们  订单状态：") && text.contains("成交 30 份") && text.contains("我们  撤单：第 1 次请求"), "{text}");
        assert!(text.contains("我们  成交价：均价 55¢ × 30 份，手续费 0.490909 份（Predict 的成交记录）"), "{text}");
        // (a price not stated yet writes no line: the line is Predict's word, never the limit's)
        assert_eq!(text.matches("成交价").count(), 1, "{text}");
        // 15 seconds to its start the window is followed no more: what still comes of its market is not written down
        r.clock.set(start() - taker::STOP_MS + 1);
        {
            let mut t = r.me.borrow_mut();
            let now = t.now();
            t.plan(now);
        }
        assert!(r.me.borrow().track.get(&slug_of(start())).is_none());
        let before = rec.lines.get();
        r.stream.take_from(0, MID, &book(&[("0.50", "9")], &[]));
        assert_eq!(rec.lines.get(), before, "a window over: its market's books recorded no more");
    });
    // the other two ways an order's rest is withdrawn: everything at a pause; an order answered as the service stops
    let cancels = |name: &str, stop: bool| {
        run(async move {
            let (r, dir) = recording_rig(name, &[]);
            r.found().await;
            {
                let t = r.me.borrow();
                t.track.get(&slug_of(start())).unwrap().borrow_mut().open_ms = t.now();
            }
            if stop {
                r.api.create_delay.set(0.02);
            }
            r.push(MID, book(&[("0.55", "100")], &[]));
            if stop {
                r.me.borrow().stop.set();
            }
            r.sends().await;
            if !stop {
                control::control(&r.me, "pause", "test").await;
            }
            assert_eq!(*r.api.removed.borrow(), vec!["id1".to_string()]);
            assert!(r.me.borrow().recorder.as_ref().unwrap().flush(5.0));
            let lines = crate::replay::read(&dir.join("books").join(format!("{}.jsonl", slug_of(start()))));
            let cancels: Vec<Value> = lines.into_iter().filter(|l| l["e"] == "cancel").collect();
            assert_eq!(cancels.len(), 1, "{name}: {cancels:?}");
            assert!(cancels[0]["id"] == json!("id1") && cancels[0]["removes"] == json!(1), "{name}: {}", cancels[0]);
        });
    };
    cancels("record-pause", false);
    cancels("record-stop", true);
}

#[test]
fn a_writer_that_cannot_keep_up_loses_lines_and_holds_nothing_up() {
    use std::io::Read;
    use std::os::unix::fs::OpenOptionsExt;
    use std::time::{Duration, Instant};
    let (dir, _) = store_at("record-stuck");
    let books = dir.join("books");
    std::fs::create_dir_all(&books).unwrap();
    let pipe = books.join("stuck.jsonl");
    // (opened for writing it waits for a reader: a disk that hangs)
    let name = std::ffi::CString::new(pipe.to_string_lossy().as_bytes()).unwrap();
    assert_eq!(unsafe { libc::mkfifo(name.as_ptr(), 0o600) }, 0);
    let rec = crate::record::Recorder::open_with(&books, 14, crate::record::CAP_BYTES, 3).unwrap();
    let mut head = serde_json::Map::new();
    head.insert("name".into(), json!("x"));
    rec.window("900", "stuck", head);
    let until = Instant::now() + Duration::from_secs(5);
    while rec.pending() > 0 && Instant::now() < until {
        std::thread::sleep(Duration::from_millis(5)); // (the first line in the writer's hands: it waits on the disk from here on)
    }
    let began = Instant::now();
    for i in 0..10 {
        rec.seen("900", &crate::record::Sight { src: "ws0", seen: 1_000 + i, stamp: 0, version: Some(i), asked: None }, false);
    }
    // three wait for the writer: the rest are dropped, and counted
    assert_eq!((rec.lines.get(), rec.lost.get(), rec.pending()), (4, 7, 3));
    assert!(!rec.flush(0.2));
    assert!(began.elapsed().as_secs_f64() < 2.0, "nothing waited for the writer");
    // the disk answers again: what waited is written, and the recording goes on
    let mut reader = std::fs::OpenOptions::new().read(true).custom_flags(libc::O_NONBLOCK).open(&pipe).unwrap();
    let (mut got, mut buf) = (Vec::new(), [0u8; 65536]);
    let lines_in = |got: &[u8]| got.iter().filter(|b| **b == b'\n').count();
    let until = Instant::now() + Duration::from_secs(5);
    while lines_in(&got) < 4 && Instant::now() < until {
        if let Ok(n) = reader.read(&mut buf) {
            got.extend_from_slice(&buf[..n]);
        }
        std::thread::sleep(Duration::from_millis(10));
    }
    assert_eq!(lines_in(&got), 4);
    let first: Value = serde_json::from_slice(got.split(|b| *b == b'\n').next().unwrap()).unwrap();
    assert_eq!(first["e"], json!("window"));
    assert!(rec.flush(5.0));
    assert_eq!((rec.pending(), rec.failed()), (0, 0));
}

#[test]
fn lines_that_cannot_be_written_are_counted_and_the_recording_goes_on() {
    use std::os::unix::fs::FileTypeExt;
    let (dir, _) = store_at("record-failed");
    let books = dir.join("books");
    std::fs::create_dir_all(books.join("folder.jsonl")).unwrap(); // (a file that cannot be opened: its name is a folder's)
    let full = std::fs::metadata("/dev/full").is_ok_and(|m| m.file_type().is_char_device());
    if full {
        std::os::unix::fs::symlink("/dev/full", books.join("full.jsonl")).unwrap(); // (opens, and takes nothing: a full disk)
    }
    let rec = crate::record::Recorder::open(&books, 14, crate::record::CAP_BYTES).unwrap();
    let head = |name: &str| {
        let mut head = serde_json::Map::new();
        head.insert("name".into(), json!(name));
        head
    };
    let sight = crate::record::Sight { src: "ws0", seen: 1_000, stamp: 0, version: Some(7), asked: None };
    rec.window("1", "folder", head("a"));
    if full {
        rec.window("2", "full", head("b"));
        rec.seen("2", &sight, false);
    }
    rec.window("3", "fine", head("c"));
    rec.seen("3", &sight, false);
    assert!(rec.flush(5.0));
    assert_eq!((rec.lines.get(), rec.failed(), rec.lost.get()), if full { (5, 3, 0) } else { (3, 1, 0) });
    let events = || {
        let lines = crate::replay::read(&books.join("fine.jsonl"));
        lines.iter().map(|l| l["e"].as_str().unwrap_or("").to_string()).collect::<Vec<_>>()
    };
    assert_eq!(events(), ["window", "seen"]);
    // a restart: a recording is written on, never over
    drop(rec);
    let again = crate::record::Recorder::open(&books, 14, crate::record::CAP_BYTES).unwrap();
    again.window("3", "fine", head("c"));
    assert!(again.flush(5.0));
    assert_eq!(events(), ["window", "seen", "window"]);
}

#[test]
fn recording_is_off_when_asked_or_with_a_state_in_memory_and_old_recordings_go() {
    run(async {
        assert!(rig(start(), &[]).me.borrow().recorder.is_none(), "a state in memory: nothing to record beside");
        let (dir, path) = store_at("record-off");
        let r = rig_with(start(), Store::open(&path).unwrap(), FakePredict::new(), &[("RULE_RECORD", "off")]);
        assert!(r.me.borrow().recorder.is_none() && r.stream.recorder.borrow().is_none());
        assert!(!dir.join("books").exists());
        // the self-check: off said, nothing of it for a state in memory, and "on" before the first book
        assert!(control::self_check(&r.me).await.contains("⚠️ 盘口录制：关（RULE_RECORD=off）"));
        assert!(!control::self_check(&rig(start(), &[]).me).await.contains("盘口录制"));
        let (on, _) = recording_rig("record-idle", &[]);
        let text = control::self_check(&on.me).await;
        assert!(text.contains("✅ 盘口录制：开，还没有盘口进来"), "{text}");
        // a folder that cannot be had (a file in its place): said, and the service runs without it
        let (dir, path) = store_at("record-blocked");
        std::fs::create_dir_all(&dir).unwrap();
        std::fs::write(dir.join("books"), b"x").unwrap();
        let blocked = rig_with(start(), Store::open(&path).unwrap(), FakePredict::new(), &[]);
        assert!(blocked.me.borrow().recorder.is_none());
        let text = control::self_check(&blocked.me).await;
        assert!(text.contains("⚠️ 盘口录制：文件夹打不开"), "{text}");
        assert!(Config::from_env(&env_of(&[("RULE_RECORD", "maybe")])).is_err());
        assert!(Config::from_env(&env_of(&[("RULE_RECORD_DAYS", "0")])).is_err());
        assert_eq!(Config::from_env(&env_of(&[])).map(|c| (c.record, c.record_days)), Ok((true, 14)));
    });
    // the days kept, then the size: the oldest first, never one being written
    let (dir, _) = store_at("record-tidy");
    std::fs::create_dir_all(&dir).unwrap();
    let day = std::time::Duration::from_secs(86_400);
    let make = |name: &str, age_days: u32, bytes: usize| {
        let path = dir.join(name);
        std::fs::write(&path, vec![b'x'; bytes]).unwrap();
        let file = std::fs::OpenOptions::new().write(true).open(&path).unwrap();
        file.set_modified(std::time::SystemTime::now() - day * age_days - std::time::Duration::from_secs(60)).unwrap();
    };
    make("old.jsonl", 15, 10);
    make("old-busy.jsonl", 15, 10);
    make("a.jsonl", 3, 400);
    make("b.jsonl", 2, 400);
    make("c.jsonl", 1, 400);
    make("notes.txt", 30, 10);
    let names = |dir: &std::path::Path| {
        let mut n: Vec<String> = std::fs::read_dir(dir).unwrap().map(|e| e.unwrap().file_name().to_string_lossy().to_string()).collect();
        n.sort();
        n
    };
    crate::record::tidy(&dir, 14, 10_000, &["old-busy".to_string()]);
    assert_eq!(names(&dir), ["a.jsonl", "b.jsonl", "c.jsonl", "notes.txt", "old-busy.jsonl"]);
    crate::record::tidy(&dir, 14, 900, &["old-busy".to_string()]);
    assert_eq!(names(&dir), ["b.jsonl", "c.jsonl", "notes.txt", "old-busy.jsonl"], "over the size: the oldest goes");
}

#[test]
fn replay_lists_the_recordings_and_prints_a_window_from_its_file() {
    // a recording as the service wrote it (a push with an offer, the order on it), then the command over its folder
    let dir = run(async {
        let (r, dir) = recording_rig("replay", &[]);
        r.found().await;
        {
            let t = r.me.borrow();
            t.track.get(&slug_of(start())).unwrap().borrow_mut().open_ms = t.now();
        }
        r.push(MID, book(&[("0.55", "30")], &[]));
        r.sends().await;
        crate::sync::sleep(0.01).await;
        assert!(r.me.borrow().recorder.as_ref().unwrap().flush(5.0));
        dir
    });
    let books = dir.join("books");
    let words = |w: &[&str]| w.iter().map(|x| x.to_string()).collect::<Vec<String>>();
    let (code, list) = crate::replay::run(Some(&books), &[]);
    assert!(code == 0 && list.contains(&slug_of(start())) && list.contains("黄金休市 4 档"), "{list}");
    // by its slug: the window's line, the offer as the push brought it, our order and its answer
    let (code, text) = crate::replay::run(Some(&books), &words(&[&slug_of(start()), "--all"]));
    assert_eq!(code, 0, "{text}");
    assert!(text.contains("黄金休市 4 档 买涨 ≤58¢") && text.contains("推送1 盘口 ") && text.contains("卖 55¢×30｜共 30 份"), "{text}");
    assert!(text.contains("我们  发单：50 份 ≤58¢") && text.contains("我们  应答：已接受"), "{text}");
    // its raw lines: as the file has them
    let (code, lines) = crate::replay::run(Some(&books), &words(&[&slug_of(start()), "--all", "--raw"]));
    let file = std::fs::read_to_string(books.join(format!("{}.jsonl", slug_of(start())))).unwrap();
    assert!(code == 0 && lines == file && lines.lines().count() >= 4, "{lines}");
    // what it does not know, said; no folder (a state in memory), said
    assert_eq!(crate::replay::run(Some(&books), &words(&["03:33"])).0, 1);
    assert_eq!(crate::replay::run(Some(&books), &words(&[&slug_of(start()), "--at", "soon"])).0, 2);
    assert_eq!(crate::replay::run(None, &[]).0, 1);
    assert!(crate::replay::run(Some(&dir.join("none")), &[]).1.contains("还没有录制"));
    // a line cut short in the middle of a character (a disk that was full), the next written onto its end: those two are
    // left out, the lines around them read all the same
    let torn = books.join("torn.jsonl");
    let cut = "{\"e\":\"book\",\"t\":2,\"name\":\"黄".as_bytes();
    let mut bytes = "{\"e\":\"window\",\"t\":1,\"name\":\"黄金\"}\n".as_bytes().to_vec();
    bytes.extend_from_slice(&cut[..cut.len() - 1]);
    bytes.extend_from_slice(b"{\"e\":\"seen\",\"t\":3}\n{\"e\":\"seen\",\"t\":4}\n");
    std::fs::write(&torn, bytes).unwrap();
    assert_eq!(crate::replay::read(&torn).iter().map(|l| l["t"].as_i64().unwrap_or(0)).collect::<Vec<_>>(), [1, 4]);
    // (read line by line for the timeline, whole with the text for --raw: the same lines)
    assert_eq!(crate::replay::read_text(&torn).into_iter().map(|(_, v)| v).collect::<Vec<_>>(), crate::replay::read(&torn));
    // (the listing reads a recording's first line whatever follows it — and with a byte in it that is no character)
    std::fs::write(books.join("bad.jsonl"), b"{\"e\":\"window\",\"t\":1,\"name\":\"\xff\xe9\x87\x91\"}\n").unwrap();
    let listed = crate::replay::recordings(&books);
    let name_of = |stem: &str| listed.iter().find(|f| f.stem == stem).map(|f| f.head["name"].clone());
    assert_eq!((name_of("torn"), name_of("bad")), (Some(json!("黄金")), Some(json!("\u{fffd}金"))));
    // the command line, as rt.sh calls it: the settings file's own word wherever it stands, everything after ``replay`` is
    // replay's to read — a time, a switch of its own, even another command's name — and before it nothing is
    use crate::{Asked, Cli, read_args, replay_command};
    let args = |w: &[&str]| read_args(words(w));
    let cli = |command: &str, env_file: Option<&str>, w: &[&str]| {
        Asked::Go(Cli { command: command.into(), env_file: env_file.map(str::to_string), probe: true, from_stdin: false, words: words(w) })
    };
    assert_eq!(args(&["replay", "--env", "/etc/rt.env", "12-04", "06:45", "黄金", "--at", "01:45:08", "--raw"]),
        cli("replay", Some("/etc/rt.env"), &["12-04", "06:45", "黄金", "--at", "01:45:08", "--raw"]));
    assert_eq!(args(&["--env=x.env", "replay", "06:45", "--all", "run", "--stdin", "-h"]),
        cli("replay", Some("x.env"), &["06:45", "--all", "run", "--stdin", "-h"]));
    assert_eq!(args(&["replay"]), cli("replay", None, &[]));
    assert_eq!(args(&[]), cli("run", None, &[]));
    assert_eq!(args(&["check", "--env", "a", "--no-order-probe"]),
        Asked::Go(Cli { command: "check".into(), env_file: Some("a".into()), probe: false, from_stdin: false, words: vec![] }));
    assert_eq!(args(&["key", "--stdin"]),
        Asked::Go(Cli { command: "key".into(), env_file: None, probe: true, from_stdin: true, words: vec![] }));
    assert_eq!(args(&["06:45", "replay"]), Asked::Unknown("06:45".into()));
    assert_eq!(args(&["--all"]), Asked::Unknown("--all".into()));
    assert_eq!((args(&["run", "-h"]), args(&["--version"])), (Asked::Help, Asked::Version));
    // the recordings it reads: beside the state database the settings name
    let state = dir.join("t.sqlite3").to_string_lossy().to_string();
    let (code, text) = replay_command(&env_of(&[("STATE_DB", &state)]), &words(&[&slug_of(start()), "--all"]));
    assert!(code == 0 && text.contains("我们  发单：50 份 ≤58¢"), "{text}");
    assert_eq!(replay_command(&env_of(&[("STATE_DB", ":memory:")]), &[]).0, 1);
    // the listing: the newest window first
    let mut head = crate::replay::read(&books.join(format!("{}.jsonl", slug_of(start()))))[0].clone();
    head["start"] = json!(start() - 86_400_000);
    std::fs::write(books.join("a-day-before.jsonl"), format!("{head}\n")).unwrap();
    let (_, list) = crate::replay::run(Some(&books), &[]);
    assert!(list.find(&slug_of(start())).unwrap() < list.find("a-day-before").unwrap(), "{list}");
}

#[test]
fn for_a_chat_the_recordings_are_named_by_a_command_to_tap_and_nothing_too_long_is_sent() {
    use crate::replay::{CHAT_CHARS, CHAT_MAX_BYTES, Opts, listing, recordings, run_as, run_chat, tapped, timeline};
    let v = crate::parity::vectors("replay.json");
    let books = store_at("replay-chat").0.join("books");
    std::fs::create_dir_all(&books).unwrap();
    let write = |stem: &str, lines: &[Value]| {
        let path = books.join(format!("{stem}.jsonl"));
        std::fs::write(&path, lines.iter().map(|l| format!("{l}\n")).collect::<String>()).unwrap();
        path
    };
    // (the recording of a window that starts ``days`` days after, its lines as they are)
    let later = |lines: &[Value], days: i64| -> Vec<Value> {
        let mut out = lines.to_vec();
        out[0]["start"] = json!(out[0]["start"].as_i64().unwrap() + days * 86_400_000);
        out
    };
    let set = |name: &str| v["sets"][name].as_array().unwrap().clone();
    let (up, pre, long) = (set("up"), set("pre"), set("long"));
    let words = |w: &[&str]| w.iter().map(|x| x.to_string()).collect::<Vec<String>>();
    let chat = Opts { chat: true, ..Default::default() };
    let dir = Some(books.as_path());
    write("xau-updown-15m-1796337900", &up);
    write("xau-updown-15m-1796680800", &pre);
    // the listing: each recording by the command that plays it — tapped, that window's timeline
    let listed = run_chat(dir, &[]);
    assert_eq!(listed, listing(&recordings(&books), true));
    assert!(listed.starts_with("录制的场次（最新的在前）：点一场右边的命令看它的回放"), "{listed}");
    assert!(listed.contains("\n  12-08 06:00  黄金休市 1 档  "), "{listed}");
    assert!(
        listed.contains(" KB  /replay_1208_0600_gold\n  12-04 06:45  黄金休市 4 档  ") && !listed.contains("xau-updown"),
        "{listed}"
    );
    let tap: Vec<String> = tapped("/replay_1208_0600_gold").split_whitespace().map(str::to_string).collect();
    assert_eq!(run_chat(dir, &tap), timeline(&pre, &chat));
    assert!(run_chat(dir, &words(&["12-08", "06:00"])).contains("预发第 1–5 张（5 张，每张 60 份 ≤65¢）：都没碰到卖单"));
    let around = words(&["12-04", "06:45", "黄金", "--at", "02:35:00"]);
    assert_eq!(run_chat(dir, &around), crate::replay::run(dir, &around).1);
    assert!(run_chat(dir, &around).contains("卖 64¢×4.12"));
    // neither all of a recording nor its raw lines: said, with where they are had — the command line prints them
    let no = "聊天里不发 --all / --raw（太长）：在 Cloud Shell 里用 bash deploy/gcp/rt.sh replay 场次 --all\n";
    for asked in [&["06:45", "--all"][..], &["--raw", "06:45"], &["--all"], &["--raw"]] {
        assert_eq!(run_as(dir, &words(asked), true), (2, no.to_string()), "{asked:?}");
        assert_eq!(run_chat(dir, &words(asked)), no, "{asked:?}");
    }
    assert_eq!(
        (crate::replay::run(dir, &words(&["06:45", "--all"])).0, crate::replay::run(dir, &words(&["06:45", "--raw"])).0),
        (0, 0)
    );
    assert_eq!(run_as(dir, &words(&["06:45", "--at", "soon", "--all"]), true).0, 2);
    // what it does not know, and no folder (a state in memory): said as on the command line
    assert_eq!(run_chat(dir, &words(&["白银"])), crate::replay::run(dir, &words(&["白银"])).1);
    assert!(run_chat(dir, &words(&["白银"])).contains("不认识“白银”"));
    assert_eq!(run_chat(None, &[]), "这份设置的记录库在内存里，没有录制\n");
    assert_eq!(run_chat(Some(&books.join("none")), &[]), "还没有录制（RULE_RECORD=on 时，服务找到市场后开始录）\n");
    // a timeline cut at MAX_LINES: what to do about the rest, in a chat's words
    write("long", &later(&long, 1));
    assert!(
        crate::replay::run(dir, &words(&["12-05", "06:45"])).1.ends_with("……还有 20 行（加 --all 看全部，--raw 导出原始记录）\n")
    );
    assert!(run_chat(dir, &words(&["12-05", "06:45"])).ends_with(
        "……还有 20 行（加 --at 时:分:秒 看后面那一段；全部在 Cloud Shell 里看：bash deploy/gcp/rt.sh replay 场次 --all）\n"
    ));
    // one longer than a chat takes (CHAT_CHARS): whole lines up to that, and how many were left out
    let mut wide = long.clone();
    for (i, line) in wide.iter_mut().skip(1).enumerate() {
        line["asks"] = Value::Array((0..12).map(|n| json!([format!("0.{}", 50 + n), (1000 + i).to_string()])).collect());
    }
    write("wide", &later(&wide, 2));
    let chars = |s: &str| s.chars().count();
    let whole = run_as(dir, &words(&["12-06", "06:45"]), true).1;
    assert!(chars(&whole) > CHAT_CHARS + 5_000);
    let sent = run_chat(dir, &words(&["12-06", "06:45"]));
    let (kept, note) = sent.rsplit_once("……太长，后面 ").unwrap();
    assert!(whole.starts_with(kept) && kept.ends_with('\n'), "{note}");
    assert!(chars(kept) <= CHAT_CHARS);
    let next = whole[kept.len()..].split('\n').next().unwrap();
    assert!(chars(kept) + chars(next) + 1 > CHAT_CHARS, "as much as fits: not a line more would");
    let left = whole.matches('\n').count() - kept.matches('\n').count();
    assert_eq!(
        note,
        format!("{left} 行没发（加 --at 时:分:秒 看后面那一段；全部在 Cloud Shell 里看：bash deploy/gcp/rt.sh replay）\n")
    );
    // a recording too large to read beside the orders (CHAT_MAX_BYTES): left to the command line — one byte less is read
    let big = write("big", &later(&up, 3));
    let sized = |bytes: u64| std::fs::OpenOptions::new().write(true).open(&big).unwrap().set_len(bytes).unwrap();
    sized(CHAT_MAX_BYTES + 1);
    let refused = "这一场的录制有 64 MB，太大，不在聊天里读：在 Cloud Shell 里看（bash deploy/gcp/rt.sh replay big）\n";
    assert_eq!(run_as(dir, &words(&["12-07", "06:45"]), true), (1, refused.to_string()));
    assert_eq!(run_chat(dir, &words(&["big"])), refused);
    assert!(run_chat(dir, &[]).contains(" KB  /replay_1207_0645_gold\n"));
    let head = timeline(&up, &chat).lines().next().unwrap().replace("12-04 06:45", "12-07 06:45");
    let (code, text) = run_as(dir, &words(&["12-07", "06:45"]), false);
    assert_eq!((code, text.lines().next().unwrap()), (0, head.as_str()), "the command line reads it");
    sized(CHAT_MAX_BYTES);
    let (code, text) = run_as(dir, &words(&["12-07", "06:45"]), true);
    assert_eq!((code, text.lines().next().unwrap()), (0, head.as_str()));
    std::fs::remove_file(&big).unwrap();
}

#[test]
fn the_bot_s_replay_lists_the_recordings_and_plays_the_one_tapped() {
    run(async {
        let (r, dir) = recording_rig("replay-bot", &[]);
        r.found().await;
        {
            let t = r.me.borrow();
            t.track.get(&slug_of(start())).unwrap().borrow_mut().open_ms = t.now();
        }
        r.push(MID, book(&[("0.55", "30")], &[]));
        r.sends().await;
        crate::sync::sleep(0.01).await;
        assert!(r.me.borrow().recorder.as_ref().unwrap().flush(5.0));
        let books = dir.join("books");
        let words = |w: &[&str]| w.iter().map(|x| x.to_string()).collect::<Vec<String>>();
        let chat = |w: &[&str]| crate::replay::run_chat(Some(&books), &words(w));
        let listed = control::command(&r.me, "/replay", "").await;
        assert_eq!(listed, chat(&[]));
        let tap = crate::replay::tap_of(&crate::replay::read(&books.join(format!("{}.jsonl", slug_of(start()))))[0]);
        assert_eq!(tap, "/replay_1119_0600_gold");
        assert!(listed.contains(&format!(" KB  {tap}\n")), "{listed}");
        let played = control::command(&r.me, &tap, "").await;
        assert_eq!(played, chat(&[&slug_of(start())]));
        let head = "黄金休市 4 档 买涨 ≤58¢｜对手挂单时刻 11-19 01:00:00｜开场 11-19 06:00\n这一段 00:59:50.000–01:02:00.000（北京时间）";
        assert!(played.contains(head), "{played}");
        // with words of its own, as the command line takes them; --all is the command line's alone
        let around = control::command(&r.me, "/replay", "11-19  06:00 --at 01:00:02").await;
        assert_eq!(around, chat(&["11-19", "06:00", "--at", "01:00:02"]));
        assert!(around.contains("\n这一段 00:59:52.000–01:02:02.000（北京时间）"), "{around}");
        let all = control::command(&r.me, "/replay", &format!("{} --all", slug_of(start()))).await;
        assert!(all.contains("聊天里不发 --all / --raw"), "{all}");
        assert!(control::command(&r.me, "/replay_0102_0304_gold", "").await.contains("没有这一场的录制"));
        assert!(control::command(&r.me, "/nonsense", "").await.contains("｜/review 复盘｜/replay 回放｜/peers 和别的账户对比｜/id"));
        // a recording the replay chokes on (sizes no book has: their sum is past what a number here holds): said, and the
        // service none the worse — it is worked out on a thread of its own, whose fall is its own
        let mut boom = crate::replay::read(&books.join(format!("{}.jsonl", slug_of(start()))))[0].clone();
        boom["start"] = json!(start() + 900_000);
        let vast = "79228162514264337593543950335";
        let line = json!({"e": "book", "t": boom["moment"], "src": "ws0", "ts": boom["moment"], "bids": [], "asks": [["0.5", vast], ["0.51", vast]]});
        std::fs::write(books.join("boom.jsonl"), format!("{boom}\n{line}\n")).unwrap();
        let said = control::command(&r.me, "/replay_1119_0615_gold", "").await;
        assert_eq!(said, "回放没做成（内部出错）：在 Cloud Shell 里试 bash deploy/gcp/rt.sh replay");
        assert_eq!(control::command(&r.me, &tap, "").await, played);
        assert!(control::command(&r.me, "/status", "").await.contains("规则吃单"));
        // recording off (RULE_RECORD): what was recorded before is still played; a state in memory has none
        let path = dir.join("t.sqlite3").to_string_lossy().to_string();
        let off = rig_with(start() - 3_600_000, Store::open(&path).unwrap(), FakePredict::new(), &[("RULE_RECORD", "off")]);
        assert!(off.me.borrow().recorder.is_none());
        assert_eq!(control::command(&off.me, &tap, "").await, played);
        let bare = rig(start() - 3_600_000, &[]);
        assert_eq!(control::command(&bare.me, "/replay", "").await, "这份设置的记录库在内存里，没有录制\n");
    });
}

#[test]
fn the_bot_s_replay_waits_out_the_race_seconds() {
    run(async {
        // the makers' moment (5 minutes before the start): a recording is not read beside an order on its way
        let r = rig(start() - 300_000, &[("RULE_LEAD_MINUTES", "5")]);
        r.found().await;
        assert!(r.me.borrow().quiet_ms(start() - 300_000) > 0);
        let me = r.me.clone();
        let asked = tokio::task::spawn_local(async move { control::command(&me, "/replay", "").await });
        // a recording asked meanwhile, and another: one is read at a time (the listing beside it, never kept from it)
        let me = r.me.clone();
        let one = tokio::task::spawn_local(async move { control::command(&me, "/replay", "11-19 06:00").await });
        crate::sync::sleep(0.3).await;
        assert!(!asked.is_finished(), "read in the race's seconds");
        assert!(!one.is_finished(), "read in the race's seconds");
        let busy = "⏳ 上一个回放还在读：等它发出来再发（这次没读）";
        assert_eq!(control::command(&r.me, "/replay_1119_0600_gold", "").await, busy);
        r.advance(taker::QUIET_AFTER_MS + 1_000); // the race's seconds over
        let none = "这份设置的记录库在内存里，没有录制\n";
        for task in [asked, one] {
            assert_eq!(tokio::time::timeout(std::time::Duration::from_secs(2), task).await.unwrap().unwrap(), none);
        }
        // read: the next one is
        assert_eq!(control::command(&r.me, "/replay_1119_0600_gold", "").await, none);
        assert!(!r.me.borrow().replaying);
    });
}

// --- the fills' real prices: Predict's match events ---------------------------------------------------------------------
/// A Telegram that keeps what the taker tells it.
fn notices(r: &Rig) -> (Rc<FakeTelegram>, Rc<crate::telegram::Telegram>) {
    let fake = FakeTelegram::new(|_| Ok(br#"{"ok":true,"result":true}"#.to_vec()));
    let tg = Rc::new(crate::telegram::Telegram::new("111:notices", &[], 42, true, true, "222:x", fake.clone()));
    r.me.borrow_mut().telegram = Some(tg.clone());
    (fake, tg)
}

/// The notices told so far that have ``word`` in them.
async fn told(fake: &FakeTelegram, tg: &crate::telegram::Telegram, word: &str) -> Vec<String> {
    tg.drain(1.0).await;
    let calls = fake.calls.borrow();
    let texts = calls.iter().filter(|(m, _)| m == "sendMessage").map(|(_, b)| b["text"].as_str().unwrap_or("").to_string());
    texts.filter(|t| t.contains(word)).collect()
}

fn match_reads(r: &Rig) -> usize {
    r.api.calls.borrow().iter().filter(|c| c.starts_with("GET /orders/matches")).count()
}

/// An order filled ``shares`` as it lands (the offer at 55¢, the rule's limit 58¢), its fill read.
async fn filled_rig(shares: f64, pairs: &[(&str, &str)]) -> (Rig, Rc<FakeTelegram>, Rc<crate::telegram::Telegram>) {
    let r = rig(start() - 3_600_000, pairs);
    let (fake, tg) = notices(&r);
    r.found().await;
    r.api.fill_on_create.set(shares);
    r.push(MID, book(&[("0.55", "100")], &[]));
    r.sends().await;
    r.advance(taker::FILL_READ_MS);
    orders::follow(&r.me).await;
    (r, fake, tg)
}

#[test]
fn a_fill_is_booked_and_told_at_the_price_it_was_executed_at() {
    run(async {
        let (r, fake, tg) = filled_rig(30.0, &[]).await;
        r.api.exec_price.set(55 * WEI / 100); // the sellers asked 55¢: the order's 58¢ is only its limit
        // the fill is seen, its price not yet: nothing told, and booked at the limit meanwhile
        let o = r.order(0);
        assert_eq!((o.f("filled"), o.is_true("avg_stated"), crate::rules::order_avg(&o), o.i("exec_ms")), (30.0, false, 0.58, r.clock.get()));
        assert!(told(&fake, &tg, "成交").await.is_empty());
        assert_eq!(match_reads(&r), 0);
        orders::executions(&r.me).await;
        let o = r.order(0);
        assert_eq!(r.api.calls.borrow().last().unwrap(), &format!("GET /orders/matches?first=150&orderHashes={}", o.s("hash")));
        assert_eq!((o.f("avg"), o.is_true("avg_stated"), o.i("exec_ms"), o.i("exec_tries")), (0.55, true, 0, 1));
        let fee = 30.0 * 0.02 * 0.45 / 0.55; // (2% of min(p, 1 − p) a share, taken in shares)
        assert!((o.f("fee") - fee).abs() < 1e-9 && !o.has("exec_error") && o.f("told") == 30.0 && !o.has("told_cost"), "{o:?}");
        let fills = told(&fake, &tg, "成交").await;
        assert_eq!(fills.len(), 1, "{fills:?}");
        assert!(fills[0].contains("规则吃单成交：") && fills[0].contains("买涨 55.0¢ × 30 份（累计 30/50；黄金休市 4 档 ≤58¢）"), "{}", fills[0]);
        // told once, read once: nothing left to do for it
        orders::executions(&r.me).await;
        assert_eq!((told(&fake, &tg, "成交").await.len(), match_reads(&r)), (1, 1));
        assert!(r.me.borrow().pricing.is_empty() && told(&fake, &tg, "记账更正").await.is_empty());
        {
            let t = r.me.borrow();
            let rec = t.record(&slug_of(start()), Some("on")).unwrap();
            assert!((crate::rules::cost(rec) - 16.5).abs() < 1e-9 && (crate::rules::net(rec) - (30.0 - fee)).abs() < 1e-9);
            assert!((crate::rules::avg_price(rec) - 0.55).abs() < 1e-12);
        }
        // the rest withdrawn, the order final: the money it took is what the fills cost — $16.50, not 30 × 58¢
        r.advance(1_000);
        orders::follow(&r.me).await;
        r.advance(taker::LATE_FILL_MS);
        orders::follow(&r.me).await;
        assert_eq!(r.order(0).state(), "final");
        {
            let t = r.me.borrow();
            assert!((t.usd(None).unwrap() - (1000.0 - 16.5)).abs() < 1e-9, "{:?}", t.usd(None));
            let spent = t.spent_today(t.now(), "on");
            assert!((spent - 16.5).abs() < 1e-9 && (crate::rules::open_cost(t.recs.values()) - 16.5).abs() < 1e-9, "{spent}");
        }
        // settled on Predict's result: the shares kept (the fee as Predict took it) less what they cost
        r.api.markets.borrow_mut().get_mut(MID).unwrap()["outcomes"][0]["status"] = json!("WON");
        r.clock.set(start() + 15 * 60_000 + taker::SETTLE_AFTER_MS);
        orders::settle(&r.me).await;
        let pnl = r.me.borrow().record(&slug_of(start()), Some("on")).unwrap().f("pnl");
        assert!((pnl - (30.0 - fee - 16.5)).abs() < 1e-6, "{pnl}");
        // the self-check: every fill's price is Predict's own
        let text = control::self_check(&r.me).await;
        assert!(text.contains("✅ 记账：1 张有成交的单，成交价都按 Predict 的成交记录核对过"), "{text}");
    });
}

#[test]
fn a_fill_whose_price_is_not_read_yet_is_booked_at_the_limit_and_corrected_when_it_is() {
    run(async {
        let (r, fake, tg) = filled_rig(50.0, &[]).await;
        r.api.match_mode.set("none"); // Predict's match events lag its record of the order
        let seen = r.clock.get();
        orders::executions(&r.me).await;
        let o = r.order(0);
        assert_eq!((match_reads(&r), o.is_true("avg_stated"), o.i("exec_tries"), o.i("exec_ms")), (1, false, 1, seen + taker::EXEC_RETRY_MS));
        assert_eq!(o.s("exec_error"), "Predict 的成交记录里还没有这张单");
        assert_eq!(crate::rules::order_avg(&o), 0.58);
        assert!(told(&fake, &tg, "成交").await.is_empty(), "its price is being read: not told at a price that may be wrong");
        // not asked again before its time; then again, each wait twice the last
        r.advance(taker::EXEC_RETRY_MS - 1);
        orders::executions(&r.me).await;
        assert_eq!(match_reads(&r), 1);
        r.advance(1);
        orders::executions(&r.me).await;
        assert_eq!((match_reads(&r), r.order(0).i("exec_ms")), (2, seen + 3 * taker::EXEC_RETRY_MS));
        assert!(told(&fake, &tg, "成交").await.is_empty());
        // FILL_TELL_MS after the fill was seen and still no price: told at the limit, and said to be
        r.clock.set(seen + taker::FILL_TELL_MS - 1);
        orders::executions(&r.me).await;
        assert!(told(&fake, &tg, "成交").await.is_empty());
        r.clock.set(seen + taker::FILL_TELL_MS);
        orders::executions(&r.me).await;
        let fills = told(&fake, &tg, "成交").await;
        assert_eq!((fills.len(), match_reads(&r)), (1, 3), "{fills:?}");
        assert!(fills[0].contains("买涨 58.0¢ × 50 份（累计 50/50；黄金休市 4 档 ≤58¢；实际成交价还没从 Predict 读全，没读到的部分先按限价记，读到后更正）"), "{}", fills[0]);
        let o = r.order(0);
        assert_eq!((o.f("told"), o.f("told_cost"), o.i("exec_ms")), (50.0, 29.0, seen + 7 * taker::EXEC_RETRY_MS));
        let text = control::self_check(&r.me).await;
        assert!(text.contains("⚠️ 记账：1 张有成交的单，0 张的成交价按 Predict 的成交记录核对过；1 张还没读到（先按限价记：成本只会多算不会少算；接着读——Predict 的成交记录里还没有这张单）"), "{text}");
        // the window settles meanwhile: at the limit, the most it can have cost
        r.advance(1_000);
        orders::follow(&r.me).await;
        assert_eq!(r.order(0).state(), "final");
        r.api.markets.borrow_mut().get_mut(MID).unwrap()["outcomes"][0]["status"] = json!("WON");
        let settle_at = start() + 15 * 60_000 + taker::SETTLE_AFTER_MS;
        r.clock.set(settle_at);
        r.me.borrow_mut().order_mut(&slug_of(start()), &o.s("hash")).unwrap().insert("exec_ms".into(), json!(settle_at + 1));
        orders::settle(&r.me).await;
        let at_limit = 50.0 * (1.0 - 0.02 * 0.42 / 0.58) - 29.0;
        assert!((r.me.borrow().record(&slug_of(start()), Some("on")).unwrap().f("pnl") - at_limit).abs() < 1e-6);
        assert!((r.me.borrow().today_pnl() - at_limit).abs() < 1e-6);
        // the events come — the sellers had asked 53¢: booked at it, the P&L worked out again, one line for the correction
        r.api.match_mode.set("");
        r.api.exec_price.set(53 * WEI / 100);
        r.advance(1);
        orders::executions(&r.me).await;
        let o = r.order(0);
        assert_eq!((o.f("avg"), o.is_true("avg_stated"), o.has("told_cost"), o.has("exec_error")), (0.53, true, false, false));
        let fee = 50.0 * 0.02 * 0.47 / 0.53;
        let pnl = r.me.borrow().record(&slug_of(start()), Some("on")).unwrap().f("pnl");
        assert!((pnl - (50.0 - fee - 26.5)).abs() < 1e-6, "{pnl}");
        let fixes = told(&fake, &tg, "记账更正").await;
        assert_eq!(fixes.len(), 1, "{fixes:?}");
        let gain = crate::util::money(pnl - crate::util::round_to(at_limit, 6));
        assert!(fixes[0].contains("🧾 规则吃单记账更正：1 张单的成交价按 Predict 的成交记录改成了实际成交价（之前按限价记的），成本 $29.00 → $26.50；已结算的盈亏相应改了 "), "{}", fixes[0]);
        assert!(fixes[0].ends_with(&gain) && gain.starts_with("+$2."), "{} / {gain}", fixes[0]);
        assert_eq!(told(&fake, &tg, "成交：").await.len(), 1, "the fill itself is not told again");
        // (the day's P&L — the loss stop's — is the corrected one)
        assert!((r.me.borrow().today_pnl() - pnl).abs() < 1e-9);
        orders::executions(&r.me).await;
        assert!(r.me.borrow().pricing.is_empty() && told(&fake, &tg, "记账更正").await.len() == 1);
    });
}

#[test]
fn events_for_part_of_the_fills_book_the_rest_at_the_limit() {
    run(async {
        let (r, fake, tg) = filled_rig(30.0, &[]).await;
        r.api.match_mode.set("half"); // 15 of the 30 shares in the events so far
        r.api.exec_price.set(55 * WEI / 100);
        orders::executions(&r.me).await;
        let o = r.order(0);
        assert_eq!((o.is_true("avg_stated"), o.f("exec_shares"), o.s("exec_error").as_str()), (false, 15.0, "Predict 的成交记录还没有这张单的全部成交"));
        assert!((o.f("avg") - (15.0 * 0.55 + 15.0 * 0.58) / 30.0).abs() < 1e-12, "{}", o.f("avg"));
        // (no fee taken from events that are not the whole of it: the rate's, at the price booked)
        let kept = crate::rules::net(r.me.borrow().record(&slug_of(start()), Some("on")).unwrap());
        assert!((kept - 30.0 * (1.0 - 0.02 * 0.435 / 0.565)).abs() < 1e-9, "{kept}");
        assert!(told(&fake, &tg, "成交").await.is_empty());
        // the other half comes: the whole at its price
        r.api.match_mode.set("");
        r.advance(taker::EXEC_RETRY_MS);
        orders::executions(&r.me).await;
        let o = r.order(0);
        assert_eq!((o.f("avg"), o.is_true("avg_stated"), o.f("exec_shares")), (0.55, true, 30.0));
        let fills = told(&fake, &tg, "成交").await;
        assert!(fills.len() == 1 && fills[0].contains("买涨 55.0¢ × 30 份（累计 30/50；") && !fills[0].contains("限价记"), "{fills:?}");
        assert!(told(&fake, &tg, "记账更正").await.is_empty(), "nothing was told at another price");
    });
}

#[test]
fn a_read_of_the_match_events_cut_short_asks_about_fewer_orders_and_gives_none_up_for_it() {
    run(async {
        let (r, _fake, _tg) = filled_rig(50.0, &[]).await;
        // a second order of the record's, with fills of its own
        let key = crate::rules::rid(&slug_of(start()), "on");
        let other = format!("0x{}", "ab".repeat(32));
        let mut second = r.order(0);
        second.insert("hash".into(), json!(other));
        {
            let mut t = r.me.borrow_mut();
            let rec = t.recs.get_mut(&key).unwrap();
            rec.get_mut("orders").and_then(Value::as_array_mut).unwrap().push(Value::Object(second));
            t.pricing.insert((key.clone(), other.clone()));
        }
        // Predict's events: more pages than a read follows (each names a next one), none of them these orders'
        *r.api.match_pages.borrow_mut() = (0..crate::predict::MATCH_PAGES + 2)
            .map(|k| json!({"success": true, "cursor": format!("c{k}"), "data": [match_event("0xee", WEI, WEI / 2, 0)]}))
            .collect();
        let named = || {
            let calls = r.api.calls.borrow();
            let last = calls.iter().rev().find(|c| c.starts_with("GET /orders/matches") && !c.contains("&after=")).unwrap();
            last.split("orderHashes=").nth(1).unwrap().split('&').next().unwrap().split(',').count()
        };
        // a day after the fills: a read of both cut short says nothing of either — neither given up, and the next read asks
        // about fewer
        r.clock.set(r.order(0).i("filled_ms") + taker::EXEC_GIVE_UP_MS);
        orders::executions(&r.me).await;
        assert_eq!(named(), 2);
        assert!(!r.order(0).t("exec_gave_up") && !r.order(1).t("exec_gave_up"));
        assert_eq!(r.me.borrow().exec_batch, 1);
        // one asked about alone, cut short still: that is all a read of it holds — given up as any a day on
        r.clock.set(r.order(0).i("exec_ms").max(r.order(1).i("exec_ms")));
        orders::executions(&r.me).await;
        assert_eq!(named(), 1);
        assert_eq!([r.order(0).t("exec_gave_up"), r.order(1).t("exec_gave_up")].iter().filter(|g| **g).count(), 1);
        // a read that holds all of its orders' events: as many asked about as before
        r.api.match_pages.borrow_mut().clear();
        r.advance(taker::EXEC_RETRY_MAX_MS);
        orders::executions(&r.me).await;
        assert_eq!(r.me.borrow().exec_batch, crate::predict::MATCH_HASHES);
    });
}

#[test]
fn a_p_l_worked_out_again_at_the_prices_read_latches_the_loss_stop() {
    run(async {
        // (the day's floor set once the order was bought: set before, it would have kept the order to what it may lose)
        let (r, fake, tg) = filled_rig(50.0, &[]).await;
        r.me.borrow_mut().loss_cap = 5.0;
        // settled before its price was read (a loss at the limit: 50 × 58¢ for nothing), within the day's floor at the
        // limit … and past it at the price — and the fee — Predict's events give
        let key = crate::rules::rid(&slug_of(start()), "on");
        {
            let mut t = r.me.borrow_mut();
            let today = crate::util::day_of(t.now());
            let rec = t.recs.get_mut(&key).unwrap();
            rec.insert("result".into(), json!("down"));
            rec.insert("pnl".into(), json!(-4.9));
            rec.insert("settled_day".into(), json!(today));
        }
        assert!(r.me.borrow().loss_stop_why().is_empty());
        r.api.exec_price.set(58 * WEI / 100);
        r.api.match_fee_bps.set(200);
        orders::executions(&r.me).await;
        {
            let t = r.me.borrow();
            assert!(t.recs[&key].f("pnl") < -5.0, "{}", t.recs[&key].f("pnl"));
            assert_eq!(t.loss_stop.s("day"), crate::util::day_of(t.now()), "latched");
        }
        let alarms = told(&fake, &tg, "按 Predict 的实际成交价重算后").await;
        assert!(alarms.len() == 1 && alarms[0].contains("停机线"), "{alarms:?}");
        // a profit settled later the same day does not lift it
        r.me.borrow_mut().recs.get_mut(&key).unwrap().insert("pnl".into(), json!(10.0));
        assert!(!r.me.borrow().loss_stop_why().is_empty());
    });
}

#[test]
fn a_read_of_the_match_events_that_fails_is_tried_again_and_given_up_after_a_day() {
    run(async {
        let (r, fake, tg) = filled_rig(50.0, &[]).await;
        r.api.match_mode.set("error");
        let seen = r.clock.get();
        orders::executions(&r.me).await;
        let o = r.order(0);
        assert!(o.s("exec_error").contains("503") && !o.is_true("avg_stated") && o.f("avg") == 0.0, "{o:?}");
        r.advance(taker::EXEC_RETRY_MS);
        // each wait twice the last, EXEC_RETRY_MAX_MS at the most
        let mut waits = vec![];
        for _ in 0..12 {
            orders::executions(&r.me).await;
            let due = r.order(0).i("exec_ms");
            waits.push(due - r.clock.get());
            r.clock.set(due);
        }
        assert_eq!(waits[..4], [2_000, 4_000, 8_000, 16_000]);
        assert_eq!(waits[9..], [taker::EXEC_RETRY_MAX_MS; 3]);
        assert_eq!(match_reads(&r), 13);
        assert_eq!(told(&fake, &tg, "成交").await.len(), 1, "told at the limit FILL_TELL_MS on");
        // a day and more after the fill, the reads failing still: no answer is no word of its fills — tried on, not given up
        r.clock.set(seen + taker::EXEC_GIVE_UP_MS + taker::EXEC_RETRY_MAX_MS);
        orders::executions(&r.me).await;
        let o = r.order(0);
        assert_eq!((match_reads(&r), o.has("exec_gave_up"), o.i("exec_ms")), (14, false, r.clock.get() + taker::EXEC_RETRY_MAX_MS));
        let text = control::self_check(&r.me).await;
        assert!(text.contains("1 张还没读到") && !text.contains("读了一天"), "{text}");
        // Predict answers again — and its events still have nothing of it: given up, booked at the limit for good, never asked
        // again
        r.api.match_mode.set("none");
        r.clock.set(o.i("exec_ms"));
        orders::executions(&r.me).await;
        let o = r.order(0);
        assert!(o.t("exec_gave_up") && o.i("exec_ms") == 0 && !o.is_true("avg_stated") && crate::rules::order_avg(&o) == 0.58, "{o:?}");
        let reads = match_reads(&r);
        assert_eq!(reads, 15);
        r.advance(taker::EXEC_RETRY_MAX_MS);
        orders::executions(&r.me).await;
        assert_eq!(match_reads(&r), reads);
        assert!(r.me.borrow().pricing.is_empty());
        let text = control::self_check(&r.me).await;
        assert!(text.contains("⚠️ 记账：1 张有成交的单，0 张的成交价按 Predict 的成交记录核对过；1 张读了一天也没读全，按限价记"), "{text}");
        assert!(told(&fake, &tg, "记账更正").await.is_empty());
    });
}

/// A record as a version before this one left it: its fills booked at the order's limit, no word of what was told.
fn old_record(at: i64, hash: &str, shares: f64, settled: bool) -> Value {
    let slug = slug_of(at);
    let mut rec = json!({"slug": slug, "mode": "on", "rule": "gold_shut", "side": "up", "name": "黄金 15分涨跌", "market_id": MID,
        "start_ms": at, "end_ms": at + 900_000, "index_set": 1,
        "orders": [{"hash": hash, "id": "9", "state": "final", "shares": shares, "filled": shares, "limit": 0.58, "avg": null,
                    "fee_bps": 200, "at": at - 60_000, "filled_ms": at - 58_000, "expires": at / 1000 - 5}]});
    if settled {
        rec["result"] = json!("up");
        rec["pnl"] = json!(crate::util::round_to(shares * (1.0 - 0.02 * 0.42 / 0.58) - shares * 0.58, 6));
        rec["settled_ms"] = json!(at + 1_000_000);
        rec["settled_day"] = json!(day_of(at + 1_000_000));
    }
    rec
}

#[test]
fn the_fills_an_earlier_version_booked_at_the_limit_are_priced_from_the_match_events() {
    run(async {
        // 30 orders of the last days, every one filled at 53¢ under its limit of 58¢; the newest window not settled yet
        let dir = std::env::temp_dir().join(format!("ruletaker-reprice-{}-{}", std::process::id(), crate::util::now_ms()));
        let path = dir.join("t.sqlite3").to_string_lossy().to_string();
        std::fs::create_dir_all(&dir).unwrap();
        let mut store = Store::open(&path).unwrap();
        let now = start() + 3_600_000;
        let mut events = vec![];
        for k in 0..30i64 {
            let (at, hash) = (start() - k * 900_000, format!("0xold{k:02}"));
            store.put(&format!("{}{}", crate::rules::PREFIX, slug_of(at)), &old_record(at, &hash, 10.0, k > 0));
            // (the oldest was executed at its limit: read like the rest, and nothing of it to correct)
            events.push(match_event(&hash, 10 * WEI, if k < 29 { 53 } else { 58 } * WEI / 100, 200));
        }
        assert!(store.flush(10.0));
        drop(store);
        let api = FakePredict::new();
        *api.match_rows.borrow_mut() = Some(events);
        let r = rig_with(now, Store::open(&path).unwrap(), api, &[("RULE_RECORD", "off")]);
        let (fake, tg) = notices(&r);
        assert_eq!(r.me.borrow().pricing.len(), 30);
        let before = r.me.borrow().recs.values().map(|rec| rec.f("pnl")).sum::<f64>();
        // MATCH_HASHES orders a read, the newest fills first; one line for the lot, once all are read
        orders::executions(&r.me).await;
        let first = r.api.calls.borrow().last().unwrap().clone();
        let named: Vec<&str> = first.split("orderHashes=").nth(1).unwrap().split(',').collect();
        assert_eq!((named.len(), named[0], named[24]), (crate::predict::MATCH_HASHES, "0xold00", "0xold24"));
        assert!(told(&fake, &tg, "记账更正").await.is_empty(), "more to read: not told by halves");
        // (the key cools meanwhile — a 429: nothing read, and the correction still waits for the rest)
        let api = r.me.borrow().api.clone();
        api.cool_key(0);
        orders::executions(&r.me).await;
        assert!(match_reads(&r) == 1 && told(&fake, &tg, "记账更正").await.is_empty() && r.me.borrow().repriced.orders == 25);
        api.warm();
        orders::executions(&r.me).await;
        assert_eq!(match_reads(&r), 2);
        let fixes = told(&fake, &tg, "记账更正").await;
        assert_eq!(fixes.len(), 1, "{fixes:?}");
        {
            let t = r.me.borrow();
            let after = t.recs.values().map(|rec| rec.f("pnl")).sum::<f64>();
            assert!(fixes[0].contains("29 张单的成交价") && fixes[0].contains("成本 $168.20 → $153.70"), "{}", fixes[0]);
            assert!(fixes[0].ends_with(&format!("已结算的盈亏相应改了 {}", crate::util::money(after - before))), "{} / {}", fixes[0], after - before);
            let fee = 10.0 * 0.02 * 0.47 / 0.53;
            for rec in t.recs.values() {
                let o = crate::rules::orders(rec).next().unwrap();
                let at_limit = o.s("hash") == "0xold29";
                assert_eq!((o.f("avg"), o.is_true("avg_stated"), o.f("told")), (if at_limit { 0.58 } else { 0.53 }, true, 10.0));
                if at_limit {
                    assert_eq!(rec.f("pnl"), old_record(0, "", 10.0, true)["pnl"].as_f64().unwrap(), "at its limit: as it was");
                } else if !rec.none("pnl") {
                    assert!((rec.f("pnl") - (10.0 - fee - 5.3)).abs() < 1e-6, "{}", rec.f("pnl"));
                }
            }
            assert!(t.pricing.is_empty());
        }
        // the fills themselves were told when they came: not again
        assert!(told(&fake, &tg, "成交：").await.is_empty());
        orders::executions(&r.me).await;
        assert_eq!((match_reads(&r), told(&fake, &tg, "记账更正").await.len()), (2, 1));
        // (what was read is on the disk: a restart asks nothing again)
        assert!(r.me.borrow().store.flush(10.0));
        let again = rig_with(now, Store::open(&path).unwrap(), FakePredict::new(), &[("RULE_RECORD", "off")]);
        assert!(again.me.borrow().pricing.is_empty() && again.me.borrow().recs.len() == 30);
        let _ = std::fs::remove_dir_all(dir);
    });
}

#[test]
fn more_of_an_order_filled_later_is_told_as_more_and_priced_with_the_rest() {
    run(async {
        let (r, fake, tg) = filled_rig(30.0, &[]).await;
        r.api.exec_price.set(55 * WEI / 100);
        orders::executions(&r.me).await;
        let hash = r.order(0).s("hash");
        assert_eq!(told(&fake, &tg, "成交").await.len(), 1);
        // 12 more of it taken while its rest was on the book (as the maker: at its own 58¢, no fee) — Predict's record first
        r.api.orders.borrow_mut().get_mut(&hash).unwrap().insert("amountFilled".into(), json!((42 * WEI).to_string()));
        let taken = match_event(&hash, 30 * WEI, 55 * WEI / 100, 200);
        let mut resting = match_event("0xother", 12 * WEI, 58 * WEI / 100, 200);
        resting["makers"][0]["hash"] = json!(hash.to_uppercase()); // (a hash in capitals is the same order)
        resting["makers"][0]["quoteType"] = json!("Bid");
        // (the same event read twice — two pages — counts once; one of another order alone is not ours)
        *r.api.match_rows.borrow_mut() = Some(vec![resting.clone(), taken.clone(), resting, match_event("0xother", 5 * WEI, WEI / 2, 200)]);
        r.advance(1_000);
        orders::follow(&r.me).await;
        let o = r.order(0);
        assert_eq!((o.f("filled"), o.is_true("avg_stated"), o.f("told")), (42.0, false, 30.0));
        // (the new shares at the limit until their price is read)
        assert!((o.f("avg") - (30.0 * 0.55 + 12.0 * 0.58) / 42.0).abs() < 1e-12, "{}", o.f("avg"));
        orders::executions(&r.me).await;
        let o = r.order(0);
        let fee = 30.0 * 0.02 * 0.45 / 0.55;
        assert!(o.is_true("avg_stated") && (o.f("avg") - (16.5 + 6.96) / 42.0).abs() < 1e-12 && (o.f("fee") - fee).abs() < 1e-9, "{o:?}");
        let fills = told(&fake, &tg, "成交").await;
        assert_eq!(fills.len(), 2, "{fills:?}");
        assert!(fills[1].contains("买涨 再成交 12 份（这张单累计 42/50，均价 55.9¢；黄金休市 4 档 ≤58¢）"), "{}", fills[1]);
        assert!(told(&fake, &tg, "记账更正").await.is_empty());
    });
}

#[test]
fn a_price_above_the_limit_is_never_taken_for_a_buy() {
    run(async {
        let (r, fake, tg) = filled_rig(30.0, &[]).await;
        r.api.exec_price.set(61 * WEI / 100); // (not this order's: a buy at 58¢ pays 58¢ at the most)
        orders::executions(&r.me).await;
        let o = r.order(0);
        assert_eq!((o.is_true("avg_stated"), o.f("avg"), o.s("exec_error").as_str()), (false, 0.0, "成交记录里的价格高过这张单的限价：没有采用"));
        assert!(told(&fake, &tg, "成交").await.is_empty());
        let text = control::self_check(&r.me).await;
        assert!(text.contains("1 张还没读到") && text.contains("——成交记录里的价格高过这张单的限价：没有采用"), "{text}");
        // its next read is due — and the key cools (a 429): not asked while it does
        r.advance(taker::EXEC_RETRY_MS);
        let reads = match_reads(&r);
        r.me.borrow().api.cool_key(0);
        orders::executions(&r.me).await;
        assert_eq!((match_reads(&r), r.order(0).i("exec_tries")), (reads, 1));
    });
}

#[test]
fn the_match_events_are_read_page_by_page_and_no_further_than_a_few() {
    use crate::predict::{MATCH_HASHES, MATCH_PAGES};
    run(async {
        let r = rig(start() - 3_600_000, &[]);
        let api = r.me.borrow().api.clone();
        let asked = || r.api.calls.borrow().iter().filter(|c| c.starts_with("GET /orders/matches")).cloned().collect::<Vec<String>>();
        let event = |k: u128| match_event("0xaa", k * WEI, WEI / 2, 200);
        let hashes = |w: &[&str]| w.iter().map(|h| h.to_string()).collect::<Vec<String>>();
        // no order named: nothing asked
        assert_eq!(api.matches(Protocol::Legacy, &[]).await.unwrap(), (vec![], false));
        assert_eq!(api.matches(Protocol::Legacy, &hashes(&["", ""])).await.unwrap(), (vec![], false));
        assert!(asked().is_empty());
        // one page and no cursor: the whole of it — the hashes in small letters, the most events a page takes
        *r.api.match_pages.borrow_mut() = vec![json!({"success": true, "cursor": null, "data": [event(1), event(2)]})];
        let (rows, more) = api.matches(Protocol::Legacy, &hashes(&["0xAA", "", "0xbb"])).await.unwrap();
        assert_eq!((rows.len(), more), (2, false));
        assert_eq!(asked(), ["GET /orders/matches?first=150&orderHashes=0xaa,0xbb"]);
        // the pages a cursor names are followed — the cursor as Predict gave it, written safe for an address
        r.api.calls.borrow_mut().clear();
        *r.api.match_pages.borrow_mut() = vec![
            json!({"success": true, "cursor": "a+b/c=", "data": [event(1)]}),
            json!({"success": true, "cursor": 7, "data": [event(2)]}),
            json!({"success": true, "cursor": "", "data": [event(3)]}),
            json!({"success": true, "cursor": "never", "data": [event(4)]}),
        ];
        let (rows, more) = api.matches(Protocol::Legacy, &hashes(&["0xaa"])).await.unwrap();
        let sizes: Vec<String> = rows.iter().map(|row| row["amountFilled"].as_str().unwrap().to_string()).collect();
        assert_eq!((sizes, more), (vec![WEI.to_string(), (2 * WEI).to_string(), (3 * WEI).to_string()], false));
        assert_eq!(
            asked(),
            [
                "GET /orders/matches?first=150&orderHashes=0xaa",
                "GET /orders/matches?first=150&orderHashes=0xaa&after=a%2Bb/c%3D",
                "GET /orders/matches?first=150&orderHashes=0xaa&after=7"
            ]
        );
        // a page with nothing in it ends the read, whatever cursor it names (never asked round and round)
        r.api.calls.borrow_mut().clear();
        *r.api.match_pages.borrow_mut() = vec![
            json!({"success": true, "cursor": "x", "data": [event(1)]}),
            json!({"success": true, "cursor": "y", "data": []}),
            json!({"success": true, "cursor": "z", "data": [event(2)]}),
        ];
        assert_eq!((api.matches(Protocol::Legacy, &hashes(&["0xaa"])).await.unwrap().0.len(), asked().len()), (1, 2));
        // MATCH_PAGES pages at the most: that more were left is said
        r.api.calls.borrow_mut().clear();
        *r.api.match_pages.borrow_mut() =
            (0..MATCH_PAGES + 3).map(|k| json!({"success": true, "cursor": format!("c{k}"), "data": [event(k as u128 + 1)]})).collect();
        let (rows, more) = api.matches(Protocol::Legacy, &hashes(&["0xaa"])).await.unwrap();
        assert_eq!((rows.len(), more, asked().len()), (MATCH_PAGES, true, MATCH_PAGES));
        // (the last page allowed, and it was the last there is: nothing left)
        r.api.calls.borrow_mut().clear();
        *r.api.match_pages.borrow_mut() = (0..MATCH_PAGES)
            .map(|k| {
                let cursor = if k < MATCH_PAGES - 1 { json!(format!("c{k}")) } else { Value::Null };
                json!({"success": true, "cursor": cursor, "data": [event(k as u128 + 1)]})
            })
            .collect();
        assert_eq!((api.matches(Protocol::Legacy, &hashes(&["0xaa"])).await.unwrap().1, asked().len()), (false, MATCH_PAGES));
        // more orders than a read may name: the first MATCH_HASHES of them
        r.api.calls.borrow_mut().clear();
        r.api.match_pages.borrow_mut().clear();
        let many: Vec<String> = (0..MATCH_HASHES + 5).map(|k| format!("0x{k:02x}")).collect();
        api.matches(Protocol::Legacy, &many).await.unwrap();
        let line = asked()[0].clone();
        let named: Vec<&str> = line.split("orderHashes=").nth(1).unwrap().split(',').collect();
        assert_eq!((named.len(), named[0], named[named.len() - 1]), (MATCH_HASHES, "0x00", format!("0x{:02x}", MATCH_HASHES - 1).as_str()));
        // an answer with no list in it is no answer
        for answer in [json!({"success": true}), json!({"success": true, "data": {"rows": []}}), json!({"success": true, "data": null})] {
            *r.api.match_pages.borrow_mut() = vec![answer.clone()];
            let failed = api.matches(Protocol::Legacy, &hashes(&["0xaa"])).await.unwrap_err();
            assert!(failed.to_string().contains("成交记录的应答里没有列表"), "{answer}: {failed}");
        }
    });
}


#[test]
fn more_of_an_order_an_earlier_version_left_open_is_told_as_more_and_what_that_version_told_is_corrected() {
    run(async {
        let (r, fake, tg) = filled_rig(20.0, &[]).await;
        let hash = r.order(0).s("hash");
        // the order as a version before this one left it: its 20 shares booked — and told — at its limit, no word of either
        {
            let mut t = r.me.borrow_mut();
            let o = t.order_mut(&slug_of(start()), &hash).unwrap();
            for k in ["told", "avg_stated", "exec_ms", "exec_since", "exec_tries"] {
                o.shift_remove(k);
            }
            t.pricing.clear();
        }
        // 10 more of it taken since; the sellers of all 30 had asked 55¢
        r.api.orders.borrow_mut().get_mut(&hash).unwrap().insert("amountFilled".into(), json!((30 * WEI).to_string()));
        r.api.exec_price.set(55 * WEI / 100);
        r.advance(1_000);
        orders::follow(&r.me).await;
        let o = r.order(0);
        assert_eq!((o.f("filled"), o.f("told"), o.f("told_cost")), (30.0, 20.0, 11.6));
        orders::executions(&r.me).await;
        let o = r.order(0);
        assert!(o.is_true("avg_stated") && o.f("avg") == 0.55 && o.f("told") == 30.0 && !o.has("told_cost"), "{o:?}");
        // the 10 new shares told as more of it; the 20 told at 58¢ before: one line for what they really cost
        let fills = told(&fake, &tg, "成交：").await;
        assert_eq!(fills.len(), 1, "{fills:?}");
        assert!(fills[0].contains("买涨 再成交 10 份（这张单累计 30/50，均价 55.0¢；黄金休市 4 档 ≤58¢）"), "{}", fills[0]);
        let fixes = told(&fake, &tg, "记账更正").await;
        assert!(fixes.len() == 1 && fixes[0].contains("1 张单的成交价") && fixes[0].ends_with("成本 $11.60 → $11.00"), "{fixes:?}");
    });
}

#[test]
fn a_fill_taken_while_the_order_rested_pays_no_fee_and_a_settled_p_l_follows_that() {
    run(async {
        let (r, fake, tg) = filled_rig(30.0, &[]).await;
        r.api.match_mode.set("none"); // (the match events late: told, and settled, at the limit with the rate's fee)
        let hash = r.order(0).s("hash");
        r.advance(taker::FILL_TELL_MS);
        orders::executions(&r.me).await;
        assert_eq!((told(&fake, &tg, "成交：").await.len(), r.order(0).f("told_cost")), (1, 17.4));
        orders::follow(&r.me).await;
        r.advance(taker::LATE_FILL_MS);
        orders::follow(&r.me).await;
        assert_eq!(r.order(0).state(), "final");
        r.api.markets.borrow_mut().get_mut(MID).unwrap()["outcomes"][0]["status"] = json!("WON");
        let settle_at = start() + 15 * 60_000 + taker::SETTLE_AFTER_MS;
        r.clock.set(settle_at);
        orders::settle(&r.me).await;
        let pnl = || r.me.borrow().record(&slug_of(start()), Some("on")).unwrap().f("pnl");
        let with_fee = 30.0 * (1.0 - 0.02 * 0.42 / 0.58) - 17.4;
        assert!((pnl() - with_fee).abs() < 1e-6, "{}", pnl());
        assert!((r.me.borrow().today_pnl() - with_fee).abs() < 1e-6);
        // the events come: all 30 were taken while the order rested on the book — at its own 58¢, and a maker pays no fee
        let mut rested = match_event("0xother", 30 * WEI, 58 * WEI / 100, 200);
        rested["makers"][0]["hash"] = json!(hash);
        *r.api.match_rows.borrow_mut() = Some(vec![rested]);
        r.api.match_mode.set("");
        r.clock.set(r.order(0).i("exec_ms"));
        orders::executions(&r.me).await;
        let o = r.order(0);
        assert_eq!((o.is_true("avg_stated"), o.f("avg"), o.f("fee"), o.has("told_cost")), (true, 0.58, 0.0, false));
        // the price is the one told — the fee is not: the P&L settled with it worked out again, and said
        assert!((pnl() - 12.6).abs() < 1e-6, "{}", pnl());
        let fixes = told(&fake, &tg, "记账更正").await;
        assert_eq!(fixes.len(), 1, "{fixes:?}");
        let gain = crate::util::money(12.6 - crate::util::round_to(with_fee, 6));
        assert!(fixes[0].ends_with(&format!("🧾 规则吃单记账更正：手续费按 Predict 的成交记录改成了实际收的，已结算的盈亏相应改了 {gain}")), "{}", fixes[0]);
        assert!(gain.starts_with("+$0.43") && !fixes[0].contains("张单"), "{gain}");
        assert!((r.me.borrow().today_pnl() - 12.6).abs() < 1e-6);
        // (nothing left of it: no second word)
        orders::executions(&r.me).await;
        assert!(r.me.borrow().pricing.is_empty() && told(&fake, &tg, "记账更正").await.len() == 1);
    });
}


#[test]
fn a_fill_in_the_match_events_that_does_not_read_keeps_the_order_at_its_limit() {
    run(async {
        let (r, fake, tg) = filled_rig(30.0, &[]).await;
        let hash = r.order(0).s("hash");
        // two events for the 30 shares — the second with a price that is none (two dollars a share): the sums are not the whole
        let mut odd = match_event(&hash, 10 * WEI, 55 * WEI / 100, 200);
        odd["taker"]["price"] = json!((2 * WEI).to_string());
        odd["transactionHash"] = json!("0xodd");
        *r.api.match_rows.borrow_mut() = Some(vec![match_event(&hash, 20 * WEI, 55 * WEI / 100, 200), odd]);
        orders::executions(&r.me).await;
        let o = r.order(0);
        assert_eq!((o.is_true("avg_stated"), o.s("exec_error").as_str(), o.f("exec_shares")), (false, "Predict 的成交记录里有一笔读不懂", 20.0));
        // (the 20 that read at their price, the 10 that did not at the limit)
        assert!((o.f("avg") - (20.0 * 0.55 + 10.0 * 0.58) / 30.0).abs() < 1e-12, "{}", o.f("avg"));
        assert!(told(&fake, &tg, "成交").await.is_empty());
        let text = control::self_check(&r.me).await;
        assert!(text.contains("1 张还没读到") && text.contains("——Predict 的成交记录里有一笔读不懂"), "{text}");
    });
}

#[test]
fn a_correction_under_half_a_cent_is_not_worth_a_line_and_one_left_over_is_told() {
    run(async {
        // (before any fill: the self-check says how fills are priced)
        let r = rig(start() - 3_600_000, &[]);
        let text = control::self_check(&r.me).await;
        assert!(text.contains("✅ 记账：成交价按 Predict 的成交记录记（还没有成交的单）"), "{text}");
        // told at the limit for want of the price — which comes to a hundredth of a cent a share less
        let (r, fake, tg) = filled_rig(30.0, &[]).await;
        r.api.match_mode.set("none");
        r.advance(taker::FILL_TELL_MS);
        orders::executions(&r.me).await;
        assert_eq!(told(&fake, &tg, "成交：").await.len(), 1);
        r.api.match_mode.set("");
        r.api.exec_price.set(5_799 * WEI / 10_000);
        r.clock.set(r.order(0).i("exec_ms"));
        orders::executions(&r.me).await;
        let o = r.order(0);
        assert!(o.is_true("avg_stated") && o.f("avg") == 0.5799 && !o.has("told_cost"), "{o:?}");
        assert!(told(&fake, &tg, "记账更正").await.is_empty(), "$17.40 → $17.397: nobody's time");
        assert_eq!(r.me.borrow().repriced, taker::Repriced::default());
        // a correction left untold with no order left waiting (its record gone meanwhile) is told all the same
        r.me.borrow_mut().repriced = taker::Repriced { orders: 2, before: 30.0, after: 28.5, pnl: 0.0 };
        assert!(r.me.borrow().pricing.is_empty());
        orders::executions(&r.me).await;
        let fixes = told(&fake, &tg, "记账更正").await;
        assert!(fixes.len() == 1 && fixes[0].ends_with("2 张单的成交价按 Predict 的成交记录改成了实际成交价（之前按限价记的），成本 $30.00 → $28.50"), "{fixes:?}");
    });
}

#[test]
fn an_order_predict_s_events_never_name_is_given_up_a_day_after_its_fill_and_not_a_moment_before() {
    run(async {
        let (r, _fake, _tg) = filled_rig(50.0, &[]).await;
        r.api.match_mode.set("none"); // (Predict answers each time: nothing of this order in its events)
        let seen = r.clock.get();
        r.clock.set(seen + taker::EXEC_GIVE_UP_MS - taker::EXEC_RETRY_MS);
        orders::executions(&r.me).await;
        let o = r.order(0);
        assert_eq!((o.has("exec_gave_up"), o.i("exec_since"), o.i("exec_ms")), (false, seen, seen + taker::EXEC_GIVE_UP_MS));
        r.clock.set(o.i("exec_ms"));
        orders::executions(&r.me).await;
        let o = r.order(0);
        assert_eq!((o.is_true("exec_gave_up"), o.i("exec_ms"), match_reads(&r)), (true, 0, 2));
        assert!(r.me.borrow().pricing.is_empty());
    });
}

#[test]
fn a_fill_given_up_on_before_it_was_told_is_told_at_the_limit_for_good() {
    run(async {
        // the fill seen — and the service down for a day before its price was read or a word of it told
        let (r, fake, tg) = filled_rig(30.0, &[]).await;
        r.api.match_mode.set("none");
        r.advance(taker::EXEC_GIVE_UP_MS);
        orders::executions(&r.me).await;
        let o = r.order(0);
        assert_eq!((o.is_true("exec_gave_up"), o.f("told"), o.f("told_cost")), (true, 30.0, 17.4));
        assert!(r.me.borrow().pricing.is_empty());
        let fills = told(&fake, &tg, "成交：").await;
        assert_eq!(fills.len(), 1, "{fills:?}");
        // (no correction is to come: not said to)
        let line = "买涨 58.0¢ × 30 份（累计 30/50；黄金休市 4 档 ≤58¢；Predict 的成交记录里一直没有这张单的全部成交，按限价记）";
        assert!(fills[0].contains(line), "{}", fills[0]);
    });
}

#[test]
fn more_of_an_order_filled_while_its_price_is_being_tried_begins_the_waits_again() {
    run(async {
        let (r, _fake, _tg) = filled_rig(20.0, &[]).await;
        r.api.match_mode.set("none");
        let seen = r.clock.get();
        for _ in 0..4 {
            // (tried at once, then 1, 2 and 4 seconds on: the next wait would be 8)
            orders::executions(&r.me).await;
            r.clock.set(r.order(0).i("exec_ms"));
        }
        let o = r.order(0);
        assert_eq!((o.i("exec_tries"), o.i("exec_since"), r.clock.get() - seen), (4, seen, 15 * taker::EXEC_RETRY_MS));
        // 10 more of it are taken: their price asked at once — and the waits, and the day it is tried for, begin again
        r.api.orders.borrow_mut().get_mut(&o.s("hash")).unwrap().insert("amountFilled".into(), json!((30 * WEI).to_string()));
        orders::follow(&r.me).await;
        let (o, now) = (r.order(0), r.clock.get());
        assert_eq!((o.f("filled"), o.i("exec_tries"), o.i("exec_since"), o.i("exec_ms")), (30.0, 0, now, now));
        orders::executions(&r.me).await;
        let o = r.order(0);
        assert_eq!((match_reads(&r), o.i("exec_tries"), o.i("exec_ms")), (5, 1, now + taker::EXEC_RETRY_MS));
    });
}

#[test]
fn a_fill_priced_and_not_told_yet_when_the_service_stopped_is_told_when_it_starts_again() {
    run(async {
        let dir = std::env::temp_dir().join(format!("ruletaker-untold-{}-{}", std::process::id(), crate::util::now_ms()));
        std::fs::create_dir_all(&dir).unwrap();
        let path = dir.join("t.sqlite3").to_string_lossy().to_string();
        let r = rig_with(start() - 3_600_000, Store::open(&path).unwrap(), FakePredict::new(), &[("RULE_RECORD", "off")]);
        r.found().await;
        r.api.fill_on_create.set(30.0);
        r.push(MID, book(&[("0.55", "100")], &[]));
        r.sends().await;
        r.advance(taker::FILL_READ_MS);
        orders::follow(&r.me).await;
        r.api.exec_price.set(55 * WEI / 100);
        // its price read and booked — and the service stops before the fill is told
        let (key, hash) = (crate::rules::rid(&slug_of(start()), "on"), r.order(0).s("hash"));
        let api = r.me.borrow().api.clone();
        let read = api.matches(Protocol::Legacy, std::slice::from_ref(&hash)).await.map(|(rows, _)| rows);
        {
            let mut t = r.me.borrow_mut();
            let now = t.now();
            orders::price_order(&mut t, &key, &hash, &read, true, now);
            t.save_key(&key);
            assert!(t.store.flush(10.0));
        }
        let again = rig_with(r.clock.get(), Store::open(&path).unwrap(), FakePredict::new(), &[("RULE_RECORD", "off")]);
        let (fake2, tg2) = notices(&again);
        let kept = again.order(0);
        assert_eq!((kept.is_true("avg_stated"), kept.f("avg"), kept.f("told"), kept.none("told")), (true, 0.55, 0.0, false));
        assert_eq!(again.me.borrow().pricing.iter().cloned().collect::<Vec<_>>(), vec![(key, hash)]);
        // told as it starts again, at its price — and Predict asked nothing: the price is on the disk
        orders::executions(&again.me).await;
        let fills = told(&fake2, &tg2, "成交：").await;
        assert!(fills.len() == 1 && fills[0].contains("买涨 55.0¢ × 30 份（累计 30/50；黄金休市 4 档 ≤58¢）"), "{fills:?}");
        assert_eq!((match_reads(&again), again.me.borrow().pricing.len(), again.order(0).f("told")), (0, 0, 30.0));
        let _ = std::fs::remove_dir_all(dir);
    });
}

#[test]
fn the_self_check_counts_the_real_orders_with_fills_and_names_the_first_reason_there_is() {
    run(async {
        let none = "✅ 记账：成交价按 Predict 的成交记录记（还没有成交的单）";
        // an order that took nothing has no fill to price
        let (r, _fake, _tg) = filled_rig(0.0, &[]).await;
        assert!(r.order(0).f("filled") == 0.0 && r.me.borrow().pricing.is_empty());
        let text = control::self_check(&r.me).await;
        assert!(text.contains(none), "{text}");
        // nor has a window only recorded (paper): none of its orders is on Predict — not when it is made, not after a restart
        let dir = std::env::temp_dir().join(format!("ruletaker-paper-{}-{}", std::process::id(), crate::util::now_ms()));
        std::fs::create_dir_all(&dir).unwrap();
        let path = dir.join("t.sqlite3").to_string_lossy().to_string();
        let pairs = [("RULE_TAKER", "paper"), ("RULE_RECORD", "off")];
        let r = rig_with(start() - 3_600_000, Store::open(&path).unwrap(), FakePredict::new(), &pairs);
        r.found().await;
        r.push(MID, book(&[("0.55", "100")], &[]));
        {
            let t = r.me.borrow();
            let paper = crate::rules::orders(t.record(&slug_of(start()), Some("paper")).unwrap()).next().unwrap();
            assert!(paper.is_true("paper") && paper.f("filled") == 50.0, "{paper:?}");
            assert!(t.store.flush(10.0));
        }
        for it in [r.me.clone(), rig_with(r.clock.get(), Store::open(&path).unwrap(), FakePredict::new(), &pairs).me.clone()] {
            assert!(it.borrow().recs.len() == 1 && it.borrow().pricing.is_empty());
            let text = control::self_check(&it).await;
            assert!(text.contains(none), "{text}");
        }
        let _ = std::fs::remove_dir_all(dir);
        // 26 orders an earlier version left, and Predict's events have nothing of them (but one above its limit for the
        // newest): the 25 newest were tried — the oldest, the first of the records, waits its turn with no reason yet. The line
        // names the first reason there is
        let dir = std::env::temp_dir().join(format!("ruletaker-reason-{}-{}", std::process::id(), crate::util::now_ms()));
        std::fs::create_dir_all(&dir).unwrap();
        let path = dir.join("t.sqlite3").to_string_lossy().to_string();
        let mut store = Store::open(&path).unwrap();
        for k in (0..26i64).rev() {
            // (the oldest written first, as the days wrote them)
            let at = start() - k * 900_000;
            store.put(&format!("{}{}", crate::rules::PREFIX, slug_of(at)), &old_record(at, &format!("0xold{k:02}"), 10.0, true));
        }
        assert!(store.flush(10.0));
        drop(store);
        let r = rig_with(start() + 3_600_000, Store::open(&path).unwrap(), FakePredict::new(), &[("RULE_RECORD", "off")]);
        *r.api.match_rows.borrow_mut() = Some(vec![match_event("0xold00", 10 * WEI, 61 * WEI / 100, 200)]);
        orders::executions(&r.me).await;
        {
            let t = r.me.borrow();
            let kept: Vec<(String, String)> =
                t.recs.values().map(|rec| crate::rules::orders(rec).next().unwrap()).map(|o| (o.s("hash"), o.s("exec_error"))).collect();
            let named = |i: usize| (kept[i].0.as_str(), kept[i].1.as_str());
            assert_eq!(
                (named(0), named(1), named(25)),
                (("0xold25", ""), ("0xold24", "Predict 的成交记录里还没有这张单"), ("0xold00", "成交记录里的价格高过这张单的限价：没有采用"))
            );
        }
        assert_eq!(match_reads(&r), 1);
        let text = control::self_check(&r.me).await;
        let line = "⚠️ 记账：26 张有成交的单，0 张的成交价按 Predict 的成交记录核对过；26 张还没读到（先按限价记：成本只会多算不会少算；\
                    接着读——Predict 的成交记录里还没有这张单）";
        assert!(text.contains(line), "{text}");
        let _ = std::fs::remove_dir_all(dir);
    });
}

#[test]
fn what_was_told_of_a_fill_is_on_the_disk_and_a_restart_tells_nothing_again() {
    run(async {
        let dir = std::env::temp_dir().join(format!("ruletaker-told-{}-{}", std::process::id(), crate::util::now_ms()));
        std::fs::create_dir_all(&dir).unwrap();
        let path = dir.join("t.sqlite3").to_string_lossy().to_string();
        let now = start() - 3_600_000;
        let r = rig_with(now, Store::open(&path).unwrap(), FakePredict::new(), &[("RULE_RECORD", "off")]);
        let (fake, tg) = notices(&r);
        r.found().await;
        r.api.fill_on_create.set(30.0);
        r.push(MID, book(&[("0.55", "100")], &[]));
        r.sends().await;
        r.advance(taker::FILL_READ_MS);
        orders::follow(&r.me).await;
        // its price not read: told at the limit FILL_TELL_MS on — and that it was told, and at what, is kept
        r.api.match_mode.set("none");
        r.advance(taker::FILL_TELL_MS);
        orders::executions(&r.me).await;
        assert_eq!(told(&fake, &tg, "成交：").await.len(), 1);
        assert!(r.me.borrow().store.flush(10.0));
        // the service starts again: the order's price is still wanted — its fill is not told a second time
        let again = rig_with(r.clock.get(), Store::open(&path).unwrap(), FakePredict::new(), &[("RULE_RECORD", "off")]);
        let (fake2, tg2) = notices(&again);
        let kept = again.order(0);
        assert_eq!((kept.f("told"), kept.f("told_cost"), again.me.borrow().pricing.len()), (30.0, 17.4, 1));
        again.api.match_mode.set("none");
        again.advance(taker::EXEC_RETRY_MAX_MS);
        orders::executions(&again.me).await;
        assert!(match_reads(&again) == 1 && told(&fake2, &tg2, "成交").await.is_empty());
        let _ = std::fs::remove_dir_all(dir);
    });
}

// -- the small live trial --

/// A taker two minutes into a BTC quarter hour: that market listed with a speed bump, its book 48¢ / 50¢, every request 40 ms,
/// the wallet's events on a test's feed.
fn trial_rig(pairs: &[(&str, &str)]) -> Rig {
    let r = rig(start() - 3_600_000 + 120_000, pairs);
    r.api.list(MID, &format!("btc-updown-15m-{}", (start() - 3_600_000) / 1000), "OPEN");
    if let Some(market) = r.api.markets.borrow_mut().get_mut(MID) {
        market.insert("question".into(), json!("BTC Up or Down - 15 minute"));
        market.insert("speedBump".into(), json!({"delayMs": 250, "isRemovalLocked": true}));
    }
    r.api.books.borrow_mut().insert(MID.into(), json!({"bids": [["0.48", "10"]], "asks": [["0.50", "10"]]}));
    {
        let mut t = r.me.borrow_mut();
        t.balance_ms = t.now(); // (the balance just read)
    }
    r.api.trip_ms.set(40);
    r.api.queue_ms.set(Some(0.0)); // (the run is timed on the rig's clock, and it stands still while a slot is waited for)
    r.api.key_limits.borrow_mut().insert("k".into(), "ratelimit-limit: 500; ratelimit-remaining: 480".into());
    let feed = crate::stream::WalletFeed::detached("ok");
    *r.api.feed.borrow_mut() = Some(feed.clone());
    *r.stream.fake_feed.borrow_mut() = Some(feed);
    r
}

/// The trial's runs, by name: (the taker made ready for it, what is asked: "" or "buy").
pub const TRIAL_RUNS: [&str; 31] = [
    "plain",
    "reserved_buy",
    "refused",
    "lost",
    "lost_unread",
    "lost_silent",
    "rests",
    "rests_noop",
    "rests_silent",
    "rests_remove_down",
    "rests_unread",
    "rests_flaky",
    "burst_half_lost",
    "burst_refused",
    "cent_fill",
    "bare",
    "feed_late",
    "paused_at_once",
    "paused_midway",
    "paused_at_the_end",
    "buy_cancelled",
    "buy_unread",
    "buy_matches_down",
    "buy_matches_late",
    "buy_at_the_top",
    "buy_rests",
    "buy_no_book",
    "buy_no_asks",
    "burst_book_low",
    "burst_book_error",
    "paper_unread_balance",
];

fn trial_run(name: &str) -> (Rig, &'static str) {
    let r = trial_rig(&[]);
    let api = r.me.borrow().api.clone();
    let book = || json!({"bids": [["0.48", "10"]], "asks": [["0.50", "10"]]});
    // ``then`` done (to the taker, to Predict) as the n-th order is about to leave
    let as_it_leaves = |n: usize, then: fn(&Me, &FakePredict)| {
        let (me, fake, left) = (Rc::downgrade(&r.me), Rc::downgrade(&r.api), Rc::new(Cell::new(0)));
        *api.pre_send.borrow_mut() = Some(Rc::new(move || {
            left.set(left.get() + 1);
            if let (true, Some(me), Some(fake)) = (left.get() == n, me.upgrade(), fake.upgrade()) {
                then(&me, &fake);
            }
        }));
    };
    // the operator pauses as the n-th order is about to leave
    let pause_at = |n: usize| as_it_leaves(n, |me, _| me.borrow_mut().paused = "手动暂停".into());
    let args = match name {
        "plain" => "",
        "reserved_buy" => {
            // the balance held for an order on its way; the purchase matched at the ask, under its cap
            r.api.reserve.set(true);
            r.api.market_ask.set(WEI / 2);
            r.api.exec_price.set(WEI / 2);
            "buy"
        }
        "refused" => {
            *r.api.create_error.borrow_mut() = Some(RemoteError {
                code: "create_order_market_orders_disabled".into(),
                ..RemoteError::new(format!("HTTP 400: Market orders are disabled (maker {FAKE_ADDRESS})"))
            });
            ""
        }
        "lost" => {
            r.api.lose_answer.set(true);
            ""
        }
        "lost_unread" | "lost_silent" => {
            // … and no read of it answered: its events alone say what became of it — or, with none, nothing is known of it,
            // not even the id to withdraw it by
            r.api.lose_answer.set(true);
            r.api.order_reads.borrow_mut().extend(["timeout"; 10]);
            if name == "lost_silent" {
                *r.api.feed.borrow_mut() = None;
            }
            ""
        }
        "rests" => {
            r.api.market_rests.set(true);
            ""
        }
        "rests_noop" | "rests_silent" | "rests_remove_down" => {
            // the order left open, and its cancel answered as nothing to do, without naming it, not at all
            r.api.market_rests.set(true);
            match name {
                "rests_noop" => r.api.remove_mode.set("noop"),
                "rests_silent" => r.api.remove_mode.set("silent"),
                _ => drop(r.api.fail.borrow_mut().insert("remove")),
            }
            ""
        }
        "rests_unread" => {
            // the order left open and no read of it answered: withdrawn by the id its own answer gave
            r.api.market_rests.set(true);
            r.api.order_reads.borrow_mut().extend(["timeout"; 10]);
            ""
        }
        "rests_flaky" => {
            // the order left open: read once, then Predict knows nothing of it, then a read fails — its fields are those of
            // the read that knew it, its last word the last one Predict gave
            r.api.market_rests.set(true);
            r.api.order_reads.borrow_mut().extend(["", "missing", "timeout"]);
            r.api.order_reads.borrow_mut().extend(["missing"; 7]);
            ""
        }
        "cent_fill" => {
            r.api.market_ask.set(WEI / 100);
            ""
        }
        "bare" => {
            // no events, no bids, a market that names no speed bump, no rate-limit headers; Predict slow to show a new order,
            // its lists unreadable
            *r.stream.fake_feed.borrow_mut() = None;
            *r.api.feed.borrow_mut() = None;
            r.api.books.borrow_mut().insert(MID.into(), json!({"bids": [], "asks": [["0.50", "10"]]}));
            if let Some(market) = r.api.markets.borrow_mut().get_mut(MID) {
                market.remove("speedBump");
                market.insert("question".into(), json!(""));
            }
            r.api.key_limits.borrow_mut().clear();
            r.api.order_reads.borrow_mut().push_back("missing");
            r.api.fail.borrow_mut().insert("list");
            ""
        }
        "feed_late" => {
            // the events' subscription not answered within the wait (a test's: 50 ms)
            let feed = crate::stream::WalletFeed::detached("");
            *r.stream.fake_feed.borrow_mut() = Some(feed);
            *r.api.feed.borrow_mut() = None;
            r.me.borrow_mut().feed_wait_s = 0.05;
            ""
        }
        "burst_half_lost" => {
            // every order left open, a cancel answered as nothing to do: the steps go on. From the first burst's fifth order
            // on the answers are lost and no read of those orders is answered: they have no id to withdraw them by
            r.api.market_rests.set(true);
            r.api.remove_mode.set("noop");
            r.api.order_reads.borrow_mut().extend([""; 14]);
            r.api.order_reads.borrow_mut().extend(["timeout"; 6]);
            as_it_leaves(6, |_, fake| fake.lose_answer.set(true));
            ""
        }
        "burst_refused" => {
            // the market's matching closes after the first order: every order of the bursts is refused, and both are sent
            as_it_leaves(2, |_, fake| fake.market_closed.set(true));
            ""
        }
        "paused_at_once" => {
            pause_at(1);
            ""
        }
        "paused_midway" => {
            pause_at(4);
            ""
        }
        "paused_at_the_end" => {
            // (in the last step: nothing is left undone)
            pause_at(15);
            ""
        }
        "buy_cancelled" => "buy", // (nothing to match within its cap)
        "buy_unread" => {
            // (an ask that is no whole number of cents as the machine counts: 0.57 × 100 = 56.99999999999999)
            r.api.books.borrow_mut().insert(MID.into(), json!({"bids": [["0.55", "10"]], "asks": [["0.57", "10"]]}));
            r.api.market_ask.set(57 * WEI / 100);
            r.api.match_mode.set("none");
            "buy"
        }
        "buy_matches_down" => {
            r.api.market_ask.set(WEI / 2);
            r.api.match_mode.set("error");
            "buy"
        }
        "buy_matches_late" => {
            // the match records: a read that fails, one with nothing yet, then the fills — Predict matched it at its own cap,
            // not at the 50¢ ask
            r.api.market_ask.set(52 * WEI / 100);
            r.api.match_script.borrow_mut().extend(["error", "none"]);
            "buy"
        }
        "buy_rests" => {
            // the purchase left open (the cent orders before it were not): withdrawn
            as_it_leaves(22, |_, fake| fake.market_rests.set(true));
            "buy"
        }
        "buy_at_the_top" => {
            // an ask near the top: the cap is 99¢ and no higher
            r.api.books.borrow_mut().insert(MID.into(), json!({"bids": [["0.97", "10"]], "asks": [["0.98", "10"]]}));
            r.api.market_ask.set(98 * WEI / 100);
            r.api.exec_price.set(98 * WEI / 100);
            "buy"
        }
        "buy_no_book" => {
            // (the book read at the start, before each burst, then for the purchase)
            r.api.book_script.borrow_mut().extend([book(), book(), book(), json!("error")]);
            "buy"
        }
        "buy_no_asks" => {
            r.api.book_script.borrow_mut().extend([book(), book(), book(), json!({"bids": [["0.48", "10"]], "asks": []})]);
            "buy"
        }
        "burst_book_low" => {
            // the market fell to a cent after the first order: no burst of cent orders goes out
            r.api.book_script.borrow_mut().extend([book(), json!({"bids": [], "asks": [["0.01", "500"]]})]);
            ""
        }
        "burst_book_error" => {
            // the book unread before the second burst: it is not sent blind
            r.api.book_script.borrow_mut().extend([book(), book(), json!("error")]);
            ""
        }
        "paper_unread_balance" => {
            // paper trading reads no balance on its own: the trial reads it
            let mut t = r.me.borrow_mut();
            t.settings.mode = "paper".into();
            t.usdt = None;
            ""
        }
        other => panic!("no such run: {other}"),
    };
    (r, args)
}

/// Where two JSON values differ: a path for each ("steps[3].orders[0].queued: 1 ≠ 0"), the first ``most`` of them — what a
/// vector test says when it fails, instead of both values whole.
fn json_diffs(got: &Value, want: &Value, most: usize) -> Vec<String> {
    fn cut(v: Option<&Value>) -> String {
        let text = v.map(|v| v.to_string()).unwrap_or_else(|| "（没有）".into());
        if text.chars().count() > 80 { format!("{}…", text.chars().take(80).collect::<String>()) } else { text }
    }
    fn walk(got: &Value, want: &Value, path: &str, out: &mut Vec<String>, most: usize) {
        if out.len() >= most {
            return;
        }
        match (got, want) {
            (Value::Object(a), Value::Object(b)) => {
                let mut keys: Vec<&String> = a.keys().chain(b.keys()).collect();
                keys.sort();
                keys.dedup();
                for k in keys {
                    let at = if path.is_empty() { k.clone() } else { format!("{path}.{k}") };
                    match (a.get(k), b.get(k)) {
                        (Some(x), Some(y)) => walk(x, y, &at, out, most),
                        (x, y) if out.len() < most => out.push(format!("{at}: {} ≠ {}", cut(x), cut(y))),
                        _ => {}
                    }
                }
            }
            (Value::Array(a), Value::Array(b)) => {
                if a.len() != b.len() && out.len() < most {
                    out.push(format!("{path}: {} 项 ≠ {} 项", a.len(), b.len()));
                }
                for (i, (x, y)) in a.iter().zip(b.iter()).enumerate() {
                    walk(x, y, &format!("{path}[{i}]"), out, most);
                }
            }
            (x, y) if x != y => out.push(format!("{path}: {} ≠ {}", cut(Some(x)), cut(Some(y)))),
            _ => {}
        }
    }
    let mut out = vec![];
    walk(got, want, "", &mut out, most);
    out
}

#[test]
fn json_diffs_name_where_two_values_differ() {
    let got = json!({"a": 1, "steps": [{"q": 1, "x": "s"}, {"q": 0}], "only": true});
    let want = json!({"a": 1, "steps": [{"q": 0, "x": "s"}, {"q": 0}, {"q": 2}], "missing": 3});
    assert_eq!(
        json_diffs(&got, &want, 10),
        vec!["missing: （没有） ≠ 3", "only: true ≠ （没有）", "steps: 2 项 ≠ 3 项", "steps[0].q: 1 ≠ 0"]
    );
    assert_eq!(json_diffs(&got, &want, 2).len(), 2);
    assert!(json_diffs(&want, &want, 10).is_empty());
}

/// A run done: (what the operator is told, the record kept — without its copy of the lines —, its rig).
async fn trial_done(name: &str) -> (String, Value, Rig) {
    let (r, args) = trial_run(name);
    let text = taker::trial::trial(&r.me, args).await;
    let kept: Vec<Value> = r.me.borrow().store.items("trial:").map(|(_, v)| v.clone()).collect();
    assert_eq!(kept.len(), 1, "{name}: {text}");
    let mut found = kept[0].clone();
    let lines = found.as_object_mut().and_then(|o| o.remove("lines")).unwrap_or_default();
    assert_eq!(lines, json!(text.split('\n').collect::<Vec<_>>()), "{name}: the lines kept are the lines told");
    (text, found, r)
}

/// The trial's refusals, by name: what the operator is told when it does not start.
pub const TRIAL_GATES: [&str; 28] = [
    "usage",
    "busy_now",
    "busy_soon",
    "stopping",
    "cooling",
    "testing",
    "speeding",
    "trialing",
    "no_wallet",
    "switch_off",
    "paused",
    "late",
    "sign_in",
    "no_market",
    "market_error",
    "details_error",
    "not_open",
    "no_up",
    "book_error",
    "no_asks",
    "low_ask",
    "no_balance",
    "poor",
    "poor_buy",
    "test_while_trialing",
    "speed_while_trialing",
    "down_first",
    "loss_stopped",
];

async fn trial_gate(name: &str) -> String {
    let r = match name {
        "switch_off" => trial_rig(&[("LIVE_TRADING_ALLOWED", "off")]),
        "loss_stopped" => trial_rig(&[("RULE_MAX_DAILY_LOSS_USD", "25")]),
        _ => trial_rig(&[]),
    };
    let mut args = "";
    match name {
        "usage" => args = "sell",
        "busy_now" => r.me.borrow_mut().fast = true,
        "busy_soon" => {
            // a window the taker follows comes up: its near stretch begins in 100 s
            r.clock.set(start() - 3_600_000);
            r.me.borrow_mut().plan(start() - 3_600_000);
            r.clock.set(start() - taker::NEAR_MS - 100_000);
        }
        "stopping" => r.me.borrow().stop.set(),
        "cooling" => r.me.borrow().api.cool_key(0),
        "testing" => r.me.borrow_mut().testing = true,
        "speeding" => r.me.borrow_mut().speeding = true,
        "trialing" | "test_while_trialing" | "speed_while_trialing" => r.me.borrow_mut().trialing = true,
        "no_wallet" => r.me.borrow_mut().wallet = None,
        "switch_off" => {}
        "paused" => r.me.borrow_mut().paused = "手动暂停".into(),
        "late" => r.clock.set(start() - 3_600_000 + 900_000 - 179_999),
        "sign_in" => *r.api.auth_error.borrow_mut() = Some("HTTP 401: invalid signature".into()),
        "no_market" => r.api.categories.borrow_mut().clear(),
        "market_error" => drop(r.api.fail.borrow_mut().insert("category")),
        "details_error" => drop(r.api.fail.borrow_mut().insert("market")),
        "not_open" => {
            if let Some(market) = r.api.markets.borrow_mut().get_mut(MID) {
                market.insert("tradingStatus".into(), json!("MATCHING_NOT_ENABLED"));
            }
        }
        "no_up" => {
            if let Some(market) = r.api.markets.borrow_mut().get_mut(MID) {
                market.insert("outcomes".into(), json!([{"name": "Up", "indexSet": 1, "onChainId": TOKEN_UP}]));
            }
        }
        "book_error" => drop(r.api.fail.borrow_mut().insert("book")),
        "no_asks" => drop(r.api.books.borrow_mut().insert(MID.into(), json!({"bids": [["0.48", "10"]], "asks": []}))),
        "low_ask" => drop(r.api.books.borrow_mut().insert(MID.into(), json!({"bids": [], "asks": [["0.09", "10"]]}))),
        "no_balance" => r.me.borrow_mut().usdt = None,
        "poor" => r.me.borrow_mut().usdt = Some(99 * WEI / 100),
        "poor_buy" => {
            r.me.borrow_mut().usdt = Some(101 * WEI / 100);
            args = "buy";
        }
        "down_first" => {
            // (the book is quoted for the outcome listed first: Down's here)
            if let Some(market) = r.api.markets.borrow_mut().get_mut(MID) {
                market.insert(
                    "outcomes".into(),
                    json!([{"name": "Down", "indexSet": 1, "onChainId": TOKEN_DOWN},
                                                        {"name": "Up", "indexSet": 2, "onChainId": TOKEN_UP}]),
                );
            }
        }
        "loss_stopped" => {
            // the day's loss stop reached earlier today: no new order, a test's neither
            let mut t = r.me.borrow_mut();
            let now = t.now();
            t.loss_stop = crate::obj! {"day" => crate::util::day_of(now), "pnl" => -30.0, "floor" => -25.0, "at" => now};
        }
        other => panic!("no such gate: {other}"),
    }
    let text = match name {
        "test_while_trialing" => control::order_test(&r.me).await,
        "speed_while_trialing" => control::speed_test(&r.me, "").await,
        _ => taker::trial::trial(&r.me, args).await,
    };
    assert!(r.created().is_empty(), "{name}: an order went out all the same");
    assert_eq!(r.me.borrow().store.items("trial:").count(), 0, "{name}");
    // (a trial that did not begin leaves no mark; one under way keeps its own)
    let marked = matches!(name, "trialing" | "test_while_trialing" | "speed_while_trialing");
    assert_eq!(r.me.borrow().trialing, marked, "{name}: the mark");
    text
}

/// The last trial asked for again (/trial last), by name: what the operator is told.
pub const TRIAL_LASTS: [&str; 7] =
    ["none", "after_a_run", "newest_of_two", "same_moment", "cut_short", "trialing", "whatever_the_taker_does"];

async fn trial_last(name: &str) -> String {
    let told = |at: i64, word: &str| json!({"at": at, "steps": [], "lines": [format!("🧪 {word}"), "第二行"]});
    let (r, ran) = match name {
        "after_a_run" => {
            let (text, _, r) = trial_done("plain").await;
            (r, Some(text))
        }
        "whatever_the_taker_does" => (trial_rig(&[("LIVE_TRADING_ALLOWED", "off")]), None),
        _ => (trial_rig(&[]), None),
    };
    match name {
        "none" | "after_a_run" => {}
        "newest_of_two" => {
            // (the newest by the moment it began: not by its key's spelling, not the one written last)
            let mut t = r.me.borrow_mut();
            t.store.put("trial:1000", &told(1000, "后一次"));
            t.store.put("trial:999", &told(999, "前一次"));
        }
        "same_moment" => {
            // (records no trial writes — one moment under three keys: the greatest key's, the same in both versions)
            let mut t = r.me.borrow_mut();
            for key in ["trial:b", "trial:c", "trial:a"] {
                t.store.put(key, &told(7, key));
            }
        }
        "cut_short" => {
            // the service stopped after the trial's first step: its record holds what was found by then, and no report
            let (_, mut found, _) = trial_done("plain").await;
            let first = found["steps"][0].clone();
            found["steps"] = json!([first]);
            r.me.borrow_mut().store.put("trial:1", &found);
        }
        "trialing" => {
            let mut t = r.me.borrow_mut();
            t.store.put("trial:1000", &told(1000, "上一次"));
            t.trialing = true;
        }
        "whatever_the_taker_does" => {
            // in a race, paused, stopping, the key cooling, a test and a measurement under way, the hard switch off
            r.me.borrow().api.cool_key(0);
            let mut t = r.me.borrow_mut();
            t.store.put("trial:1000", &told(1000, "上一次"));
            t.fast = true;
            t.paused = "手动暂停".into();
            t.testing = true;
            t.speeding = true;
            t.stop.set();
        }
        other => panic!("no such case: {other}"),
    }
    let (sent, kept) = (r.created().len(), r.me.borrow().store.items("trial:").count());
    let text = taker::trial::trial(&r.me, " Last ").await;
    if let Some(ran) = ran {
        assert_eq!(text, ran, "{name}: the run's own words");
    }
    assert_eq!(r.created().len(), sent, "{name}: it sends nothing");
    assert_eq!(r.me.borrow().store.items("trial:").count(), kept, "{name}: it keeps nothing new");
    assert_eq!(r.me.borrow().trialing, name == "trialing", "{name}: the mark is as it was");
    text
}

/// Reports of things no run here meets: a run's record (``plain``, the first run's), changed.
fn trial_reports(plain: &Value) -> Vec<(&'static str, Value)> {
    let plain = plain.clone();
    let with = |edit: &dyn Fn(&mut Value)| {
        let mut found = plain.clone();
        edit(&mut found);
        found
    };
    vec![
        ("a_new_connection_and_a_lock_not_read", with(&|f| {
            let o = &mut f["steps"][0]["orders"][0];
            o["connect"] = json!(183);
            o["queued"] = json!(12);
            o["locked"] = Value::Null;
            o["locked_raw"] = json!("soon");
            o["limits"] = json!("");
        })),
        ("no_lock_named", with(&|f| f["steps"][0]["orders"][0]["locked"] = Value::Null)),
        ("the_single_order_not_sent", with(&|f| {
            let o = &mut f["steps"][0]["orders"][0];
            o["result"] = json!("not_sent");
            o["error"] = json!("已暂停（手动暂停）");
            f["steps"] = json!([f["steps"][0]]);
            f["stopped"] = json!("单张这一步的单没发出");
        })),
        ("refused_with_no_code", with(&|f| {
            let o = &mut f["steps"][0]["orders"][0];
            o["result"] = json!("refused");
            o["error"] = json!("HTTP 400: bad request");
            f["steps"] = json!([f["steps"][0]]);
        })),
        ("still_open_and_not_withdrawn", with(&|f| {
            let step = &mut f["steps"][0];
            step["orders"][0]["final"] = json!("");
            step["orders"][0]["events"] = json!([]);
            step["reads"] = json!([{"at": 80, "status": "失败", "filled": 0.0, "error": "HTTP 503: x"},
                                   {"at": 240, "status": "查不到", "filled": 0.0, "error": ""}]);
            step["lists"] = json!([{"at": 120, "status": "OPEN", "ms": 40, "found": false, "index": 0, "count": 3, "error": ""}]);
            step["fields"] = json!("");
            f["steps"] = json!([step.clone()]);
        })),
        ("a_final_word_with_no_event_and_no_read_of_it", with(&|f| {
            let step = &mut f["steps"][0];
            step["orders"][0]["events"] = json!([{"type": "orderAccepted", "note": "", "at": 9, "ts": null}]);
            step["reads"] = json!([]);
        })),
        ("a_final_word_read_and_no_event", with(&|f| f["steps"][0]["orders"][0]["events"] = json!([]))),
        ("over_by_its_events_and_never_read", with(&|f| {
            let step = &mut f["steps"][0];
            step["orders"][0]["final"] = json!("查不到");
            step["reads"] = json!([{"at": 80, "status": "查不到", "filled": 0.0, "error": ""}]);
            step["lists"] = json!([]);
            step["fields"] = json!("");
        })),
        ("over_by_one_event_with_no_stamp_to_time_it_by", with(&|f| {
            let step = &mut f["steps"][0];
            step["orders"][0]["final"] = json!("OPEN");
            step["orders"][0]["events"] = json!([{"type": "orderExpired", "note": "", "at": 400, "ts": null}]);
            step["reads"] = json!([{"at": 80, "status": "OPEN", "filled": 0.0, "error": ""}]);
        })),
        ("a_burst_of_every_kind", with(&|f| {
            let orders = f["steps"][1]["orders"].as_array_mut().unwrap();
            orders[1]["result"] = json!("refused");
            orders[1]["code"] = json!("create_order_duplicate_order");
            orders[1]["error"] = json!("HTTP 400: duplicate");
            orders[2]["result"] = json!("refused");
            orders[2]["error"] = json!("HTTP 400: no code");
            orders[3]["result"] = json!("not_sent");
            orders[3]["error"] = json!("限流冷却中");
            orders[4]["result"] = json!("lost");
            orders[4]["error"] = json!("网络错误 (TimeoutError: timed out)");
            orders[4]["final"] = json!("");
            orders[5]["connect"] = json!(120);
            orders[5]["queued"] = json!(31);
            orders[5]["ms"] = json!(95);
            orders[6]["final"] = json!("OPEN");
            orders[6]["events"] = json!([]);
            orders[7]["events"] = json!([{"type": "orderAccepted", "note": "", "at": 9, "ts": 1},
                                         {"type": "orderNotAccepted", "note": "rejectedDuplicate", "at": 20, "ts": 12}]);
            for o in orders.iter_mut().take(4).skip(1) {
                o["events"] = json!([]);
            }
            f["steps"][1]["withdrawn"] = json!("1 张过了该取消的时间还没有结果：撤单失败，HTTP 503: x（没撤掉的签的是 300 秒后过期）");
            f["steps"][1]["resting"] = json!(true);
            f["steps"] = json!([f["steps"][0], f["steps"][1]]);
            f["stopped"] = json!("有测试单可能还挂在盘口上");
        })),
        ("a_burst_nothing_was_taken_of", with(&|f| {
            for o in f["steps"][1]["orders"].as_array_mut().unwrap() {
                o["result"] = json!("refused");
                o["code"] = json!("create_order_market_orders_disabled");
                o["error"] = json!("HTTP 400: disabled");
                o["limits"] = json!("");
                o["events"] = json!([]);
            }
            f["steps"] = json!([f["steps"][0], f["steps"][1]]);
        })),
        ("subscribed_and_no_event", with(&|f| {
            for step in f["steps"].as_array_mut().unwrap() {
                for o in step["orders"].as_array_mut().unwrap() {
                    o["events"] = json!([]);
                }
            }
        })),
        ("a_purchase_with_a_fee_in_usdt_and_shares", with(&|f| {
            let step = json!({"kind": "buy", "skip": false, "error": "", "reads": [{"at": 80, "status": "FILLED", "filled": 0.0, "error": ""}],
                              "lists": [], "fields": "id,status", "withdrawn": "", "cap": 99, "ask": 97, "shares": 1.02,
                              "exec": {"shares": 1.02, "value": 1.0098, "fee_shares": 0.01, "fee_usdt": 0.002}, "exec_reads": 3,
                              "exec_at": 4540,
                              "orders": [{"sent": 9000, "ms": 40, "hash": "0xabc", "id": "id9", "queued": 0, "connect": null,
                                          "code": "", "error": "", "locked": null, "locked_raw": "", "limits": "", "final": "FILLED",
                                          "filled": 0.0, "events": [], "result": "ok"}]});
            f["steps"].as_array_mut().unwrap().push(step);
        })),
        ("a_purchase_with_no_fee", with(&|f| {
            let step = json!({"kind": "buy", "skip": false, "error": "", "reads": [], "lists": [], "fields": "", "withdrawn": "",
                              "cap": 52, "ask": 50, "shares": 1.93, "exec_reads": 1, "exec_at": 1540,
                              "exec": {"shares": 1.93, "value": 0.965, "fee_shares": 0.0, "fee_usdt": 0.0},
                              "orders": [{"sent": 9000, "ms": 40, "hash": "0xabc", "id": "", "queued": 0, "connect": null,
                                          "code": "", "error": "网络错误", "locked": null, "locked_raw": "", "limits": "", "final": "FILLED",
                                          "filled": 1.93, "events": [], "result": "lost"}]});
            f["steps"].as_array_mut().unwrap().push(step);
        })),
        ("a_purchase_known_by_its_events_alone", with(&|f| {
            let seen = json!([{"type": "orderAccepted", "note": "", "at": 9, "ts": 1},
                              {"type": "orderTransactionSubmitted", "note": "", "at": 288, "ts": 280},
                              {"type": "orderTransactionSuccess", "note": "1.93 份 × 50¢，手续费 0.0386 份", "at": 2358, "ts": 2350}]);
            let step = json!({"kind": "buy", "skip": false, "error": "", "reads": [], "lists": [], "fields": "", "withdrawn": "",
                              "resting": false, "cap": 52, "ask": 50, "shares": 1.93, "exec": null, "exec_reads": 6,
                              "exec_error": "HTTP 503: matches unavailable",
                              "orders": [{"sent": 9000, "ms": 40, "hash": "0xabc", "id": "id9", "queued": 0, "connect": null,
                                          "code": "", "error": "", "locked": null, "locked_raw": "", "limits": "", "final": "查不到",
                                          "filled": 0.0, "events": seen, "result": "ok"}]});
            f["steps"].as_array_mut().unwrap().push(step);
        })),
        ("a_purchase_refused", with(&|f| {
            let order = |code: &str| json!({"sent": 9000, "ms": 40, "hash": "0xabc", "id": "", "queued": 0, "connect": null,
                                            "code": code, "error": "HTTP 400: no", "locked": null, "locked_raw": "", "limits": "",
                                            "final": "", "filled": 0.0, "events": [], "result": "refused"});
            let step = json!({"kind": "buy", "skip": false, "error": "", "reads": [], "lists": [], "fields": "", "withdrawn": "",
                              "cap": 52, "ask": 50, "shares": 1.93, "exec": null, "exec_reads": 0,
                              "orders": [order("create_order_price_out_of_range")]});
            f["steps"].as_array_mut().unwrap().push(step);
        })),
        ("a_purchase_refused_with_no_code", with(&|f| {
            let step = json!({"kind": "buy", "skip": false, "error": "", "reads": [], "lists": [], "fields": "", "withdrawn": "",
                              "cap": 52, "ask": 50, "shares": 1.93, "exec": null, "exec_reads": 0,
                              "orders": [{"sent": 9000, "ms": 40, "hash": "0xabc", "id": "", "queued": 0, "connect": null,
                                          "code": "", "error": "HTTP 400: no", "locked": null, "locked_raw": "", "limits": "",
                                          "final": "", "filled": 0.0, "events": [], "result": "refused"}]});
            f["steps"].as_array_mut().unwrap().push(step);
        })),
        ("only_the_default_burst", with(&|f| f["steps"] = json!([f["steps"][0], f["steps"][1]]))),
        ("nothing_done", with(&|f| {
            f["steps"] = json!([]);
            f["stopped"] = json!("测试单做不出来（价格必须大于 0）");
            f["feed"] = json!("没连上：网络错误");
        })),
    ]
}

/// The small parts' inputs: [what, input] — their outputs are in the vector.
fn trial_units() -> Vec<(&'static str, Value)> {
    let event = |kind: &str, more: Value| {
        let mut data = json!({"type": kind, "orderId": "77", "orderHash": "0xAbC", "walletAddress": FAKE_ADDRESS, "timestamp": 1_000_250});
        for (k, v) in more.as_object().cloned().unwrap_or_default() {
            data[k] = v;
        }
        data
    };
    let fill = json!({"executedPriceWei": "500000000000000000", "executedSizeWei": "1930000000000000000", "executedValueWei": "965000000000000000"});
    let mut out = vec![];
    for text in [
        "HTTP 400: maker 0x8ba1f109551bD432803012645Ac136ddd64DBA72 has no funds",
        "0x1234567 stays, 0x12345678 goes, 0X00000000AB goes",
        "hash 0xabcdef0123456789abcdef0123456789abcdef0123456789abcdef0123456789.",
        "00x123456789 x0x1 0x 0",
        "没有十六进制",
        "",
    ] {
        out.push(("scrub", json!(text)));
    }
    for text in ["OPEN", "create_order_x9", "", "a b", "a-b", "订单", &"a".repeat(40), &"a".repeat(41)] {
        out.push(("plain", json!(text)));
    }
    for text in [
        "2026-12-04T13:07:15.312Z",
        "2026-12-04T13:07:15Z",
        "2026-12-04T13:07:15.3Z",
        "2026-12-04T13:07:15.123456789Z",
        "2026-12-04T13:07:15.1234567890Z",
        "2026-12-04T21:07:15.312+08:00",
        "2026-12-04T08:07:15-05:00",
        "2026-12-04T13:07:15.312+0800",
        "2026-12-04T13:07:15.312",
        "2026-12-04 13:07:15.312Z",
        "2026-12-04T13:07:15,312Z",
        "2026-12-04T13:07:15.Z",
        "2026-13-04T13:07:15Z",
        "2026-12-32T13:07:15Z",
        "2026-12-00T13:07:15Z",
        "2026-00-04T13:07:15Z",
        "2026-12-04T24:07:15Z",
        "2026-12-04T13:60:15Z",
        "2026-12-04T13:07:60Z",
        "2026-12-04T23:59:59.999Z",
        "1970-01-01T00:00:00Z",
        "2026-12-04T13:07:1xZ",
        "2026-12-04T13:07:15+0a:00",
        "2026-12-04T13:07:15*08:00",
        "2026-12-04T13:07:15+08-00",
        "1796389635312",
        "1796389635",
        "99999999999",
        "100000000000",
        " 1796389635312 ",
        "12345678901234567",
        "",
        "soon",
        "２０２６-12-04T13:07:15Z",
        "-1796389635312",
    ] {
        out.push(("stamp_ms", json!(text)));
    }
    for row in [
        json!({"status": "OPEN", "id": "1", "order": {"salt": "1", "hash": "0x"}, "amount": "5", "a b": 1, "z": {}, "订": 2}),
        json!({}),
        json!({(&"k".repeat(200)): 1, "b": {(&"n".repeat(40)): 1, "c": 2, "d": 3}, "a": [1, 2], "e": {(&"m".repeat(40)): 1, (&"q".repeat(40)): 2, (&"r".repeat(40)): 2, (&"s".repeat(40)): 2, (&"t".repeat(40)): 2, (&"u".repeat(40)): 2, (&"v".repeat(40)): 2, (&"w".repeat(40)): 2}}),
    ] {
        out.push(("field_names", row));
    }
    for data in [
        event("orderAccepted", json!({})),
        event("orderNotAccepted", json!({"reason": "noMarketMatch", "settlementId": null})),
        event("orderNotAccepted", json!({"reason": "no match!"})),
        event("orderNotAccepted", json!({})),
        event("orderCancelled", json!({"reason": "selfTradePrevention"})),
        event("orderCancelled", json!({})),
        event("orderExpired", json!({"reason": "late"})),
        event("orderMarketMatchPlan", json!({"amount": "1930000000000000000", "amountFilled": "0", "plannedFill": "1500000000000000000", "remainderCancelled": "430000000000000000"})),
        event("orderMarketMatchPlan", json!({"plannedFill": "1500000000000000000"})),
        event("orderMarketMatchPlan", json!({"remainderCancelled": "1500000000000000000"})),
        event("orderTransactionSubmitted", json!({"kind": "PURCHASE", "isMaker": false, "fill": fill})),
        event("orderTransactionSuccess", json!({"fill": fill, "fee": {"amountWei": "38600000000000000", "type": "SHARES"}})),
        event("orderTransactionSuccess", json!({"fill": fill, "fee": {"amountWei": "19300000000000000", "type": "COLLATERAL"}})),
        event("orderTransactionSuccess", json!({"fee": {"amountWei": "19300000000000000", "type": "SHARES"}})),
        event("orderTransactionFailed", json!({"fill": {"executedSizeWei": "1930000000000000000"}})),
        event("orderTransactionFailed", json!({"fill": {"executedPriceWei": "500000000000000000"}})),
        event("orderTransactionFailed", json!({})),
        event("somethingNew", json!({"reason": "x", "fill": fill})),
        json!({}),
    ] {
        out.push(("event_note", data));
    }
    // (the feed's events, the order's hash, its id, the moment it was handed over)
    let feed = json!([
        [1_000_259, event("orderAccepted", json!({"timestamp": 1_000_251}))],
        [1_000_300, {"type": "orderAccepted", "orderId": "78", "orderHash": "0xother", "timestamp": 1_000_290}],
        [1_000_509, event("orderNotAccepted", json!({"reason": "noMarketMatch", "timestamp": 1_000_501}))],
        [1_000_600, {"type": "orderCancelled", "orderId": "77", "timestamp": 0}],
        [1_000_700, {"type": "order cancelled", "orderHash": "0xABC", "timestamp": "1000690"}],
        [1_000_800, {"type": "orderExpired", "orderHash": "", "orderId": ""}],
    ]);
    for (hash, id) in [("0xabc", "77"), ("0xabc", ""), ("", "77"), ("", ""), ("0xzzz", "zz")] {
        out.push(("events_of", json!({"events": feed, "hash": hash, "id": id, "sent": 1_000_250})));
    }
    let seen = |kinds: &[(&str, Value)]| json!(kinds.iter().map(|(k, ts)| json!({"type": k, "note": "", "at": 0, "ts": ts})).collect::<Vec<_>>());
    for events in [
        seen(&[("orderAccepted", json!(1)), ("orderNotAccepted", json!(251))]),
        seen(&[("orderNotAccepted", json!(251)), ("orderAccepted", json!(1))]),
        seen(&[("orderAccepted", json!(1)), ("orderTransactionSuccess", json!(400)), ("orderMarketMatchPlan", json!(260)), ("orderCancelled", json!(300))]),
        seen(&[("orderAccepted", json!(5)), ("orderCancelled", json!(300))]),
        seen(&[("orderAccepted", json!(5)), ("orderTransactionSubmitted", json!(280))]),
        seen(&[("orderAccepted", json!(5)), ("orderExpired", json!(300_005))]),
        seen(&[("orderAccepted", json!(1))]),
        seen(&[("orderNotAccepted", json!(251))]),
        seen(&[("orderAccepted", Value::Null), ("orderNotAccepted", json!(251))]),
        seen(&[("orderAccepted", json!(1)), ("orderNotAccepted", Value::Null)]),
        seen(&[]),
    ] {
        out.push(("bump_of", events));
    }
    for xs in [json!([]), json!([7]), json!([3, 1]), json!([5, 1, 3]), json!([4, 1, 3, 2]), json!([9, 9, 1, 9, 1, 1])] {
        out.push(("middle", xs));
    }
    // (an order as the record keeps one: its last word, its fills, its events)
    let kept = |last: &str, filled: f64, kinds: &[&str]| {
        json!({"final": last, "filled": filled, "events": kinds.iter().map(|k| json!({"type": k, "note": "", "at": 0, "ts": 0})).collect::<Vec<_>>()})
    };
    for order in [
        kept("CANCELLED", 0.0, &["orderAccepted", "orderNotAccepted"]),
        kept("FILLED", 0.0, &[]),
        kept("filled", 0.0, &[]),
        kept("OPEN", 0.01, &[]),
        kept("", 0.0, &["orderAccepted", "orderMarketMatchPlan"]),
        kept("", 0.0, &["orderTransactionSubmitted"]),
        kept("", 0.0, &["orderTransactionFailed"]),
        kept("", 0.0, &["theOrderTransaction", "orderMarketMatchPlanned", "orderCancelled", "orderExpired"]),
        json!({}),
    ] {
        out.push(("matched", order));
    }
    for order in [
        kept("CANCELLED", 0.0, &[]),
        kept("FILLED", 0.5, &["orderAccepted"]),
        kept("OPEN", 0.0, &["orderAccepted"]),
        kept("查不到", 0.0, &["orderAccepted"]),
        kept("", 0.0, &[]),
        kept("", 0.0, &["orderAccepted", "orderNotAccepted"]),
        kept("OPEN", 0.0, &["orderMarketMatchPlan"]),
        kept("OPEN", 0.0, &["orderCancelled"]),
        kept("OPEN", 0.0, &["orderTransactionSubmitted"]),
        kept("查不到", 0.0, &["orderExpired"]),
        kept("OPEN", 0.0, &["orderTransactionSuccess", "orderNotAcceptedYet", "somethingNew"]),
        json!({}),
    ] {
        out.push(("over", order));
    }
    // (an order as the trial holds one — its last word, its fills, its id — and what a read of it says)
    let held = |last: &str, filled: f64, id: &str| json!({"final": last, "filled": filled, "id": id});
    let said = |status: &str, filled: f64, error: &str, id: &str| {
        json!({"status": status, "filled": filled, "error": error, "fields": "id,status", "id": id})
    };
    for (order, word) in [
        // a read that failed: nothing of it is written
        (held("OPEN", 0.5, "7"), said("失败", 0.0, "网络错误 (TimeoutError: timed out)", "")),
        // Predict knows nothing of the order: that is its last word, and nothing else is written
        (held("OPEN", 0.5, "7"), said("查不到", 0.0, "", "")),
        // Predict knows it: its word, its fills, its id — the id it has already is kept
        (held("", 0.0, ""), said("CANCELLED", 0.0, "", "9")),
        (held("OPEN", 0.0, "7"), said("FILLED", 1.93, "", "")),
        (held("OPEN", 0.0, "7"), said("OPEN", 0.25, "", "9")),
        (held("", 0.0, ""), said("OPEN", 0.0, "", "")),
    ] {
        out.push(("read_into", json!({"order": order, "word": word})));
    }
    out
}

fn trial_unit(what: &str, input: &Value) -> Value {
    use taker::trial::{bump_of, event_note, events_of, field_names, matched, middle, over, plain, scrub};
    let text = input.as_str().unwrap_or("");
    match what {
        "scrub" => json!(scrub(text)),
        "plain" => json!(plain(text)),
        "stamp_ms" => json!(crate::util::stamp_ms(text)),
        "field_names" => json!(field_names(input.as_object().unwrap())),
        "event_note" => json!(event_note(input)),
        "events_of" => {
            let events: Vec<(i64, Value)> = input.arr("events").iter().map(|e| (e[0].as_i64().unwrap(), e[1].clone())).collect();
            json!(events_of(&events, input.sv("hash"), input.sv("id"), input.i("sent")))
        }
        "bump_of" => json!(bump_of(input.as_array().unwrap())),
        "middle" => json!(middle(&input.as_array().unwrap().iter().map(|x| x.as_i64().unwrap()).collect::<Vec<_>>())),
        "matched" => json!(matched(input.as_object().unwrap())),
        "over" => json!(over(input)),
        "read_into" => {
            let w = &input["word"];
            let word = taker::trial::Word { status: w.s("status"), filled: w.f("filled"), error: w.s("error"), fields: w.s("fields"), id: w.s("id") };
            let mut order = input["order"].as_object().cloned().unwrap();
            let known = taker::trial::read_into(&mut order, &word);
            json!({"order": order, "known": known})
        }
        other => panic!("no such part: {other}"),
    }
}

#[test]
fn the_wallet_s_events_come_over_a_connection_of_their_own() {
    use crate::stream::WalletFeed;
    use futures_util::{SinkExt, StreamExt};
    use tokio_tungstenite::tungstenite::Message;
    run(async {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let port = listener.local_addr().unwrap().port();
        // (what the feed sends, connection by connection; "gone" once a connection is let go)
        let heard: Rc<RefCell<Vec<Value>>> = Rc::new(RefCell::new(vec![]));
        let kept = heard.clone();
        tokio::task::spawn_local(async move {
            let send = |v: Value| Message::text(v.to_string());
            let text = |frame: Option<Result<Message, tokio_tungstenite::tungstenite::Error>>| -> Option<Value> {
                match frame {
                    Some(Ok(Message::Text(text))) => serde_json::from_str(text.as_str()).ok(),
                    _ => None,
                }
            };
            // the first connection: the subscription taken; a heartbeat, an event of the wallet's, one of another wallet's;
            // closed once the heartbeat has come back
            let (tcp, _) = listener.accept().await.unwrap();
            let key = Rc::new(RefCell::new(String::new()));
            let seen = key.clone();
            // (the handshake's own callback type: its refusal is a whole HTTP response)
            #[allow(clippy::result_large_err)]
            let greeted = move |req: &tokio_tungstenite::tungstenite::handshake::server::Request, resp| {
                *seen.borrow_mut() = req.headers().get("x-api-key").and_then(|v| v.to_str().ok()).unwrap_or("").to_string();
                Ok(resp)
            };
            let mut ws = tokio_tungstenite::accept_hdr_async(tcp, greeted).await.unwrap();
            kept.borrow_mut().push(json!({"key": *key.borrow()}));
            let frame = text(ws.next().await);
            kept.borrow_mut().extend(frame);
            ws.send(send(json!({"type": "R", "requestId": 1, "success": true}))).await.unwrap();
            ws.send(send(json!({"type": "M", "topic": "heartbeat", "data": 7}))).await.unwrap();
            let event = |topic: &str, id: &str| json!({"type": "M", "topic": topic, "data": {"type": "orderAccepted", "orderId": id}});
            ws.send(send(event("predictWalletEvents/tok.en", "5"))).await.unwrap();
            ws.send(send(event("predictWalletEvents/another", "6"))).await.unwrap();
            ws.send(Message::binary(event("predictWalletEvents/tok.en", "7").to_string().into_bytes())).await.unwrap();
            let frame = text(ws.next().await);
            kept.borrow_mut().extend(frame);
            let _ = ws.close(None).await;
            // the second: the subscription refused, in words that carry the token
            let (tcp, _) = listener.accept().await.unwrap();
            let mut ws = tokio_tungstenite::accept_async(tcp).await.unwrap();
            let _ = ws.next().await;
            let no = json!({"code": "invalid_credentials", "message": "token tok.en is no good"});
            ws.send(send(json!({"type": "R", "requestId": 1, "success": false, "error": no}))).await.unwrap();
            while let Some(Ok(_)) = ws.next().await {}
            // the third: the subscription never answered; let go by the feed
            let (tcp, _) = listener.accept().await.unwrap();
            let mut ws = tokio_tungstenite::accept_async(tcp).await.unwrap();
            while let Some(Ok(frame)) = ws.next().await {
                if frame.is_close() {
                    break;
                }
            }
            kept.borrow_mut().push(json!("gone"));
        });
        let url = format!("ws://127.0.0.1:{port}/ws");
        let until = |done: Box<dyn Fn() -> bool>| async move {
            let began = crate::util::mono();
            while !done() && crate::util::mono() - began < 5.0 {
                crate::sync::sleep(0.005).await;
            }
            done()
        };
        // subscribed: its events kept as they come, each with the moment it came; the heartbeat sent back; closed by Predict:
        // said so, the events kept
        let feed = WalletFeed::open(&url, vec![("x-api-key".into(), "k".into())], "tok.en");
        assert!(feed.state.borrow().is_empty() && !feed.ok());
        assert!(feed.ready(5.0).await && feed.ok());
        let f = feed.clone();
        assert!(until(Box::new(move || *f.state.borrow() != "ok")).await);
        assert_eq!(*feed.state.borrow(), "连接断了");
        let events = feed.events.borrow().clone();
        let data: Vec<&Value> = events.iter().map(|(_, d)| d).collect();
        assert_eq!(data, [&json!({"type": "orderAccepted", "orderId": "5"}), &json!({"type": "orderAccepted", "orderId": "7"})]);
        assert!(events.iter().all(|(at, _)| (crate::util::now_ms() - at).abs() < 10_000));
        let subscribe = json!({"method": "subscribe", "requestId": 1, "params": ["predictWalletEvents/tok.en"]});
        assert_eq!(*heard.borrow(), [json!({"key": "k"}), subscribe, json!({"method": "heartbeat", "data": 7})]);
        // refused: why, never with the token in it
        let feed = WalletFeed::open(&url, vec![], "tok.en");
        assert!(!feed.ready(5.0).await);
        assert_eq!(*feed.state.borrow(), "订阅被拒绝：invalid_credentials：token … is no good");
        feed.close();
        // not answered within the wait: no word yet; let go, the connection is closed
        let feed = WalletFeed::open(&url, vec![], "tok.en");
        assert!(!feed.ready(0.2).await && feed.state.borrow().is_empty());
        feed.close();
        let h = heard.clone();
        assert!(until(Box::new(move || h.borrow().last() == Some(&json!("gone")))).await);
        feed.close(); // (again: nothing to do)
        // nothing listening: said at once
        let nobody = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let dead = nobody.local_addr().unwrap().port();
        drop(nobody);
        let feed = WalletFeed::open(&format!("ws://127.0.0.1:{dead}/ws"), vec![], "tok.en");
        assert!(!feed.ready(5.0).await);
        assert!(feed.state.borrow().starts_with("没连上："), "{}", feed.state.borrow());
    });
}

#[test]
fn the_trial_does_what_its_vector_says() {
    run(async {
        let v = crate::parity::vectors("trial-rust.json");
        assert_eq!(v.arr("runs").iter().map(|c| c.sv("name")).collect::<Vec<_>>(), TRIAL_RUNS);
        for case in v.arr("runs") {
            let name = case.sv("name");
            let (text, found, r) = trial_done(name).await;
            // (where they differ said in a line or two — the VM's update shows the last lines of the tests' output alone)
            let differ = json_diffs(&found, &case["found"], 12);
            assert!(differ.is_empty(), "{name}: what is kept differs (got ≠ want): {}", differ.join(" ; "));
            let told = json!(text.split('\n').collect::<Vec<_>>());
            let differ = json_diffs(&told, &case["lines"], 6);
            assert!(differ.is_empty(), "{name}: what is told differs (got ≠ want): {}", differ.join(" ; "));
            // (what is told is made of what is kept, and of nothing else)
            assert_eq!(json!(taker::trial::trial_report(&case["found"])), case["lines"], "{name}");
            // nothing of the account in what the operator is told: no hash, no address, no order id, no token
            assert_eq!(taker::trial::scrub(&text), text, "{name}");
            let jwt = r.me.borrow().api.jwt.borrow().clone();
            assert!(!jwt.is_empty() && !text.contains(&jwt), "{name}");
            // (an order of the run's is at Predict to look for — but in the runs where none got there)
            assert!(!r.api.orders.borrow().is_empty() || matches!(name, "refused" | "paused_at_once"), "{name}");
            for (hash, row) in r.api.orders.borrow().iter() {
                assert!(!text.contains(hash.as_str()) && !text.contains(row.sv("id")), "{name}: {}", row.sv("id"));
            }
            // … and no address, no token in what is kept
            let kept = found.to_string().to_lowercase();
            let wallet = r.me.borrow().wallet.clone().unwrap();
            for secret in [FAKE_ADDRESS, wallet.signer.as_str(), wallet.maker.as_str(), jwt.as_str()] {
                assert!(!kept.contains(&secret.to_lowercase()), "{name}");
            }
            let t = r.me.borrow();
            assert!(!t.trialing && !t.testing && !t.speeding, "{name}: the mark is off");
            // a fill spent some of the balance: read again at once
            let spent =
                found.arr("steps").iter().flat_map(|s| s.arr("orders")).filter_map(Value::as_object).any(taker::trial::matched);
            assert_eq!(t.balance_ms == 0, spent, "{name}: the balance read again after a fill");
            assert!(t.usdt.is_some(), "{name}");
        }
    });
}

#[test]
fn the_trial_s_refusals_are_the_vector_s() {
    run(async {
        let v = crate::parity::vectors("trial-rust.json");
        let gates = v["gates"].as_object().unwrap();
        assert_eq!(gates.keys().map(String::as_str).collect::<Vec<_>>(), TRIAL_GATES);
        for name in TRIAL_GATES {
            assert_eq!(trial_gate(name).await, gates[name].as_str().unwrap(), "{name}");
        }
    });
}

#[test]
fn the_last_trial_is_told_again_as_the_vector_says() {
    run(async {
        let v = crate::parity::vectors("trial-rust.json");
        let lasts = v["lasts"].as_object().unwrap();
        assert_eq!(lasts.keys().map(String::as_str).collect::<Vec<_>>(), TRIAL_LASTS);
        for name in TRIAL_LASTS {
            assert_eq!(trial_last(name).await, lasts[name].as_str().unwrap(), "{name}");
        }
        // (the vector is this version's own work: what it must say is said here)
        let plain: Vec<&str> = v["runs"][0].arr("lines").iter().filter_map(Value::as_str).collect();
        assert_eq!(lasts["none"], "还没有做过小单实测（结果保留 90 天）：发 /trial 做一次");
        assert_eq!(lasts["after_a_run"], plain.join("\n"));
        assert_eq!(lasts["newest_of_two"], "🧪 后一次\n第二行");
        assert_eq!(lasts["same_moment"], "🧪 trial:c\n第二行");
        assert_eq!(lasts["trialing"], "⏳ 小单实测正在进行，等它的结果");
        assert_eq!(lasts["whatever_the_taker_does"], "🧪 上一次\n第二行");
        // cut short: the head and the first step as the whole run told them, then no other step, then that it was cut short
        let cut: Vec<&str> = lasts["cut_short"].as_str().unwrap().split('\n').collect();
        let b = plain.iter().position(|l| l.starts_with("【B】")).unwrap();
        assert_eq!(cut[..b], plain[..b]);
        assert!(!cut.iter().any(|l| l.starts_with("【B】") || l.starts_with("【C】")), "{cut:?}");
        assert_eq!(cut.last(), Some(&"⚠️ 这一次没做完就中断了（服务中途停了或重启了）：上面是当时已经查到的部分"));
        assert_eq!(cut.iter().filter(|l| l.starts_with("⚠️ 这一次没做完")).count(), 1);
    });
}

#[test]
fn the_trial_s_reports_and_small_parts_are_the_vector_s() {
    let v = crate::parity::vectors("trial-rust.json");
    let reports = trial_reports(&v["runs"][0]["found"]);
    assert_eq!(reports.len(), v.arr("reports").len());
    for ((name, found), case) in reports.iter().zip(v.arr("reports")) {
        assert_eq!((*name, found), (case.sv("name"), &case["found"]), "the vector's records are these");
        assert_eq!(json!(taker::trial::trial_report(found)), case["lines"], "{name}");
    }
    let units = trial_units();
    assert_eq!(units.len(), v.arr("units").len());
    for ((what, input), case) in units.iter().zip(v.arr("units")) {
        assert_eq!((&json!(what), input), (&case[0], &case[1]), "the vector's inputs are these");
        assert_eq!(trial_unit(what, input), case[2], "{what}: {input}");
    }
}

#[test]
fn the_trial_s_orders_and_requests() {
    use crate::wallet::{MAX_SALT, SKIP_RESERVED, keccak};
    run(async {
        let (_, found, r) = trial_done("reserved_buy").await;
        let bodies = r.created();
        let orders: Vec<&Value> = found.arr("steps").iter().flat_map(|s| s.arr("orders").iter()).collect();
        assert_eq!((bodies.len(), orders.len()), (22, 22));
        let mut salts = HashSet::new();
        for (n, (body, kept)) in bodies.iter().zip(&orders).enumerate() {
            let (data, order) = (&body["data"], &body["data"]["order"]);
            // a MARKET buy of Up that may pay its price and no more, the whole of it or nothing held back
            assert_eq!((data.sv("strategy"), data.sv("slippageBps"), &data["isMinAmountOut"]), ("MARKET", "0", &json!(false)), "{n}");
            assert_eq!((&order["side"], order.sv("tokenId")), (&json!(0), TOKEN_UP), "{n}");
            // a dollar at a cent a share; the purchase (the last one) capped 2¢ above the 50¢ ask, the fewest shares that cost a dollar
            let (price, pays, shares) =
                if n < 21 { (WEI / 100, WEI, 100 * WEI) } else { (52 * WEI / 100, 10_036 * WEI / 10_000, 193 * WEI / 100) };
            let wei = |v: &Value| v.as_str().unwrap().parse::<u128>().unwrap();
            assert_eq!((wei(&data["pricePerShare"]), wei(&order["makerAmount"]), wei(&order["takerAmount"])), (price, pays, shares), "{n}");
            // the balance held for the orders on their way is skipped in step C alone
            let policy = data.get("reservedBalancePolicy").and_then(Value::as_str);
            assert_eq!(policy, if (11..21).contains(&n) { Some(SKIP_RESERVED) } else { None }, "{n}");
            // signed to expire five minutes after it is handed over; a salt of its own, the same on every run of this moment
            assert_eq!(order.sv("expiration"), ((found.i("at") + kept.i("sent")) / 1000 + 300).to_string(), "{n}");
            let seed = keccak(format!("trial|{}|{n}", found.i("at")).as_bytes());
            let salt = u64::from_be_bytes(seed[..8].try_into().unwrap()) % MAX_SALT;
            assert_eq!(order.sv("salt"), salt.to_string(), "{n}");
            assert!(salts.insert(salt), "{n}");
            assert_eq!(order.sv("hash").to_lowercase(), kept.sv("hash"), "{n}");
        }
        // what is asked of Predict, in its order: the sign-in, the market, its book; A — the order, its word by its hash until it
        // is final, its lists; B and C — ten orders, then the word of each one taken; D — the book, the order, its word, its fills
        let calls: Vec<String> = r
            .api
            .calls
            .borrow()
            .iter()
            .map(|call| match call.as_str() {
                "GET /auth/message" | "POST /auth" => "a".into(),
                "POST /orders" => "P".into(),
                "GET /markets/77001" => "m".into(),
                "GET /markets/77001/orderbook" => "b".into(),
                c if c.starts_with("GET /categories/btc-updown-15m-") => "c".into(),
                c if c.starts_with("GET /orders/matches?") => "x".into(),
                c if c.starts_with("GET /orders?first=150&status=") => format!("[{}]", c.rsplit('=').next().unwrap()),
                c if c.starts_with("GET /orders/0x") => "r".into(),
                other => format!("<{other}>"),
            })
            .collect();
        // (the book read again before each burst)
        let want = ["aacmb", "Pr[OPEN]rr[CANCELLED]", "bPPPPPPPPPPrr", "bPPPPPPPPPPrrrrrrrrrr", "bPrrrx"];
        assert_eq!(calls.concat(), want.concat());
    });
}

#[test]
fn the_trial_is_asked_for_from_the_console_the_script_and_telegram() {
    run(async {
        let r = trial_rig(&[]);
        // "sell" is no trial: how to ask, by every way in
        let usage = taker::trial::TRIAL_USAGE;
        assert_eq!(control::control(&r.me, "trial", "sell").await, usage);
        assert_eq!(control::command(&r.me, "/trial", "sell").await, usage);
        let (q, mut h) = (HashMap::new(), HashMap::new());
        h.insert("x-rt".to_string(), "1".to_string());
        let said = crate::server::route(&r.me, "", "POST", "/api/control", &q, &h, br#"{"action":"trial","arg":"sell"}"#).await;
        assert!(said.status == 200 && said.body.contains("用法：/trial"), "{}", said.body);
        assert!(control::command(&r.me, "/help", "").await.contains("/trial 小单实测"));
        assert!(r.created().is_empty());
        // asked for with nothing more: the 21 cent orders; with "buy" (in any case): the purchase too
        let said = crate::server::route(&r.me, "", "POST", "/api/control", &q, &h, br#"{"action":"trial"}"#).await;
        assert!(said.body.contains("🧪 小单实测") && !said.body.contains("【D】"), "{}", said.body);
        assert_eq!(r.created().len(), 21);
        let r = trial_rig(&[]);
        let said = control::command(&r.me, "/trial", " BUY ").await;
        assert!(said.starts_with("🧪 小单实测") && said.contains("【D】真实买入"), "{said}");
        assert_eq!(r.created().len(), 22);
        let r = trial_rig(&[]);
        let told = control::control(&r.me, "trial", "buy").await;
        assert!(told.contains("【D】真实买入"));
        // "last": that one's result again, by every way in — and nothing more is sent
        let sent = r.created().len();
        assert_eq!(control::control(&r.me, "trial", "last").await, told);
        assert_eq!(control::command(&r.me, "/trial", "LAST").await, told);
        let said = crate::server::route(&r.me, "", "POST", "/api/control", &q, &h, br#"{"action":"trial","arg":"last"}"#).await;
        assert_eq!(serde_json::from_str::<Value>(&said.body).unwrap(), json!({"ok": true, "message": told}));
        assert_eq!(r.created().len(), sent);
        // Telegram: a trial that sends orders asks first, and says at once that it is under way when its yes is tapped; one
        // asked for the last result, or mistyped, is answered and no more
        let fake = FakeTelegram::new(|_| Ok(br#"{"ok":true,"result":true}"#.to_vec()));
        let tg = Rc::new(crate::telegram::Telegram::new("", &[], 42, true, true, "222:commands", fake.clone()));
        *tg.handler.borrow_mut() = Some(Rc::new(|c: String, a: String| Box::pin(async move { format!("答复 {c}[{a}]") })));
        for (n, text) in ["/trial last", "/trial", "/trial  Buy ", "/trial sell"].iter().enumerate() {
            tg.on_update(&json!({"update_id": n + 1, "message": {"text": text, "chat": {"id": 42}, "from": {"id": 42}}}));
            settle_tasks().await;
            tg.drain(2.0).await;
            let yes = fake.last("sendMessage")["reply_markup"]["inline_keyboard"][0][0]["callback_data"].clone();
            if yes.is_string() {
                tg.on_update(&json!({"update_id": 9, "callback_query": {"id": "q", "data": yes, "from": {"id": 42},
                                     "message": {"message_id": 70 + n, "chat": {"id": 42}}}}));
                settle_tasks().await;
                tg.drain(2.0).await;
            }
        }
        let texts: Vec<String> =
            fake.calls.borrow().iter().filter(|(m, _)| m == "sendMessage").map(|(_, b)| b.s("text")).collect();
        let asked: Vec<&String> = texts.iter().filter(|t| t.contains("确定要做小单实测")).collect();
        assert!(asked.len() == 2 && asked[1].contains("真实买入约 $1"), "{asked:?}");
        let texts: Vec<&String> = texts.iter().filter(|t| !t.contains("确定要做小单实测")).collect();
        let under_way = "🧪 小单实测中（约 21 张 $1 的市价买单，每张最高 1¢，不会成交；/trial buy 另外真实买入约 $1），约半分钟后发来结果…";
        assert_eq!(
            texts,
            ["答复 /trial[last]", under_way, "答复 /trial[]", under_way, "答复 /trial[buy]", "答复 /trial[sell]"],
            "{texts:?}"
        );
    });
}

#[test]
fn one_trial_at_a_time_and_a_burst_s_orders_are_out_together() {
    run(async {
        let r = trial_rig(&[]);
        // every order's request really waits: a new connection's handshake, then Predict's answer
        r.api.connect_delay.set(0.01);
        r.api.create_delay.set(0.02);
        let me = r.me.clone();
        let first = tokio::task::spawn_local(async move { taker::trial::trial(&me, "").await });
        while r.api.created.borrow().is_empty() {
            crate::sync::sleep(0.001).await;
        }
        assert!(r.me.borrow().trialing);
        // asked again meanwhile: told to wait, and the one under way keeps its mark; no order test, no speed test beside it
        let again = taker::trial::trial(&r.me, "").await;
        assert!(again.contains("小单实测正在进行，等它的结果"), "{again}");
        assert!(r.me.borrow().trialing);
        assert!(control::order_test(&r.me).await.contains("小单实测正在进行"));
        assert!(control::speed_test(&r.me, "").await.contains("小单实测正在进行"));
        assert!(!r.me.borrow().testing && !r.me.borrow().speeding);
        let text = first.await.unwrap();
        assert!(!r.me.borrow().trialing, "{text}");
        let found: Vec<Value> = r.me.borrow().store.items("trial:").map(|(_, v)| v.clone()).collect();
        let steps = found[0].arr("steps");
        assert_eq!((found.len(), steps.len(), r.created().len()), (1, 3, 21));
        for step in &steps[1..] {
            let orders = step.arr("orders");
            let sent: Vec<i64> = orders.iter().map(|o| o.i("sent")).collect();
            assert_eq!(sent, (0..10).map(|k| sent[0] + 50 * k).collect::<Vec<_>>(), "one every 50 ms");
            for (k, o) in orders.iter().enumerate() {
                assert_eq!((o.sv("result"), o.sv("final"), o.i("connect")), ("ok", "CANCELLED", 10), "{k}: {o}");
                // (its answer came after the last of them was handed over: none waited for another's)
                assert!(o.i("sent") + o.i("ms") > sent[9], "{k}: {o}");
            }
            // (the orders' own slots, more than the ten: none waited for another to come back)
            assert!(orders.iter().all(|o| o.i("queued") < 10), "{orders:?}");
        }
        assert!(text.contains("新建连接 10 次") && text.contains("新建连接 10 ms"), "{text}");
    });
}

#[test]
fn what_a_trial_has_found_is_kept_before_its_next_step() {
    run(async {
        let (r, args) = trial_run("buy_cancelled");
        let api = r.me.borrow().api.clone();
        // as each order is about to leave: the steps kept so far (-1: nothing kept yet), and whether the report is with them
        let seen: Rc<RefCell<Vec<(i64, bool)>>> = Rc::default();
        let (me, kept) = (Rc::downgrade(&r.me), seen.clone());
        *api.pre_send.borrow_mut() = Some(Rc::new(move || {
            let Some(me) = me.upgrade() else { return };
            let t = me.borrow();
            let found: Vec<&Value> = t.store.items("trial:").map(|(_, v)| v).collect();
            assert!(found.len() <= 1);
            kept.borrow_mut().push(found.first().map(|f| (f.arr("steps").len() as i64, f.has("lines"))).unwrap_or((-1, false)));
        }));
        let text = taker::trial::trial(&r.me, args).await;
        // nothing before the first order; step A before the first burst, both before the second, all three before the purchase
        let mut want = vec![(-1, false)];
        want.extend([(1, false); 10]);
        want.extend([(2, false); 10]);
        want.push((3, false));
        assert_eq!(*seen.borrow(), want);
        // … and at the end the purchase too, with what was told
        let t = r.me.borrow();
        let found: Vec<&Value> = t.store.items("trial:").map(|(_, v)| v).collect();
        assert_eq!((found.len(), found[0].arr("steps").len()), (1, 4));
        assert_eq!(found[0]["lines"], json!(text.split('\n').collect::<Vec<_>>()));
    });
}

#[test]
fn the_trial_waits_for_the_wallet_s_events_and_lets_go_of_them_however_it_ends() {
    use crate::stream::WalletFeed;
    use futures_util::{SinkExt, StreamExt};
    use tokio_tungstenite::tungstenite::Message;
    run(async {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let url = format!("ws://127.0.0.1:{}/ws", listener.local_addr().unwrap().port());
        // Predict's side: a connection's subscription taken after a moment (`silent`: never), the connection kept until the
        // feed lets go of it
        let (gone, asked, silent) = (Rc::new(Cell::new(0)), Rc::new(Cell::new(0)), Rc::new(Cell::new(false)));
        let (counted, heard, mute) = (gone.clone(), asked.clone(), silent.clone());
        tokio::task::spawn_local(async move {
            while let Ok((tcp, _)) = listener.accept().await {
                let (counted, heard, mute) = (counted.clone(), heard.clone(), mute.clone());
                tokio::task::spawn_local(async move {
                    let Ok(mut ws) = tokio_tungstenite::accept_async(tcp).await else { return };
                    let _ = ws.next().await;
                    heard.set(heard.get() + 1);
                    if !mute.get() {
                        crate::sync::sleep(0.05).await;
                        let _ = ws.send(Message::text(json!({"type": "R", "requestId": 1, "success": true}).to_string())).await;
                    }
                    while let Some(Ok(frame)) = ws.next().await {
                        if frame.is_close() {
                            break;
                        }
                    }
                    counted.set(counted.get() + 1);
                });
            }
        });
        let v = crate::parity::vectors("trial-rust.json");
        let told = |name: &str| v.arr("runs").iter().find(|c| c.sv("name") == name).map(|c| c["lines"].clone()).unwrap();
        // done to its end; stopped by a pause after its first step; let go of (the service stopping) in the middle of an
        // order's request, and while the subscription is still waited for
        for (n, name) in ["plain", "paused_midway", "cut", "cut_early"].into_iter().enumerate() {
            let cut = name.starts_with("cut");
            let (r, args) = trial_run(if cut { "plain" } else { name });
            silent.set(name == "cut_early");
            let feed = WalletFeed::open(&url, vec![], "tok.en");
            *r.stream.fake_feed.borrow_mut() = Some(feed.clone());
            *r.api.feed.borrow_mut() = Some(feed.clone());
            if cut {
                r.api.create_delay.set(30.0);
                r.me.borrow_mut().feed_wait_s = 30.0;
                let me = r.me.clone();
                let task = tokio::task::spawn_local(async move { taker::trial::trial(&me, "").await });
                let began = crate::util::mono();
                if name == "cut" {
                    while r.api.created.borrow().is_empty() && crate::util::mono() - began < 5.0 {
                        crate::sync::sleep(0.005).await;
                    }
                    assert!(r.me.borrow().trialing && feed.ok() && gone.get() == n);
                } else {
                    // (the subscription asked for, and the trial past its last read before the feed: waiting for the answer)
                    let read = || r.api.calls.borrow().iter().any(|c| c.ends_with("/orderbook"));
                    while (asked.get() != n + 1 || !read()) && crate::util::mono() - began < 5.0 {
                        crate::sync::sleep(0.005).await;
                    }
                    crate::sync::sleep(0.1).await;
                    assert!(asked.get() == n + 1 && read() && !task.is_finished());
                    assert!(r.me.borrow().trialing && feed.state.borrow().is_empty() && gone.get() == n);
                }
                task.abort();
                assert!(task.await.is_err());
                assert!(!r.me.borrow().trialing);
                assert_eq!(r.api.created.borrow().len(), usize::from(name == "cut"), "{name}");
            } else {
                // (subscribed a moment after it was asked for: waited for — the run is the one made with the events at hand)
                let text = taker::trial::trial(&r.me, args).await;
                assert_eq!(json!(text.split('\n').collect::<Vec<_>>()), told(name), "{name}");
            }
            let began = crate::util::mono();
            while gone.get() != n + 1 && crate::util::mono() - began < 5.0 {
                crate::sync::sleep(0.005).await;
            }
            assert_eq!(gone.get(), n + 1, "{name}: the connection is let go of");
        }
    });
}

#[test]
fn an_order_s_word_as_predict_gives_it() {
    run(async {
        let r = trial_rig(&[]);
        let api = r.me.borrow().api.clone();
        // its status in capitals however Predict writes it, its fills in shares, its id as text
        let row = json!({"id": 7, "status": "cancelled", "amountFilled": "1500000000000000000", "order": {"hash": "0xabc"}});
        r.api.orders.borrow_mut().insert("0xabc".into(), row.as_object().cloned().unwrap());
        let w = taker::trial::word(&api, Protocol::Legacy, "0xabc").await;
        assert_eq!((w.status.as_str(), w.filled, w.id.as_str(), w.error.as_str()), ("CANCELLED", 1.5, "7", ""));
        assert_eq!(w.fields, taker::trial::field_names(row.as_object().unwrap()));
        // an order Predict knows nothing of; a read that fails
        let w = taker::trial::word(&api, Protocol::Legacy, "0xnone").await;
        assert_eq!((w.status.as_str(), w.filled, w.id.as_str(), w.error.as_str(), w.fields.as_str()), ("查不到", 0.0, "", "", ""));
        r.api.order_reads.borrow_mut().push_back("timeout");
        let w = taker::trial::word(&api, Protocol::Legacy, "0xabc").await;
        assert_eq!((w.status.as_str(), w.filled, w.id.as_str(), w.fields.as_str()), ("失败", 0.0, "", ""));
        assert_eq!(w.error, "网络错误 (TimeoutError: timed out)");
    });
}

#[test]
fn a_step_waits_for_the_key_s_budget_and_no_longer_than_it_may() {
    use crate::predict::Pacer;
    use crate::util::mono;
    run(async {
        let wallet = Rc::new(Wallet::new(KEY, 56, "").unwrap());
        let paced = |per_min: f64| {
            let transport: Rc<dyn Transport> = FakePredict::new();
            PredictApi::new("https://api.predict.fun/v1", "k", Some(wallet.clone()), per_min, transport)
        };
        // no pace kept (nothing in hand, and nothing to wait for); a full burst in hand: off at once
        let (unpaced, full) = (paced(0.0), paced(6000.0));
        full.pacer.borrow_mut().tokens = Pacer::BURST;
        let began = mono();
        taker::trial::budget_wait(&unpaced, 5.0).await;
        taker::trial::budget_wait(&full, 5.0).await;
        assert!(mono() - began < 1.0);
        // an empty one filled at 100 a second: the 80 ms a burst takes
        let api = paced(6000.0);
        assert_eq!(api.pacer.borrow().tokens, 0.0);
        let began = mono();
        taker::trial::budget_wait(&api, 5.0).await;
        let took = mono() - began;
        assert!((0.06..2.0).contains(&took), "{took}");
        assert!(api.pacer.borrow().tokens >= Pacer::BURST - 0.02);
        // one that would take 80 s: the step goes on after what it may wait
        let api = paced(6.0);
        let began = mono();
        taker::trial::budget_wait(&api, 0.05).await;
        let took = mono() - began;
        assert!((0.04..2.0).contains(&took), "{took}");
        assert!(api.pacer.borrow().tokens < 1.0);
    });
}

#[test]
fn the_trial_s_clock() {
    use taker::trial::Pace;
    run(async {
        // a test's: the taker's own, moved on by a wait and never back
        let clock = Rc::new(Cell::new(5_000));
        let pace = Pace::new(Some(clock.clone()));
        assert_eq!((pace.ms(), pace.wall(7)), (0, 5_007));
        pace.until(40).await;
        assert_eq!((pace.ms(), clock.get()), (40, 5_040));
        pace.until(10).await;
        assert_eq!((pace.ms(), clock.get()), (40, 5_040));
        // the real one: ms since it began, a wait really waited
        let pace = Pace::new(None);
        assert!((pace.wall(0) - crate::util::now_ms()).abs() < 1000 && pace.wall(250) == pace.wall(0) + 250);
        assert!((0..1000).contains(&pace.ms()));
        pace.until(30).await;
        let at = pace.ms();
        assert!((29..1500).contains(&at), "{at}");
        pace.until(10).await; // (a moment gone by: no wait)
        assert!(pace.ms() - at < 1000);
    });
}

/// tests/vectors/trial-rust.json written anew from what this version does: `cargo test write_the_trial_s_vector --
/// --ignored`, then read the difference. (The Python version, frozen at 12-09, keeps to tests/vectors/trial.json as it was
/// then: since, the book is read again before each burst of cent orders — they go a read later.)
#[test]
#[ignore]
fn write_the_trial_s_vector() {
    run(async {
        let path = format!("{}/tests/vectors/trial-rust.json", env!("CARGO_MANIFEST_DIR"));
        let mut runs = vec![];
        for name in TRIAL_RUNS {
            let (text, found, _) = trial_done(name).await;
            runs.push(json!({"name": name, "found": found, "lines": text.split('\n').collect::<Vec<_>>()}));
        }
        let mut gates = serde_json::Map::new();
        for name in TRIAL_GATES {
            gates.insert(name.into(), json!(trial_gate(name).await));
        }
        let mut lasts = serde_json::Map::new();
        for name in TRIAL_LASTS {
            lasts.insert(name.into(), json!(trial_last(name).await));
        }
        // (the reports are made from the first run's record)
        let mut all = json!({"runs": runs, "gates": gates, "lasts": lasts, "reports": [], "units": []});
        let reports: Vec<Value> = trial_reports(&all["runs"][0]["found"])
            .into_iter()
            .map(|(name, found)| json!({"name": name, "lines": taker::trial::trial_report(&found), "found": found}))
            .collect();
        let units: Vec<Value> = trial_units().into_iter().map(|(what, input)| json!([what, input, trial_unit(what, &input)])).collect();
        all["reports"] = json!(reports);
        all["units"] = json!(units);
        std::fs::write(&path, serde_json::to_string(&all).unwrap() + "\n").unwrap();
    });
}

/// How long the last check before an order's bytes leave takes with 90 days of windows on record, 24 a day, settled — and two
/// days of orders not settled, 16 windows of ``each`` (a pre-sent order that bought nothing leaves its record: a few each is
/// what they hold; 225 each, every one of them kept, is far past it); with and without the day's two caps:
/// `cargo test --release bench_the_last_check -- --ignored --nocapture`.
#[test]
#[ignore]
fn bench_the_last_check() {
    run(async {
        for (capped, each) in [(false, 6), (true, 6), (false, 225), (true, 225)] {
            let caps = [("RULE_MAX_DAY_USD", "5000"), ("RULE_MAX_DAILY_LOSS_USD", "50000")];
            let r = rig(start() - 3_600_000, if capped { &caps } else { &[] });
            let now = r.clock.get();
            let hash = format!("0x{}", "cd".repeat(32));
            history(&r, 90 * 24, 3_600_000);
            {
                let mut t = r.me.borrow_mut();
                for w in 0..16i64 {
                    let at = now - w * 3 * 3_600_000;
                    let slug = format!("bench-{w}");
                    // (the first three bought their part)
                    let mut orders: Vec<Value> = (0..each)
                        .map(|k| {
                            let filled = if k < 3 { 60.0 } else { 0.0 };
                            json!({"hash": format!("0x{w:04}{k:060}"), "state": "final", "at": at - 2_000 + k * 60, "shares": 60.0,
                                   "limit": 0.65, "filled": filled, "avg": 0.57, "presend": true, "expires": at / 1000 + 300,
                                   "final": "CANCELLED", "id": format!("{k}"), "ms": 30, "strategy": "MARKET", "filled_ms": at})
                        })
                        .collect();
                    let start_ms = if w == 0 { now + 600_000 } else { at };
                    if w == 0 {
                        orders.push(json!({"hash": hash, "state": "placing", "at": now, "shares": 60.0, "limit": 0.65,
                                           "filled": 0.0, "presend": true, "expires": now / 1000 + 300}));
                        t.sending.insert(hash.clone(), slug.clone());
                    }
                    let rec = crate::obj! {"slug" => slug.clone(), "mode" => "on", "rule" => "gold_shut", "start_ms" => start_ms,
                    "end_ms" => start_ms + 900_000, "orders" => json!(orders)};
                    t.recs.insert(slug, rec);
                }
            }
            let t = r.me.borrow();
            assert_eq!(t.before_send(&hash), "", "it passes");
            let n = 2_000;
            let began = std::time::Instant::now();
            for _ in 0..n {
                std::hint::black_box(t.before_send(&hash));
            }
            let took = began.elapsed().as_secs_f64() / n as f64 * 1e6;
            let began = std::time::Instant::now();
            for _ in 0..n {
                std::hint::black_box(t.block(39.0, Some(&hash)));
            }
            let block = began.elapsed().as_secs_f64() / n as f64 * 1e6;
            eprintln!(
                "{}: before_send {took:.1} µs, block {block:.1} µs ({} orders of two days, {} records)",
                if capped { "both caps set" } else { "no cap set   " },
                16 * each + 1,
                t.recs.len()
            );
        }
    });
}

/// deploy/gcp/vm-key.sh edit (rt.sh edit) against systemd's tools stood in for — the same stand-ins as the Python version's
/// deploy tests (python/tests/test_deploy.py), python3 behind them — and this version's program (a release build) as the
/// service's: the settings file in use replaced only by a copy that passes the service's check, a copy that does not edited
/// again or given up, a key pasted in kept encrypted, and a failure after the copy took the file's place putting back the file
/// and what is kept encrypted. Not run with the others (bash, python3 and a release build wanted; the VM's deploy runs the
/// suite): `cargo build --release && cargo test --release the_settings_edited_in_a_copy -- --ignored`.
#[test]
#[ignore]
fn the_settings_edited_in_a_copy_take_the_file_s_place_only_once_they_pass() {
    use std::os::unix::fs::PermissionsExt;
    let root = env!("CARGO_MANIFEST_DIR");
    let program = format!("{root}/target/release/ruletaker");
    assert!(std::path::Path::new(&program).exists(), "a release build first: cargo build --release");
    let python = std::fs::read_to_string(format!("{root}/python/tests/test_deploy.py")).unwrap();
    // (its text as the Python file writes it: r"""…""" or """…""", none with an escape in it)
    let fake = |name: &str| -> String {
        let at = python.find(&format!("{name} = ")).unwrap() + name.len() + 3;
        let text = python[at..].trim_start_matches('r').strip_prefix("\"\"\"").unwrap();
        text[..text.find("\"\"\"").unwrap()].replace("#!PYTHON", "#!/usr/bin/env python3")
    };
    let key = "4c".repeat(32);
    let base = "RULE_TAKER=paper\nPREDICT_API_KEY=k\nRULE_GOLD=on\n";
    // (one rig a case: the edits its editor makes in turn, the answers typed, a check of the service's to fail from the
    // n-th on — 0 none)
    let case = |edits: &[&str], answers: &str, fail_plan_at: usize, before: &dyn Fn(&std::path::Path)| {
        let dir = std::env::temp_dir().join(format!("rt-edit-{}-{}", std::process::id(), crate::util::now_ms()));
        let _ = std::fs::remove_dir_all(&dir);
        std::fs::create_dir_all(dir.join("bin")).unwrap();
        std::fs::create_dir_all(dir.join("etc")).unwrap();
        let tool = |name: &str, text: &str| {
            let path = dir.join("bin").join(name);
            std::fs::write(&path, text).unwrap();
            std::fs::set_permissions(&path, std::fs::Permissions::from_mode(0o755)).unwrap();
            path.to_string_lossy().to_string()
        };
        let creds = tool("systemd-creds", &fake("FAKE_CREDS"));
        let sdrun = tool("systemd-run", &fake("FAKE_RUN"));
        let systemctl = tool("systemctl", &fake("FAKE_SYSTEMCTL"));
        let count = dir.join("plans");
        std::fs::write(&count, "0").unwrap();
        let run = tool(
            "program",
            &format!(
                "#!/usr/bin/env bash\nif [ \"$1\" = plan ] && [ {fail_plan_at} -gt 0 ]; then\n  n=$(( $(cat {c}) + 1 )); echo $n > {c}\n  \
                 if [ $n -ge {fail_plan_at} ]; then echo 'plan refused (test)' >&2; exit 1; fi\nfi\nexec {program} \"$@\"\n",
                c = count.display()
            ),
        );
        // (the editor: each call the next line's edit — "keep", "set OLD NEW" a text replaced, "add LINE" a line added)
        let edits_file = dir.join("edits");
        std::fs::write(&edits_file, edits.join("\n")).unwrap();
        let editor = tool(
            "editor",
            &format!(
                "#!/usr/bin/env python3\nimport sys\nlines = open('{e}').read().splitlines()\nopen('{e}', 'w').write('\\n'.join(lines[1:]))\n\
                 path = sys.argv[1]\nt = open(path).read()\nw = (lines[0] if lines else 'keep').split(' ')\n\
                 if w[0] == 'set': t = t.replace(w[1], w[2])\nif w[0] == 'add': t += w[1] + '\\n'\nopen(path, 'w').write(t)\n",
                e = edits_file.display()
            ),
        );
        let env_file = dir.join("etc").join("ruletaker.env");
        std::fs::write(&env_file, base).unwrap();
        std::fs::set_permissions(&env_file, std::fs::Permissions::from_mode(0o640)).unwrap();
        before(&env_file);
        let unit = dir.join("ruletaker.service");
        std::fs::write(
            &unit,
            "[Service]\nLoadCredentialEncrypted=predict_private_key\nLoadCredentialEncrypted=ruletaker_secrets\n",
        )
        .unwrap();
        let (store, log) = (dir.join("cs").join("predict_private_key"), dir.join("log"));
        std::fs::write(&log, "").unwrap();
        let mut child = std::process::Command::new("bash")
            .arg(format!("{root}/deploy/gcp/vm-key.sh"))
            .arg("edit")
            .env("RT_ENV", &env_file)
            .env("RT_STORE", &store)
            .env("RT_SSTORE", dir.join("cs").join("ruletaker_secrets"))
            .env("RT_UNIT", &unit)
            .env("RT_CREDS", &creds)
            .env("RT_SYSTEMD_RUN", &sdrun)
            .env("RT_SYSTEMCTL", &systemctl)
            .env("RT_AS", "")
            .env("RT_WAIT", "0")
            .env("RT_RUN", &run)
            .env("RT_EDITOR", &editor)
            .env("FAKE_LOG", &log)
            .env("FAKE_CREDS", &creds)
            .env_remove("CREDENTIALS_DIRECTORY")
            .stdin(std::process::Stdio::piped())
            .stdout(std::process::Stdio::piped())
            .stderr(std::process::Stdio::piped())
            .spawn()
            .unwrap();
        std::io::Write::write_all(child.stdin.as_mut().unwrap(), answers.as_bytes()).unwrap();
        let out = child.wait_with_output().unwrap();
        let text = format!("{}{}", String::from_utf8_lossy(&out.stdout), String::from_utf8_lossy(&out.stderr));
        assert!(!text.to_lowercase().contains(&key), "the key printed: {text}");
        let kept = if store.exists() {
            let opened =
                std::process::Command::new(&creds).args(["decrypt", "--name=predict_private_key"]).arg(&store).arg("-").output();
            String::from_utf8_lossy(&opened.unwrap().stdout).to_string()
        } else {
            String::new()
        };
        let mut left: Vec<String> =
            std::fs::read_dir(dir.join("etc")).unwrap().map(|e| e.unwrap().file_name().to_string_lossy().to_string()).collect();
        left.retain(|f| f != "ruletaker.env");
        if let Ok(stored) = std::fs::read_dir(dir.join("cs")) {
            left.extend(stored.map(|e| e.unwrap().file_name().to_string_lossy().to_string()).filter(|f| f.ends_with(".prev")));
        }
        let restarts = std::fs::read_to_string(&log).unwrap().matches("systemctl restart").count();
        let settings = std::fs::read_to_string(&env_file).unwrap();
        let _ = std::fs::remove_dir_all(&dir);
        (out.status.code().unwrap_or(-1), text, settings, kept, restarts, left)
    };
    let none = |_: &std::path::Path| {};
    // an edit that passes: in the file's place, the service restarted, nothing left beside it
    let (code, text, settings, _, restarts, left) = case(&["set RULE_GOLD=on RULE_GOLD=off"], "", 0, &none);
    assert!(code == 0 && settings.contains("RULE_GOLD=off") && restarts == 1 && left.is_empty(), "{code} {left:?} {text}");
    // one that does not pass: said, Enter, edited again; given up (q, or no answer at all): the file as it was, no restart
    let edits = ["set RULE_TAKER=paper RULE_TAKER=maybe", "set RULE_TAKER=maybe RULE_TAKER=paper"];
    let (code, text, settings, _, restarts, left) = case(&edits, "\n", 0, &none);
    assert!(
        code == 0 && text.contains("设置有误") && settings == base && restarts == 0 && left.is_empty(),
        "{code} {left:?} {text}"
    );
    for answers in ["q\n", ""] {
        let edits = ["set RULE_TAKER=paper RULE_TAKER=maybe"];
        let (code, text, settings, _, restarts, left) = case(&edits, answers, 0, &none);
        assert!(code == 1 && text.contains("已放弃") && settings == base && restarts == 0 && left.is_empty(), "{code} {left:?}");
    }
    // a key pasted in: kept encrypted and out of the file
    let pasted = format!("add PREDICT_PRIVATE_KEY={key}");
    let (code, text, settings, kept, restarts, left) = case(&[pasted.as_str()], "", 0, &none);
    assert!(
        code == 0 && kept == format!("0x{key}") && !settings.contains(&key) && restarts == 1 && left.is_empty(),
        "{code} {text}"
    );
    // nothing changed: no restart
    let (code, text, _, _, restarts, left) = case(&["keep"], "", 0, &none);
    assert!(code == 0 && text.contains("没有改动") && restarts == 0 && left.is_empty(), "{code} {text}");
    // a copy left behind: opened again while newer than the file, dropped once the file changed since
    let left_behind = |newer: bool| {
        move |file: &std::path::Path| {
            let copy = file.with_file_name("ruletaker.env.edit");
            std::fs::write(&copy, base.replace("RULE_GOLD=on", "RULE_GOLD=off")).unwrap();
            let past = std::time::SystemTime::now() - std::time::Duration::from_secs(100);
            let older = if newer { file } else { copy.as_path() };
            std::fs::File::options().write(true).open(older).unwrap().set_modified(past).unwrap();
        }
    };
    let (code, text, settings, _, restarts, _) = case(&["keep"], "", 0, &left_behind(true));
    assert!(code == 0 && text.contains("上次") && settings.contains("RULE_GOLD=off") && restarts == 1, "{code} {text}");
    let (code, text, settings, _, restarts, left) = case(&["keep"], "", 0, &left_behind(false));
    assert!(code == 0 && settings == base && restarts == 0 && left.is_empty(), "{code} {left:?} {text}");
    // the copy passed, the check once it took the file's place did not: the file and what is kept as they were
    let (code, text, settings, kept, restarts, left) = case(&[pasted.as_str()], "", 2, &none);
    assert!(code == 1 && settings == base && kept.is_empty() && restarts == 0 && left.is_empty(), "{code} {left:?} {text}");
    assert!(text.contains("恢复原样"), "{text}");
}

#[test]
fn the_speed_figures_are_held_between_the_console_s_reads_and_through_the_race_s_seconds() {
    run(async {
        // the makers' moment 5 minutes before the start; the first read 20 s before it
        let moment = start() - 300_000;
        let r = rig(moment - 20_000, &[("RULE_LEAD_MINUTES", "5")]);
        r.found().await;
        let timed = |r: &Rig, n: i64| {
            let mut t = r.me.borrow_mut();
            let at = t.now() - 3_600_000;
            let orders: Vec<Value> = (0..3)
                .map(|k| {
                    json!({"hash": format!("0x{n:04}{k:060}"), "state": "final", "at": at, "shares": 10.0, "limit": 0.5,
                                "filled": 10.0, "avg": 0.5, "sent_wall": at + 30, "seen_wall": at, "book_ts": at - 40,
                                "answered_wall": at + 70})
                })
                .collect();
            let rec = crate::obj! {"slug" => format!("timed-{n}"), "mode" => "on", "rule" => "gold_shut", "start_ms" => at,
            "end_ms" => at + 900_000, "orders" => json!(orders)};
            t.recs.insert(format!("timed-{n}"), rec);
        };
        let orders = |r: &Rig| r.me.borrow().state()["speed"]["orders"].as_i64().unwrap_or(0);
        timed(&r, 1);
        assert_eq!(orders(&r), 3);
        // more on record: the figures held while the console reads again within SPEED_HELD_MS …
        timed(&r, 2);
        r.advance(control::SPEED_HELD_MS - 1);
        assert_eq!(orders(&r), 3);
        // … and in the race's seconds whenever it reads (32 s on: 12 s into them)
        r.clock.set(moment + 12_000);
        assert!(r.me.borrow().quiet_ms(moment + 12_000) > 0);
        assert_eq!(orders(&r), 3);
        assert!(r.me.borrow().summary()["speed_30d"]["orders"] == 3);
        // the race's seconds over: worked out again
        r.clock.set(moment + taker::QUIET_AFTER_MS + 1);
        assert_eq!(orders(&r), 6);
        assert!(r.me.borrow().summary()["speed_30d"]["orders"] == 6);
    });
}

/// How long the console's state (/api/state, asked every 3 s while the page is open) takes with 90 days of windows on record (8
/// a day, 6 orders each): `cargo test --release bench_the_console_s_state -- --ignored --nocapture`.
#[test]
#[ignore]
fn bench_the_console_s_state() {
    run(async {
        let r = rig(start() - 3_600_000, &[]);
        let now = r.clock.get();
        {
            let mut t = r.me.borrow_mut();
            for w in 0..720i64 {
                let at = now - w * 3 * 3_600_000;
                let orders: Vec<Value> = (0..6)
                    .map(|k| {
                        json!({"hash": format!("0x{w:04}{k:060}"), "state": "final", "at": at + k * 60, "shares": 60.0, "limit": 0.65,
                               "filled": if k < 3 { 60.0 } else { 0.0 }, "avg": 0.57, "sent_wall": at + k * 60, "seen_wall": at - 5,
                               "book_ts": at - 40, "look_wall": at - 4, "answered_wall": at + k * 60 + 35, "fresh": k == 0, "via": "ws"})
                    })
                    .collect();
                let rec = crate::obj! {"slug" => format!("bench-{w}"), "mode" => "on", "rule" => "gold_shut", "start_ms" => at,
                "end_ms" => at + 900_000, "orders" => json!(orders), "result" => "up", "pnl" => 3.5,
                "settled_day" => crate::util::day_of(at + 1_000_000)};
                t.recs.insert(format!("bench-{w}"), rec);
            }
        }
        let t = r.me.borrow();
        let n = 200;
        let began = std::time::Instant::now();
        for _ in 0..n {
            std::hint::black_box(t.state());
        }
        eprintln!("console state: {:.0} µs ({} records)", began.elapsed().as_secs_f64() / n as f64 * 1e6, t.recs.len());
        let began = std::time::Instant::now();
        for _ in 0..n {
            std::hint::black_box(crate::rules::speed_stats(&t.recs, now - 30 * 86_400_000));
        }
        eprintln!("  of it speed_stats: {:.0} µs", began.elapsed().as_secs_f64() / n as f64 * 1e6);
        let began = std::time::Instant::now();
        for _ in 0..n {
            std::hint::black_box(crate::rules::open_cost(t.recs.open().into_iter().map(|(_, r)| r)));
        }
        eprintln!("  of it open_cost: {:.0} µs", began.elapsed().as_secs_f64() / n as f64 * 1e6);
    });
}

#[test]
fn a_gold_break_window_buys_at_its_own_price() {
    run(async {
        // New York 17:00 (start()) at 55¢ of its own, the rule's 58¢
        let r = rig(start() - 3_600_000, &[("RULE_GOLD_SHUT_1700_CENTS", "55")]);
        r.found().await;
        r.push(MID, book(&[("0.56", "100")], &[]));
        assert!(r.created().is_empty(), "{}", r.word());
        r.push(MID, book(&[("0.55", "100")], &[]));
        assert_eq!(r.created().len(), 1, "{}", r.word());
        assert_eq!(r.created()[0]["data"]["pricePerShare"], (55 * 10u128.pow(16)).to_string());
        r.sends().await;
        assert_eq!(r.order(0).f("limit"), 0.55);
        assert_eq!(r.me.borrow().record(&slug_of(start()), Some("on")).unwrap().i("cents"), 55);
        // the other three keep the rule's price; the other rules theirs
        let t = r.me.borrow();
        let quarter = 15 * 60_000;
        let prices: Vec<i64> = (0..4).map(|i| t.settings.price_at("gold_shut", start() + i * quarter)).collect();
        assert_eq!(prices, [55, 58, 58, 58]);
        assert_eq!(t.settings.price_at("gold_open", start() + 4 * quarter), 50);
        // the status says each window's price, Beijing's times
        let text = t.status();
        assert!(text.contains("黄金休市 4 档 买涨 每场单独设价（06:00 ≤55¢、06:15 ≤58¢、06:30 ≤58¢、06:45 ≤58¢）"), "{text}");
    });
}

#[test]
fn a_gold_break_window_at_0_of_its_own_is_neither_followed_nor_bought_before_its_start() {
    use crate::rules::{live_rule, live_rule_at, rule_of};
    let quarter = 15 * 60_000;
    let planned = |pairs: &[(&str, &str)]| {
        let r = rig(start() - 3_600_000, pairs);
        let mut t = r.me.borrow_mut();
        let now = t.now();
        t.plan(now);
        (0..4).map(|i| t.track.contains_key(&slug_of(start() + i * quarter))).collect::<Vec<_>>()
    };
    assert_eq!(planned(&[]), [true, true, true, true]);
    assert_eq!(planned(&[("RULE_GOLD_SHUT_1745_CENTS", "0")]), [true, true, true, false]);
    // in its course it buys all the same (RULE_GOLD_SHUT_LIVE_CENTS): followed
    assert_eq!(planned(&[("RULE_GOLD_SHUT_1745_CENTS", "0"), ("RULE_GOLD_SHUT_LIVE_CENTS", "80")]), [true, true, true, true]);
    // the rule's own price 0, one window's set: that window alone
    let pairs = [("RULE_GOLD_SHUT_CENTS", "0"), ("RULE_GOLD_SHUT_1715_CENTS", "60")];
    assert_eq!(planned(&pairs), [false, true, false, false]);
    let text = rig(start() - 3_600_000, &pairs).me.borrow().status();
    assert!(
        text.contains("· 黄金休市 4 档 买涨 每场单独设价（06:00 开场前不买、06:15 ≤60¢、06:30 开场前不买、06:45 开场前不买）"),
        "{text}"
    );
    let s = crate::config::RuleSettings::parse(&env_of(&pairs), None).unwrap();
    let rule = rule_of("gold_shut").unwrap();
    assert!(live_rule(&s, rule) && live_rule_at(&s, rule, start() + quarter) && !live_rule_at(&s, rule, start()));
    assert_eq!((s.top_price("gold_shut"), s.price("gold_shut")), (60, 0));
    // gold off: none of them
    let off = crate::config::RuleSettings::parse(&env_of(&[("RULE_GOLD", "off"), ("RULE_GOLD_SHUT_1715_CENTS", "60")]), None).unwrap();
    assert!(!live_rule_at(&off, rule, start() + quarter));
    // followed for its course, before its start: said to be that window alone, not the rule
    run(async {
        let (r, _feed) = live_rig(start() - 60_000);
        r.me.borrow_mut().settings.shut_each[0] = Some(0);
        {
            let mut t = r.me.borrow_mut();
            let now = t.now();
            t.plan(now);
            t.planned_ms = now;
        }
        r.api.list(MID, &slug_of(start()), "OPEN");
        flow::turn(&r.me).await;
        assert_eq!(r.word(), taker::WINDOW_OFF_WORD);
        // the rule off as a whole: said so
        r.me.borrow_mut().settings.shut_each[0] = None;
        r.me.borrow_mut().settings.markets.remove("gold");
        assert_eq!(taker::off_word(&r.me.borrow().settings, rule_of("gold_shut").unwrap()), taker::RULE_OFF_WORD);
    });
    // a window at 0 of its own in its course: its first minute held to its price before the start — nothing then, where the
    // rule's own 58¢ buys
    for (own, bought) in [(None, 1), (Some(0), 0)] {
        run(async {
            let (r, feed) = live_rig(start() - 60_000);
            r.found().await;
            r.me.borrow_mut().settings.shut_each[0] = own; // (set once its market was found)
            r.clock.set(start() + 30_000); // half a minute in
            r.me.borrow().track.get(&slug_of(start())).unwrap().borrow_mut().look_ms = 0;
            feed.candles.borrow_mut().insert(("XAUUSDT".into(), start() - 60_000), dec("4000"));
            let now = r.clock.get();
            feed.push_index("XAUUSDT", dec("4000.4"), now - 100, now);
            r.push(MID, book(&[("0.50", "100")], &[]));
            assert_eq!(r.created().len(), bought, "{own:?}: {}", r.word());
        });
    }
}

#[test]
fn a_pre_sent_order_goes_out_at_its_window_s_own_price() {
    run(async {
        let r = presend_rig(1_000, &[("RULE_GOLD_SHUT_1700_CENTS", "52")]).await;
        r.advance(500);
        presend_turn(&r).await;
        assert_eq!(r.created().len(), 1, "{}", r.word());
        assert_eq!(r.created()[0]["data"].sv("pricePerShare"), (52 * 10u128.pow(16)).to_string());
        assert!(r.word().contains("≤52¢"), "{}", r.word());
        // set to 0 of its own while it pre-sends: no more go out — that window alone said to be off
        r.me.borrow_mut().settings.shut_each[0] = Some(0);
        r.advance(50);
        presend_turn(&r).await;
        assert_eq!(r.created().len(), 1, "{}", r.word());
        assert_eq!(r.word(), taker::WINDOW_OFF_WORD);
    });
}

#[test]
fn the_gold_break_windows_own_prices_are_checked_and_set_from_the_bot() {
    use crate::config::{Env, RuleSettings, SHUT_EACH_KEYS};
    let s = RuleSettings::parse(&Env::new(), None).unwrap();
    assert_eq!(s.shut_each, [None; 4]);
    assert_eq!(crate::rules::shut_each_text(&s, start()), None);
    for (v, want) in [
        ("96", "RULE_GOLD_SHUT_1730_CENTS 是空（和 RULE_GOLD_SHUT_CENTS 一样）、0（这一场开场前不买）或 1～95（¢，这一场开场前的最高买价），现在是 96"),
        ("abc", "RULE_GOLD_SHUT_1730_CENTS 应为整数，现在是“abc”"),
    ] {
        assert_eq!(RuleSettings::parse(&env_of(&[("RULE_GOLD_SHUT_1730_CENTS", v)]), None).unwrap_err(), want);
    }
    // blank: the rule's
    let s = RuleSettings::parse(&env_of(&[("RULE_GOLD_SHUT_1730_CENTS", " "), ("RULE_GOLD_SHUT_1745_CENTS", "0")]), None).unwrap();
    assert_eq!(s.shut_each, [None, None, None, Some(0)]);
    // in summer New York's 17:00 is Beijing's 05:00; a window not of the break is the rule's
    let summer = crate::util::Date::ymd(2026, 7, 15).0 * crate::util::DAY_MS + 21 * 3_600_000;
    assert_eq!(crate::rules::shut_each_text(&s, summer).unwrap(), "05:00 ≤58¢、05:15 ≤58¢、05:30 ≤58¢、05:45 开场前不买");
    assert_eq!((s.price_at("gold_shut", summer + 45 * 60_000), s.price_at("gold_shut", summer + 60 * 60_000)), (0, 58));
    // the bot's /set: fields of the gold group, saved over the settings file and written back as they would be
    let fields: Vec<&str> =
        crate::console::groups().into_iter().find(|(name, _)| *name == "黄金").unwrap().1.iter().map(|f| f.key).collect();
    for k in SHUT_EACH_KEYS {
        assert!(fields.contains(&k), "{k}");
    }
    let saved: crate::console::Saved =
        [("RULE_GOLD_SHUT_1700_CENTS", "60"), ("RULE_GOLD_SHUT_1745_CENTS", "0")].iter().map(|(k, v)| (k.to_string(), v.to_string())).collect();
    let (s, _) = crate::console::build(&Env::new(), &saved, "paper").unwrap();
    assert_eq!(s.shut_each, [Some(60), None, None, Some(0)]);
    let now = crate::console::current(&s, 0.0);
    assert_eq!(
        SHUT_EACH_KEYS.iter().map(|k| now.get(*k).cloned().unwrap_or_default()).collect::<Vec<_>>(),
        ["60", "", "", "0"]
    );
}

#[test]
fn an_oil_premium_order_s_race_line_says_what_set_it_off_never_the_book_s_delays() {
    use crate::rules::race_text;
    let row = |order: Value| -> Obj {
        json!({"start_ms": start(), "name": "原油休市 4 档·按价差买涨", "follow": true, "offer_at": 0, "open": false, "cents": 60,
            "asked": 100.0, "bought": 100.0, "presend_sent": 0, "presend_gone": 0, "orders": [order]})
        .as_object()
        .unwrap()
        .clone()
    };
    let order = |index: Value, fresh: bool| -> Value {
        json!({"shares": 100.0, "filled": 100.0, "paper": false, "presend": false, "seen": 634.1, "fresh": fresh, "state": "final",
            "error": "", "after": null, "quarter": null, "first": false, "lag": 84, "own": 4_877_838, "wake": 4_877_838, "prep": 0,
            "out": 0, "trip": 49, "from_start": -479_750, "premium": 4.2, "edge": 5.2, "index": index})
    };
    // on a look of its own (its seconds come, the window's checks): no push set it off — the book's delays not said
    let told = race_text(&row(order(Value::Null, false)));
    assert!(
        told.contains("｜第 1 张 要 100 成交 100（当时盘口上 634.1 份）：开场前 479.75 秒发出（溢价 +4.2 基点、预期领先 5.2 基点）、定时检查时下的（不是盘口或币安推送一到就下）、往返 49 ms"),
        "{told}"
    );
    assert!(!told.contains("4877838") && !told.contains("推送 84 ms"), "{told}");
    // on Binance's push
    let told = race_text(&row(order(json!(1), false)));
    assert!(told.contains("预期领先 5.2 基点）、币安指数到达→发出 1 ms、往返 49 ms"), "{told}");
    // on Predict's: timed as any order on a book
    let told = race_text(&row(order(Value::Null, true)));
    assert!(told.contains("预期领先 5.2 基点）、推送 84 ms、到达→发出 4877838 ms"), "{told}");
}

#[test]
fn a_review_mark_taken_late_in_the_course_is_judged_on_the_course_s_threshold() {
    run(async {
        // 5 seconds into the window (bought in its course: followed there): the 15-second mark, 20 seconds late — within
        // FOLLOW_MARK_LATE_MS
        let (r, feed) = follow_rig(start() + 5_000, &[("RULE_OIL_SHUT_LIVE_CENTS", "80")]).await;
        feed.candles.borrow_mut().insert(("CLUSDT".into(), start() - 60_000), dec("60.00"));
        // +3 over the start, the mark price on the index (1 from where it stands still): 3 + 1 × (1 − e^(−14.9/31)) = 3.4 — over the
        // course's 2, under the 5 before the start
        binance(&r, &feed, "60.018", "60.018");
        r.me.borrow_mut().follow_marks(r.clock.get());
        let rec = oil_rec(&r, "on");
        let marks = rec.obj("lean").map(|l| l.arr("marks").to_vec()).unwrap_or_default();
        assert_eq!(marks.len(), 1, "{rec:?}");
        let m = &marks[0];
        assert_eq!((m["before"].as_i64(), m["side"].as_str(), m["bps"].as_f64()), (Some(15_000), Some("up"), Some(2.0)), "{m}");
    });
}

#[test]
fn a_gold_break_window_s_recording_says_its_own_price() {
    run(async {
        let (dir, path) = store_at("shut-each-record");
        let r = rig_with(start() - 3_600_000, Store::open(&path).unwrap(), FakePredict::new(), &[("RULE_GOLD_SHUT_1700_CENTS", "55")]);
        r.found().await;
        r.push(MID, book(&[("0.70", "100")], &[]));
        let rec = r.me.borrow().recorder.clone().expect("a state on disk: its books recorded beside it");
        assert!(rec.flush(5.0));
        let lines = crate::replay::read(&dir.join("books").join(format!("{}.jsonl", slug_of(start()))));
        let limits: Vec<i64> = lines.iter().filter(|l| l["e"] == "window").map(|l| l["limit"].as_i64().unwrap_or(-1)).collect();
        assert_eq!(limits, [55]);
    });
}

// --- 黄金休市跌后买跌 (a momentum rule) -------------------------------------------------------------------------------------------
const HEDGE_MID: &str = "77011";

/// The 17:15 New York window (06:15 Beijing): the second of the break's.
fn hstart() -> i64 {
    start() + 15 * 60_000
}

fn hedge_key() -> String {
    format!("{}{}", slug_of(hstart()), crate::rules::HEDGE_SUFFIX)
}

/// 黄金休市跌后买跌 at 55¢ (the break's own rule at its 58¢, gold's other rules and oil off), XAUUSDT's feed, the 17:15 window's
/// market listed and found at ``clock_ms`` — its two windows: the break rule's and this one's.
async fn hedge_rig(clock_ms: i64, pairs: &[(&str, &str)]) -> (Rig, Rc<crate::index::IndexFeed>) {
    let feed =
        Rc::new(crate::index::IndexFeed::new(&["XAUUSDT"], "https://fapi.binance.test", "wss://fstream.binance.test/market"));
    let mut all = vec![("RULE_OIL", "off"), ("RULE_GOLD_OPEN_CENTS", "0"), ("RULE_GOLD_0515_CENTS", "0"), ("RULE_GOLD_HEDGE_CENTS", "55")];
    all.extend_from_slice(pairs);
    let r = rig_full(clock_ms, Store::memory(), FakePredict::new(), &all, Some(feed.clone()));
    {
        let mut t = r.me.borrow_mut();
        let now = t.now();
        t.plan(now);
        t.planned_ms = now;
    }
    r.api.list(HEDGE_MID, &slug_of(hstart()), "OPEN");
    flow::turn(&r.me).await;
    (r, feed)
}

/// XAUUSDT's index now (100 ms ago, the clock 100 ms on first) and the closes the hedge reads: the start of the quarter before
/// (``before``) and, when given, this window's start (``start``).
fn hedge_index(r: &Rig, feed: &crate::index::IndexFeed, before: &str, start: Option<&str>, now_index: &str) {
    feed.candles.borrow_mut().insert(("XAUUSDT".into(), hstart() - 15 * 60_000 - 60_000), dec(before));
    if let Some(s) = start {
        feed.candles.borrow_mut().insert(("XAUUSDT".into(), hstart() - 60_000), dec(s));
    }
    r.advance(100);
    let now = r.clock.get();
    feed.push_index("XAUUSDT", dec(now_index), now - 100, now);
}

fn hedge_word(r: &Rig) -> String {
    r.me.borrow().track.get(&hedge_key()).map(|w| w.borrow().word.clone()).unwrap_or_default()
}

#[test]
fn the_hedge_rule_s_windows_are_the_break_s_after_its_first_followed_apart() {
    use crate::rules::{RULES, market_slug, rule_of, track_key, windows};
    let rule = rule_of("gold_hedge").unwrap();
    let starts = windows(rule, start() - 60_000, start() + 86_400_000);
    assert_eq!(&starts[..3], [start() + 15 * 60_000, start() + 30 * 60_000, start() + 45 * 60_000]);
    assert!(starts.iter().all(|t| crate::rules::daily_break(*t) && *t % 3_600_000 != 0), "{starts:?}");
    // the break rule's 17:15 window and this one's: one market, two keys
    let shut = rule_of("gold_shut").unwrap();
    assert_eq!(track_key(shut, hstart()), slug_of(hstart()));
    assert_eq!(track_key(rule, hstart()), hedge_key());
    assert_eq!(market_slug(&hedge_key()), slug_of(hstart()));
    assert_eq!(RULES.iter().filter(|r| r.momentum).count(), 1);
    // off by default; its settings checked and set from the bot
    let s = crate::config::RuleSettings::parse(&env_of(&[]), None).unwrap();
    assert_eq!((s.price("gold_hedge"), s.live_price("gold_hedge"), s.hedge_shares), (0, 0, 0));
    assert_eq!(s.shares_for(rule), s.shares_of("gold"));
    let s = crate::config::RuleSettings::parse(&env_of(&[("RULE_GOLD_HEDGE_SHARES", "120")]), None).unwrap();
    assert_eq!((s.shares_for(rule), s.shares_for(shut)), (120, 50));
    assert_eq!(
        crate::config::RuleSettings::parse(&env_of(&[("RULE_GOLD_HEDGE_SHARES", "-1")]), None).unwrap_err(),
        "RULE_GOLD_HEDGE_SHARES 应在 0～100000 之间，现在是 -1"
    );
    let fields: Vec<&str> =
        crate::console::groups().into_iter().find(|(name, _)| *name == "黄金").unwrap().1.iter().map(|f| f.key).collect();
    for k in ["RULE_GOLD_HEDGE_CENTS", "RULE_GOLD_HEDGE_LIVE_CENTS", "RULE_GOLD_HEDGE_SHARES"] {
        assert!(fields.contains(&k), "{k}");
    }
    let saved: crate::console::Saved = [("RULE_GOLD_HEDGE_CENTS", "55"), ("RULE_GOLD_HEDGE_LIVE_CENTS", "60"), ("RULE_GOLD_HEDGE_SHARES", "100")]
        .iter()
        .map(|(k, v)| (k.to_string(), v.to_string()))
        .collect();
    let (s, _) = crate::console::build(&crate::config::Env::new(), &saved, "paper").unwrap();
    let now = crate::console::current(&s, 0.0);
    for (k, v) in &saved {
        assert_eq!(now.get(k), Some(v), "{k}");
    }
}

#[test]
fn before_its_start_the_hedge_buys_down_once_the_quarter_before_is_down() {
    run(async {
        // a minute and a half before the start: not its seconds yet (RULE_LEAD_MINUTES 300: the break rule's makers' moment set)
        let (r, feed) = hedge_rig(hstart() - 90_000, &[("RULE_LEAD_MINUTES", "300")]).await;
        {
            let t = r.me.borrow();
            assert!(t.track.contains_key(&slug_of(hstart())) && t.track.contains_key(&hedge_key()));
            let w = t.track.get(&hedge_key()).unwrap().borrow();
            assert_eq!((w.mid().as_deref(), t.moment(&w)), (Some(HEDGE_MID), 0)); // (no makers' moment: nothing pre-sent)
            assert_ne!(t.moment(&t.track.get(&slug_of(hstart())).unwrap().borrow()), 0);
        }
        hedge_index(&r, &feed, "3000", None, "2999.7");
        r.push(HEDGE_MID, next_book(&[("0.70", "100")], &[("0.46", "100")]));
        assert!(r.created().is_empty());
        assert_eq!(hedge_word(&r), "开场前 60 秒起才看上一个 15 分钟的涨跌");
        // 30 seconds before: the index 0.3 under the quarter's start — not the 0.5 it asks
        r.clock.set(hstart() - 30_000);
        hedge_index(&r, &feed, "3000", None, "2999.91");
        r.push(HEDGE_MID, next_book(&[("0.70", "100")], &[("0.46", "100")]));
        assert!(r.created().is_empty(), "{}", hedge_word(&r));
        assert!(hedge_word(&r).starts_with("上一个 15 分钟现在跌得还不够（指数比它的起点 -0.3 基点"), "{}", hedge_word(&r));
        // 1 under: Down for sale at 54¢ (an Up bid at 46¢), bought at the rule's 55¢ — the break rule's window, Up at 70¢ over
        // its 58¢, buys nothing
        hedge_index(&r, &feed, "3000", None, "2999.7");
        r.push(HEDGE_MID, next_book(&[("0.70", "100")], &[("0.46", "100")]));
        let created = r.created();
        assert_eq!(created.len(), 1, "{}", hedge_word(&r));
        assert_eq!(created[0]["data"]["order"]["tokenId"], TOKEN_DOWN);
        assert_eq!(created[0]["data"]["pricePerShare"], (55 * 10u128.pow(16)).to_string());
        r.sends().await;
        let rec = r.me.borrow().record(&hedge_key(), Some("on")).cloned().expect("the hedge's own record");
        assert_eq!((rec.s("side"), rec.t("hedge"), rec.i("index_set"), rec.s("rule")), ("down".to_string(), true, 2, "gold_hedge".to_string()));
        assert!(r.me.borrow().record(&slug_of(hstart()), Some("on")).is_none_or(|rec| crate::rules::orders(rec).next().is_none()));
        // its race: no makers' ladder, each order timed from the start
        let rows = crate::rules::races(&r.me.borrow().recs, "on", 0);
        let row = rows.iter().find(|x| x.s("rule") == "gold_hedge").expect("the hedge's race");
        let text = crate::rules::race_text(row);
        assert!(text.contains("黄金休市跌后买跌：上一个 15 分钟跌了，开场前后买跌；下了 50 份") && text.contains("开场前 29.80 秒发出"), "{text}");
        // the status: the rule, its price and what it waits for
        let status = r.me.borrow().status();
        assert!(status.contains("· 黄金休市跌后买跌 买跌 ≤55¢（开场前 60 秒起，上一个 15 分钟已经跌了 0.5 基点以上才买）"), "{status}");
    });
}

#[test]
fn in_its_course_the_hedge_buys_on_the_quarter_s_close_within_its_first_minute() {
    let course = |before: &'static str, start: &'static str, now_index: &'static str, at: i64| {
        run(async move {
            let (r, feed) = hedge_rig(hstart() + at, &[("RULE_GOLD_HEDGE_CENTS", "0"), ("RULE_GOLD_HEDGE_LIVE_CENTS", "55")]).await;
            hedge_index(&r, &feed, before, Some(start), now_index);
            r.push(HEDGE_MID, next_book(&[("0.70", "100")], &[("0.46", "100")]));
            (r.created().len(), hedge_word(&r), r.created().first().map(|c| c["data"]["pricePerShare"].clone()))
        })
    };
    // closed Down (2999 under 3000), the index on the start: bought at the course's 55¢ — its first minute not held to the price
    // before the start (none)
    let (n, word, price) = course("3000", "2999", "2999", 10_000);
    assert_eq!((n, price), (1, Some(json!((55 * 10u128.pow(16)).to_string()))), "{word}");
    // closed Up: none
    let (n, word, _) = course("3000", "3001", "3001", 10_000);
    assert_eq!(n, 0);
    assert!(word.starts_with("盘中：上一个 15 分钟收涨（+3.3 基点），不买"), "{word}");
    // closed Down, but the index already 1 over the start: none
    let (n, word, _) = course("3000", "2999", "2999.3", 10_000);
    assert_eq!(n, 0);
    assert!(word.starts_with("盘中：开场后指数已经比起点高 1.0 基点，不买"), "{word}");
    // past its first minute: none
    let (n, word, _) = course("3000", "2999", "2999", 70_000);
    assert_eq!(n, 0);
    assert_eq!(word, "盘中：开场 60 秒后不再买");
}

#[test]
fn a_market_two_windows_follow_is_let_go_only_with_the_last() {
    run(async {
        let (r, _feed) = hedge_rig(hstart() - 30_000, &[]).await;
        let mapped = |r: &Rig| r.me.borrow().by_market.get(HEDGE_MID).cloned();
        assert_eq!(mapped(&r), Some(slug_of(hstart())));
        // the hedge off: its window goes, the market stays the break rule's
        r.me.borrow_mut().settings.cents.retain(|(k, _)| k != "gold_hedge");
        {
            let mut t = r.me.borrow_mut();
            let now = t.now();
            t.plan(now);
        }
        assert!(!r.me.borrow().track.contains_key(&hedge_key()));
        assert_eq!(mapped(&r), Some(slug_of(hstart())));
        // the hedge back on and the break rule's window off: the market the hedge's
        r.me.borrow_mut().settings.cents.push(("gold_hedge".into(), 55));
        r.me.borrow_mut().settings.shut_each[1] = Some(0);
        {
            let mut t = r.me.borrow_mut();
            let now = t.now();
            t.plan(now);
        }
        flow::turn(&r.me).await;
        assert!(!r.me.borrow().track.contains_key(&slug_of(hstart())));
        assert_eq!(mapped(&r), Some(hedge_key()));
    });
}

#[test]
fn a_hedge_window_settles_on_its_own_record() {
    run(async {
        let (r, feed) = hedge_rig(hstart() - 30_000, &[]).await;
        hedge_index(&r, &feed, "3000", None, "2999.7");
        // (the hedge's order over, its shares bought: only then the break rule's, on the other side)
        r.api.fill_on_create.set(50.0);
        r.push(HEDGE_MID, next_book(&[("0.70", "100")], &[("0.46", "100")]));
        r.sends().await;
        r.advance(taker::FILL_READ_MS);
        orders::follow(&r.me).await;
        r.push(HEDGE_MID, next_book(&[("0.55", "100")], &[("0.30", "100")]));
        assert_eq!(r.created().len(), 2);
        r.sends().await;
        // both filled at their prices; settled Down: the hedge won, the break rule's Up lost — each record its own
        for (key, filled) in [(hedge_key(), 0.55), (slug_of(hstart()), 0.58)] {
            let mut t = r.me.borrow_mut();
            let rec = t.recs.get_mut(&key).unwrap();
            if let Some(Value::Array(orders)) = rec.get_mut("orders") {
                let o = orders[0].as_object_mut().unwrap();
                o.insert("filled".into(), json!(50.0));
                o.insert("avg".into(), json!(filled));
                o.insert("state".into(), json!("final"));
            }
        }
        r.api.markets.borrow_mut().insert(HEDGE_MID.into(), settled(HEDGE_MID, ["Up", "Down"], 2));
        r.clock.set(hstart() + 15 * 60_000 + taker::SETTLE_AFTER_MS + 1_000);
        orders::settle(&r.me).await;
        let t = r.me.borrow();
        let (hedge, shut) = (t.recs.get(&hedge_key()).unwrap(), t.recs.get(&slug_of(hstart())).unwrap());
        assert_eq!((hedge.s("result"), shut.s("result")), ("down".to_string(), "down".to_string()));
        assert!(hedge.f("pnl") > 0.0 && shut.f("pnl") < 0.0, "{hedge:?} {shut:?}");
    });
}

#[test]
fn a_hedge_window_s_book_is_read_beside_the_pushes_only_in_its_seconds_with_the_quarter_down() {
    run(async {
        // the break rule off: the hedge's windows alone
        let (r, feed) = hedge_rig(hstart() - 90_000, &[("RULE_GOLD_SHUT_CENTS", "0")]).await;
        assert!(!r.me.borrow().track.contains_key(&slug_of(hstart())) && r.me.borrow().track.contains_key(&hedge_key()));
        {
            let t = r.me.borrow();
            let w = t.track.get(&hedge_key()).unwrap().borrow();
            assert!(t.index_wanted()); // (a price before the start alone wants Binance's feed)
            assert!(!t.hedge_ahead(&w, hstart() - taker::HEDGE_FROM_MS - 1));
            assert!(t.hedge_ahead(&w, hstart() - taker::HEDGE_FROM_MS));
            assert!(!t.hedge_ahead(&w, hstart() - taker::STOP_MS));
        }
        let read = |r: &Rig| {
            let mut t = r.me.borrow_mut();
            if let Some(task) = t.verifying.take() {
                task.abort();
            }
            t.fast = true;
            t.verify_at = -1e9; // (not held by the reads' own pace, nor any window's)
            for w in t.track.values() {
                let mut b = w.borrow_mut();
                b.rest_at = Some(-1e9);
                b.look_ms = 0;
            }
        };
        hedge_index(&r, &feed, "3000", None, "2999.7");
        read(&r);
        flow::verify_tick(&r.me);
        assert!(r.me.borrow().verifying.is_none(), "a hedge window's book read before its seconds");
        // in its seconds, the quarter not down: none; down: read
        r.clock.set(hstart() - 30_000);
        hedge_index(&r, &feed, "3000", None, "3000.3");
        read(&r);
        flow::verify_tick(&r.me);
        assert!(r.me.borrow().verifying.is_none(), "a hedge window's book read with the quarter before up");
        hedge_index(&r, &feed, "3000", None, "2999.7");
        read(&r);
        flow::verify_tick(&r.me);
        assert!(r.me.borrow().verifying.is_some(), "the hedge window's book not read in its seconds");
    });
}

#[test]
fn a_rule_of_rule_paper_rules_records_only_while_the_others_trade() {
    run(async {
        let (r, feed) = hedge_rig(hstart() - 30_000, &[("RULE_PAPER_RULES", "gold_hedge")]).await;
        hedge_index(&r, &feed, "3000", None, "2999.7");
        // one push: the break rule's Up bought for real; the hedge's Down recorded only, at the book's price — no request
        r.push(HEDGE_MID, next_book(&[("0.55", "100")], &[("0.46", "100")]));
        let created = r.created();
        assert_eq!(created.len(), 1, "{}", hedge_word(&r));
        assert_eq!(created[0]["data"]["order"]["tokenId"], TOKEN_UP);
        r.sends().await;
        let t = r.me.borrow();
        assert!(t.record(&hedge_key(), Some("on")).is_none());
        let paper = t.record(&hedge_key(), Some("paper")).expect("the hedge's record of what it would buy");
        assert_eq!((paper.s("mode"), paper.s("side")), ("paper".to_string(), "down".to_string()));
        let o = crate::rules::orders(paper).next().unwrap();
        assert!(o.t("paper") && (o.f("filled") - 50.0).abs() < 1e-9, "{o:?}");
        // the window's own lookups find it: once recorded, not again
        assert_eq!(t.key_of(&hedge_key(), None), format!("paper:{}", hedge_key()));
        assert_eq!(t.key_of(&slug_of(hstart()), None), slug_of(hstart()));
        let rule = crate::rules::rule_of("gold_hedge").unwrap();
        assert!(!t.finished(&hedge_key(), rule, false).is_empty()); // (its 50 shares recorded: nothing more)
        // the status: the rules that record only named; its race beside the real ones, said to be recorded only
        let status = t.status();
        assert!(status.contains("｜只记录不下单的规则（RULE_PAPER_RULES）：黄金休市跌后买跌"), "{status}");
        assert!(status.contains("黄金休市跌后买跌：上一个 15 分钟跌了，开场前后买跌；只记录 买到 50/50 份"), "{status}");
    });
}

#[test]
fn rule_paper_rules_is_checked_and_each_key_s_rule_is_told() {
    use crate::config::{RuleSettings, paper_rules_of};
    assert_eq!(paper_rules_of("").unwrap(), Vec::<String>::new());
    assert_eq!(paper_rules_of("off").unwrap(), Vec::<String>::new());
    assert_eq!(paper_rules_of(" gold_hedge，OIL_SHUT gold_hedge ").unwrap(), ["gold_hedge", "oil_shut"]);
    let err = RuleSettings::parse(&env_of(&[("RULE_PAPER_RULES", "gold_hedge,bogus")]), None).unwrap_err();
    assert!(err.starts_with("RULE_PAPER_RULES 写规则名（逗号分开，off = 没有），可选：gold_shut、") && err.ends_with("；“bogus”不是"), "{err}");
    // each window key's rule: the slug's time on its market, the suffix's kind
    use crate::rules::rule_for_key;
    let quarter = 15 * 60_000;
    assert_eq!(rule_for_key(&slug_of(start())).map(|r| r.key), Some("gold_shut"));
    assert_eq!(rule_for_key(&slug_of(start() + 4 * quarter)).map(|r| r.key), Some("gold_open"));
    assert_eq!(rule_for_key(&hedge_key()).map(|r| r.key), Some("gold_hedge"));
    assert!(rule_for_key(&format!("{}{}", slug_of(start()), crate::rules::HEDGE_SUFFIX)).is_none()); // (no hedge at 17:00)
    assert_eq!(rule_for_key(&oil_slug()).map(|r| r.key), Some("oil_shut"));
    assert!(rule_for_key("not-a-key").is_none());
    // written back as the settings file would
    let saved: crate::console::Saved = [("RULE_PAPER_RULES", "gold_hedge, oil_shut")].iter().map(|(k, v)| (k.to_string(), v.to_string())).collect();
    let (s, _) = crate::console::build(&crate::config::Env::new(), &saved, "on").unwrap();
    assert_eq!(crate::console::current(&s, 0.0).get("RULE_PAPER_RULES").map(String::as_str), Some("gold_hedge,oil_shut"));
}

#[test]
fn the_daily_loss_stop_counts_what_is_not_settled_yet_at_its_worst() {
    run(async {
        // $40 a day at the most, 100 shares a window: the first offer bought only as far as $40 may be lost on it
        let r = rig(start() - 3_600_000, &[("RULE_MAX_DAILY_LOSS_USD", "40"), ("RULE_GOLD_SHARES", "100")]);
        r.found().await;
        r.push(MID, book(&[("0.55", "100")], &[]));
        assert_eq!(r.created().len(), 1, "{}", r.word());
        assert_eq!(r.taker_amount(0), 68 * WEI); // ($40 / 58¢ = 68.97: 68 shares, $39.44 at stake)
        r.sends().await;
        assert!((r.me.borrow().open_risk(None) - 39.44).abs() < 1e-9);
        // nothing settled yet: $0.56 left, no more
        r.push(MID, next_book(&[("0.55", "100"), ("0.56", "50")], &[]));
        crate::sync::sleep(0.01).await;
        assert_eq!(r.created().len(), 1);
        assert!(r.word().starts_with("算上没结算的仓位 $39.44，今天最坏情况已到 RULE_MAX_DAILY_LOSS_USD 的停机线 −$40.00：不开新单"), "{}", r.word());
        // the last check before an order leaves says the same
        let why = r.me.borrow().block(5.0, None);
        assert!(why.starts_with("算上没结算的仓位 $39.44，再下这张 $5.00，今天最坏亏到 −$44.44，过了 RULE_MAX_DAILY_LOSS_USD 的停机线 −$40.00"), "{why}");
        // (the order itself, judged at its last check, is not counted twice)
        let hash = r.order(0).s("hash");
        assert!((r.me.borrow().risk_left(Some(&hash)).unwrap() - 40.0).abs() < 1e-9);
        // the status says the worst case beside the floor
        let status = r.me.borrow().status();
        assert!(status.contains("｜日亏损停机线 −$40.00（今天已结算 +$0.00，没结算的 $39.44，全亏的话 −$39.44）"), "{status}");
        // no cap: nothing of it
        r.me.borrow_mut().loss_cap = 0.0;
        assert!(r.me.borrow().risk_left(None).is_none() && r.me.borrow().block(5.0, None).is_empty());
    });
}

#[test]
fn the_status_sets_the_offers_bought_against_those_missed_once_they_settled() {
    let r = rig(start() - 3_600_000, &[]);
    let mut t = r.me.borrow_mut();
    let now = t.now();
    // three past windows whose offer showed at 58¢: one bought (settled Up), two that went to others (settled Down, Up)
    for (i, (bought, result)) in [(50.0, "up"), (0.0, "down"), (0.0, "up")].iter().enumerate() {
        let at = now - (i as i64 + 1) * crate::util::DAY_MS;
        let key = format!("xau-updown-15m-{}", at / 1000);
        let rec = json!({"slug": key, "rule": "gold_shut", "mode": "on", "start_ms": at, "end_ms": at + 900_000, "orders": [],
            "market_id": "77009", "result": result,
            "seen": {"start_ms": at, "cents": 58, "best": 0.55, "offer_max": 100.0, "offer_ms": at - 60_000, "gone_ms": at - 59_000,
                     "bought": bought}});
        t.recs.insert(key, rec.as_object().cloned().unwrap());
    }
    let st = crate::rules::watch_stats(&t.recs, "gold_shut", "on", now - 30 * crate::util::DAY_MS, 58);
    assert_eq!(
        (st.i("bought_told"), st.i("bought_right"), st.i("missed_told"), st.i("missed_right")),
        (1, 1, 2, 1)
    );
    let text = t.status();
    assert!(text.contains("；结算后：买到的 1 场涨 1/1（100%），没买到的 2 场买了的话涨 1/2（50%）"), "{text}");
    // a window whose offer went to others is read at settlement (no P&L of its own); one told already, or never offered, is not
    use taker::orders::review_due;
    let missed = json!({"rule": "gold_shut", "market_id": "77009", "orders": [], "result": "", "seen": {"offer_ms": 1}});
    assert!(review_due(missed.as_object().unwrap()));
    let told = json!({"rule": "gold_shut", "market_id": "77009", "orders": [], "result": "up", "seen": {"offer_ms": 1}});
    assert!(!review_due(told.as_object().unwrap()));
    let never = json!({"rule": "gold_shut", "market_id": "77009", "orders": [], "result": "", "seen": {"offer_ms": 0}});
    assert!(!review_due(never.as_object().unwrap()));
}

#[test]
fn a_rule_whose_last_ten_windows_won_less_than_their_price_needs_is_alarmed_once_and_flagged() {
    let r = rig(start() - 3_600_000, &[]);
    let mut t = r.me.borrow_mut();
    let now = t.now();
    let put = |t: &mut taker::Taker, wins: usize| {
        t.recs = Default::default();
        for i in 0..10 {
            let at = now - (i as i64 + 1) * crate::util::DAY_MS;
            let key = format!("xau-updown-15m-{}", at / 1000);
            let pnl = if i < wins { 41.5 } else { -57.0 };
            let rec = json!({"slug": key, "rule": "gold_shut", "mode": "on", "start_ms": at, "end_ms": at + 900_000, "pnl": pnl,
                "orders": [{"state": "final", "shares": 100.0, "filled": 100.0, "avg": 0.57, "limit": 0.58, "fee_bps": 200}]});
            t.recs.insert(key, rec.as_object().cloned().unwrap());
        }
    };
    // 4 of 10 at 57¢ (58% needed with the fee): under it
    put(&mut t, 4);
    let f = crate::rules::recent_form(&t.recs, "gold_shut", crate::rules::FORM_WINDOWS).unwrap();
    assert!(f.t("below") && (f.f("even") - 0.5787).abs() < 1e-3, "{f:?}");
    assert_eq!(crate::rules::form_text(&f), "近 10 场赢 4 场（40%），按均价 57.0¢ 不亏要 58%");
    t.check_form("gold_shut");
    assert!(t.form_alarmed.contains("gold_shut"));
    let text = t.status();
    assert!(text.contains("｜⚠️ 近 10 场赢 4 场（40%），按均价 57.0¢ 不亏要 58%"), "{text}");
    // 6 of 10: over it — cleared, and no flag
    put(&mut t, 6);
    t.check_form("gold_shut");
    assert!(!t.form_alarmed.contains("gold_shut"));
    assert!(!t.status().contains("｜⚠️ 近 10 场"));
    // fewer than ten settled: not judged
    let gone: Vec<String> = t.recs.keys().take(5).cloned().collect();
    for k in gone {
        t.recs.shift_remove(&k);
    }
    assert!(crate::rules::recent_form(&t.recs, "gold_shut", crate::rules::FORM_WINDOWS).is_none());
}

#[test]
fn a_hedge_order_is_held_back_at_the_last_moment_once_the_quarter_before_is_no_longer_down() {
    run(async {
        let (r, feed) = hedge_rig(hstart() - 30_000, &[("RULE_GOLD_SHUT_CENTS", "0")]).await;
        hedge_index(&r, &feed, "3000", None, "2999.7");
        let (f, clock) = (feed.clone(), r.clock.clone());
        let api = r.me.borrow().api.clone();
        *api.pre_send.borrow_mut() = Some(Rc::new(move || {
            // the index back over the quarter's start while the request waited for its slot
            let now = clock.get();
            f.push_index("XAUUSDT", dec("3000.2"), now - 50, now);
        }));
        r.push(HEDGE_MID, next_book(&[("0.70", "100")], &[("0.46", "100")]));
        r.sends().await;
        assert!(r.created().is_empty());
        let rec = r.me.borrow().record(&hedge_key(), Some("on")).cloned().unwrap();
        let o = crate::rules::orders(&rec).next().unwrap().clone();
        assert_eq!(o.state(), "not_sent");
        assert!(o.s("error").starts_with("上一个 15 分钟：上一个 15 分钟现在没跌"), "{o:?}");
    });
}

#[test]
fn in_its_course_a_hedge_window_s_book_is_read_beside_the_pushes_only_with_the_quarter_closed_down() {
    run(async {
        let read = |before: &'static str, start: &'static str, now_index: &'static str| async move {
            let (r, feed) =
                hedge_rig(hstart() + 10_000, &[("RULE_GOLD_SHUT_CENTS", "0"), ("RULE_GOLD_HEDGE_CENTS", "0"), ("RULE_GOLD_HEDGE_LIVE_CENTS", "55")])
                    .await;
            hedge_index(&r, &feed, before, Some(start), now_index);
            {
                let mut t = r.me.borrow_mut();
                if let Some(task) = t.verifying.take() {
                    task.abort();
                }
                t.fast = true;
                t.verify_at = -1e9;
                for w in t.track.values() {
                    let mut b = w.borrow_mut();
                    b.rest_at = Some(-1e9);
                    b.look_ms = 0;
                }
            }
            flow::verify_tick(&r.me);
            let reading = r.me.borrow().verifying.is_some();
            reading
        };
        // closed Up (the index under the start: the rule's own lead would pass it) — no read; closed Down — read
        assert!(!read("3000", "3001", "3000.9").await, "a hedge window's book read with the quarter before closed Up");
        assert!(read("3000", "2999", "2999").await, "the hedge window's book not read in its course");
    });
}

#[test]
fn the_start_line_of_the_quarter_before_a_hedge_window_is_read_as_its_seconds_come() {
    run(async {
        let (r, feed) = hedge_rig(hstart() - 30_000, &[("RULE_GOLD_SHUT_CENTS", "0")]).await;
        let clear = |r: &Rig| {
            if let Some(task) = r.me.borrow().track.get(&hedge_key()).unwrap().borrow_mut().candle_task.take() {
                task.abort();
            }
        };
        assert!(feed.close_of("XAUUSDT", hstart() - 15 * 60_000).is_none());
        clear(&r);
        let now = r.clock.get();
        flow::course_reads(&r.me, now);
        assert!(r.me.borrow().track.get(&hedge_key()).unwrap().borrow().candle_task.is_some(), "no read of the quarter's start");
        // read already: none asked again
        clear(&r);
        hedge_index(&r, &feed, "3000", None, "2999.7");
        let now = r.clock.get();
        flow::course_reads(&r.me, now);
        assert!(r.me.borrow().track.get(&hedge_key()).unwrap().borrow().candle_task.is_none());
    });
}

#[test]
fn a_hedge_window_set_off_by_binance_s_index_says_so_and_checks_each_second() {
    run(async {
        // the per-second hours off: the hedge's seconds alone make them
        let (r, feed) = hedge_rig(hstart() - 30_000, &[("RULE_GOLD_SHUT_CENTS", "0"), ("RULE_FAST_HOURS", "off")]).await;
        {
            let mut t = r.me.borrow_mut();
            let now = t.now();
            t.pace(now);
            assert!(t.fast, "the hedge's seconds are no per-second checks");
        }
        // Down on offer, the quarter not down yet: nothing; the index's push down: bought on it
        hedge_index(&r, &feed, "3000", None, "3000.1");
        r.push(HEDGE_MID, next_book(&[("0.70", "100")], &[("0.46", "100")]));
        assert!(r.created().is_empty());
        r.advance(100);
        let now = r.clock.get();
        feed.push_index("XAUUSDT", dec("2999.7"), now - 100, now);
        crate::sync::sleep(0.01).await;
        assert_eq!(r.created().len(), 1, "{}", hedge_word(&r));
        r.sends().await;
        let rows = crate::rules::races(&r.me.borrow().recs, "on", 0);
        let text = crate::rules::race_text(rows.iter().find(|x| x.s("rule") == "gold_hedge").unwrap());
        assert!(text.contains("、币安指数到达→发出 "), "{text}");
    });
}

#[test]
fn a_pre_sent_order_keeps_within_the_day_s_loss_line_at_its_worst() {
    run(async {
        // $3 a day may be lost at the most: a pre-sent order of 10 shares at 58¢ ($5.80) would put more at stake
        let r = presend_rig(1_000, &[("RULE_MAX_DAILY_LOSS_USD", "3")]).await;
        r.advance(500);
        presend_turn(&r).await;
        assert!(r.created().is_empty());
        assert!(r.word().contains("预发：USDT 余额、每天上限或日亏损停机线剩的额度不够一张预发单"), "{}", r.word());
    });
}

#[test]
fn a_rule_that_records_only_sends_no_pre_sent_order() {
    run(async {
        let r = presend_rig(1_000, &[("RULE_PAPER_RULES", "gold_shut")]).await;
        r.advance(500);
        presend_turn(&r).await;
        assert!(r.created().is_empty(), "a real pre-sent order of a rule that records only");
        assert!(r.word().contains("这条规则只记录（RULE_PAPER_RULES）：不发预发单"), "{}", r.word());
    });
}

#[test]
fn a_rule_that_records_only_records_while_real_orders_are_paused() {
    run(async {
        let r = rig(start() - 3_600_000, &[("RULE_PAPER_RULES", "gold_shut")]);
        r.found().await;
        r.me.borrow_mut().paused = "测试".into();
        r.push(MID, next_book(&[("0.55", "100")], &[]));
        crate::sync::sleep(0.01).await;
        assert!(r.created().is_empty());
        let t = r.me.borrow();
        let paper = t.record(&slug_of(start()), Some("paper")).expect("recorded though real orders are paused");
        assert!(crate::rules::orders(paper).next().is_some_and(|o| o.t("paper")));
    });
}

#[test]
fn a_settlement_judges_the_rule_s_recent_form() {
    run(async {
        let r = rig(start(), &[]);
        let end = start() - 3_600_000;
        {
            let mut t = r.me.borrow_mut();
            // nine windows settled lost before, the tenth settling now: lost as well
            for i in 0..9 {
                let key = format!("old-{i}");
                bought(&mut t, &key, "up", 1, end - (i + 1) * crate::util::DAY_MS, "m1");
                let rec = t.recs.get_mut(&key).unwrap();
                rec.insert("pnl".into(), json!(-5.5));
                rec.insert("result".into(), json!("down"));
            }
            bought(&mut t, "now", "up", 1, end, "m1");
        }
        r.api.markets.borrow_mut().insert("m1".into(), settled("m1", ["Up", "Down"], 2));
        orders::settle(&r.me).await;
        let t = r.me.borrow();
        assert_eq!(t.recs["now"].f("pnl"), -5.5);
        assert!(t.form_alarmed.contains("gold_shut"), "the tenth loss settled, the rule's form not judged");
    });
}

/// 1-minute klines as Binance answers them: [open, o, h, l, close, v, close time, …] for each (open ms, close).
fn klines(rows: &[(i64, &str)]) -> Value {
    Value::Array(rows.iter().map(|(open, close)| json!([open, "0", "0", "0", close, "0", open + 59_999, "0", 0, "0", "0", "0"])).collect())
}

#[test]
fn the_morning_s_pre_break_premium_is_read_kept_shown_and_alarmed_when_low() {
    run(async {
        // gold's break began at start() (06:00 Beijing); its five minutes before: the mark 1 to 3 bps over the index
        let feed =
            Rc::new(crate::index::IndexFeed::new(&["XAUUSDT"], "https://fapi.binance.test", "wss://fstream.binance.test/market"));
        let r = rig_full(start() + 3_000, Store::memory(), FakePredict::new(), &[], Some(feed.clone()));
        let (fake, tg) = notices(&r);
        let asked: Rc<RefCell<Vec<(String, Vec<(String, String)>)>>> = Rc::new(RefCell::new(vec![]));
        let seen = asked.clone();
        let getter: crate::index::Getter = Rc::new(move |path: String, params: Vec<(String, String)>| {
            seen.borrow_mut().push((path.clone(), params));
            let opens: Vec<i64> = (0..5).map(|k| start() - (5 - k) * 60_000).collect();
            let rows: Vec<(i64, &str)> = if path == "indexPriceKlines" {
                opens.iter().map(|o| (*o, "3000")).collect()
            } else {
                opens.iter().zip(["3000.3", "3000.6", "3000.9", "3000.6", "3000.3"]).map(|(o, c)| (*o, c)).collect()
            };
            let rows = klines(&rows);
            Box::pin(async move { Ok(rows) })
        });
        *feed.getter.borrow_mut() = Some(getter);
        // 3 seconds into the break: not yet read (its last minute's candle may not be closed)
        flow::preopen_tick(&r.me, r.clock.get());
        assert!(r.me.borrow().preopen_task.is_none());
        r.advance(3_000);
        flow::preopen_tick(&r.me, r.clock.get());
        let task = r.me.borrow_mut().preopen_task.take().expect("read once the break began");
        task.await.unwrap();
        // both klines asked for the five minutes before; the median kept by the day, saved
        let calls = asked.borrow().clone();
        assert_eq!(calls.iter().map(|(p, _)| p.as_str()).collect::<Vec<_>>(), ["indexPriceKlines", "markPriceKlines"]);
        assert!(calls[0].1.contains(&("pair".into(), "XAUUSDT".into())) && calls[1].1.contains(&("symbol".into(), "XAUUSDT".into())));
        assert!(calls[0].1.contains(&("startTime".into(), (start() - 300_000).to_string())));
        let day = crate::util::day_of(start());
        {
            let t = r.me.borrow();
            let p = t.preopen.get(&day).expect("kept");
            assert!((p.f("bps") - 2.0).abs() < 1e-6 && (p.f("min") - 1.0).abs() < 1e-6 && (p.f("max") - 3.0).abs() < 1e-6, "{p:?}");
            assert!(t.store.get("control:preopen").and_then(|v| v.get(&day).cloned()).is_some());
            // the status: under gold's header
            let status = t.status();
            assert!(status.contains("· 休市前 5 分钟溢价（币安标记价比指数，每分钟收盘的中位）："), "{status}");
            assert!(status.contains("+2.0 基点，偏低：2026-05 以来低于 3 基点的早上，休市 4 档涨约一半"), "{status}");
        }
        // under 3 bps: told once
        let alarms = told(&fake, &tg, "休市前 5 分钟溢价").await;
        assert!(alarms.len() == 1 && alarms[0].contains("+2.0 基点（低于 3）"), "{alarms:?}");
        // kept: not read again
        r.advance(taker::PREOPEN_RETRY_MS);
        flow::preopen_tick(&r.me, r.clock.get());
        assert!(r.me.borrow().preopen_task.is_none());
        // the first window's race line says it; the other windows' do not
        let row = |start_ms: i64| -> Obj {
            let mut o = Obj::new();
            o.insert("start_ms".into(), json!(start_ms));
            o.insert("name".into(), json!("黄金休市 4 档"));
            o.insert("preopen".into(), json!(2.0));
            o
        };
        assert!(crate::rules::race_text(&row(start())).ends_with("｜休市前 5 分钟溢价 +2.0 基点（偏低）"));
    });
    // a normal morning (3 to 7) and a high one: no alarm; the high one says so
    let r = rig(start() + 10_000, &[]);
    let (fake, tg) = notices(&r);
    r.me.borrow_mut().note_preopen(start() - crate::util::DAY_MS, &[3.0, 5.0, 6.9]);
    r.me.borrow_mut().note_preopen(start(), &[7.5, 8.0, 7.2, 9.0, 7.8]);
    run(async {
        assert!(told(&fake, &tg, "休市前").await.is_empty());
    });
    let status = r.me.borrow().status();
    assert!(status.contains("+7.8 基点，偏高：2026-05 以来 7 基点以上的早上，休市 4 档涨 91%，06:00 那场每次都涨"), "{status}");
    assert_eq!(crate::rules::preopen_note(5.0).0, "平常");
}

#[test]
fn a_minute_missing_from_binance_s_klines_reads_no_premium() {
    run(async {
        let feed =
            Rc::new(crate::index::IndexFeed::new(&["XAUUSDT"], "https://fapi.binance.test", "wss://fstream.binance.test/market"));
        let getter: crate::index::Getter = Rc::new(move |_path: String, _| {
            // four of the five minutes
            let rows = klines(&(1..5).map(|k| (start() - (5 - k) * 60_000, "3000")).collect::<Vec<_>>());
            Box::pin(async move { Ok(rows) })
        });
        *feed.getter.borrow_mut() = Some(getter);
        let got = feed.premium_closes("XAUUSDT", start() - 300_000, start()).await;
        assert!(got.is_err());
    });
}

#[test]
fn the_break_s_first_race_line_carries_the_morning_s_premium() {
    // two windows of the break raced (06:00 and 06:15), one recorded only: the premium beside the first window, real or not
    for paper in [false, true] {
        let set: Vec<(&str, &str)> = if paper { vec![("RULE_PAPER_RULES", "gold_shut")] } else { vec![] };
        let r = rig(start() + 3_600_000, &set);
        let mut t = r.me.borrow_mut();
        for (i, at) in [start(), start() + 900_000].into_iter().enumerate() {
            let key = format!("xau-updown-15m-{}", at / 1000);
            let mode = if paper { "paper" } else { "on" };
            let rec = json!({"slug": key, "rule": "gold_shut", "mode": mode, "start_ms": at, "end_ms": at + 900_000, "orders": [],
                "seen": {"start_ms": at, "cents": 60, "best": 0.58, "offer_max": 30.0 + i as f64, "offer_ms": at - 60_000}});
            t.recs.insert(key, rec.as_object().cloned().unwrap());
        }
        t.note_preopen(start(), &[2.0, 2.5, 2.3]);
        let text = t.status();
        let lines: Vec<&str> = text.lines().filter(|l| l.contains("休市前 5 分钟溢价 +2.3 基点（偏低）")).collect();
        assert_eq!(lines.len(), 1, "{text}");
        assert!(lines[0].contains("最多 30 份"), "{text}");
        // another day's premium: not beside this day's window
        t.preopen.clear();
        t.note_preopen(start() - crate::util::DAY_MS, &[9.0]);
        assert!(!t.status().contains("｜休市前 5 分钟溢价"));
    }
}

#[test]
fn a_failed_premium_read_is_tried_again_each_half_minute_to_a_quarter_hour_in() {
    run(async {
        async fn read(r: &Rig) -> bool {
            flow::preopen_tick(&r.me, r.clock.get());
            let task = r.me.borrow_mut().preopen_task.take();
            match task {
                Some(t) => {
                    t.await.unwrap();
                    true
                }
                None => false,
            }
        }
        for gold in ["on", "off"] {
            let feed =
                Rc::new(crate::index::IndexFeed::new(&["XAUUSDT"], "https://fapi.binance.test", "wss://fstream.binance.test/market"));
            let r = rig_full(start() + 5_000, Store::memory(), FakePredict::new(), &[("RULE_GOLD", gold)], Some(feed.clone()));
            let calls = Rc::new(Cell::new(0));
            let c = calls.clone();
            let getter: crate::index::Getter = Rc::new(move |_path: String, _| {
                c.set(c.get() + 1);
                Box::pin(async move { Err(crate::util::RemoteError::new("binance down")) })
            });
            *feed.getter.borrow_mut() = Some(getter);
            if gold == "off" {
                // gold switched off: nothing read
                assert!(!read(&r).await);
                assert_eq!(calls.get(), 0);
                continue;
            }
            assert!(read(&r).await);
            assert_eq!(calls.get(), 1, "the mark klines not asked once the index's failed");
            r.advance(1_000);
            assert!(!read(&r).await, "again a second on");
            r.advance(taker::PREOPEN_RETRY_MS - 1_000);
            assert!(read(&r).await, "again half a minute on");
            assert!(r.me.borrow().preopen.is_empty());
            // a quarter hour into the break: given up
            r.advance(taker::PREOPEN_UNTIL_MS);
            assert!(!read(&r).await);
            assert_eq!(calls.get(), 2);
        }
    });
}

#[test]
fn the_premium_s_words_and_the_mornings_kept() {
    use crate::rules::preopen_note;
    assert_eq!(preopen_note(2.99).0, "偏低");
    assert_eq!(preopen_note(3.0).0, "平常");
    assert_eq!(preopen_note(6.99).0, "平常");
    assert_eq!(preopen_note(7.0).0, "偏高");
    let day = crate::util::day_of(start());
    let (dir, path) = store_at("preopen");
    {
        let r = rig_full(start() + 10_000, Store::open(&path).unwrap(), FakePredict::new(), &[], None);
        let mut t = r.me.borrow_mut();
        // PREOPEN_KEPT mornings and one more: the oldest let go
        for d in 0..=(taker::PREOPEN_KEPT as i64) {
            t.note_preopen(start() - d * crate::util::DAY_MS, &[5.0]);
        }
        assert_eq!(t.preopen.len(), taker::PREOPEN_KEPT);
        assert!(!t.preopen.contains_key(&crate::util::day_of(start() - taker::PREOPEN_KEPT as i64 * crate::util::DAY_MS)));
        // an even count: the two middle ones' mean
        t.note_preopen(start(), &[1.0, 5.0, 2.0, 4.0]);
        assert!((t.preopen[&day].f("bps") - 3.0).abs() < 1e-9);
        assert!(t.store.flush(5.0));
    }
    // a restart: kept
    let again = rig_full(start() + 20_000, Store::open(&path).unwrap(), FakePredict::new(), &[], None);
    {
        let t = again.me.borrow();
        assert_eq!(t.preopen.len(), taker::PREOPEN_KEPT);
        assert!((t.preopen[&day].f("bps") - 3.0).abs() < 1e-9);
        assert!(t.status().contains(&format!("溢价（币安标记价比指数，每分钟收盘的中位）：{} +3.0 基点，平常", &day[5..])));
    }
    // more than a day on: the status no longer says it
    again.advance(crate::util::DAY_MS);
    assert!(!again.me.borrow().status().contains("休市前 5 分钟溢价"));
    let _ = std::fs::remove_dir_all(&dir);
}

#[test]
fn several_settings_in_one_message_are_checked_and_saved_together() {
    run(async {
        let r = rig(start() - 3_600_000, &[]);
        // the admin's paste: "/set" on each line (the first one's taken off with the command), checked and saved as one
        let paste = "RULE_GOLD_SHARES 150\n/set RULE_PRESEND_SHARES 75\n/set RULE_PRESEND_TAIL_SHARES 150\n\
                     /set RULE_GOLD_SHUT_1745_CENTS 0\n/set RULE_GOLD_OPEN_CENTS 55\n/set RULE_GOLD_LIVE_JUDGE premium\n\
                     /set RULE_GOLD_HEDGE_CENTS 55\n/set RULE_GOLD_HEDGE_LIVE_CENTS 55\n/set RULE_PAPER_RULES gold_hedge";
        let said = control::command(&r.me, "/set", paste).await;
        assert!(said.starts_with("✅ 已保存 9 项：\n· "), "{said}");
        assert_eq!(said.lines().count(), 10, "{said}");
        assert!(said.lines().nth(1).unwrap().starts_with("· 黄金：每场最多买多少份＝150（原来 "), "{said}");
        assert_eq!(said.lines().nth(2).unwrap(), "· 预发单：每张买多少份＝75（原来 0）", "{said}");
        assert!(said.lines().nth(9).unwrap().ends_with("＝gold_hedge（原来 off）"), "{said}");
        {
            let t = r.me.borrow();
            assert_eq!(t.saved_settings.len(), 9);
            let s = &t.settings;
            assert_eq!(s.shares_of("gold"), 150);
            assert_eq!((s.presend.shares, s.presend.tail_shares), (75, 150));
            assert_eq!(s.shut_each[3], Some(0));
            assert_eq!(s.price("gold_open"), 55);
            assert_eq!(s.gold_live.judge, "premium");
            assert!(s.paper_rule("gold_hedge") && !s.paper_rule("gold_shut"));
        }
        // a line without "/set", blank lines, Windows' line ends, the bot's name: all the same
        let said = control::command(&r.me, "/set", "RULE_GOLD_SHARES 120\r\n\r\nrule_oil_shares 80\n/set@Rule_Bot RULE_PRESEND_SHARES 60").await;
        assert!(said.starts_with("✅ 已保存 3 项") && said.contains("\n· 原油：每场最多买多少份＝80（原来 "), "{said}");
        assert_eq!((r.me.borrow().settings.shares_of("oil"), r.me.borrow().settings.presend.shares), (80, 60));
        // one of them wrong: none changed — the others neither
        let before = r.me.borrow().saved_settings.clone();
        for (bad, word) in [
            ("RULE_GOLD_SHARES 140\n/set RULE_GOLD_LIVE_JUDGE maybe", "❌ 都没改：第 2 行“RULE_GOLD_LIVE_JUDGE maybe”——黄金盘中：怎么判断 只能是"),
            ("RULE_PRESEND_SHARES x\nRULE_GOLD_SHARES 140", "❌ 都没改：第 1 行“RULE_PRESEND_SHARES x”——RULE_PRESEND_SHARES"),
            ("RULE_GOLD_SHARES 140\n/set NOPE 1", "❌ 都没改：第 2 行“NOPE 1”——NOPE"),
            // (two wrong: the one the error tells of, not merely the first)
            ("RULE_PRESEND_SHARES x\nRULE_GOLD_SHUT_CENTS y\nRULE_GOLD_SHARES 140", "“RULE_GOLD_SHUT_CENTS y”——RULE_GOLD_SHUT_CENTS"),
            ("RULE_GOLD_SHARES 140\nRULE_OIL_SHARES", "第 2 行“RULE_OIL_SHARES”没有数值"),
            ("RULE_GOLD_SHARES 140\n/status", "第 2 行是 /status"),
            ("RULE_GOLD_SHARES 140\n/set rule_gold_shares 130", "RULE_GOLD_SHARES 写了两次"),
        ] {
            let said = control::command(&r.me, "/set", bad).await;
            assert!(said.starts_with("❌ 都没改") && said.contains(word), "{bad}: {said}");
            assert_eq!(r.me.borrow().saved_settings, before, "{bad}");
            assert_eq!(r.me.borrow().settings.shares_of("gold"), 120, "{bad}");
        }
        // one line as before
        assert!(control::command(&r.me, "/set", "RULE_GOLD_SHARES").await.starts_with("用法"));
        assert!(control::command(&r.me, "/set", "RULE_GOLD_SHARES 9x").await.starts_with("❌ 没改："));
        // several back to the file's values at once; an unknown name among them: none
        let said = control::command(&r.me, "/reset", "RULE_GOLD_SHARES NOPE").await;
        assert!(said.starts_with("❌ 都没改：NOPE"), "{said}");
        assert!(r.me.borrow().saved_settings.contains_key("RULE_GOLD_SHARES"));
        let said = control::command(&r.me, "/reset", "RULE_GOLD_SHARES\n/reset RULE_OIL_SHARES rule_presend_shares").await;
        assert!(said.starts_with("✅"), "{said}");
        let t = r.me.borrow();
        assert!(["RULE_GOLD_SHARES", "RULE_OIL_SHARES", "RULE_PRESEND_SHARES"].iter().all(|k| !t.saved_settings.contains_key(*k)));
        // (the nine, and the oil's shares since: the three let go)
        assert_eq!(t.saved_settings.len(), 7);
    });
}

#[test]
fn a_telegram_message_of_several_set_lines_is_one_save() {
    run(async {
        #[derive(Default)]
        struct Sent(RefCell<Vec<(String, Value)>>);
        impl Transport for Sent {
            fn request(&self, req: Req) -> LocalBoxFuture<'_, Res<Vec<u8>>> {
                Box::pin(async move {
                    let body: Value =
                        serde_json::from_slice(req.payload.as_deref().map(Vec::as_slice).unwrap_or(b"{}")).unwrap_or_default();
                    self.0.borrow_mut().push((req.url.clone(), body));
                    Ok(br#"{"ok":true,"result":true}"#.to_vec())
                })
            }
        }
        let sent = Rc::new(Sent::default());
        let tg =
            Rc::new(crate::telegram::Telegram::new("111:notify", &[(-100, 0)], 42, true, true, "222:commands", sent.clone()));
        let r = rig(start() - 3_600_000, &[]);
        let me = r.me.clone();
        *tg.handler.borrow_mut() = Some(Rc::new(move |c: String, a: String| {
            let me = me.clone();
            Box::pin(async move { control::command(&me, &c, &a).await })
        }));
        // as pasted: "/set" a line; and "/set" alone on the first line
        for (id, text) in [
            (1, "/set RULE_GOLD_SHARES 150\n/set RULE_PRESEND_SHARES 75\n/set RULE_GOLD_SHUT_1745_CENTS 0"),
            (2, "/set\nRULE_OIL_SHARES 70\nRULE_PRESEND_TAIL_SHARES 150"),
        ] {
            let before = sent.0.borrow().len();
            tg.on_update(&json!({"update_id": id, "message": {"text": text, "chat": {"id": 42}, "from": {"id": 42}}}));
            // (the reply comes once the save is on disk)
            for _ in 0..300 {
                tokio::task::yield_now().await;
                crate::sync::sleep(0.01).await;
                tg.drain(0.1).await;
                if sent.0.borrow().len() > before {
                    break;
                }
            }
        }
        let replies: Vec<String> = sent
            .0
            .borrow()
            .iter()
            .filter(|(url, _)| url.contains("222:commands"))
            .map(|(_, b)| b["text"].as_str().unwrap_or("").to_string())
            .collect();
        assert!(replies.iter().any(|t| t.starts_with("✅ 已保存 3 项")), "{replies:?}");
        assert!(replies.iter().any(|t| t.starts_with("✅ 已保存 2 项")), "{replies:?}");
        let t = r.me.borrow();
        assert_eq!((t.settings.shares_of("gold"), t.settings.shares_of("oil")), (150, 70));
        assert_eq!((t.settings.presend.shares, t.settings.presend.tail_shares, t.settings.shut_each[3]), (75, 150, Some(0)));
    });
}

#[test]
fn the_nine_settings_leave_the_break_s_other_windows_as_they_were() {
    run(async {
        // 黄金休市 4 档 at 60¢ before its start and 80¢ in play, as the admin had it; the nine sent in one message
        let r = rig(
            start() - 6 * 3_600_000,
            &[("RULE_GOLD_SHUT_CENTS", "60"), ("RULE_GOLD_SHUT_LIVE_CENTS", "80"), ("RULE_LEAD_MINUTES", "300")],
        );
        let paste = "RULE_GOLD_SHARES 150\n/set RULE_PRESEND_SHARES 75\n/set RULE_PRESEND_TAIL_SHARES 150\n\
                     /set RULE_GOLD_SHUT_1745_CENTS 0\n/set RULE_GOLD_OPEN_CENTS 55\n/set RULE_GOLD_LIVE_JUDGE premium\n\
                     /set RULE_GOLD_HEDGE_CENTS 55\n/set RULE_GOLD_HEDGE_LIVE_CENTS 55\n/set RULE_PAPER_RULES gold_hedge";
        assert!(control::command(&r.me, "/set", paste).await.starts_with("✅ 已保存 9 项"));
        {
            let mut t = r.me.borrow_mut();
            let now = t.now();
            t.plan(now);
            t.planned_ms = now;
        }
        let t = r.me.borrow();
        let s = &t.settings;
        assert_eq!((s.price("gold_shut"), s.top_price("gold_shut"), s.live_price("gold_shut")), (60, 60, 80));
        for (k, want) in [(0, 60), (1, 60), (2, 60), (3, 0)] {
            assert_eq!(s.price_at("gold_shut", start() + k * 900_000), want, "window {k}");
        }
        let status = t.status();
        assert!(!status.contains("黄金休市 4 档：不做"), "{status}");
        assert!(status.contains("06:45 开场前不买"), "{status}");
        // the night's races: 06:00, 06:15 and 06:30's posting moments, 06:45's not
        let next = status.lines().find(|l| l.starts_with("接下来一天")).unwrap_or("");
        assert!(next.contains("01:00、01:15、01:30") && !next.contains("01:45"), "{next}");
    });
}

#[test]
fn an_order_on_binance_s_index_waits_for_the_same_go_to_hold() {
    run(async {
        // the default: 3 seconds (the tests' own settings 0: their orders go at the first look, as before)
        assert_eq!(crate::config::RuleSettings::parse(&Env::new(), None).unwrap().index_hold_s, 3.0);
        // RULE_INDEX_HOLD_S 3, the oil break rule two minutes before its start: the premium points Up (11 from where it stands
        // still) — the first look says so and waits
        let (r, feed) = follow_rig(start() - 120_000, &[("RULE_INDEX_HOLD_S", "3")]).await;
        let mut n = 0;
        let mut look = |index: f64, premium_bps: f64| {
            n += 1;
            let mark = index * (1.0 + premium_bps / 1e4);
            binance(&r, &feed, &format!("{index:.3}"), &format!("{mark:.4}"));
            let size = n.to_string();
            r.push(OIL_MID, next_book(&[("0.55", "100"), ("0.58", size.as_str())], &[]));
        };
        look(60.001, 10.0);
        assert!(r.created().is_empty());
        assert!(
            oil_word(&r).contains("按价差该买涨（溢价 +10.0 基点、预期领先 11.0 基点），要连续 3 秒都是这样才买（还差 3.0 秒）"),
            "{}",
            oil_word(&r)
        );
        r.advance(900);
        look(60.002, 10.0);
        assert!(r.created().is_empty() && oil_word(&r).contains("（还差 2.0 秒）"), "{}", oil_word(&r));
        // a second's jump back between the thresholds (12-18 06:30's, the other way): the run is over — Up counts from there
        r.advance(900);
        look(60.003, 0.0);
        assert!(r.created().is_empty() && oil_word(&r).contains("不到门槛"), "{}", oil_word(&r));
        for (k, left) in [(4.0, "3.0"), (5.0, "2.0"), (6.0, "1.0")] {
            r.advance(900);
            look(60.0 + k / 1000.0, 10.0);
            assert!(r.created().is_empty() && oil_word(&r).contains(&format!("（还差 {left} 秒）")), "{}", oil_word(&r));
        }
        r.advance(900);
        look(60.007, 10.0);
        let created = r.created();
        assert_eq!(created.len(), 1, "{}", oil_word(&r));
        assert_eq!(created[0]["data"]["order"]["tokenId"], TOKEN_UP);
        // the status says it
        let status = r.me.borrow().status();
        assert!(status.contains("；按币安行情下单的（原油按价差、黄金盘中、跌后买跌、开场溢价）同一个判断要连续 3 秒才下单（RULE_INDEX_HOLD_S）"), "{status}");
        // looks more than 2.5 seconds apart: the run begins again
        let (r, feed) = follow_rig(start() - 120_000, &[("RULE_INDEX_HOLD_S", "3")]).await;
        binance(&r, &feed, "60.001", "60.061");
        r.push(OIL_MID, next_book(&[("0.55", "100")], &[]));
        r.advance(2_900);
        binance(&r, &feed, "60.002", "60.062");
        r.push(OIL_MID, next_book(&[("0.55", "100"), ("0.58", "1")], &[]));
        assert!(r.created().is_empty() && oil_word(&r).contains("（还差 3.0 秒）"), "{}", oil_word(&r));
        // 0: at the first look, as before
        let (r, feed) = follow_rig(start() - 120_000, &[("RULE_INDEX_HOLD_S", "0")]).await;
        binance(&r, &feed, "60.001", "60.061");
        r.push(OIL_MID, next_book(&[("0.55", "100")], &[]));
        assert_eq!(r.created().len(), 1, "{}", oil_word(&r));
        assert!(!r.me.borrow().status().contains("RULE_INDEX_HOLD_S"));

        // gold in its course on the premium judge: the yes held 3 seconds before the order
        let (r, feed) = gold_premium_rig(start() - 60_000, &[("RULE_INDEX_HOLD_S", "3")]);
        r.found().await;
        r.clock.set(start() + 90_000);
        r.me.borrow().track.get(&slug_of(start())).unwrap().borrow_mut().look_ms = 0;
        feed.candles.borrow_mut().insert(("XAUUSDT".into(), start() - 60_000), dec("4000"));
        gold_binance(&r, &feed, "4000.41", "4004.41");
        r.push(MID, book(&[("0.70", "100")], &[]));
        assert!(r.created().is_empty(), "{}", r.word());
        assert!(r.word().starts_with("盘中：涨已经领先，要连续 3 秒都是这样才买（还差 3.0 秒）"), "{}", r.word());
        // a judge's no: the run is over
        r.advance(900);
        gold_binance(&r, &feed, "4000.42", "3996.42");
        assert!(r.created().is_empty() && r.word().contains("不到门槛"), "{}", r.word());
        for (k, left) in [(3, "3.0"), (4, "2.0"), (5, "1.0")] {
            r.advance(900);
            gold_binance(&r, &feed, &format!("4000.4{k}"), &format!("4004.4{k}"));
            assert!(r.created().is_empty() && r.word().contains(&format!("（还差 {left} 秒）")), "{}", r.word());
        }
        r.advance(900);
        gold_binance(&r, &feed, "4000.46", "4004.46");
        assert_eq!(r.created().len(), 1, "{}", r.word());

        // the hedge's gate before its start: the quarter before down 1 basis point, held 3 seconds
        let (r, feed) = hedge_rig(hstart() - 30_000, &[("RULE_INDEX_HOLD_S", "3")]).await;
        for (k, left) in [(0, "3.0"), (1, "2.0"), (2, "1.0")] {
            if k > 0 {
                r.advance(900);
            }
            hedge_index(&r, &feed, "3000", None, "2999.7");
            let size = (k + 1).to_string();
            r.push(HEDGE_MID, next_book(&[("0.70", "100")], &[("0.46", "100"), ("0.40", size.as_str())]));
            assert!(r.created().is_empty(), "{}", hedge_word(&r));
            assert!(hedge_word(&r).starts_with(&format!("上一个 15 分钟跌了，要连续 3 秒都是这样才买（还差 {left} 秒）")), "{}", hedge_word(&r));
        }
        r.advance(900);
        hedge_index(&r, &feed, "3000", None, "2999.7");
        r.push(HEDGE_MID, next_book(&[("0.70", "100")], &[("0.46", "100"), ("0.40", "9")]));
        let created = r.created();
        assert_eq!(created.len(), 1, "{}", hedge_word(&r));
        assert_eq!(created[0]["data"]["order"]["tokenId"], TOKEN_DOWN);
    });
}

#[test]
fn a_crumb_at_the_rule_s_price_neither_holds_back_nor_ends_the_pre_sending() {
    run(async {
        // a 0.4-share crumb at 57.5¢ (23¢ of it: under Predict's least order — the leftover of a 10.4-share offer the window's
        // own order took 10 of) lying on the book hours before the makers' moment: no order of the window's own takes it
        let r = rig(
            moment() - 7 * 3_600_000,
            &[("RULE_LEAD_MINUTES", "300"), ("RULE_GOLD_SHARES", "300"), ("RULE_PRESEND_SHARES", "300"), ("RULE_PRESEND_PART", "10")],
        );
        r.found().await;
        {
            let t = r.me.borrow();
            let w = t.track.get(&slug_of(start())).unwrap();
            w.borrow_mut().open_ms = t.now();
        }
        let r = with_feed(presend_quiet(r).await);
        r.push(MID, next_book(&[("0.575", "0.4")], &[]));
        assert!(r.created().is_empty(), "{}", r.word());
        assert!(r.word().contains("不够一张最小订单"), "{}", r.word());
        assert!(!presend_over(&r));
        // the pre-send seconds open with the crumb still there: pre-sending goes on all the same
        r.clock.set(moment() + 1_500);
        presend_turn(&r).await;
        assert_eq!(r.created().len(), 1, "{}", r.word());
        assert_eq!(r.created()[0]["data"].sv("strategy"), "MARKET");
        // a crumb showing in them (two of them: 0.9 share, 51¢ at 57¢) ends nothing either
        r.advance(50);
        r.push(MID, next_book(&[("0.57", "0.5"), ("0.575", "0.4")], &[]));
        assert!(!presend_over(&r));
        r.advance(50);
        presend_turn(&r).await;
        assert_eq!(r.created().len(), 2, "{}", r.word());
        // an offer worth an order (two shares at 55¢: $1.10) shows: pre-sending ends, as before
        r.advance(50);
        r.push(MID, next_book(&[("0.55", "2")], &[]));
        assert!(presend_over(&r));
        // the line between: a whole share and a dollar
        let limit = |c: &str| dec(c);
        assert!(!look::orderable(&[(dec("0.575"), dec("1.7"))], limit("0.575")), "1 share at 57.5¢: 57.5¢");
        assert!(look::orderable(&[(dec("0.50"), dec("2"))], limit("0.50")), "2 shares at 50¢: a dollar");
        assert!(!look::orderable(&[(dec("0.95"), dec("0.99"))], limit("0.95")), "under a share");
        assert!(look::orderable(&[(dec("0.55"), dec("1.2")), (dec("0.56"), dec("0.9"))], limit("0.56")), "two levels: 2 shares at 56¢");
    });
}

// --- 美股 15 分钟 (the US stock rule) --------------------------------------------------------------------------------------------
const STOCK_MID: &str = "77031";

fn avgo_slug(start: i64) -> String {
    format!("avgo-updown-15m-{}", start / 1000)
}

#[test]
fn the_stock_signal_matches_the_report_s_worked_examples_on_binance_s_archive() {
    // 12-15 18:15 AVGO (D −11.85, M −10.75, S −22.60: Down), 12-17 18:15 AMZN (−11.72, +1.57, −10.15: Down), 12-17 18:15 AVGO
    // (−5.88, −15.73, −21.61: D short — none): Binance's archived minutes and trades, the report's numbers
    let path = format!("{}/tests/vectors/stock-rust.json", env!("CARGO_MANIFEST_DIR"));
    let v: Value = serde_json::from_str(&std::fs::read_to_string(path).unwrap()).unwrap();
    let cases = v["cases"].as_array().unwrap();
    assert_eq!(cases.len(), 3);
    for case in cases {
        let start = case["start_ms"].as_i64().unwrap();
        let num = |x: &Value| x.as_str().unwrap().parse::<f64>().unwrap();
        let bars: Vec<(i64, f64, f64)> =
            case["bars"].as_array().unwrap().iter().map(|b| (b[0].as_i64().unwrap(), num(&b[1]), num(&b[2]))).collect();
        let crate::rules::StockBasis { d, close, .. } = crate::rules::stock_d(&bars, start).unwrap();
        let m = crate::rules::stock_m(num(&case["last_trade"][1]), close);
        let want = &case["want"];
        let near = |x: f64, k: &str| (x - want[k].as_f64().unwrap()).abs() < 0.006;
        assert!(near(d, "d") && near(m, "m") && near(d + m, "s"), "{}: D {d} M {m}", case["symbol"]);
        assert_eq!(crate::rules::stock_side(d, d + m, 7.5, 9.0), want["side"].as_str().unwrap());
        // a minute short, or out of line: no D
        assert!(crate::rules::stock_d(&bars[1..], start).unwrap_err().contains("119 根"));
        let mut shifted = bars.clone();
        shifted[60].0 += 60_000;
        assert!(crate::rules::stock_d(&shifted, start).is_err());
    }
    // the thresholds' edges: as the reference compares them, no rounding
    assert_eq!(crate::rules::stock_side(7.5, 9.0, 7.5, 9.0), "up");
    assert_eq!(crate::rules::stock_side(7.49, 20.0, 7.5, 9.0), "");
    assert_eq!(crate::rules::stock_side(12.0, 8.99, 7.5, 9.0), "");
    assert_eq!(crate::rules::stock_side(-7.5, -9.0, 7.5, 9.0), "down");
    assert_eq!(crate::rules::stock_side(-12.0, -8.99, 7.5, 9.0), "");
    assert_eq!(crate::rules::stock_side(-7.49, -20.0, 7.5, 9.0), "");
}

/// The gap judge on Binance's archived minutes: the study's own numbers (computed apart, in Python), five windows of December.
#[test]
fn the_gap_judge_matches_the_study_on_binance_s_archive() {
    use crate::rules::{stock_d, stock_gap, stock_gap_least, stock_gap_side, stock_vol};
    let path = format!("{}/tests/vectors/stock-gap-rust.json", env!("CARGO_MANIFEST_DIR"));
    let v: Value = serde_json::from_str(&std::fs::read_to_string(path).unwrap()).unwrap();
    let cases = v["cases"].as_array().unwrap();
    assert_eq!(cases.len(), 5);
    let num = |x: &Value| x.as_str().unwrap().parse::<f64>().unwrap();
    let mut sides = vec![];
    for case in cases {
        let start = case["start_ms"].as_i64().unwrap();
        let closes = |k: &str| -> Vec<(i64, f64)> {
            case[k].as_array().unwrap().iter().map(|b| (b[0].as_i64().unwrap(), num(&b[1]))).collect()
        };
        let (perp, index) = (closes("perp"), closes("index"));
        let at: HashMap<i64, f64> = index.iter().copied().collect();
        let bars: Vec<(i64, f64, f64)> = perp.iter().map(|(open, close)| (*open, *close, at[open])).collect();
        let (basis, vol) = (stock_d(&bars, start).unwrap(), stock_vol(&index, start).unwrap());
        let gap = stock_gap(num(&case["last"]), num(&case["index_now"]), basis.mean);
        let want = &case["want"];
        for (got, k) in [(basis.d, "d"), (basis.mean, "mean"), (vol, "vol"), (gap, "gap")] {
            assert!((got - want[k].as_f64().unwrap()).abs() < 2e-6, "{} {k}: {got}", case["symbol"]);
        }
        let side = stock_gap_side(gap, stock_gap_least(vol, 5.0, 0.5));
        assert_eq!(side, want["side"].as_str().unwrap(), "{}", case["symbol"]);
        sides.push(side);
        // a minute short, or out of line: none; the index standing for its last three minutes: none — for two: as it moves
        assert!(stock_vol(&index[1..], start).unwrap_err().contains("254 根"));
        let mut shifted = index.clone();
        shifted[100].0 += 60_000;
        assert!(stock_vol(&shifted, start).unwrap_err().contains("对不上"));
        let mut still = index.clone();
        (still[253].1, still[254].1) = (still[252].1, still[252].1);
        assert!(stock_vol(&still, start).unwrap_err().contains("3 分钟没动"));
        still[252].1 *= 1.0001;
        assert!(stock_vol(&still, start).is_ok());
    }
    assert_eq!(sides, ["down", "", "down", "up", ""]); // (NVDA's gap was 1 basis point: the perpetual said nothing; SPY's 3.3)
    // the threshold: the wider of the two, both ends taken
    assert_eq!((stock_gap_least(8.0, 5.0, 0.5), stock_gap_least(20.0, 5.0, 0.5)), (5.0, 10.0));
    assert_eq!((stock_gap_side(5.0, 5.0), stock_gap_side(4.99, 5.0)), ("up", ""));
    assert_eq!((stock_gap_side(-5.0, 5.0), stock_gap_side(-4.99, 5.0)), ("down", ""));
    // an index leaping about as no stock's does: not judged
    let wild: Vec<(i64, f64)> = (0..255).map(|i| ((i - 256) * 60_000, if i % 2 == 0 { 100.0 } else { 106.0 })).collect();
    assert!(stock_vol(&wild, 0).unwrap_err().contains("太大"));
}

/// The parts of the US trading day, the exchanges' holidays and early closes among them: by the clock, and over every quarter
/// hour of the study's 174 days against its own.
#[test]
fn the_us_trading_day_s_parts_follow_the_exchanges_calendar() {
    use crate::clock::{UsHours, et_wall_ms, us_hours};
    use crate::util::Date;
    let at = |m: u32, d: u32, h: u32, min: u32| us_hours(et_wall_ms(Date::ymd(2026, m, d), h, min));
    for (got, want) in [
        (at(12, 15, 3, 45), Some(UsHours::Night)),
        (at(12, 15, 4, 0), Some(UsHours::Pre)),
        (at(12, 15, 9, 15), Some(UsHours::Pre)),
        (at(12, 15, 9, 30), Some(UsHours::Regular)),
        (at(12, 15, 15, 45), Some(UsHours::Regular)),
        (at(12, 15, 16, 0), Some(UsHours::Post)),
        (at(12, 15, 19, 45), Some(UsHours::Post)),
        (at(12, 15, 21, 0), Some(UsHours::Night)),
        (at(7, 15, 4, 0), Some(UsHours::Pre)), // (summer time)
        (at(12, 18, 19, 45), Some(UsHours::Post)),
        (at(12, 18, 21, 0), None), // Friday's evening
        (at(12, 19, 10, 0), None), // Saturday
        (at(12, 20, 19, 0), None), // Sunday before its evening
        (at(12, 20, 21, 0), Some(UsHours::Night)),
        (at(12, 23, 21, 0), Some(UsHours::Night)),
        (at(12, 24, 9, 0), Some(UsHours::Pre)), // Christmas Eve: closed from 13:00, no evening
        (at(12, 24, 12, 45), Some(UsHours::Regular)),
        (at(12, 24, 13, 0), None),
        (at(12, 24, 16, 30), None),
        (at(12, 24, 21, 0), None),
        (at(12, 25, 5, 0), None),
        (at(12, 31, 17, 0), Some(UsHours::Post)),
        (at(12, 31, 21, 0), None), // New Year's Day from the evening before it
        (us_hours(et_wall_ms(Date::ymd(2027, 1, 1), 10, 0)), None),
        (us_hours(et_wall_ms(Date::ymd(2027, 11, 26), 14, 0)), None),
    ] {
        assert_eq!(got, want);
    }
    let (from, to) = (Date::ymd(2026, 7, 1).0 * crate::util::DAY_MS, Date::ymd(2026, 12, 22).0 * crate::util::DAY_MS);
    let mut hash = 0i64;
    for i in 0..(to - from) / 900_000 {
        let code = us_hours(from + i * 900_000).map_or(0, |part| part as i64 + 1);
        hash = (hash * 31 + code) % 1_000_000_007;
    }
    assert_eq!(hash, 133_772_119);
}

#[test]
fn the_stock_windows_are_predict_s_hours() {
    use crate::clock::et_wall_ms;
    use crate::util::Date;
    let rule = crate::rules::rule_of("stock_avgo").unwrap();
    for (day, h, m, want) in [
        (Date::ymd(2026, 11, 15), 21, 0, true),   // Sunday 21:00 New York: the week's first
        (Date::ymd(2026, 11, 15), 20, 45, false), // Sunday's 20:00 hour
        (Date::ymd(2026, 11, 15), 19, 45, false), // Sunday before it
        (Date::ymd(2026, 11, 16), 20, 30, false), // every day's 20:00 hour
        (Date::ymd(2026, 11, 16), 21, 0, true),
        (Date::ymd(2026, 11, 16), 9, 30, true),
        (Date::ymd(2026, 11, 18), 17, 0, true), // CME's break: not the stocks'
        (Date::ymd(2026, 11, 20), 19, 45, true), // Friday's last
        (Date::ymd(2026, 11, 20), 20, 0, false),
        (Date::ymd(2026, 11, 20), 23, 0, false),
        (Date::ymd(2026, 11, 21), 10, 0, false), // Saturday
    ] {
        assert_eq!(rule.matches(et_wall_ms(day, h, m)), want, "{day:?} {h}:{m}");
    }
    // the slug: Predict's
    assert_eq!(rule.spec().slug_of(start()), avgo_slug(start()));
    assert_eq!(crate::rules::rule_for_key(&avgo_slug(start())).map(|r| r.key), Some("stock_avgo"));
    assert_eq!(rule.spec().name_of(start()), "AVGO 15分涨跌 06:00–06:15");
}

#[test]
fn the_stock_settings_parse_and_are_checked() {
    let s = crate::config::RuleSettings::parse(&env_of(&[]), None).unwrap();
    assert_eq!(s.stock, crate::config::Stock::default());
    assert_eq!((s.stock.mode.as_str(), s.stock.cents, s.stock.shares, s.stock.at_ms), ("off", 53, 25, 6_640));
    // off: none of its windows followed, whatever its price
    assert!(!s.on("stock") && !crate::rules::live_rule(&s, crate::rules::rule_of("stock_avgo").unwrap()));
    let s = crate::config::RuleSettings::parse(
        &env_of(&[("RULE_STOCK", "Paper"), ("RULE_STOCK_SYMBOLS", "avgo， tsm AVGO"), ("RULE_STOCK_SIDES", "UP")]),
        None,
    )
    .unwrap();
    assert_eq!((s.stock.mode.as_str(), s.stock.symbols.clone(), s.stock.sides.as_str()), ("paper", vec!["AVGO", "TSM"], "up"));
    assert!(s.on("stock") && s.paper_rule("stock_avgo") && !s.paper_rule("gold_shut"));
    assert_eq!((s.price("stock_avgo"), s.price("stock_nvda"), s.shares_of("stock")), (53, 0, 25));
    assert!(s.stock.takes("up") && !s.stock.takes("down"));
    // its hours, its judge: before and after the regular session, by the gap — unless set otherwise
    assert_eq!((s.stock.hours_key(), s.stock.hours_text(), s.stock.gap), ("pre,post".into(), "盘前、盘后".into(), true));
    assert_eq!((s.stock.gap_times, s.stock.gap_bps), (0.5, 5.0));
    let hours = |v: &str| crate::config::RuleSettings::parse(&env_of(&[("RULE_STOCK", "on"), ("RULE_STOCK_HOURS", v)]), None);
    assert_eq!(hours("night，盘前").unwrap().stock.hours_key(), "pre,night");
    assert_eq!((hours("ALL").unwrap().stock.hours_key(), hours("all").unwrap().stock.hours_text()), ("all".into(), "全部时段".into()));
    assert_eq!(hours("").unwrap().stock.hours_key(), "pre,post");
    assert!(hours("pre,noon").unwrap_err().contains("“noon”不是"));
    assert!(hours(",").unwrap_err().contains("至少写一个时段"));
    // a window outside them has no price: not followed (17:00 New York is after hours, 10:00 regular; Christmas neither)
    let regular = crate::clock::et_wall_ms(crate::util::Date::ymd(2026, 11, 18), 10, 0);
    let christmas = crate::clock::et_wall_ms(crate::util::Date::ymd(2026, 12, 25), 10, 0);
    let price = |s: &crate::config::RuleSettings, at: i64| s.price_at("stock_avgo", at);
    assert_eq!((price(&s, start()), price(&s, regular)), (53, 0));
    let all = hours("all").unwrap();
    assert_eq!((price(&all, start()), price(&all, regular), price(&all, christmas)), (53, 53, 0));
    for (bad, word) in [
        (("RULE_STOCK", "maybe"), "RULE_STOCK 只能是"),
        (("RULE_STOCK_SYMBOLS", "AVGO,AAPL"), "“AAPL”不是"),
        (("RULE_STOCK_AT_MS", "6000"), "RULE_STOCK_AT_MS"),
        (("RULE_STOCK_AT_MS", "7800"), "RULE_STOCK_AT_MS"), // (S is read 7.8 s before the start: the look after it)
        (("RULE_STOCK_CENTS", "0"), "RULE_STOCK_CENTS"),
        (("RULE_STOCK_SIDES", "left"), "RULE_STOCK_SIDES"),
        (("RULE_STOCK_JUDGE", "guess"), "RULE_STOCK_JUDGE 只能是"),
        (("RULE_STOCK_GAP", "0"), "RULE_STOCK_GAP"),
        (("RULE_STOCK_GAP_BPS", "-1"), "RULE_STOCK_GAP_BPS"),
    ] {
        let e = crate::config::RuleSettings::parse(&env_of(&[bad]), None).unwrap_err();
        assert!(e.contains(word), "{bad:?}: {e}");
    }
    // the console: its group and its values as the settings file writes them
    let cur = crate::console::current(&s, 0.0);
    assert_eq!((cur["RULE_STOCK"].as_str(), cur["RULE_STOCK_SYMBOLS"].as_str()), ("paper", "AVGO,TSM"));
    assert!(crate::console::field("RULE_STOCK_D_BPS").is_some());
    assert_eq!((cur["RULE_STOCK_HOURS"].as_str(), cur["RULE_STOCK_JUDGE"].as_str()), ("pre,post", "gap"));
    assert_eq!((cur["RULE_STOCK_GAP"].as_str(), cur["RULE_STOCK_GAP_BPS"].as_str()), ("0.5", "5"));
    // what buys more is asked about first: more of the day, a lower threshold of the judge in force, the other judge
    let on = |pairs: &[(&str, &str)]| {
        let mut all = vec![("RULE_STOCK", "on")];
        all.extend_from_slice(pairs);
        crate::config::RuleSettings::parse(&env_of(&all), None).unwrap()
    };
    let asks = |after: &[(&str, &str)]| crate::console::loosened((&on(&[]), 0.0), (&on(after), 0.0)).join("\n");
    assert_eq!(asks(&[("RULE_STOCK_HOURS", "pre,post,night")]), "美股多做一些时段：盘前、盘后 → 盘前、盘后、夜盘");
    assert_eq!(asks(&[("RULE_STOCK_GAP", "0.4")]), "美股缺口的门槛降低：0.5 → 0.4 倍波动");
    assert_eq!(asks(&[("RULE_STOCK_GAP_BPS", "4")]), "美股缺口的门槛降低：5 → 4 基点");
    assert_eq!(asks(&[("RULE_STOCK_JUDGE", "ds")]), "美股换了判断方式：D ≥7.5、S ≥9 基点（开场前 60 秒的 D，开场前 8 秒的 S）");
    for tighter in [("RULE_STOCK_HOURS", "pre"), ("RULE_STOCK_GAP", "0.6"), ("RULE_STOCK_D_BPS", "5")] {
        assert_eq!(asks(&[tighter]), "", "{tighter:?}"); // (the first judge's thresholds mean nothing to the gap's)
    }
}

/// Binance as the stock rule reads it for the window starting at ``start``: AVGOUSDT's minutes — the perpetual and its index at
/// 100 but the last minute's perpetual close at ``last`` — and its last trade before 8 s before the start at ``p8``; what was
/// asked, in order.
fn stock_feed(start: i64, last: f64, p8: f64) -> (Rc<crate::index::IndexFeed>, Rc<RefCell<Vec<String>>>) {
    let feed = Rc::new(crate::index::IndexFeed::new(&[], "https://fapi.binance.test", "wss://fstream.binance.test/market"));
    let asked = Rc::new(RefCell::new(vec![]));
    let seen = asked.clone();
    let getter: crate::index::Getter = Rc::new(move |path: String, params: Vec<(String, String)>| {
        seen.borrow_mut().push(path.clone());
        let param = |k: &str| params.iter().find(|(n, _)| n == k).map(|(_, v)| v.parse::<i64>().unwrap_or(0)).unwrap_or(0);
        let rows = match path.as_str() {
            "klines" | "indexPriceKlines" => {
                let mut out = vec![];
                let mut open = param("startTime");
                while open <= param("endTime") {
                    let close = if path == "klines" && open == start - 120_000 { last } else { 100.0 };
                    out.push(json!([open, "100", "100", "100", format!("{close}"), "1", open + 59_999, "0", 1, "0", "0", "0"]));
                    open += 60_000;
                }
                Value::Array(out)
            }
            "aggTrades" => json!([{"a": 1, "p": format!("{p8}"), "q": "1", "f": 1, "l": 1, "T": param("endTime") - 500, "m": false}]),
            _ => json!([]),
        };
        Box::pin(async move { Ok(rows) })
    });
    *feed.getter.borrow_mut() = Some(getter);
    (feed, asked)
}

/// What the gap judge reads of Binance: AVGOUSDT's index moving ``wave`` basis points up and down minute by minute (so over any
/// 15 minutes too: its usual move), the perpetual 2 basis points over it as a rule, its last trade 8 s before the start ``gap``
/// more than that; the index then ``age`` ms older than that moment.
fn gap_feed(start: i64, wave: f64, gap: f64, age: i64) -> (Rc<crate::index::IndexFeed>, Rc<RefCell<Vec<String>>>) {
    let feed = Rc::new(crate::index::IndexFeed::new(&[], "https://fapi.binance.test", "wss://fstream.binance.test/market"));
    let asked = Rc::new(RefCell::new(vec![]));
    let seen = asked.clone();
    let getter: crate::index::Getter = Rc::new(move |path: String, params: Vec<(String, String)>| {
        seen.borrow_mut().push(path.clone());
        let param = |k: &str| params.iter().find(|(n, _)| n == k).map(|(_, v)| v.parse::<i64>().unwrap_or(0)).unwrap_or(0);
        let index = |open: i64| 100.0 * (1.0 + if (open / 60_000) % 2 == 0 { 0.0 } else { wave / 1e4 });
        let rows = match path.as_str() {
            "klines" | "indexPriceKlines" => {
                let mut out = vec![];
                let mut open = param("startTime");
                while open <= param("endTime") {
                    let close = index(open) * if path == "klines" { 1.0002 } else { 1.0 };
                    out.push(json!([open, "100", "100", "100", format!("{close}"), "1", open + 59_999, "0", 1, "0", "0", "0"]));
                    open += 60_000;
                }
                Value::Array(out)
            }
            "aggTrades" => {
                let p = 100.0 * (1.0 + (2.0 + gap) / 1e4);
                json!([{"a": 1, "p": format!("{p}"), "q": "1", "f": 1, "l": 1, "T": param("endTime") - 500, "m": false}])
            }
            "premiumIndex" => {
                json!({"symbol": "AVGOUSDT", "markPrice": "100.02", "indexPrice": "100", "time": start - 8_000 - age})
            }
            _ => json!([]),
        };
        Box::pin(async move { Ok(rows) })
    });
    *feed.getter.borrow_mut() = Some(getter);
    (feed, asked)
}

/// A rig of the stock rule alone (gold, oil off) on AVGO, three minutes before ``start``: its window followed, its market found.
/// (By the first judge, D and S, unless said otherwise.)
async fn stock_rig(start: i64, feed: Rc<crate::index::IndexFeed>, pairs: &[(&str, &str)]) -> Rig {
    let mut all = vec![("RULE_GOLD", "off"), ("RULE_OIL", "off"), ("RULE_STOCK_SYMBOLS", "AVGO"), ("RULE_STOCK_JUDGE", "ds")];
    all.extend_from_slice(pairs);
    let r = rig_full(start - 3 * 60_000, Store::memory(), FakePredict::new(), &all, Some(feed));
    {
        let mut t = r.me.borrow_mut();
        let now = t.now();
        t.plan(now);
        t.planned_ms = now;
    }
    r.api.list(STOCK_MID, &avgo_slug(start), "OPEN");
    flow::turn(&r.me).await;
    r
}

/// The stock rule's steps due at the rig's clock, run to their end.
async fn stock_steps(r: &Rig) {
    taker::stock::stock_tick(&r.me);
    loop {
        let tasks: Vec<_> = std::mem::take(&mut r.me.borrow_mut().stock_tasks);
        if tasks.is_empty() {
            break;
        }
        for task in tasks {
            let _ = task.await;
        }
    }
    r.sends().await;
}

fn stock_win(r: &Rig) -> crate::taker::W {
    r.me.borrow().track.get(&avgo_slug(start())).cloned().expect("the AVGO window followed")
}

fn stock_state(r: &Rig) -> Obj {
    stock_win(r).borrow().stock.clone().unwrap_or_default()
}

fn stock_word(r: &Rig) -> String {
    stock_win(r).borrow().word.clone()
}

#[test]
fn a_stock_window_s_signal_and_its_one_look_record_what_it_would_buy() {
    run(async {
        // AVGOUSDT's last minute 10 basis points over its index (D +9.92), its trade 2 more up by 8 s before the start (S +11.91)
        let t0 = start();
        let (feed, asked) = stock_feed(t0, 100.1, 100.12);
        let r = stock_rig(t0, feed, &[("RULE_STOCK", "paper")]).await;
        // the next start's window alone followed (minutes ahead, not a day), its market found
        assert_eq!(r.me.borrow().track.keys().cloned().collect::<Vec<_>>(), vec![avgo_slug(t0)]);
        assert!(stock_win(&r).borrow().market.is_some(), "{}", stock_word(&r));
        assert!(stock_word(&r).contains("开场前 57 秒读币安 K 线算 D"), "{}", stock_word(&r));
        // 57 s before: D
        r.clock.set(t0 - 57_000);
        stock_steps(&r).await;
        assert!((stock_state(&r).f("d") - 9.9167).abs() < 0.001, "{:?}", stock_state(&r));
        assert_eq!(asked.borrow().as_slice(), ["klines", "indexPriceKlines"]);
        assert!(stock_word(&r).is_empty() || !stock_word(&r).contains("没算出来"));
        // 7.8 s before: the last trade at or before 8 s before, S, the side — its record (reviewed at the settlement), the batch
        // on the log
        r.clock.set(t0 - 7_800);
        stock_steps(&r).await;
        let st = stock_state(&r);
        assert!((st.f("s") - 11.914).abs() < 0.01 && st.i("p8_age") == 500, "{st:?}");
        assert_eq!(stock_win(&r).borrow().chosen, "up");
        let rec = r.me.borrow().record(&avgo_slug(t0), Some("paper")).cloned().expect("the signal's record");
        assert_eq!((rec.s("side"), rec.s("rule"), rec.i("index_set"), rec.s("mode")), ("up".into(), "stock_avgo".into(), 1, "paper".into()));
        assert!(crate::taker::orders::review_due(&rec));
        assert_eq!(r.me.borrow().stock_log.len(), 1);
        assert_eq!(r.me.borrow().store.get("control:stock").and_then(|v| v.as_array().map(|a| a.len())), Some(1));
        // a book before its moment: it waits
        r.clock.set(t0 - 7_000);
        r.push(STOCK_MID, next_book(&[("0.52", "30")], &[]));
        assert!(stock_word(&r).starts_with("信号买涨（D +9.9、S +11.9 基点），开场前 6.64 秒看盘口买"), "{}", stock_word(&r));
        assert_eq!(crate::rules::filled(&r.me.borrow().record(&avgo_slug(t0), Some("paper")).cloned().unwrap()), 0.0);
        // 6.64 s before: its one look — 25 shares at 52¢, recorded only
        r.clock.set(t0 - 6_640);
        stock_steps(&r).await;
        let rec = r.me.borrow().record(&avgo_slug(t0), Some("paper")).cloned().unwrap();
        assert_eq!(crate::rules::filled(&rec), 25.0, "{} {rec:?}", stock_word(&r));
        assert!(r.created().is_empty());
        // once: a cheaper book after it buys nothing more
        r.push(STOCK_MID, next_book(&[("0.50", "100")], &[]));
        assert_eq!(crate::rules::filled(&r.me.borrow().record(&avgo_slug(t0), Some("paper")).cloned().unwrap()), 25.0);
        // no race of its own; the status's section
        assert!(crate::rules::races(&r.me.borrow().recs, "paper", 0).is_empty());
        let status = r.me.borrow().status();
        assert!(status.contains("美股 15 分钟：只记录（RULE_STOCK=paper）｜AVGO｜盘前、盘后｜涨跌都买｜≤53¢ 整笔 25 份｜D ≥7.5、S ≥9 基点"), "{status}");
        // (RULE_STOCK=on while the whole taker records only: said so — it buys the moment the taker does)
        let r2 = rig(t0 - 3_600_000, &[("RULE_TAKER", "paper"), ("RULE_STOCK", "on")]);
        let status2 = r2.me.borrow().status();
        assert!(status2.contains("美股 15 分钟：只记录（总模式是只记录；RULE_STOCK=on，切到真实吃单它就真买）"), "{status2}");
        assert!(status.contains("· 上一批 06:00：1 只，信号 AVGO 买涨（D +9.9、S +11.9 基点）"), "{status}");
        assert!(status.contains("· 今天（只记录）：信号 1 场（涨 1、跌 0），买到 1 场"), "{status}");
        // settled Up: its P&L, its signal right
        r.clock.set(t0 + 15 * 60_000 + taker::SETTLE_AFTER_MS + 1);
        r.api.markets.borrow_mut().insert(STOCK_MID.into(), settled(STOCK_MID, ["Up", "Down"], 1));
        orders::settle(&r.me).await;
        let rec = r.me.borrow().record(&avgo_slug(t0), Some("paper")).cloned().unwrap();
        assert_eq!(rec.s("result"), "up");
        assert!(rec.f("pnl") > 11.0, "{rec:?}");
        let status = r.me.borrow().status();
        assert!(status.contains("；看盘口时最低卖价中位 52¢；已结算 1 场，方向对 1（100%；买涨 1/1，买跌 0/0）；买到的已结算 1 场，对 1 场，+$"), "{status}");
        // (the last five are gold's and oil's)
        assert!(!status.contains("美股 AVGO 买涨"), "{status}");
    });
}

#[test]
fn a_stock_window_buys_its_shares_whole_at_its_moment_or_not_at_all() {
    run(async {
        let t0 = start();
        // RULE_STOCK on: a real order, 25 shares at 53¢, the book holding all of them at its price
        let (feed, _) = stock_feed(t0, 100.1, 100.12);
        let r = stock_rig(t0, feed, &[("RULE_STOCK", "on")]).await;
        for at in [57_000, 7_800] {
            r.clock.set(t0 - at);
            stock_steps(&r).await;
        }
        r.push(STOCK_MID, next_book(&[("0.50", "10"), ("0.52", "20")], &[]));
        r.clock.set(t0 - 6_640);
        stock_steps(&r).await;
        let created = r.created();
        assert_eq!(created.len(), 1, "{}", stock_word(&r));
        assert_eq!(created[0]["data"]["order"]["tokenId"], TOKEN_UP);
        assert_eq!(created[0]["data"]["pricePerShare"], (53 * 10u128.pow(16)).to_string());
        assert_eq!(created[0]["data"]["order"]["takerAmount"], (25 * 10u128.pow(18)).to_string());
        // the book short of them at its price: nothing, the why on its record
        let (feed, _) = stock_feed(t0, 100.1, 100.12);
        let r = stock_rig(t0, feed, &[("RULE_STOCK", "on")]).await;
        for at in [57_000, 7_800] {
            r.clock.set(t0 - at);
            stock_steps(&r).await;
        }
        // (20 at its price: enough for another rule's order for all its shares — a sweep —, not for a stock window's)
        r.push(STOCK_MID, next_book(&[("0.52", "20"), ("0.60", "100")], &[]));
        r.clock.set(t0 - 6_640);
        stock_steps(&r).await;
        assert!(r.created().is_empty(), "{}", stock_word(&r));
        let rec = r.me.borrow().record(&avgo_slug(t0), Some("on")).cloned().unwrap();
        assert!(rec.obj("stock").unwrap().s("why").contains("只有 20 份，不够 25 份整笔"), "{rec:?}");
        assert_eq!(rec.obj("stock").unwrap().f("depth"), 20.0);
        // one look: the book filled up after it, still before the last moment — nothing
        r.clock.set(t0 - 6_300);
        r.push(STOCK_MID, next_book(&[("0.52", "40")], &[]));
        stock_steps(&r).await;
        assert!(r.created().is_empty(), "{}", stock_word(&r));
        assert!(stock_word(&r).contains("已经看过一次盘口了"), "{}", stock_word(&r));
        // a Down signal, RULE_STOCK_SIDES up: kept on its record, not bought
        let (feed, _) = stock_feed(t0, 99.9, 99.88);
        let r = stock_rig(t0, feed, &[("RULE_STOCK", "on"), ("RULE_STOCK_SIDES", "up")]).await;
        for at in [57_000, 7_800] {
            r.clock.set(t0 - at);
            stock_steps(&r).await;
        }
        assert_eq!(stock_win(&r).borrow().chosen, "");
        let rec = r.me.borrow().record(&avgo_slug(t0), Some("on")).cloned().expect("a signal's record, bought or not");
        assert_eq!(rec.s("side"), "down");
        assert!(stock_state(&r).s("why").contains("信号买跌，RULE_STOCK_SIDES 不买这边"), "{:?}", stock_state(&r));
        r.clock.set(t0 - 6_640);
        r.push(STOCK_MID, next_book(&[], &[("0.50", "100")]));
        stock_steps(&r).await;
        assert!(r.created().is_empty());
        assert!(stock_word(&r).contains("信号买跌，RULE_STOCK_SIDES 不买这边"), "{}", stock_word(&r));
        // nothing bought, settled all the same: which way it went — the signal right — no P&L
        r.clock.set(t0 + 15 * 60_000 + taker::SETTLE_AFTER_MS + 1);
        r.api.markets.borrow_mut().insert(STOCK_MID.into(), settled(STOCK_MID, ["Up", "Down"], 2));
        orders::settle(&r.me).await;
        let rec = r.me.borrow().record(&avgo_slug(t0), Some("on")).cloned().unwrap();
        assert_eq!(rec.s("result"), "down");
        assert!(rec.none("pnl"));
        let status = r.me.borrow().status();
        assert!(status.contains("· 今天（真实）：信号 1 场（涨 0、跌 1），买到 0 场；已结算 1 场，方向对 1（100%；买涨 0/0，买跌 1/1）"), "{status}");
        // its moment missed — 6 s before already —: no look, no order
        let (feed, _) = stock_feed(t0, 100.1, 100.12);
        let r = stock_rig(t0, feed, &[("RULE_STOCK", "on")]).await;
        for at in [57_000, 7_800] {
            r.clock.set(t0 - at);
            stock_steps(&r).await;
        }
        r.push(STOCK_MID, next_book(&[("0.52", "30")], &[]));
        r.clock.set(t0 - 5_900);
        stock_steps(&r).await;
        assert!(r.created().is_empty(), "{}", stock_word(&r));
        // S come back after the buy's moment (a slow read): its look at once, not at the clock's next tick
        let (feed, _) = stock_feed(t0, 100.1, 100.12);
        let r = stock_rig(t0, feed, &[("RULE_STOCK", "on")]).await;
        r.clock.set(t0 - 57_000);
        stock_steps(&r).await;
        r.clock.set(t0 - 7_800);
        r.push(STOCK_MID, next_book(&[("0.52", "30")], &[]));
        taker::stock::stock_tick(&r.me);
        r.clock.set(t0 - 6_500);
        stock_steps(&r).await;
        assert_eq!(r.created().len(), 1, "{}", stock_word(&r));
        // the self-check: gold's and oil's windows apart, the stock rule's line
        let check = taker::control::self_check(&r.me).await;
        assert!(check.contains("美股：真买，1 只，盘前、盘后；现在跟着 1 场，已找到市场 1 场；上一批 "), "{check}");
        assert!(check.contains("：1 只读到了币安 K 线"), "{check}");
        assert!(check.contains("规则场次：黄金、原油接下来一天没有开着的场次"), "{check}");
        // Binance short of a minute: no D, no signal, the why on the batch's log
        let (feed, _) = stock_feed(t0, 100.1, 100.12);
        let getter = feed.getter.borrow().clone().unwrap();
        let short: crate::index::Getter = Rc::new(move |path: String, params: Vec<(String, String)>| {
            let inner = getter(path.clone(), params);
            Box::pin(async move {
                let mut rows = inner.await?;
                if path == "indexPriceKlines" {
                    let rows = rows.as_array_mut().unwrap();
                    rows.remove(rows.len() - 30); // (one of the 120 minutes D is made of)
                }
                Ok(rows)
            })
        });
        *feed.getter.borrow_mut() = Some(short);
        let r = stock_rig(t0, feed, &[("RULE_STOCK", "on")]).await;
        for at in [57_000, 45_000, 7_800] {
            r.clock.set(t0 - at);
            stock_steps(&r).await;
        }
        assert_eq!(stock_win(&r).borrow().chosen, "");
        assert!(r.me.borrow().record(&avgo_slug(t0), Some("on")).is_none());
        let log = r.me.borrow().stock_log.back().cloned().unwrap();
        assert!(log.arr("rows")[0]["why"].as_str().unwrap().contains("119 根"), "{log:?}");
        assert_eq!(stock_state(&r).i("d_try"), 2); // (read again once)
        let check = taker::control::self_check(&r.me).await;
        assert!(check.contains("：0 只读到了币安 K 线，1 只没有（"), "{check}");
    });
}

/// The gap judge from its minutes to its settlement, recorded only: the reads it makes and when, the side, what its one look
/// found; no message a window, one a day.
#[test]
fn the_gap_judge_buys_the_side_the_index_has_yet_to_follow() {
    run(async {
        let t0 = start();
        // the index moves 16 basis points a quarter hour as a rule: 8 are half of that; the perpetual 9 further up than usual
        let (feed, asked) = gap_feed(t0, 16.0, 9.0, 400);
        let r = stock_rig(t0, feed, &[("RULE_STOCK", "paper"), ("RULE_STOCK_JUDGE", "gap")]).await;
        let fake = FakeTelegram::new(|_| Ok(br#"{"ok":true,"result":true}"#.to_vec()));
        let tg = Rc::new(crate::telegram::Telegram::new("111:notify", &[(-100, 0)], 42, true, true, "222:commands", fake.clone()));
        r.me.borrow_mut().telegram = Some(tg.clone());
        assert!(stock_word(&r).contains("开场前 57 秒读币安 K 线，开场前 8 秒算缺口"), "{}", stock_word(&r));
        r.clock.set(t0 - 57_000);
        stock_steps(&r).await;
        assert_eq!(asked.borrow().as_slice(), ["klines", "indexPriceKlines"]);
        let st = stock_state(&r);
        assert!((st.f("vol") - 16.0).abs() < 0.02 && st.f("d").abs() < 0.01 && (st.f("mean") - 2.0).abs() < 0.01, "{st:?}");
        r.push(STOCK_MID, next_book(&[("0.52", "30")], &[]));
        assert!(stock_word(&r).starts_with("开场前 60 秒缺口 "), "{}", stock_word(&r));
        assert!(stock_word(&r).contains("（要到 ±8.0），开场前 8 秒再算一次"), "{}", stock_word(&r));
        // 7.8 s before: the last trade and the index then, together
        r.clock.set(t0 - 7_800);
        stock_steps(&r).await;
        assert_eq!(asked.borrow()[2..], ["aggTrades", "premiumIndex"]);
        let st = stock_state(&r);
        assert!((st.f("gap") - 9.0).abs() < 0.02 && st.i("i8_age") == 400 && st.i("p8_age") == 500, "{st:?}");
        assert_eq!(stock_win(&r).borrow().chosen, "up");
        r.clock.set(t0 - 7_000);
        r.push(STOCK_MID, next_book(&[("0.51", "10"), ("0.53", "20"), ("0.60", "50")], &[]));
        assert!(stock_word(&r).starts_with("信号买涨（缺口 +9.0 基点、波动的 0.56 倍），开场前 6.64 秒看盘口买"), "{}", stock_word(&r));
        r.clock.set(t0 - 6_640);
        stock_steps(&r).await;
        let rec = r.me.borrow().record(&avgo_slug(t0), Some("paper")).cloned().unwrap();
        assert_eq!(crate::rules::filled(&rec), 25.0, "{} {rec:?}", stock_word(&r));
        let kept = rec.obj("stock").unwrap();
        assert_eq!((kept.f("ask"), kept.f("depth"), kept.t("short")), (51.0, 30.0, false));
        let status = r.me.borrow().status();
        assert!(status.contains("｜盘前、盘后｜涨跌都买｜≤53¢ 整笔 25 份｜开场前 8 秒的缺口 ≥5 基点、且 ≥ 近来波动的 0.5 倍｜"), "{status}");
        assert!(status.contains("· 上一批 06:00：1 只，信号 AVGO 买涨（缺口 +9.0 基点、波动的 0.56 倍）"), "{status}");
        // settled; the day's windows told once, in New York's hour without any — nothing before it
        r.clock.set(t0 + 15 * 60_000 + taker::SETTLE_AFTER_MS + 1);
        r.api.markets.borrow_mut().insert(STOCK_MID.into(), settled(STOCK_MID, ["Up", "Down"], 1));
        orders::settle(&r.me).await;
        assert_eq!(r.me.borrow().record(&avgo_slug(t0), Some("paper")).unwrap().s("result"), "up");
        let evening = |min: i64| t0 + 3 * 3_600_000 + min * 60_000; // (20:00 New York)
        for at in [evening(-5), evening(5)] {
            r.me.borrow_mut().stock_day(at);
        }
        tg.drain(2.0).await;
        assert_eq!(fake.methods().iter().filter(|m| *m == "sendMessage").count(), 0, "{:?}", fake.calls.borrow());
        for at in [evening(11), evening(12), evening(40)] {
            r.me.borrow_mut().stock_day(at);
        }
        tg.drain(2.0).await;
        assert_eq!(fake.methods().iter().filter(|m| *m == "sendMessage").count(), 1);
        let told = fake.last("sendMessage")["text"].as_str().unwrap().to_string();
        assert!(told.contains("📊 美股 15 分钟，过去一天（只记录，没下单）：信号 1 场（涨 1、跌 0），买到 1 场"), "{told}");
        assert!(told.contains("看盘口时最低卖价中位 51¢；已结算 1 场，方向对 1（100%；"), "{told}");
        // the next day, nothing new: nothing said
        r.me.borrow_mut().stock_day(evening(11) + crate::util::DAY_MS);
        tg.drain(2.0).await;
        assert_eq!(fake.methods().iter().filter(|m| *m == "sendMessage").count(), 1);
    });
}

/// What the gap judge does not trade on, each with its reason on the window; and a Down signal bought for real.
#[test]
fn the_gap_judge_stands_down_on_what_it_cannot_trust() {
    run(async {
        let t0 = start();
        let gap = [("RULE_STOCK", "on"), ("RULE_STOCK_JUDGE", "gap")];
        for (wave, by, age, why) in [
            (16.0, 7.9, 400, "缺口 +7.9 基点，不到 ±8.0"),         // short of half its usual move
            (6.0, -4.9, 400, "缺口 -4.9 基点，不到 ±5.0"),         // and of 5 basis points, the stock a quiet one
            (16.0, 9.0, 6_000, "币安指数 6 秒没更新，不按价差买"), // the index's time past what it is traded on
            (16.0, -151.0, 400, "大得不正常，不买"),
            (0.0, 9.0, 400, "币安指数最近 3 分钟没动"),            // an index that stands still
        ] {
            let (feed, asked) = gap_feed(t0, wave, by, age);
            let r = stock_rig(t0, feed, &gap).await;
            for at in [57_000, 45_000, 7_800, 6_640] {
                r.clock.set(t0 - at);
                stock_steps(&r).await;
            }
            assert_eq!(stock_win(&r).borrow().chosen, "", "{why}");
            assert!(stock_state(&r).s("why").contains(why), "{why}: {:?}", stock_state(&r));
            assert!(r.created().is_empty() && r.me.borrow().record(&avgo_slug(t0), Some("on")).is_none(), "{why}");
            // (nothing of 8 s before the start is asked for a window without its minutes)
            assert_eq!(asked.borrow().contains(&"premiumIndex".to_string()), wave > 0.0, "{why}");
        }
        // the index not read: no signal, never one on the trade alone
        let (feed, _) = gap_feed(t0, 16.0, 9.0, 400);
        let whole = feed.getter.borrow().clone().unwrap();
        *feed.getter.borrow_mut() = Some(Rc::new(move |path: String, params: Vec<(String, String)>| {
            if path == "premiumIndex" {
                return Box::pin(async { Err(crate::util::RemoteError::new("boom")) });
            }
            whole(path, params)
        }));
        let r = stock_rig(t0, feed, &gap).await;
        for at in [57_000, 7_800, 6_640] {
            r.clock.set(t0 - at);
            stock_steps(&r).await;
        }
        assert!(stock_state(&r).s("why").contains("读不到币安指数"), "{:?}", stock_state(&r));
        assert!(r.created().is_empty());
        // no trade in the last two minutes: an older one is not held against the index of now
        let (feed, _) = gap_feed(t0, 16.0, 9.0, 400);
        let (whole, spans) = (feed.getter.borrow().clone().unwrap(), Rc::new(RefCell::new(vec![])));
        let seen = spans.clone();
        *feed.getter.borrow_mut() = Some(Rc::new(move |path: String, params: Vec<(String, String)>| {
            if path == "aggTrades" {
                let at = |k: &str| params.iter().find(|(n, _)| n == k).unwrap().1.parse::<i64>().unwrap();
                let span = at("endTime") - at("startTime");
                seen.borrow_mut().push(span);
                if span <= 120_000 {
                    return Box::pin(async { Ok(json!([])) });
                }
            }
            whole(path, params)
        }));
        let r = stock_rig(t0, feed, &gap).await;
        for at in [57_000, 7_800, 6_640] {
            r.clock.set(t0 - at);
            stock_steps(&r).await;
        }
        assert!(stock_state(&r).s("why").contains("找不到最近的成交"), "{:?}", stock_state(&r));
        assert_eq!(spans.borrow().len(), 2, "{spans:?}");
        assert!(r.created().is_empty());
        // the perpetual below by more than half its usual move: Down, for real
        let (feed, _) = gap_feed(t0, 16.0, -8.1, 400);
        let r = stock_rig(t0, feed, &gap).await;
        for at in [57_000, 7_800] {
            r.clock.set(t0 - at);
            stock_steps(&r).await;
        }
        r.push(STOCK_MID, next_book(&[], &[("0.48", "40")]));
        r.clock.set(t0 - 6_640);
        stock_steps(&r).await;
        assert_eq!(r.created().len(), 1, "{}", stock_word(&r));
        assert_eq!(r.created()[0]["data"]["order"]["tokenId"], TOKEN_DOWN);
        // nobody offers it at the rule's price: the look ends there, counted as short, the cheapest offer kept
        let (feed, _) = gap_feed(t0, 16.0, 9.0, 400);
        let r = stock_rig(t0, feed, &gap).await;
        for at in [57_000, 7_800] {
            r.clock.set(t0 - at);
            stock_steps(&r).await;
        }
        r.push(STOCK_MID, next_book(&[("0.58", "40")], &[]));
        r.clock.set(t0 - 6_640);
        stock_steps(&r).await;
        assert!(stock_word(&r).contains("盘口没有 ≤53¢ 的涨（最低 58¢），这一场不买"), "{}", stock_word(&r));
        let kept = r.me.borrow().record(&avgo_slug(t0), Some("on")).unwrap().obj("stock").cloned().unwrap();
        assert_eq!((kept.f("ask"), kept.f("depth"), kept.t("short")), (58.0, 0.0, true));
        let status = r.me.borrow().status();
        assert!(status.contains("· 今天（真实）：信号 1 场（涨 1、跌 0），买到 0 场，盘口不够整笔 1 场；看盘口时最低卖价中位 58¢"), "{status}");
    });
}

/// RULE_STOCK_HOURS: a window of another part of the day, or while the exchanges are shut, is not followed at all.
#[test]
fn stock_windows_outside_their_hours_are_not_followed() {
    use crate::clock::et_wall_ms;
    use crate::util::Date;
    let followed = |at: i64, hours: &str| {
        let (feed, _) = gap_feed(at, 16.0, 9.0, 400);
        let pairs = [("RULE_GOLD", "off"), ("RULE_OIL", "off"), ("RULE_STOCK", "on"), ("RULE_STOCK_SYMBOLS", "AVGO"), ("RULE_STOCK_HOURS", hours)];
        let r = rig_full(at - 3 * 60_000, Store::memory(), FakePredict::new(), &pairs, Some(feed));
        let mut t = r.me.borrow_mut();
        let now = t.now();
        t.plan(now);
        (t.track.len(), t.status())
    };
    let regular = et_wall_ms(Date::ymd(2026, 11, 18), 10, 0);
    let (n, status) = followed(regular, "pre,post");
    assert_eq!(n, 0);
    // (the next batch it says is one it takes: 16:00 New York that day)
    assert!(status.contains("· 下一批 11-19 05:00（开场前 4 分钟跟上）"), "{status}");
    assert_eq!(followed(regular, "regular").0, 1);
    assert_eq!(followed(et_wall_ms(Date::ymd(2026, 11, 18), 16, 0), "pre,post").0, 1);
    assert_eq!(followed(et_wall_ms(Date::ymd(2026, 11, 18), 22, 0), "pre,post").0, 0);
    // Christmas Eve after the early close, and the holiday itself: none, whatever its hours
    assert_eq!(followed(et_wall_ms(Date::ymd(2026, 12, 24), 16, 30), "all").0, 0);
    assert_eq!(followed(et_wall_ms(Date::ymd(2026, 12, 25), 10, 0), "all").0, 0);
}

#[test]
fn the_last_trade_is_found_past_a_full_page_and_ties_go_to_the_last_made() {
    run(async {
        // 2500 trades in the 10 s before the cut, one a 4 ms apart, the last two at one millisecond: Binance gives a span's first
        // 1000, oldest first
        let feed = Rc::new(crate::index::IndexFeed::new(&[], "https://fapi.binance.test", "wss://fstream.binance.test/market"));
        let cut = 1_000_000_000i64;
        let trades: Vec<(i64, i64, f64)> = (0..2500)
            .map(|i| (cut - 10_000 + 4 * i as i64, i as i64, 100.0 + i as f64 / 100.0))
            .chain([(cut - 3, 2500, 7.0), (cut - 3, 2501, 8.0), (cut, 2502, 6.0), (cut, 2503, 6.5), (cut + 1, 2504, 9.0)])
            .collect();
        let pages = Rc::new(Cell::new(0));
        let seen = pages.clone();
        let getter: crate::index::Getter = Rc::new(move |_path: String, params: Vec<(String, String)>| {
            seen.set(seen.get() + 1);
            let param = |k: &str| params.iter().find(|(n, _)| n == k).map(|(_, v)| v.parse::<i64>().unwrap()).unwrap();
            let (from, to, limit) = (param("startTime"), param("endTime"), param("limit") as usize);
            let rows: Vec<Value> = trades
                .iter()
                .filter(|(t, _, _)| (from..=to).contains(t))
                .take(limit)
                .map(|(t, a, p)| json!({"a": a, "p": format!("{p}"), "q": "1", "f": a, "l": a, "T": t, "m": false}))
                .collect();
            Box::pin(async move { Ok(Value::Array(rows)) })
        });
        *feed.getter.borrow_mut() = Some(getter);
        let got = feed.last_trade("AVGOUSDT", cut, &taker::stock::STOCK_TRADE_SPANS).await.unwrap();
        // (one at the cut itself counts: at or before it)
        assert_eq!(got, Some((cut, 6.5)));
        assert_eq!(pages.get(), 3);
        // none in the widest span: None, every span asked
        pages.set(0);
        assert_eq!(feed.last_trade("AVGOUSDT", cut - 20_000, &taker::stock::STOCK_TRADE_SPANS).await.unwrap(), None);
        assert_eq!(pages.get(), 3);
    });
}

// ---- what a start holds, says and keeps: the lock, a failed start's notice, the settings' receipts --------------------------
#[test]
fn one_service_alone_holds_a_state_database() {
    let dir = std::env::temp_dir().join(format!("ruletaker-lock-{}", std::process::id()));
    let path = dir.join("state.sqlite3").to_string_lossy().to_string();
    let first = crate::store::lock(&path).unwrap().expect("the first one");
    // (another holding of the same file, as another process's would be: refused, nothing waited for)
    assert!(crate::store::lock(&path).unwrap().is_none());
    // another database is another service's
    let other = dir.join("other.sqlite3").to_string_lossy().to_string();
    assert!(crate::store::lock(&other).unwrap().is_some());
    // the command line's reads and the store itself never ask for it
    let mut s = Store::open(&path).unwrap();
    s.put("control:mode", &json!("paper"));
    assert!(s.flush(10.0));
    assert_eq!(crate::store::peek(&path, "control:mode").unwrap(), Some(json!("paper")));
    assert_eq!(crate::store::peek(&path, "nothing").unwrap(), None);
    assert_eq!(crate::store::peek(&dir.join("none.sqlite3").to_string_lossy(), "x").unwrap(), None);
    // let go: the next one takes it, whatever file was left behind
    drop(first);
    assert!(std::path::Path::new(&format!("{path}.lock")).exists());
    assert!(crate::store::lock(&path).unwrap().is_some());
    // in memory: nothing to share, nothing written
    assert!(crate::store::lock(":memory:").unwrap().is_some() && crate::store::lock(":memory:").unwrap().is_some());
    drop(s);
    let _ = std::fs::remove_dir_all(&dir);
}

#[test]
fn a_second_service_does_not_start_and_says_why() {
    run(async {
        let dir = std::env::temp_dir().join(format!("ruletaker-second-{}", std::process::id()));
        let path = dir.join("state.sqlite3").to_string_lossy().to_string();
        let first = crate::hold_state(&path, 0.0).await.unwrap();
        let why = crate::hold_state(&path, 0.0).await.err().unwrap();
        assert!(why.contains("另一个规则吃单服务正在用同一个数据库") && why.contains(&path), "{why}");
        // the one before still writing its records as this one starts: waited for
        let free = async {
            crate::sync::sleep(0.2).await;
            drop(first);
        };
        let (_, held) = tokio::join!(free, crate::hold_state(&path, 5.0));
        assert!(held.is_ok());
        let _ = std::fs::remove_dir_all(&dir);
    });
}

#[test]
fn a_failed_start_is_told_once_and_again_after_a_while() {
    let now = 1_800_000_000_000i64;
    let note = |ago: i64, why: &str| format!("{}\n{why}", now - ago);
    assert!(crate::start_told(&note(5_000, "数据库打不开"), "数据库打不开", now));
    assert!(crate::start_told(&note(crate::START_TOLD_MS - 1, "两行\n的原因"), "两行\n的原因", now));
    // another reason, long ago, a clock set back, no note, a note no one wrote: told
    assert!(!crate::start_told(&note(5_000, "数据库打不开"), "设置有误", now));
    assert!(!crate::start_told(&note(crate::START_TOLD_MS, "x"), "x", now));
    assert!(!crate::start_told(&note(-5_000, "x"), "x", now));
    assert!(!crate::start_told("", "x", now) && !crate::start_told("x\nx", "x", now) && !crate::start_told("", "", now));
    // settings that do not parse: the notice's own are taken from what does — Telegram's, the state's place — and no key
    let mut e = env_of(&[
        ("RULE_TAKER", "on"),
        ("RULE_GOLD_SHARES", "many"),
        ("PREDICT_PRIVATE_KEY", "nonsense"),
        ("TELEGRAM_CHAT_ID", "-100123:7"),
        ("ADMIN_USER_ID", "42"),
        ("STATE_DB", "/var/lib/x.sqlite3"),
    ]);
    e.remove("PREDICT_API_KEY");
    let stored = crate::config::Stored {
        store: true,
        key: "0xkept".into(),
        secrets: vec![("TELEGRAM_BOT_TOKEN".into(), "1:kept".into()), ("PREDICT_API_KEY".into(), "k".into())],
    };
    assert!(Config::load(&e, &stored).is_err());
    let least = crate::notice_config(&e, &stored).unwrap();
    assert_eq!((least.telegram_token.as_str(), least.admin_user_id, least.state_db.as_str()), ("1:kept", 42, "/var/lib/x.sqlite3"));
    assert_eq!((least.api_key.as_str(), least.private_key.as_str(), least.rules.mode.as_str()), ("", "", "off"));
    // Telegram's own settings wrong: no notice can go
    e.insert("TELEGRAM_CHAT_ID".into(), "here".into());
    assert!(crate::notice_config(&e, &stored).is_none());
}

#[test]
fn an_alarm_waits_for_telegram_and_never_makes_way_for_other_messages() {
    run(async {
        let down = Rc::new(Cell::new(true));
        let off = down.clone();
        let fake = FakeTelegram::new(move |_| {
            if off.get() { Err(RemoteError::new("网络错误 (TimeoutError: timed out)")) } else { Ok(br#"{"ok":true,"result":true}"#.to_vec()) }
        });
        let tg = Rc::new(crate::telegram::Telegram::new("111:n", &[(42, 0)], 42, false, true, "", fake.clone()));
        tg.alarm("⛔ 一");
        tg.send("平常的一条");
        let texts = |tg: &crate::telegram::Telegram| tg.queue.borrow().iter().map(|m| m.text.clone()).collect::<Vec<_>>();
        // many messages: the oldest ordinary ones make way, never the alarm
        for k in 0..300 {
            tg.send(&format!("第 {k} 条"));
        }
        let waiting = texts(&tg);
        assert_eq!((waiting.len(), waiting[0].as_str(), waiting[1].as_str()), (crate::telegram::QUEUE_MOST, "⛔ 一", "第 101 条"));
        tg.queue.borrow_mut().clear();
        // Telegram not to be reached: the alarm goes back to the head after its round, the other message is given up
        tg.stopping.set(); // (no waiting between the rounds here)
        tg.alarm("⛔ 二");
        tg.send("平常的一条");
        tokio::time::timeout(std::time::Duration::from_secs(60), tg.send_one()).await.unwrap();
        assert_eq!(texts(&tg), ["⛔ 二", "平常的一条"]);
        assert_eq!((tg.failed.get(), tg.queue.borrow()[0].tries), (1, 1));
        down.set(false);
        tg.drain(5.0).await;
        assert!(tg.queue.borrow().is_empty());
        assert_eq!((tg.sent.get(), tg.failed.get()), (2, 1));
        assert_eq!(fake.last("sendMessage")["text"], "平常的一条");
        // refused for good (a wrong chat): not tried for ever
        let fake = FakeTelegram::new(|_| Err(RemoteError::new("HTTP 400: Bad Request: chat not found")));
        let tg = Rc::new(crate::telegram::Telegram::new("111:n", &[(42, 0)], 42, false, true, "", fake));
        tg.alarm("⛔ 三");
        tg.send_one().await;
        assert!(tg.queue.borrow().is_empty() && tg.failed.get() == 1);
    });
}

#[test]
fn every_setting_the_service_reads_is_a_known_name() {
    // the names in the sources, as they are read: get(e, "…"), bounded(e, "…"), url("…"), env.get("…")
    let mut read = std::collections::BTreeSet::new();
    for text in [include_str!("config.rs"), include_str!("main.rs"), include_str!("console.rs"), include_str!("clock.rs")] {
        // (the tests' own literals below a source's code: not read by the service)
        let text = text.split("\n#[cfg(test)]\nmod tests").next().unwrap();
        for opening in ["(e, \"", "(&e, \"", "url(\"", "env.get(\"", "e.get(\"", "file.get(\""] {
            for rest in text.split(opening).skip(1) {
                let name = rest.split('"').next().unwrap();
                if name.contains('_') && name.chars().all(|c| c.is_ascii_uppercase() || c.is_ascii_digit() || c == '_') {
                    read.insert(name.to_string());
                }
            }
        }
    }
    assert!(read.len() > 40, "{read:?}");
    let missing: Vec<&String> = read.iter().filter(|n| !crate::console::known(n)).collect();
    assert!(missing.is_empty(), "{missing:?}");
    // every one the page can set, and every one the example file shows
    assert!(crate::console::groups().iter().flat_map(|(_, fs)| fs).all(|f| crate::console::known(f.key)));
    for line in include_str!("../ruletaker.env.example").lines() {
        let line = line.trim_start_matches(['#', ' ']);
        let name = line.split('=').next().unwrap_or("");
        if line.contains('=') && name.contains('_') && name.chars().all(|c| c.is_ascii_uppercase() || c.is_ascii_digit() || c == '_') {
            assert!(crate::console::known(name), "{name}");
        }
    }
    // a slip of the pen: refused with the name it was meant to be, if one is near
    use crate::console::{known, nearest, unknown_text};
    assert!(!known("RULE_GOLD_SHARE") && !known("PRESEND_MS") && !known(""));
    assert_eq!(nearest("RULE_GOLD_SHARE"), Some("RULE_GOLD_SHARES"));
    assert_eq!(nearest("RULE_OIL_SHUT_FROM"), Some("RULE_OIL_SHUT_FROM_S"));
    assert_eq!(nearest("rule_presend_ms"), Some("RULE_PRESEND_MS"));
    assert_eq!(nearest("RULE_PRESND_MS"), Some("RULE_PRESEND_MS"));
    assert_eq!(nearest("HOME"), None);
    assert_eq!(nearest("SOMETHING_ELSE_ALTOGETHER"), None);
    assert_eq!(unknown_text("RULE_GOLD_SHARE"), "没有 RULE_GOLD_SHARE 这个设置（是不是 RULE_GOLD_SHARES？）");
    assert!(unknown_text("HOME").contains("ruletaker.env.example"));
}

/// The template a deployment starts from: every setting the service knows is in it, each at the value that holds without it —
/// but the mode: a new service only records.
#[test]
fn the_settings_template_shows_every_setting_at_its_default() {
    let text = include_str!("../ruletaker.env.example");
    // (a name behind a "#" of its own is shown with its default too: "#NAME=value")
    let mut written = Env::new();
    for line in text.lines() {
        let line = line.strip_prefix('#').unwrap_or(line);
        if let Some((name, value)) = line.split_once('=').filter(|(n, _)| crate::console::known(n)) {
            assert!(written.insert(name.to_string(), value.to_string()).is_none(), "{name} is there twice");
        }
    }
    let fields = crate::console::groups().into_iter().flat_map(|(_, fs)| fs).map(|f| f.key);
    let mut missing: Vec<&str> = crate::config::FILE_SETTINGS.into_iter().chain(fields).filter(|n| !written.contains_key(*n)).collect();
    missing.sort();
    // (the spare keys past the third are told of in words)
    assert_eq!(missing, ["_4", "_5", "_6", "_7", "_8", "_9"].map(|n| format!("RULE_API_KEY{n}")));
    assert!(text.contains("最多到 RULE_API_KEY_9"));

    // (the one thing even recording needs filled in: a key of the user's)
    assert!(Config::from_env(&written).unwrap_err().contains("API Key"));
    written.insert("PREDICT_API_KEY".into(), "k".into());
    let told = Config::from_env(&written).unwrap();
    let bare = Config::from_env(&[("PREDICT_API_KEY".to_string(), "k".to_string())].into()).unwrap();
    assert_eq!((told.rules.mode.as_str(), bare.rules.mode.as_str()), ("paper", "off"));
    let rules = crate::config::RuleSettings { mode: "off".into(), ..told.rules.clone() };
    assert_eq!(rules, bare.rules);
    let own = |c: &Config| {
        (
            (c.trading_allowed, c.chain_id, c.rpc_url.clone(), c.fee_bps, c.rate_per_min, c.verify_ms, c.snipe_ms),
            (c.record, c.record_days, c.max_daily_loss_usd, c.state_db.clone(), c.ws_connections, c.region.clone(), c.log_level.clone()),
            (c.status_host.clone(), c.status_port, c.binance_fapi.clone(), c.binance_ws.clone()),
            (c.telegram_commands, c.admin_user_id, c.telegram_chats.clone()),
            [&c.api_key, &c.private_key, &c.account, &c.status_key, &c.telegram_token, &c.telegram_command_token].map(String::is_empty),
        )
    };
    assert_eq!(own(&told), own(&bare));
}

#[test]
fn a_settings_file_s_value_another_one_stands_over_is_named() {
    let dir = std::env::temp_dir().join(format!("ruletaker-settings-{}", std::process::id()));
    std::fs::create_dir_all(&dir).unwrap();
    let file = dir.join("ruletaker.env");
    let db = dir.join("state.sqlite3").to_string_lossy().to_string();
    std::fs::write(
        &file,
        "RULE_TAKER=on\nRULE_GOLD_SHARES=100 # 每场\nRULE_OIL_SHARES=100\nRULE_GOLD_SHARE=30\nRULE_PRESEND_MS=50\nHOSTNAME=x\nMY_OWN=1\n",
    )
    .unwrap();
    let file = file.to_string_lossy().to_string();
    let env = env_of(&[("STATE_DB", &db), ("RULE_WS_FROM_THE_PROCESS", "1")]);
    let ask = |words: &[&str]| crate::settings_command(Some(&file), &env, &words.iter().map(|w| w.to_string()).collect::<Vec<_>>());
    // no database yet: only the slip of the pen in the file is told — not what the process environment adds, nor names that
    // are none of this service's
    let (code, text) = ask(&[]);
    assert_eq!(code, 0);
    assert_eq!(text, "⚠️ 没有 RULE_GOLD_SHARE 这个设置（是不是 RULE_GOLD_SHARES？）：写了也不起作用\n");
    assert_eq!(ask(&["RULE_GOLD_SHARES"]), (0, String::new()));
    // saved by the bot since: named with both values, and how to have the file's
    {
        let mut s = Store::open(&db).unwrap();
        s.put(crate::console::SAVED, &json!({"RULE_GOLD_SHARES": "300", "RULE_OIL_SHARES": "100", "RULE_PRESEND_MS": "40"}));
        s.put("control:mode", &json!("paper"));
        assert!(s.flush(10.0));
    }
    let (code, text) = ask(&[]);
    let lines: Vec<&str> = text.lines().collect();
    assert_eq!((code, lines.len()), (0, 4), "{text}");
    assert!(lines[1].contains("RULE_TAKER：设置文件写的是 on，实际是 paper") && lines[1].contains("/mode on"), "{text}");
    assert_eq!(
        lines[2],
        "⚠️ 每场最多买多少份（RULE_GOLD_SHARES）：设置文件的值是 100，实际用的是 300（机器人或网页存过，它优先）；要用文件的值，给机器人发 /reset RULE_GOLD_SHARES"
    );
    assert!(lines[3].contains("（RULE_PRESEND_MS）：设置文件的值是 50，实际用的是 40"), "{text}");
    // one setting asked of (rt.sh set): 3 when its value is not the one in force, 0 when it is — the same value saved too
    let (code, text) = ask(&["rule_gold_shares"]);
    assert_eq!((code, text.lines().count()), (3, 1), "{text}");
    assert_eq!(ask(&["RULE_OIL_SHARES"]), (0, String::new()));
    assert_eq!(ask(&["RULE_GOLD_OPEN_CENTS"]), (0, String::new()));
    assert_eq!(ask(&["RULE_TAKER"]).0, 3);
    // no such setting: 4, with the one it was meant to be
    let (code, text) = ask(&["RULE_GOLD_SHARE"]);
    assert_eq!((code, text.as_str()), (4, "❌ 没有 RULE_GOLD_SHARE 这个设置（是不是 RULE_GOLD_SHARES？）\n"));
    // a mode saved below a file that has since gone lower still: the file's is in force
    std::fs::write(&file, "RULE_TAKER=off\n").unwrap();
    assert_eq!(ask(&["RULE_TAKER"]), (0, String::new()));
    let _ = std::fs::remove_dir_all(&dir);
}

#[test]
fn a_saved_setting_s_receipt_says_what_was_before_and_what_zero_means() {
    run(async {
        let r = rig(start() - 3_600_000, &[("RULE_GOLD_SHARES", "300"), ("RULE_MAX_DAY_USD", "500")]);
        assert_eq!(control::command(&r.me, "/set", "RULE_GOLD_SHARES 100").await, "✅ 已保存：每场最多买多少份＝100（原来 300）");
        assert_eq!(control::command(&r.me, "/set", "RULE_GOLD_SHARES 100").await, "✅ 已保存：每场最多买多少份＝100");
        let said = control::command(&r.me, "/set", "RULE_MAX_DAY_USD 0").await;
        assert!(said.ends_with("＝0（不限）（原来 500）"), "{said}");
        let said = control::command(&r.me, "/set", "RULE_GOLD_SHUT_1745_CENTS 0\nRULE_PRESEND_OVER_SHARES 50").await;
        let lines: Vec<&str> = said.lines().collect();
        assert!(lines[1].ends_with("第 4 场（纽约 17:45）＝0（开场前不买）（原来 （空））"), "{said}");
        assert!(lines[2].ends_with("一场最多超买多少份＝50（原来 （空））"), "{said}");
    });
}

#[test]
fn the_verdict_is_judged_with_the_least_order_and_the_day_s_caps_are_missed_aloud() {
    run(async {
        let live = [("RULE_TAKER", "on"), ("PREDICT_PRIVATE_KEY", KEY), ("RULE_GOLD_SHARES", "10")];
        let r = rig(start() - 3_600_000, &live);
        flow::turn(&r.me).await;
        let t = r.me.borrow();
        assert_eq!((t.block(0.0, None), t.least_block()), (String::new(), String::new()));
        // neither cap set: said by the status and the self-check
        assert!(t.uncapped().contains("RULE_MAX_DAILY_LOSS_USD"));
        assert!(t.status().contains("⚠️ 日亏损停机线和每天花费上限都没设"), "{}", t.status());
        drop(t);
        let said = control::self_check(&r.me).await;
        assert!(said.contains("⚠️ 日亏损停机线和每天花费上限都没设") && said.contains("结论：✅ 可以真实吃单"), "{said}");
        // half a dollar left: nothing Predict takes could be bought with it
        let kept = r.me.borrow().usdt;
        r.me.borrow_mut().usdt = Some(500_000_000_000_000_000);
        {
            let t = r.me.borrow();
            assert_eq!(t.block(0.0, None), "");
            assert!(t.least_block().contains("USDT 余额 $0.50 不足本单 $1.00"), "{}", t.least_block());
            assert!(t.status().contains("⏸ 现在不下单：USDT 余额 $0.50"), "{}", t.status());
            assert!(t.mode_text().contains("现在不下单"));
        }
        r.me.borrow_mut().usdt = kept;
        // the day's cap spent but for less than an order
        let mut settings = r.me.borrow().settings.clone();
        settings.max_day_usd = 5.0;
        r.me.borrow_mut().settings = settings;
        assert_eq!((r.me.borrow().least_block(), r.me.borrow().uncapped()), (String::new(), String::new()));
        let at = r.me.borrow().now();
        let rec = crate::obj! {
            "slug" => "xau-updown-15m-1", "mode" => "on", "rule" => "gold_shut", "start_ms" => start(), "end_ms" => start() + 900_000,
            "orders" => json!([{"hash": "0x1", "at": at, "shares": 9.0, "limit": 0.5, "filled": 9.0, "state": "final", "cost": 4.5}])
        };
        r.me.borrow_mut().save(rec);
        let t = r.me.borrow();
        assert_eq!(t.block(0.0, None), "");
        assert!(t.least_block().contains("今天已花 $4.50，每天上限 $5（RULE_MAX_DAY_USD）"), "{}", t.least_block());
        drop(t);
        let said = control::self_check(&r.me).await;
        assert!(said.contains("结论：⏸ 检查都通过，但现在一张单都不会下：今天已花"), "{said}");
    });
}

/// One of an account's match events as Predict states it: ``shares`` at ``cents`` of ``slug``'s ``outcome``, the account the
/// taker or a maker (``resting``), buying or selling.
fn account_event(address: &str, slug: &str, at: i64, said: (&str, &str, f64, f64), resting: bool, won: Option<&str>) -> Value {
    let (quote, outcome, shares, cents) = said;
    let wei = |x: f64| format!("{}", (x * 1e6).round() as u128 * 1_000_000_000_000);
    let party = |signer: &str, quote: &str, fee: f64| {
        json!({"quoteType": quote, "amount": wei(shares), "price": wei(cents / 100.0), "signer": signer, "hash": format!("0x{at}{signer}"),
               "outcome": {"name": outcome, "indexSet": 1, "onChainId": "1", "positionId": "1"}, "fee": {"amount": wei(fee), "type": "SHARES"}})
    };
    let other = if quote == "Bid" { "Ask" } else { "Bid" };
    // (the address as Predict writes it: with capitals)
    let shown = format!("0x{}", address[2..].to_uppercase());
    let (taker, maker) =
        if resting { (party("0xother", other, 0.0), party(&shown, quote, 0.0)) } else { (party(&shown, quote, 1.5), party("0xother", other, 0.0)) };
    let outcomes: Vec<Value> = ["Up", "Down"]
        .iter()
        .enumerate()
        .map(|(i, name)| json!({"name": name, "indexSet": i + 1, "status": won.map(|w| if w == *name { "WON" } else { "LOST" })}))
        .collect();
    json!({"market": {"id": 1, "categorySlug": slug, "status": if won.is_some() { "RESOLVED" } else { "OPEN" }, "outcomes": outcomes},
           "taker": taker, "makers": [maker], "amountFilled": wei(shares), "priceExecuted": wei(cents / 100.0),
           "transactionHash": format!("0xt{at}"), "settlementId": format!("s{at}"), "executedAt": iso(at)})
}

/// /peers: the accounts' public fills beside this account's, window by window — each side, the first buy against the start, the
/// average, what it came to —, every page of them read, nothing sent.
#[test]
fn other_accounts_fills_are_set_beside_this_account_s_own() {
    const A: &str = "0x67194289998db97cc170409612776f80939a1487";
    const B: &str = "0xa3e22103bb93149fb15aca6137a9601e7f0f29cb";
    run(async {
        // the evening of 12-03 in New York: 06:00–07:00 Beijing on 12-04 the break, 07:00 the reopening
        let (six, day) = (crate::clock::et_wall_ms(crate::util::Date::ymd(2026, 12, 3), 17, 0), 86_400_000);
        let quarter = 15 * 60_000;
        let r = rig(six + 3 * 3_600_000, &[("RULE_PEERS", &format!("Early={A}, https://predict.fun/portfolio/0xA3E22103bB93149fb15aCa6137a9601E7F0F29cb"))]);
        let gold = |n: i64| format!("xau-updown-15m-{}", (six + n * quarter) / 1000);
        let oil = |n: i64| format!("cl-updown-15m-{}", (six + n * quarter) / 1000);
        let mine = |slug: &str, start: i64, more: Value| {
            let mut rec = json!({"slug": slug, "start_ms": start, "mode": "on", "rule": "gold_shut", "side": "up", "orders": []});
            for (k, v) in more.as_object().unwrap() {
                rec[k] = v.clone();
            }
            r.me.borrow_mut().recs.insert(slug.to_string(), rec.as_object().unwrap().clone());
        };
        // ours: 06:00 bought, 06:15 offered and missed, 06:30 no offer; oil 06:00 chosen late at a price over ours
        let bought = json!({"id": "1", "state": "final", "filled": 300.0, "avg": 0.549, "limit": 0.58, "at": six - 18_000_000 + 5_120});
        mine(&gold(0), six, json!({"orders": [bought], "result": "up", "pnl": 130.75}));
        mine(&gold(1), six + quarter, json!({"seen": {"cents": 58, "offer_max": 40.7, "best": 0.55}}));
        mine(&gold(2), six + 2 * quarter, json!({"seen": {"cents": 58, "offer_max": 0.0, "best": 0.61}}));
        let missed = json!([{"at": -116_400, "kind": "price", "side": "up", "best": 0.57, "low": 0.55, "cents": 53}]);
        let chose = json!({"at": -116_400, "side": "up", "best": 0.57, "limit": 0.53});
        mine(&oil(0), six, json!({"rule": "oil_shut", "result": "up", "lean": {"chose": chose, "missed": missed}}));
        let up = |s: f64, c: f64| ("Bid", "Up", s, c);
        *r.api.account_events.borrow_mut() = [
            (
                A.to_string(),
                vec![
                    account_event(A, &gold(0), six - 18_000_000 + 5_080, up(100.0, 55.0), false, Some("Up")),
                    account_event(A, &gold(0), six - 18_000_000 + 5_090, up(50.0, 58.0), false, Some("Up")),
                    account_event(A, &oil(0), six - 289_000, up(200.0, 52.0), true, None),
                    // (a sale, and the other side: a window it traded both ways in)
                    account_event(A, &gold(1), six + quarter + 65_000, ("Bid", "Down", 80.0, 40.0), false, Some("Down")),
                    account_event(A, &gold(1), six + quarter + 95_000, ("Ask", "Down", 30.0, 70.0), false, Some("Down")),
                    // (another market's, another day's, and a gold window that is no rule's)
                    account_event(A, "btc-updown-15m-1796335200", six - 1_000, up(9.0, 50.0), false, None),
                    account_event(A, &gold(0), six - day, up(999.0, 50.0), false, None),
                    account_event(A, &format!("xau-updown-15m-{}", (six - 4 * 3_600_000) / 1000), six - 4 * 3_600_000 - 5, up(9.0, 50.0), false, None),
                ],
            ),
            (B.to_string(), vec![account_event(B, &oil(0), six - 97_000, up(40.0, 55.0), false, None)]),
        ]
        .into_iter()
        .collect();
        r.api.account_page.set(3);
        let sent = r.api.created.borrow().len();
        let text = control::command(&r.me, "/peers", "").await;
        assert!(text.starts_with("👥 今天（12-04）：和名单里 2 个账户的公开成交对比（时间都是北京时间）\n"), "{text}");
        for part in [
            "· 我们：1 场，赢 1 输 0，花 $164.70，盈亏 +$130.75，第一笔中位在开场前 299.9 分钟",
            // (150 − 1.5 − 1.5 shares held − 84 = +63.00; 200 − 104 = +96; 80 − 1.5 − 30 − 1.5 held, 32 paid, 21 back = +36)
            "· Early：3 场，赢 3 输 0，花 $220.00，盈亏 +$195.00，第一笔中位在开场前 4 分 49 秒",
            "· 0xa3e2…29cb：1 场，赢 1 输 0，花 $22.00，盈亏 +$16.50，第一笔中位在开场前 1 分 37 秒",
            "· Early 还买了规则以外的黄金/原油 1 场：黄金 12-04 02:00",
            "\n06:00 黄金休市 4 档｜结果涨\n· 我们：买涨 300 份 54.9¢，01:00:05.120（开场前 299.9 分钟） → +$130.75\n· Early：买涨 150 份 56.0¢，01:00:05.080（开场前 299.9 分钟） → +$63.00\n",
            "\n06:00 原油休市 4 档｜结果涨\n· 我们：没买到（开场前 117 秒第一次选涨，涨当时最低 57¢，高于 53¢）：涨高于 53¢（最低到过 55¢）\n· Early：买涨 200 份 52.0¢，05:55:11.000（开场前 4 分 49 秒），挂单买的 → +$96.00\n· 0xa3e2…29cb：买涨 40 份 55.0¢，05:58:23.000（开场前 1 分 37 秒） → +$16.50\n",
            "\n06:15 黄金休市 4 档｜结果跌\n· 我们：没买到（≤58¢ 的卖单最多 40.7 份，被别人先吃了）\n· Early：买跌 80 份 40.0¢、卖出 30 份，06:16:05.000（开场后 1 分 5 秒） → +$36.00\n",
            "\n都没买的场次：",
        ] {
            assert!(text.contains(part), "{part}\n---\n{text}");
        }
        assert!(text.contains("06:30 黄金休市 4 档") && !text.contains("999"), "{text}");
        // every page read, nothing sent; one at a time
        let calls: Vec<String> = r.api.calls.borrow().iter().filter(|c| c.contains("signerAddress=")).cloned().collect();
        let of = |path: &str| calls.iter().filter(|c| c.starts_with(&format!("GET {path}?first=150&signerAddress={A}&"))).count();
        assert_eq!((of("/orders/matches"), of("/v2/orders/matches")), (3, 1), "{calls:?}");
        // (windows of before Predict listed any market on its second protocol: none of theirs is read for it)
        assert!(!r.api.calls.borrow().iter().any(|c| c.starts_with("GET /categories/")), "{:?}", r.api.calls.borrow());
        assert!(calls[0].starts_with(&format!("GET /orders/matches?first=150&signerAddress={A}&executedAfter=")), "{}", calls[0]);
        assert_eq!(r.api.created.borrow().len(), sent);
        assert!(!r.me.borrow().comparing);
        r.me.borrow_mut().comparing = true;
        assert!(control::command(&r.me, "/peers", "").await.starts_with("⏳ 上一次对比还在读"));
        r.me.borrow_mut().comparing = false;
        // several days: the totals alone, rule by rule
        let text = control::command(&r.me, "/peers", "7").await;
        assert!(text.starts_with("👥 近 7 天：") && !text.contains("都没买的场次") && !text.contains("\n\n"), "{text}");
        assert!(text.contains("\n    原油休市 4 档：1 场，赢 1 输 0，花 $104.00，盈亏 +$96.00"), "{text}");
        // a read that fails: said of that account, the others' unhurt
        r.api.match_script.borrow_mut().extend(["", "error"]);
        let text = control::command(&r.me, "/peers", "").await;
        // (the newest three of its events were read, down to 05:59: what it bought before that is not in, and said so)
        assert!(text.contains("· Early：1 场，赢 1 输 0，花 $32.00，盈亏 +$36.00，"), "{text}");
        assert!(text.contains("（⚠️ 只读到 12-04 05:59 以后的成交：读取失败：HTTP 503"), "{text}");
        assert!(text.contains("· 0xa3e2…29cb：1 场"), "{text}");
        // no account named: how to name them
        let r = rig(six, &[]);
        assert!(control::command(&r.me, "/peers", "").await.starts_with("还没设要对比的账户：/set RULE_PEERS "));
        assert!(r.api.calls.borrow().iter().all(|c| !c.contains("signerAddress=")));
    });
}

/// RULE_PEERS and /peers' words.
#[test]
fn the_accounts_and_the_days_asked_for_are_read() {
    let of = |raw: &str| crate::config::RuleSettings::parse(&env_of(&[("RULE_PEERS", raw)]), None).map(|s| s.peers);
    let (a, b) = ("0x67194289998db97cc170409612776f80939a1487", "0xa3e22103bb93149fb15aca6137a9601e7f0f29cb");
    assert_eq!(of("").unwrap(), vec![]);
    assert_eq!(of("off").unwrap(), vec![]);
    let both = vec![("One".to_string(), a.to_string()), ("0xa3e2…29cb".to_string(), b.to_string())];
    assert_eq!(of(&format!("One={}，https://predict.fun/zh-cn/portfolio/{b}", a.to_uppercase().replace("0X", "0x"))).unwrap(), both);
    // (the same account twice is one; what is saved reads back the same)
    assert_eq!(of(&format!("One={a} Two={a}")).unwrap().len(), 1);
    let s = crate::config::RuleSettings::parse(&env_of(&[("RULE_PEERS", &format!("One={a},{b}"))]), None).unwrap();
    let kept = crate::console::current(&s, 0.0)["RULE_PEERS"].clone();
    assert_eq!(of(&kept).unwrap(), both);
    assert_eq!(crate::console::current(&crate::config::RuleSettings::default(), 0.0)["RULE_PEERS"], "off");
    for bad in ["One", "One=0x1234", &format!("One={}", &a[..41]), &format!("One={a}0")] {
        assert!(of(bad).unwrap_err().starts_with("RULE_PEERS 写“名字=账户地址”"), "{bad}");
    }
    let many: Vec<String> = (0..11).map(|n| format!("0x{n:040x}")).collect();
    assert!(of(&many.join(",")).unwrap_err().contains("最多 10 个账户，现在是 11 个"));

    let now = crate::clock::et_wall_ms(crate::util::Date::ymd(2026, 12, 22), 18, 30); // 12-23 07:30 in Beijing
    let day = |y, m, d| crate::util::Date::ymd(y, m, d).0 * 86_400_000 - 8 * 3_600_000;
    let span = |args: &str| crate::peers::span_of(args, now);
    let of_day = |d: i64, title: &str| Ok(((d, d + 86_400_000), title.to_string(), false));
    assert_eq!(span(""), of_day(day(2026, 12, 23), "今天（12-23）"));
    assert_eq!(span("昨天"), of_day(day(2026, 12, 22), "昨天（12-22）"));
    assert_eq!(span("12-18"), of_day(day(2026, 12, 18), "12-18"));
    assert_eq!(span("2026-12-18"), of_day(day(2026, 12, 18), "12-18"));
    assert_eq!(span("12-30"), of_day(day(2025, 12, 30), "12-30"));
    assert_eq!(span("7"), Ok(((day(2026, 12, 17), day(2026, 12, 24)), "近 7 天".to_string(), true)));
    assert_eq!(span("1").map(|s| s.2), Ok(false));
    for bad in ["0", "31", "2027-01-02", "abc", "13-40"] {
        assert!(span(bad).is_err(), "{bad}");
    }
}

/// A bot of the tests' own put on the rig's taker: what is said waits in its queue (each: its text, whether it is an alarm).
fn listening(r: &Rig) -> Rc<crate::telegram::Telegram> {
    let fake = FakeTelegram::new(|_| Ok(br#"{"ok":true,"result":true}"#.to_vec()));
    let tg = Rc::new(crate::telegram::Telegram::new("222:notes", &[(7, 0)], 42, true, true, "222:notes", fake));
    r.me.borrow_mut().telegram = Some(tg.clone());
    tg
}

fn taken(tg: &crate::telegram::Telegram) -> Vec<(String, bool)> {
    tg.queue.borrow_mut().drain(..).map(|m| (m.text, m.alarm)).collect()
}

/// A failure that lasts is told once — after minutes, sooner with a window near —, again ahead of the next windows while it is
/// still there, and its end; one over within seconds is not told at all.
#[test]
fn a_lasting_failure_is_told_once_and_its_end_too() {
    run(async {
        // two hours before the window: nothing near
        let r = rig(start() - 2 * 3_600_000, &[]);
        r.me.borrow_mut().plan(start() - 2 * 3_600_000);
        let tg = listening(&r);
        let at = |ms: i64| {
            r.clock.set(start() - 2 * 3_600_000 + ms);
            let now = r.clock.get();
            r.me.borrow_mut().watch_troubles(now);
        };
        at(0);
        assert_eq!(taken(&tg), vec![]);
        // the sign-in gone a while, back before the five minutes are over: never told
        r.me.borrow_mut().ready_error = "HTTP 401: 登录过期".into();
        for s in (10..=200).step_by(10) {
            at(s * 1000);
        }
        r.me.borrow_mut().ready_error.clear();
        for s in (210..=400).step_by(10) {
            at(s * 1000);
        }
        assert_eq!(taken(&tg), vec![]);
        assert!(r.me.borrow().troubles.is_empty());
        // gone again, for good: told once five minutes on, kept until Telegram takes it — a second back is no end of it
        r.me.borrow_mut().ready_error = "HTTP 401: 登录过期".into();
        for s in (410..=700).step_by(10) {
            at(s * 1000);
        }
        assert_eq!(taken(&tg), vec![]);
        r.me.borrow_mut().ready_error.clear();
        at(704_000);
        r.me.borrow_mut().ready_error = "HTTP 401: 登录过期".into();
        at(710_000);
        let said = taken(&tg);
        assert_eq!(said.len(), 1, "{said:?}");
        assert!(said[0].1 && said[0].0.starts_with("🚨 规则吃单：登录或账户核对没过（HTTP 401: 登录过期），真实单一张都不下。已经 5 分钟；"), "{said:?}");
        for s in (720..=3_000).step_by(10) {
            at(s * 1000);
        }
        assert_eq!(taken(&tg), vec![]);
        // still there a quarter hour before the window: told again
        for s in (3_010..=6_600).step_by(10) {
            at(s * 1000);
        }
        let said = taken(&tg);
        assert_eq!(said.len(), 1, "{said:?}");
        assert!(said[0].0.contains("。已经 1 小时 23 分钟，马上就有场次；会一直自动重试"), "{said:?}");
        // over, for a minute: said, with how long it lasted
        r.me.borrow_mut().ready_error.clear();
        at(6_610_000);
        at(6_640_000);
        assert_eq!(taken(&tg), vec![]);
        at(6_670_000);
        assert_eq!(taken(&tg), vec![("✅ 规则吃单：登录和账户恢复了（坏了 1 小时 43 分钟）".to_string(), true)]);
        // near a window one minute is enough
        r.stream.fake_alive.set(Some(false));
        r.me.borrow_mut().by_market.insert(MID.into(), slug_of(start()));
        at(6_680_000);
        at(6_730_000);
        assert_eq!(taken(&tg), vec![]);
        at(6_740_000);
        let said = taken(&tg);
        assert!(said.len() == 1 && said[0].0.contains("Predict 推送连不上，只剩 REST 读盘口") && said[0].0.contains("已经 1 分钟，马上"), "{said:?}");
        assert!(r.stream.hurry.get());
    });
}

/// What counts as a failure: each kind by its own name; none of them with the rules off (the database's apart).
#[test]
fn each_failure_is_seen_for_what_it_is() {
    run(async {
        let index = Rc::new(crate::index::IndexFeed::new(&["XAUUSDT"], "https://fapi.test", "wss://f.test"));
        let r = rig_full(start() - 3_600_000, Store::memory(), FakePredict::new(), &[("RULE_GOLD_SHUT_LIVE_CENTS", "70")], Some(index.clone()));
        let names = |r: &Rig| r.me.borrow().troubles_now(r.clock.get()).iter().map(|(n, _)| *n).collect::<Vec<_>>();
        assert_eq!(names(&r), ["币安行情"]);
        index.connected.set(true);
        assert_eq!(names(&r), Vec::<&str>::new());
        // the pushes are a failure only with a market to watch
        r.stream.fake_alive.set(Some(false));
        assert_eq!(names(&r), Vec::<&str>::new());
        r.me.borrow_mut().by_market.insert(MID.into(), slug_of(start()));
        assert_eq!(names(&r), ["盘口推送"]);
        r.stream.fake_alive.set(Some(true));
        // the balance: an old one only
        {
            let mut t = r.me.borrow_mut();
            t.balance_error = "节点超时".into();
            t.balance_ms = r.clock.get() - 9 * 60_000;
        }
        assert_eq!(names(&r), Vec::<&str>::new());
        r.me.borrow_mut().balance_ms -= 60_000;
        assert_eq!(names(&r), ["链上余额"]);
        r.me.borrow_mut().balance_error.clear();
        // every key cooling
        r.me.borrow().api.cool_key(0);
        assert_eq!(names(&r), ["API Key"]);
        r.me.borrow().api.warm();
        // an order whose fate nobody knows
        let slug = slug_of(start());
        let rec = json!({"slug": slug, "start_ms": start(), "mode": "on", "rule": "gold_shut", "side": "up", "name": "黄金 06:00",
                         "orders": [{"hash": "0xaa", "state": "unknown", "shares": 10, "limit": 0.5}]});
        {
            let mut t = r.me.borrow_mut();
            t.recs.insert(slug.clone(), rec.as_object().unwrap().clone());
        }
        let said = r.me.borrow().troubles_now(r.clock.get());
        assert_eq!(said, vec![("查不到结果的单", "有 1 场的单一直查不到下成没有（黄金 06:00），占着份数和额度".to_string())]);
        r.me.borrow_mut().settings.mode = "off".into();
        assert_eq!(names(&r), Vec::<&str>::new());
    });
}

/// A background task that ends is said and started again — not at once twice, not after the stop.
#[test]
fn a_background_task_that_ends_is_started_again_and_said() {
    use crate::taker::watch::{Side, mind};
    run(async {
        let r = rig(start() - 2 * 3_600_000, &[]);
        let tg = listening(&r);
        let runs = Rc::new(Cell::new(0));
        let mut side = vec![
            Side::start("测试任务", {
                let runs = runs.clone();
                move || {
                    let runs = runs.clone();
                    async move {
                        runs.set(runs.get() + 1);
                        if runs.get() < 3 {
                            panic!("a bug");
                        }
                        std::future::pending::<()>().await;
                    }
                }
            }),
            Side::start("另一个", || std::future::pending::<()>()),
        ];
        settle_tasks().await;
        assert_eq!(runs.get(), 1);
        // (within SIDE_AGAIN_S of its start: left a while)
        mind(&r.me, &mut side);
        settle_tasks().await;
        assert_eq!((runs.get(), taken(&tg).len()), (1, 0));
        for (n, said) in [(2, 1), (3, 0), (3, 0)] {
            side[0].aged();
            mind(&r.me, &mut side);
            settle_tasks().await;
            assert_eq!((runs.get(), taken(&tg).len()), (n, said));
        }
        assert_eq!((side[0].ends, side[1].ends), (2, 0));
        assert!(!side[0].task.is_finished());
    });
}

/// A window's order resting on Predict's book ("id1"), due its first follow.
async fn resting(pairs: &[(&str, &str)]) -> Rig {
    let r = rig(start() - 3_600_000, pairs);
    r.found().await;
    r.push(MID, book(&[("0.55", "100")], &[]));
    r.sends().await;
    assert_eq!((r.order(0).state(), r.order(0).s("id").as_str()), ("open", "id1"));
    r.advance(taker::FILL_READ_MS);
    r
}

/// Another order of that window, as open as the first: on Predict's book as ``id``.
fn another_resting(r: &Rig, id: &str) {
    let key = crate::rules::rid(&slug_of(start()), "on");
    let mut o = r.order(0);
    let hash = format!("0x{}", hex::encode(crate::wallet::keccak(id.as_bytes())));
    o.insert("hash".into(), json!(hash));
    o.insert("id".into(), json!(id));
    let row = json!({"id": id, "status": "OPEN", "amount": (50 * WEI).to_string(), "amountFilled": "0", "order": {"hash": hash}});
    r.api.orders.borrow_mut().insert(hash, row.as_object().unwrap().clone());
    let mut t = r.me.borrow_mut();
    t.recs.get_mut(&key).unwrap().get_mut("orders").unwrap().as_array_mut().unwrap().push(Value::Object(o));
}

/// An order's rest comes off the book even when Predict does not say how the order stands: its read failing, or not back within
/// READ_PATIENCE_S, it is withdrawn unread; one slow answer holds up no other order's withdrawal, nor the loop for long.
#[test]
fn a_rest_is_withdrawn_even_when_its_read_fails_or_hangs() {
    run(async {
        let r = resting(&[]).await;
        r.api.order_reads.borrow_mut().push_back("timeout");
        orders::follow(&r.me).await;
        let o = r.order(0);
        assert_eq!((o.state(), r.api.removed.borrow().clone()), ("cancelling", vec!["id1".to_string()]));
        assert!(o.t("removed") && o.s("error").contains("TimeoutError"), "{o:?}");
        // read again a second on, and followed to its end as any other
        r.advance(taker::FOLLOW_EVERY_MS);
        orders::follow(&r.me).await;
        assert_eq!((r.order(0).state(), r.api.removed.borrow().len()), ("closing", 1));
    });
    run(async {
        let r = resting(&[]).await;
        another_resting(&r, "id2");
        r.api.order_reads.borrow_mut().push_back("hang");
        let began = crate::util::mono();
        orders::follow(&r.me).await;
        let took = crate::util::mono() - began;
        assert!((taker::READ_PATIENCE_S..taker::FOLLOW_HOLD_S + 0.5).contains(&took), "{took}");
        assert_eq!((r.order(0).state(), r.order(1).state()), ("cancelling", "cancelling"));
        // (the second one's went out at once: it did not wait for the first one's read)
        assert_eq!(*r.api.removed.borrow(), ["id2", "id1"]);
    });
}

/// A withdrawal that fails is asked again each second REMOVE_TRIES times, then every ten; one not answered holds the loop up
/// FOLLOW_HOLD_S at the most, and is not asked beside itself.
#[test]
fn a_withdrawal_that_fails_is_asked_again_each_second_at_first() {
    run(async {
        let r = resting(&[]).await;
        r.api.fail.borrow_mut().insert("remove");
        let mut gaps = vec![];
        for n in 0..taker::REMOVE_TRIES + 2 {
            if n % 2 == 1 {
                r.api.order_reads.borrow_mut().push_back("timeout"); // (with its read failing or not: the same)
            }
            orders::follow(&r.me).await;
            let o = r.order(0);
            assert_eq!((o.state(), o.i("removes")), ("open", n + 1), "{o:?}");
            let gap = o.i("next_ms") - r.clock.get();
            gaps.push(gap);
            r.advance(gap);
        }
        let fast = taker::REMOVE_TRIES as usize - 1;
        assert_eq!(gaps[..fast], vec![taker::FOLLOW_EVERY_MS; fast][..], "{gaps:?}");
        assert_eq!(gaps[fast..], [taker::UNKNOWN_EVERY_MS; 3], "{gaps:?}");
        // Predict back: off the book at the next ask
        r.api.fail.borrow_mut().clear();
        orders::follow(&r.me).await;
        assert_eq!((r.order(0).state(), r.api.removed.borrow().len()), ("cancelling", 1));
    });
    run(async {
        let r = resting(&[]).await;
        r.api.fail.borrow_mut().insert("remove_hang");
        let began = crate::util::mono();
        orders::follow(&r.me).await;
        let took = crate::util::mono() - began;
        assert!((taker::FOLLOW_HOLD_S..taker::FOLLOW_HOLD_S + 1.0).contains(&took), "{took}");
        assert_eq!((r.order(0).i("removes"), r.me.borrow().following.len()), (1, 1));
        r.advance(taker::UNKNOWN_EVERY_MS);
        orders::follow(&r.me).await;
        assert_eq!(r.order(0).i("removes"), 1);
    });
}

/// Every key told to wait: an order's rest is asked off the book all the same — nothing else goes out, and a refusal of that
/// one ask makes the wait no longer. No answer keeps the keys still for more than a minute.
#[test]
fn a_rest_is_withdrawn_even_while_every_key_cools() {
    run(async {
        let r = resting(&[]).await;
        let api = r.me.borrow().api.clone();
        r.api.limited_keys.borrow_mut().insert("k".into());
        r.api.retry_after.set(3_600);
        assert!(api.order(Protocol::Legacy, "id1", &r.order(0).s("hash")).await.is_err());
        let left = api.cooling();
        assert!((50.0..=PredictApi::RETRY_AFTER_MOST).contains(&left), "{left}");
        // still limited: asked, refused, the wait as it was
        let calls = api.calls.get();
        orders::follow(&r.me).await;
        assert_eq!((r.order(0).state(), r.order(0).i("removes"), api.calls.get() - calls), ("open", 1, 1));
        assert!(api.cooling() <= left);
        // the limit over, the keys still cooling: off the book — with no read before it, and none let out
        r.api.limited_keys.borrow_mut().clear();
        r.advance(taker::FOLLOW_EVERY_MS);
        orders::follow(&r.me).await;
        assert_eq!((r.order(0).state(), r.api.removed.borrow().len(), api.calls.get() - calls), ("cancelling", 1, 2));
        r.advance(taker::FOLLOW_EVERY_MS);
        orders::follow(&r.me).await;
        assert_eq!((api.calls.get() - calls, r.order(0).state()), (2, "cancelling"));
        assert!(api.order(Protocol::Legacy, "id1", &r.order(0).s("hash")).await.unwrap_err().msg.contains("限流冷却中"));
        assert_eq!(api.calls.get() - calls, 2);
    });
}

/// An order whose answer was lost may be resting on the book: looked for by its hash as soon as an answered one is read, each
/// second at first — and its rest withdrawn the moment it is found.
#[test]
fn an_order_whose_answer_was_lost_is_looked_for_at_once_and_its_rest_withdrawn() {
    run(async {
        let r = rig(start() - 3_600_000, &[]);
        r.found().await;
        r.api.lose_answer.set(true);
        r.push(MID, book(&[("0.55", "100")], &[]));
        r.sends().await;
        assert_eq!((r.order(0).state(), r.order(0).i("next_ms")), ("unknown", r.clock.get() + taker::FILL_READ_MS));
        r.advance(taker::FILL_READ_MS);
        // (not to be read yet, or not found: again in a second a few times, then every ten)
        r.api.order_reads.borrow_mut().extend(["timeout", "missing", "timeout", "missing", "missing", "timeout", "missing"]);
        let mut gaps = vec![];
        for _ in 0..7 {
            orders::follow(&r.me).await;
            assert_eq!(r.order(0).state(), "unknown");
            let gap = r.order(0).i("next_ms") - r.clock.get();
            gaps.push(gap);
            r.advance(gap);
        }
        let fast = taker::UNSEEN_FAST as usize;
        assert_eq!(gaps[..fast], vec![taker::FOLLOW_EVERY_MS; fast][..], "{gaps:?}");
        assert_eq!(gaps[fast..], [taker::UNKNOWN_EVERY_MS; 2], "{gaps:?}");
        orders::follow(&r.me).await;
        assert_eq!((r.order(0).state(), r.api.removed.borrow().clone()), ("cancelling", vec!["id1".to_string()]));
    });
}

/// A stop asks again until every order is off the book; those that would not come off are told, with the moment each runs out.
/// One id Predict does not take keeps no other order on the book.
#[test]
fn a_stop_withdraws_until_nothing_rests_and_tells_what_is_left() {
    run(async {
        let r = resting(&[]).await;
        let tg = listening(&r);
        r.api.fail.borrow_mut().insert("remove");
        let api = r.api.clone();
        crate::sync::spawn(async move {
            crate::sync::sleep(0.5).await;
            api.fail.borrow_mut().clear();
        });
        let began = crate::util::mono();
        orders::withdraw_at_stop(&r.me, 6.0).await;
        assert!(crate::util::mono() - began < 2.5);
        assert_eq!((r.order(0).state(), r.order(0).i("removes")), ("cancelling", 2));
        assert_eq!(taken(&tg), vec![]);
    });
    run(async {
        let r = resting(&[]).await;
        another_resting(&r, "id2");
        let tg = listening(&r);
        r.api.bad_ids.borrow_mut().insert("id2".into());
        let line = orders::withdraw_all(&r.me, "暂停").await;
        assert!(line.contains("2 张挂着的单已请求撤回，Predict 确认 1 张，1 张没撤成（HTTP 400: order id is invalid），每秒再撤"), "{line}");
        assert_eq!((r.order(0).state(), r.order(1).state()), ("cancelling", "open"));
        orders::withdraw_at_stop(&r.me, 1.5).await;
        let said = taken(&tg);
        assert_eq!(said.len(), 1, "{said:?}");
        let until = crate::util::bj(r.order(1).i("expires") * 1000, true);
        let want = format!("🚨 规则吃单：服务停止时还有 1 张单没确认撤掉（黄金 15分涨跌 06:00–06:15 50 份 58¢，{until} 自动过期）");
        assert!(said[0].1 && said[0].0.starts_with(&want), "{said:?}\n{want}");
    });
}

/// Every order — a rule's, a pre-sent one — is in the journal on disk before its request leaves: a process that dies the next
/// moment still finds it after its restart.
#[test]
fn an_order_is_written_down_before_its_request_leaves() {
    for presend in [false, true] {
        run(async move {
            let (dir, path) = store_at(if presend { "journal-first-p" } else { "journal-first" });
            let clock = if presend { moment() + 2_000 } else { start() - 3_600_000 };
            let pairs: &[(&str, &str)] = if presend { &[("RULE_LEAD_MINUTES", "300")] } else { &[] };
            let r = rig_with(clock, Store::open(&path).unwrap(), FakePredict::new(), pairs);
            r.found().await;
            let seen = Rc::new(RefCell::new(vec![]));
            let (journal, kept) = (r.me.borrow().journal_path(), seen.clone());
            *r.api.on_order.borrow_mut() = Some(Rc::new(move |hash: &str| {
                let there = std::fs::read_to_string(&journal).unwrap_or_default().to_lowercase().contains(&hash.to_lowercase());
                kept.borrow_mut().push(!hash.is_empty() && there);
            }));
            if presend {
                let r = with_feed(presend_quiet(r).await);
                presend_turn(&r).await;
            } else {
                r.push(MID, book(&[("0.55", "100")], &[]));
                r.sends().await;
            }
            assert_eq!(*seen.borrow(), [true], "presend: {presend}");
            drop(dir);
        });
    }
}

/// LIVE_TRADING_ALLOWED off: nothing goes out, a rule's order nor a pre-sent one, whatever the mode says.
#[test]
fn the_hard_switch_holds_every_order() {
    run(async {
        // (the window's market found before: the switch alone holds the order)
        let r = rig(start() - 3_600_000, &[]);
        r.found().await;
        r.me.borrow_mut().config.trading_allowed = false;
        r.push(MID, book(&[("0.55", "100")], &[]));
        r.sends().await;
        assert!(r.created().is_empty() && r.word().contains("LIVE_TRADING_ALLOWED"), "{}", r.word());
        // (switched off while an order waits for its connection: judged again, not sent)
        let r = rig(start() - 3_600_000, &[]);
        r.found().await;
        r.api.connect_delay.set(0.05);
        r.push(MID, book(&[("0.55", "100")], &[]));
        r.me.borrow_mut().config.trading_allowed = false;
        r.sends().await;
        assert_eq!((r.created().len(), r.order(0).state()), (0, "not_sent"));
        for (allowed, sent) in [(true, 1), (false, 0)] {
            let r = presend_rig(2_000, &[]).await;
            r.me.borrow_mut().config.trading_allowed = allowed;
            presend_turn(&r).await;
            assert_eq!(r.created().len(), sent, "{allowed}");
        }
    });
}

/// A setting changed while an order waits for its connection: that order was decided under the old ones — held, and the next
/// look buys by the new.
#[test]
fn a_setting_changed_on_an_order_s_way_out_holds_it() {
    run(async {
        let r = rig(start() - 3_600_000, &[]);
        r.found().await;
        r.api.connect_delay.set(0.05);
        r.push(MID, book(&[("0.55", "100")], &[]));
        assert_eq!(r.order(0).f("shares"), 50.0);
        let me = r.me.clone();
        crate::sync::spawn(async move {
            let said = control::command(&me, "/set", "RULE_GOLD_SHARES 20").await;
            assert!(said.contains("已保存"), "{said}");
        });
        r.sends().await;
        assert!(r.created().is_empty(), "the order of 50 went out after the setting said 20");
        let o = r.order(0);
        assert!(o.state() == "not_sent" && o.s("error").contains("设置刚改过"), "{o:?}");
        r.push(MID, book(&[("0.54", "100")], &[]));
        r.sends().await;
        assert_eq!((r.created().len(), r.taker_amount(0)), (1, 20 * WEI));
    });
}

/// A window settled at a loss past RULE_MAX_DAILY_LOSS_USD stops the day by itself: told as an alarm, and nothing more bought.
#[test]
fn a_loss_settled_past_the_day_s_line_stops_the_day() {
    run(async {
        let r = rig(start() - 3_600_000, &[("RULE_MAX_DAILY_LOSS_USD", "5")]);
        let tg = listening(&r);
        r.found().await;
        let end = start() - 2 * 3_600_000;
        bought(&mut r.me.borrow_mut(), "lost", "down", 2, end, "m1");
        r.api.markets.borrow_mut().insert("m1".into(), settled("m1", ["Up", "Down"], 1));
        assert_eq!(r.me.borrow().loss_stop_why(), "");
        orders::settle(&r.me).await;
        assert!(!r.me.borrow().loss_stop_why().is_empty());
        let said = taken(&tg);
        assert!(said.iter().any(|(text, alarm)| *alarm && text.starts_with("⛔ 规则吃单今日已结算 −$5.50，到了 RULE_MAX_DAILY_LOSS_USD 的停机线")), "{said:?}");
        r.push(MID, book(&[("0.55", "100")], &[]));
        r.sends().await;
        assert!(r.created().is_empty(), "{}", r.word());
    });
}

/// A chain node that does not answer, or answers with nothing to read, is left for the next one — and the one that answers is
/// kept to. The USDT's balance, which sizes the orders, is taken whatever becomes of the BNB's.
#[test]
fn a_chain_node_that_does_not_answer_is_left_for_the_next() {
    run(async {
        let r = rig(start() - 3_600_000, &[]);
        let wallet = r.me.borrow().wallet.clone().unwrap();
        let chain = Chain::new("https://bsc-a.test/, https://bsc-b.test/,https://bsc-c.test/", wallet, r.api.clone());
        let asked = || std::mem::take(&mut *r.api.nodes_asked.borrow_mut()).iter().map(|u| u[12..13].to_string()).collect::<String>();
        assert_eq!((chain.nodes.len(), chain.usdt_balance().await.is_ok(), asked().as_str()), (3, true, "a"));
        r.api.nodes_down.borrow_mut().insert("bsc-a");
        assert!(chain.usdt_balance().await.is_ok());
        assert_eq!((asked().as_str(), chain.error.borrow().as_str()), ("ab", ""));
        r.api.nodes_down.borrow_mut().clear();
        assert!(chain.usdt_balance().await.is_ok());
        assert_eq!(asked(), "b", "kept to the one that answers");
        // an answer with nothing in it: an error, and the next node asked from then on
        *r.api.chain_slip.borrow_mut() = Some(json!("0x"));
        assert!(chain.usdt_balance().await.is_err());
        *r.api.chain_slip.borrow_mut() = None;
        assert!(chain.usdt_balance().await.is_ok());
        assert_eq!(asked(), "bc");
        // none answers: each asked once, the error told
        r.api.nodes_down.borrow_mut().extend(["bsc-a", "bsc-b", "bsc-c"]);
        assert!(chain.usdt_balance().await.is_err());
        assert_eq!(asked(), "cab");
        assert!(chain.error.borrow().contains("TimeoutError"));
        // (the defaults: BNB Chain's own nodes, five of them)
        let wallet = r.me.borrow().wallet.clone().unwrap();
        let own = Chain::new(crate::predict::rpc_url(56), wallet, r.api.clone());
        assert_eq!(own.nodes.len(), 5);
        assert!(own.nodes.iter().all(|n| n.starts_with("https://bsc-dataseed") && n.ends_with(".bnbchain.org/")), "{:?}", own.nodes);
    });
    run(async {
        let r = rig(start() - 3_600_000, &[]);
        flow::refresh_balance(&r.me).await;
        let bnb = r.me.borrow().bnb;
        assert!(bnb.is_some());
        r.api.bnb_down.set(true);
        r.api.chain_usdt.set(777 * WEI);
        r.advance(30_000);
        flow::refresh_balance(&r.me).await;
        let t = r.me.borrow();
        assert_eq!((t.usdt, t.bnb, t.balance_error.as_str(), t.balance_ms), (Some(777 * WEI), bnb, "", r.clock.get()));
    });
}

/// A holiday's evening ahead is told a day before it, once — not again each minute it is looked for —, the next one in its turn.
#[test]
fn a_holiday_evening_ahead_is_told_once() {
    use crate::{clock::et_wall_ms, util::Date};
    run(async {
        let eve = et_wall_ms(Date::ymd(2026, 12, 24), 17, 0);
        let r = rig(eve - 25 * 3_600_000, &[]);
        let tg = listening(&r);
        let told = |at: i64| {
            r.clock.set(at);
            r.me.borrow_mut().plan(at);
            taken(&tg).into_iter().map(|(text, _)| text).filter(|t| t.starts_with("📅")).collect::<Vec<_>>()
        };
        assert_eq!(told(eve - 25 * 3_600_000), Vec::<String>::new());
        let said = told(eve - 24 * 3_600_000);
        assert!(said.len() == 1 && said[0].starts_with("📅 规则吃单：12-25 06:00–07:00（黄金休市 4 档）是 CME 节假日的晚上，这几场不买"), "{said:?}");
        for minutes in [1, 60, 1_439] {
            assert_eq!(told(eve - 24 * 3_600_000 + minutes * 60_000), Vec::<String>::new());
        }
        let said = told(eve + 6 * 24 * 3_600_000 + 60_000);
        assert!(said.len() == 1 && said[0].starts_with("📅 规则吃单：01-01 06:00–07:00（"), "{said:?}");
    });
}

/// The state database copied once a day at a quiet hour, beside a service that goes on writing: the copy opens and holds what
/// was written; seven kept; a copy that cannot be made is said once and tried again.
#[test]
fn the_state_database_is_copied_once_a_day_and_seven_copies_kept() {
    use crate::taker::watch;
    run(async {
        let (_dir, path) = store_at("backup");
        let store = Store::open(&path).unwrap();
        // (11-18, 09:00 in Beijing: no window near)
        let day = |n: i64| start() - 21 * 3_600_000 + n * crate::util::DAY_MS;
        let busy = [("RULE_FAST_HOURS", "01:00-07:00,08:30-08:40")];
        let r = rig_with(day(0) - 2 * 3_600_000, store, FakePredict::new(), &busy);
        let tg = listening(&r);
        let made = || async {
            let task = {
                watch::back_up(&r.me);
                r.me.borrow_mut().backing_up.take()
            };
            if let Some(task) = task {
                task.await.unwrap();
            }
            crate::store::backups(&path).iter().map(|p| p.file_name().unwrap().to_string_lossy().to_string()).collect::<Vec<_>>()
        };
        assert_eq!(made().await, Vec::<String>::new(), "07:00: not yet");
        r.clock.set(day(0) - 45 * 60_000);
        assert_eq!(made().await, Vec::<String>::new(), "08:15: a busy stretch in a quarter of an hour");
        r.clock.set(day(0));
        r.me.borrow_mut().store.put("control:test", &json!("kept"));
        assert!(r.me.borrow().store.flush(5.0));
        let there = made().await;
        assert!(there.len() == 1 && there[0].ends_with("-2026-11-18.sqlite3"), "{there:?}");
        let copy = crate::store::backups(&path)[0].to_string_lossy().to_string();
        assert_eq!(crate::store::peek(&copy, "control:test").unwrap(), Some(json!("kept")));
        // (the service's own to read: what it holds is nobody else's business)
        use std::os::unix::fs::PermissionsExt;
        assert_eq!(std::fs::metadata(&copy).unwrap().permissions().mode() & 0o777, 0o600);
        // once a day; a copy that is not ours is let be
        let other = crate::store::backup_folder(&path).unwrap().join("mine.sqlite3");
        std::fs::write(&other, b"x").unwrap();
        r.advance(3 * 3_600_000);
        assert_eq!(made().await.len(), 1);
        for n in 1..9 {
            r.clock.set(day(n));
            made().await;
        }
        let there = made().await;
        assert_eq!(there.len(), watch::BACKUP_KEEP, "{there:?}");
        assert!(there[0].ends_with("-2026-11-20.sqlite3") && there[6].ends_with("-2026-11-26.sqlite3"), "{there:?}");
        assert!(other.is_file());
        assert_eq!(taken(&tg), vec![]);
        // the folder in the way (a file of its name): said once, tried again an hour on
        let dir = crate::store::backup_folder(&path).unwrap();
        std::fs::remove_dir_all(&dir).unwrap();
        std::fs::write(&dir, b"x").unwrap();
        r.clock.set(day(9));
        made().await;
        let said = taken(&tg);
        assert!(said.len() == 1 && said[0].0.starts_with("⚠️ 规则吃单：今天的数据库备份没做成（备份的文件夹建不了"), "{said:?}");
        r.advance(watch::BACKUP_AGAIN_MS);
        made().await;
        assert_eq!(taken(&tg), vec![]);
        std::fs::remove_file(&dir).unwrap();
        r.advance(watch::BACKUP_AGAIN_MS);
        assert_eq!(made().await.len(), 1);
        assert_eq!(r.me.borrow().backup_error, "");
    });
}

/// The console's and the review's prices are those in force: each break window's own where it has one, the rules that record only
/// named so — and the US stocks' windows a row of their own (they are in the totals).
#[test]
fn the_pages_show_each_window_s_price_the_recording_rules_and_the_stocks() {
    use crate::config::RuleSettings;
    let env = env_of(&[
        ("RULE_TAKER", "on"),
        ("RULE_GOLD_SHUT_CENTS", "0"),
        ("RULE_GOLD_SHUT_1700_CENTS", "58"),
        ("RULE_GOLD_SHUT_1715_CENTS", "55"),
        ("RULE_PAPER_RULES", "gold_hedge,oil_shut"),
        ("RULE_GOLD_HEDGE_CENTS", "55"),
        ("RULE_OIL_SHUT_CENTS", "58"),
        ("RULE_STOCK", "on"),
        ("RULE_STOCK_SIDES", "up"),
    ]);
    let settings = RuleSettings::parse(&env, None).unwrap();
    run(async {
        let r = rig(start() - 3_600_000, &[]);
        r.me.borrow_mut().configure(settings.clone());
        let state = r.me.borrow().state();
        let rules = state["rules"].as_array().unwrap();
        let of = |key: &str| rules.iter().find(|x| x["key"] == key).unwrap();
        assert_eq!(of("gold_shut")["name"], "黄金休市 4 档（06:00 ≤58¢、06:15 ≤55¢、06:30 开场前不买、06:45 开场前不买）");
        assert_eq!(of("gold_shut")["cents"], 58, "the general price is 0: not “off”");
        assert_eq!(of("gold_hedge")["name"], "黄金休市跌后买跌（只记录）");
        assert_eq!(of("gold_open")["name"], "黄金开盘第一档");
    });
    let rec = |slug: &str, rule: &str, mode: &str, side: &str, pnl: f64| -> (String, Obj) {
        let o = json!({"hash": format!("0x{slug}"), "state": "final", "shares": 25.0, "filled": 25.0, "limit": 0.53, "avg": 0.52,
                       "sent_wall": start() - 6_600});
        let r = crate::obj! {"slug" => slug, "rule" => rule, "mode" => mode, "side" => side, "name" => "AVGO",
            "start_ms" => start(), "end_ms" => start() + 900_000, "orders" => json!([o]),
            "result" => if pnl > 0.0 { side } else { "x" }, "pnl" => pnl};
        (crate::rules::rid(slug, mode), r)
    };
    let recs: crate::rules::Recs = [
        rec("avgo-1", "stock_avgo", "on", "up", 11.5),
        rec("mu-1", "stock_mu", "on", "up", -13.0),
        rec("tsm-1", "stock_tsm", "on", "down", 11.5),
        rec("spy-1", "stock_spy", "paper", "up", 11.5),
        rec("xau-1", "gold_shut", "on", "up", 9.0),
    ]
    .into_iter()
    .collect();
    let got = crate::review::review(&recs, &settings, start() + 3_600_000, 30);
    let rows = got["rules"].as_array().unwrap();
    let of = |rule: &str| -> Vec<(String, String, i64, i64, f64)> {
        let mine = rows.iter().filter(|x| x["rule"] == rule);
        mine.map(|x| (x.s("mode"), x.s("side"), x.i("cents"), x.i("windows"), x.f("pnl"))).collect()
    };
    let on = "on".to_string();
    assert_eq!(
        of("stock"),
        [
            (on.clone(), "up".into(), 53, 2, -1.5),
            (on.clone(), "down".into(), 0, 1, 11.5), // (RULE_STOCK_SIDES up: that side is off now)
            ("paper".into(), "up".into(), 53, 1, 11.5),
        ]
    );
    // the rows and the totals add up
    let sum: f64 = rows.iter().filter(|x| x["mode"] == "on").map(|x| x.f("pnl")).sum();
    assert!((sum - got["totals"]["on"].f("pnl")).abs() < 1e-9, "{sum}");
    assert_eq!(of("gold_shut"), [(on.clone(), "up".into(), 58, 1, 9.0)]);
    // a rule that records only, nothing bought yet: its row is the recording one
    let modes = |rule: &str| rows.iter().filter(|x| x["rule"] == rule).map(|x| x.s("mode")).collect::<Vec<_>>();
    assert_eq!((modes("gold_hedge"), modes("oil_shut")), (vec!["paper".to_string()], vec!["paper".to_string(); 2]));
    // the chat's words: the rule's plain name, the stocks a line a side
    let text = crate::taker::control::review_text(&got, 30);
    for line in [
        "· 黄金休市 4 档（真实）：1 场，赢 1 输 0，盈亏 +$9.00",
        "· 美股 15 分钟·买涨（真实）：2 场，赢 1 输 1，盈亏 −$1.50",
        "· 美股 15 分钟·买跌（真实）：1 场，赢 1 输 0，盈亏 +$11.50",
        "· 美股 15 分钟·买涨（只记录）：1 场，赢 1 输 0，盈亏 +$11.50",
    ] {
        assert!(text.contains(line), "{line}\n{text}");
    }
}

/// A day Predict lists no US stock window: each is looked for less and less often, never the 360 requests a minute of the races'
/// budget — and found within PROBE_STOCK_S once it is there.
#[test]
fn unlisted_stock_windows_are_looked_for_less_and_less_often() {
    run(async {
        let t0 = start();
        let (feed, _) = stock_feed(t0, 100.1, 100.12);
        let pairs = [("RULE_GOLD", "off"), ("RULE_OIL", "off"), ("RULE_STOCK", "paper")];
        let r = rig_full(t0 - 4 * 60_000 + 1_000, Store::memory(), FakePredict::new(), &pairs, Some(feed));
        let mut reads = vec![];
        for _ in 0..120 {
            let before = r.me.borrow().reads;
            flow::turn(&r.me).await;
            reads.push(r.me.borrow().reads - before);
            r.advance(1_000);
        }
        assert_eq!(r.me.borrow().stock_windows().len(), 12);
        let at: Vec<usize> = reads.iter().enumerate().filter(|(_, n)| **n > 0).map(|(at, _)| at).collect();
        assert!(reads.iter().all(|n| *n == 0 || *n == 12), "{reads:?}");
        assert_eq!(&at[..5], [0, 2, 6, 14, 29], "2, 4, 8, then every 15 s: {at:?}");
        assert!(at.windows(2).skip(3).all(|w| w[1] - w[0] == 15), "{at:?}");
        // listed: found at the next look
        r.api.list(STOCK_MID, &avgo_slug(t0), "OPEN");
        for _ in 0..15 {
            r.advance(1_000);
            flow::turn(&r.me).await;
        }
        assert!(stock_win(&r).borrow().market.is_some());
    });
}

/// One symbol whose trade is slow to read holds no other's signal, nor its buy.
#[test]
fn a_slow_stock_symbol_holds_no_other_s_buy() {
    run(async {
        let t0 = start();
        let (feed, _) = stock_feed(t0, 100.1, 100.12);
        let (quick, let_go) = (feed.getter.borrow().clone().unwrap(), Rc::new(crate::sync::Event::new()));
        let held = let_go.clone();
        let getter: crate::index::Getter = Rc::new(move |path: String, params: Vec<(String, String)>| {
            let slow = path == "aggTrades" && params.iter().any(|(k, v)| k == "symbol" && v == "MUUSDT");
            let (answer, held) = (quick(path, params), held.clone());
            Box::pin(async move {
                if slow {
                    held.wait().await;
                }
                answer.await
            })
        });
        *feed.getter.borrow_mut() = Some(getter);
        let r = stock_rig(t0, feed, &[("RULE_STOCK", "on"), ("RULE_STOCK_SYMBOLS", "MU,AVGO")]).await;
        let mu = r.me.borrow().track.get(&format!("mu-updown-15m-{}", t0 / 1000)).cloned().expect("MU's window followed");
        r.clock.set(t0 - 57_000);
        stock_steps(&r).await;
        r.push(STOCK_MID, next_book(&[("0.50", "10"), ("0.52", "20")], &[]));
        r.clock.set(t0 - 7_800);
        taker::stock::stock_tick(&r.me);
        crate::sync::sleep(0.02).await;
        assert_eq!((stock_win(&r).borrow().chosen, mu.borrow().chosen), ("up", ""), "{}", stock_word(&r));
        assert!(r.me.borrow().stock_log.is_empty(), "the batch is not whole yet");
        r.clock.set(t0 - 6_640);
        taker::stock::stock_tick(&r.me);
        crate::sync::sleep(0.05).await;
        r.sends().await;
        assert_eq!(r.created().len(), 1, "{}", stock_word(&r));
        // the slow one's trade in after all, still before the last moment: its signal set and its look taken at once
        r.clock.set(t0 - 6_200);
        let_go.set();
        crate::sync::sleep(0.05).await;
        assert_eq!(mu.borrow().chosen, "up");
        assert!(mu.borrow().stock.as_ref().unwrap().t("buy_asked"));
        assert_eq!(r.me.borrow().stock_log.back().unwrap().arr("rows").len(), 2);
    });
}

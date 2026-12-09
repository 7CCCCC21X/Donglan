//! Predict's WebSocket for the rule taker's windows: each listed window's book pushed the moment it changes
//! (predictOrderbook/<market id>), so an offer at a rule's price is bought at once — the taker is told of the change in the very
//! turn that brought it (on_change).
//!
//! Protocol (dev.predict.fun): JSON text frames; the client sends {"method": "subscribe" | "unsubscribe", "requestId": n,
//! "params": [topic]}, answered by {"type": "R", "requestId": n, "success": bool, "error"}; the server pushes {"type": "M",
//! "topic", "data"}, a book as {"version", "marketId", "updateTimestampMs", "bids", "asks": [[price, size], ...]}; its
//! heartbeat (topic "heartbeat", every 15 s) is echoed back.
//!
//! RULE_WS_CONNECTIONS (1–3): that many connections, each subscribed to every window; a book is taken from whichever brings it
//! first. A connection behind the others then brings books they brought already: one older than the book in hand is dropped —
//! told by Predict's own clock on it (updateTimestampMs), for the frames' "version" does not number the books (by the figures
//! of 12-09 every book of a market came with one and the same: a book 52 ms older took the newer one's place for a
//! millisecond); a lower version is dropped as before.
use crate::http::{Stream, Url, connect, http};
use crate::predict::{predict_levels, push_cap};
use crate::record::Sight;
use crate::rules::Level;
use crate::sync::Event;
use crate::util::{clean_error, mono, now_ms};
use futures_util::stream::{SplitSink, SplitStream};
use futures_util::{SinkExt, StreamExt};
use serde_json::{Value, json};
use std::cell::{Cell, RefCell};
use std::collections::{BTreeSet, HashMap, HashSet, VecDeque};
use std::rc::Rc;
use std::time::Duration;
use tokio_tungstenite::WebSocketStream;
use tokio_tungstenite::tungstenite::client::IntoClientRequest;
use tokio_tungstenite::tungstenite::protocol::{Message, WebSocketConfig};

pub const PREDICT_WS_URL: &str = "wss://ws.predict.fun/ws";
pub const TOPIC: &str = "predictOrderbook/";
pub const HEARTBEAT: &str = "heartbeat";

pub type Ws = WebSocketStream<Stream>;

/// A WebSocket connection: no compression (a frame is read the moment it lands), TCP_NODELAY, 15 s to open.
pub async fn ws_connect(url: &str, headers: &[(String, String)]) -> Result<Ws, String> {
    let parsed = Url::parse(url).map_err(|e| e.msg)?;
    let pool = http();
    let opening = async {
        let (stream, _) = connect(parsed.https, &parsed.host, parsed.port, Duration::from_secs(15), pool.tls())
            .await
            .map_err(|e| format!("{}", e))?;
        let mut request = url.into_client_request().map_err(|e| e.to_string())?;
        for (k, v) in headers {
            let name = tokio_tungstenite::tungstenite::http::HeaderName::from_bytes(k.as_bytes()).map_err(|e| e.to_string())?;
            let value = tokio_tungstenite::tungstenite::http::HeaderValue::from_str(v).map_err(|e| e.to_string())?;
            request.headers_mut().insert(name, value);
        }
        request.headers_mut().insert(
            "User-Agent",
            tokio_tungstenite::tungstenite::http::HeaderValue::from_str(&crate::http::user_agent()).map_err(|e| e.to_string())?,
        );
        let config = WebSocketConfig::default().max_message_size(Some(4 << 20)).max_frame_size(Some(4 << 20));
        let (ws, _) =
            tokio_tungstenite::client_async_with_config(request, stream, Some(config)).await.map_err(|e| e.to_string())?;
        Ok::<Ws, String>(ws)
    };
    tokio::time::timeout(Duration::from_secs(15), opening).await.map_err(|_| "timed out during opening handshake".to_string())?
}

pub struct Book {
    pub bids: Rc<Vec<Level>>,
    pub asks: Rc<Vec<Level>>,
    /// monotonic time of the push (or the REST read)
    pub at: f64,
}

/// A book the pushes brought lately: Predict's stamp on it (0: none stated) and its version, when its first copy came
/// (monotonic), and the connections that have brought it (a bit each).
struct Seen {
    stamp: i64,
    version: Option<i64>,
    at: f64,
    bits: u8,
}

/// The books remembered of a market, for timing the connections against each other (clock_arrival).
const RECENT: usize = 8;
/// A book in hand stamped further ahead of this machine's clock than this is not believed: nothing is dropped as older than
/// it (a stamp gone wrong must never shut the pushes out).
const AHEAD_MS: i64 = 1_000;

pub type OnChange = Rc<dyn Fn(&str) -> bool>;

#[derive(Default)]
pub struct ConnState {
    pub subscribed: RefCell<BTreeSet<String>>,
    pending: RefCell<HashMap<i64, (String, String)>>,
    request_id: Cell<i64>,
    pub connected: Cell<bool>,
    pub connects: Cell<u64>,
    /// books this connection brought first (with more than one connection)
    pub firsts: Cell<u64>,
    /// how much later (ms) this connection brought a book another one had brought first
    pub behind: RefCell<VecDeque<f64>>,
    pub frames: Cell<u64>,
    pub last_frame: Cell<f64>,
    pub error: RefCell<String>,
    backoff: Cell<f64>,
    wake: Event,
}

impl ConnState {
    pub fn alive(&self) -> bool {
        self.connected.get() && mono() - self.last_frame.get() <= BookStream::ALIVE_S
    }
}

pub struct BookStream {
    pub key: String,
    pub url: String,
    pub wanted: RefCell<BTreeSet<String>>,
    pub books: RefCell<HashMap<String, Book>>,
    /// market id -> the version and the server's update time (updateTimestampMs, 0 when absent) of the book applied last —
    /// shared by the connections: a frame of a lower version is dropped, whichever connection brings it
    versions: RefCell<HashMap<String, (i64, i64)>>,
    /// market id -> the books the pushes brought last, the newest at the back (RECENT at the most): the copies the other
    /// connections bring later say what the extra connections save (RULE_WS_CONNECTIONS)
    recent: RefCell<HashMap<String, VecDeque<Seen>>>,
    /// market id -> (Predict's stamp on the book in hand as last heard — 0: none stated —, the connections that have brought
    /// that book: a bit each, none when a REST read brought it). A frame stamped earlier is an older book — unless its
    /// connection is one of these: what such a connection brings next is the newer by its own order, whatever the clock says
    here: RefCell<HashMap<String, (i64, u8)>>,
    /// markets whose book changed since the taker last looked
    pub changed: RefCell<HashSet<String>>,
    pub arrivals: Cell<u64>,
    pub pushed: Event,
    /// told of a change on the spot; true: it took everything there was
    pub on_change: RefCell<Option<OnChange>>,
    /// market id -> (Predict's stamp on the book in hand — 0 when it states none —, its arrival, wall ms)
    pub stamps: RefCell<HashMap<String, (i64, i64)>>,
    /// markets whose book in hand a REST read brought (a push of a changed book takes it off): who saw it first
    pub rest_books: RefCell<HashSet<String>>,
    pub lags: RefCell<VecDeque<i64>>,
    pub conns: Vec<ConnState>,
    pub stopping: Event,
    /// the tests' stand-in for a live connection
    pub fake_alive: Cell<Option<bool>>,
    /// the tests' stand-in for the wallet's events (wallet_feed)
    pub fake_feed: RefCell<Option<Rc<WalletFeed>>>,
    /// the books written down as they arrive, for looking at a race afterwards (RULE_RECORD); None: not recorded
    pub recorder: RefCell<Option<Rc<crate::record::Recorder>>>,
}

/// The push connections as the recordings name them (RULE_WS_CONNECTIONS: three at the most).
const WS: [&str; 4] = ["ws0", "ws1", "ws2", "ws3"];

impl BookStream {
    pub const FRESH_S: f64 = 20.0;
    pub const ALIVE_S: f64 = 25.0;
    pub const SILENT_S: f64 = 45.0;
    pub const BACKOFF: (f64, f64) = (2.0, 120.0);
    pub const SYNC_S: f64 = 30.0;
    pub const PING_S: f64 = 20.0;

    pub fn new(key: &str, connections: usize) -> BookStream {
        BookStream::with_url(key, connections, PREDICT_WS_URL)
    }

    pub fn with_url(key: &str, connections: usize, url: &str) -> BookStream {
        BookStream {
            key: key.to_string(),
            url: url.to_string(),
            wanted: RefCell::new(BTreeSet::new()),
            books: RefCell::new(HashMap::new()),
            versions: RefCell::new(HashMap::new()),
            recent: RefCell::new(HashMap::new()),
            here: RefCell::new(HashMap::new()),
            changed: RefCell::new(HashSet::new()),
            arrivals: Cell::new(0),
            pushed: Event::new(),
            on_change: RefCell::new(None),
            stamps: RefCell::new(HashMap::new()),
            rest_books: RefCell::new(HashSet::new()),
            lags: RefCell::new(VecDeque::new()),
            conns: (0..connections.max(1))
                .map(|_| ConnState { backoff: Cell::new(Self::BACKOFF.0), ..Default::default() })
                .collect(),
            stopping: Event::new(),
            fake_alive: Cell::new(None),
            fake_feed: RefCell::new(None),
            recorder: RefCell::new(None),
        }
    }

    /// The book of ``mid`` as a source just brought it, written down (after the taker was told: never on an order's way) —
    /// the whole book when it ``changed``, else that this source had it too.
    fn record(&self, mid: &str, sight: &Sight, changed: bool) {
        let Some(recorder) = self.recorder.borrow().clone() else { return };
        if changed {
            let held = self.books.borrow().get(mid).map(|b| (b.bids.clone(), b.asks.clone()));
            if let Some((bids, asks)) = held {
                recorder.book(mid, sight, &bids, &asks);
            }
        } else {
            recorder.seen(mid, sight, false);
        }
    }

    // -- what the taker asks --
    pub fn want(&self, ids: &BTreeSet<String>) {
        if *ids != *self.wanted.borrow() {
            *self.wanted.borrow_mut() = ids.clone();
            for c in &self.conns {
                c.wake.set();
            }
        }
    }

    pub fn alive(&self) -> bool {
        if let Some(v) = self.fake_alive.get() {
            return v;
        }
        self.conns.iter().any(ConnState::alive)
    }

    pub fn connected(&self) -> bool {
        if let Some(v) = self.fake_alive.get() {
            return v;
        }
        self.conns.iter().any(|c| c.connected.get())
    }

    pub fn error(&self) -> String {
        self.conns.iter().map(|c| c.error.borrow().clone()).find(|e| !e.is_empty()).unwrap_or_default()
    }

    pub fn connects(&self) -> u64 {
        self.conns.iter().map(|c| c.connects.get()).sum()
    }

    /// (bids, asks) as last pushed while a connection that has it lives, None when there is none fresh.
    pub fn book(&self, mid: &str) -> Option<(Rc<Vec<Level>>, Rc<Vec<Level>>)> {
        let books = self.books.borrow();
        let got = books.get(mid)?;
        if !self.connected() || mono() - got.at > Self::FRESH_S {
            return None;
        }
        Some((got.bids.clone(), got.asks.clone()))
    }

    /// The book in hand however old: (bids, asks, its monotonic time).
    pub fn held(&self, mid: &str) -> Option<(Rc<Vec<Level>>, Rc<Vec<Level>>, f64)> {
        self.books.borrow().get(mid).map(|b| (b.bids.clone(), b.asks.clone(), b.at))
    }

    pub fn stamp(&self, mid: &str) -> Option<(i64, i64)> {
        self.stamps.borrow().get(mid).copied()
    }

    /// Whether the book in hand is one a REST read brought (no push had it then).
    pub fn via_rest(&self, mid: &str) -> bool {
        self.rest_books.borrow().contains(mid)
    }

    /// The taker looks at these markets now though their books have not changed. (Never called while the taker is borrowed:
    /// it is told on the spot.)
    pub fn nudge(&self, mids: &[String]) {
        for mid in mids {
            self.changed.borrow_mut().insert(mid.clone());
            self.arrivals.set(self.arrivals.get() + 1);
            self.told(mid);
        }
    }

    pub fn told(&self, mid: &str) {
        let hook = self.on_change.borrow().clone();
        let took = hook.map(|f| f(mid)).unwrap_or(false);
        if !took {
            self.pushed.set();
        }
    }

    /// A REST read of a window's book beside the pushes: dropped when a push came after the read was asked for; else the book
    /// in hand, with Predict's own ``stamp`` on it (0: none stated). True when it differed from a book held — a change no push
    /// brought.
    pub fn merge(&self, mid: &str, bids: Vec<Level>, asks: Vec<Level>, asked: f64, stamp: i64) -> bool {
        // (when this read came back, on both clocks — read once: the recording says when it was asked for and when it came)
        let (now, seen) = (mono(), now_ms());
        let sight = Sight { src: "rest", seen, stamp, version: None, asked: Some(seen - ((now - asked) * 1000.0).round() as i64) };
        let differed = {
            let mut books = self.books.borrow_mut();
            let old = books.get(mid);
            if let Some(o) = old {
                if o.at > asked {
                    drop(books);
                    self.record(mid, &sight, false);
                    return false;
                }
            }
            let same = old.map(|o| *o.bids == bids && *o.asks == asks).unwrap_or(false);
            let had = old.is_some();
            books.insert(mid.to_string(), Book { bids: Rc::new(bids), asks: Rc::new(asks), at: now });
            if same {
                drop(books);
                self.record(mid, &sight, false);
                return false;
            }
            self.stamps.borrow_mut().insert(mid.to_string(), (stamp, seen));
            self.here.borrow_mut().insert(mid.to_string(), (stamp, 0)); // (no connection brought this one)
            self.rest_books.borrow_mut().insert(mid.to_string());
            self.changed.borrow_mut().insert(mid.to_string());
            self.arrivals.set(self.arrivals.get() + 1);
            had
        };
        self.told(mid);
        self.record(mid, &sight, true);
        differed
    }

    /// A pushed book: kept (one older than the book in hand dropped, a side left out keeps its own), the taker told when it
    /// changed.
    pub fn take(&self, mid: &str, data: &Value) {
        self.take_from(0, mid, data);
    }

    /// A pushed book as connection ``n`` brought it.
    pub fn take_from(&self, n: usize, mid: &str, data: &Value) {
        if !self.wanted.borrow().contains(mid) || !data.is_object() {
            return;
        }
        // when this frame came, and what it says of itself — Predict's own time of the book (0: none stated, or one no
        // clock could have given), its version: read once, for the book's keeping and for the recording
        let wall = now_ms();
        let stamp = data.get("updateTimestampMs").and_then(Value::as_f64).unwrap_or(0.0);
        let stamp = if stamp > 0.0 && stamp <= (wall + 60_000) as f64 { stamp as i64 } else { 0 };
        let version = data.get("version").filter(|v| v.is_number()).map(|v| v.as_f64().unwrap_or(0.0));
        let sight = Sight { src: WS[n.min(WS.len() - 1)], seen: wall, stamp, version: version.map(|v| v as i64), asked: None };
        let bit = 1u8 << n.min(7);
        // older than the book in hand: dropped. By its version, lower than the last one taken — unless the server's own clock
        // says it is the newer (its counter started over: a restarted book), which a version alone cannot tell. And by that
        // clock, whatever its version: a connection behind the others brings what they brought already — but not from a
        // connection that has itself brought the book in hand (what it brings next is the newer by its own order), nor
        // against a book in hand whose stamp cannot be right (AHEAD_MS)
        let by_version = match (version, self.versions.borrow().get(mid)) {
            (Some(v), Some(&(held, held_stamp))) => v < held as f64 && !(stamp > 0 && held_stamp > 0 && stamp > held_stamp),
            _ => false,
        };
        let (in_hand, there) = self.here.borrow().get(mid).copied().unwrap_or((0, 0));
        let by_clock = there & bit == 0 && stamp > 0 && stamp < in_hand && in_hand <= wall + AHEAD_MS;
        if by_version || by_clock {
            self.clock_arrival(n, mid, stamp, sight.version, false);
            if let Some(recorder) = self.recorder.borrow().clone() {
                recorder.seen(mid, &sight, true);
            }
            return;
        }
        if let Some(v) = sight.version {
            self.versions.borrow_mut().insert(mid.to_string(), (v, stamp));
        }
        self.clock_arrival(n, mid, stamp, sight.version, true);
        let changed = {
            let mut books = self.books.borrow_mut();
            let old = books.get(mid);
            let bids = match data.get("bids") {
                Some(rows @ Value::Array(_)) => Rc::new(predict_levels(rows, true)),
                _ => old.map(|o| o.bids.clone()).unwrap_or_default(),
            };
            let asks = match data.get("asks") {
                Some(rows @ Value::Array(_)) => Rc::new(predict_levels(rows, false)),
                _ => old.map(|o| o.asks.clone()).unwrap_or_default(),
            };
            let same = old.map(|o| *o.bids == *bids && *o.asks == *asks).unwrap_or(false);
            let had = old.is_some();
            books.insert(mid.to_string(), Book { bids, asks, at: mono() });
            {
                // (the book in hand as this frame leaves it: another book — it reads otherwise, or Predict stamped it later —
                // that this connection alone has brought so far; or the same one, brought by this connection too)
                let hand = if !same || stamp > in_hand { (stamp, bit) } else { (in_hand, there | bit) };
                let mut here = self.here.borrow_mut();
                match here.get_mut(mid) {
                    Some(held) => *held = hand,
                    None => {
                        here.insert(mid.to_string(), hand);
                    }
                }
            }
            if same {
                false
            } else {
                self.stamps.borrow_mut().insert(mid.to_string(), (stamp, wall));
                self.rest_books.borrow_mut().remove(mid);
                if stamp != 0 && had {
                    push_cap(&mut self.lags.borrow_mut(), wall - stamp, 300);
                }
                self.changed.borrow_mut().insert(mid.to_string());
                self.arrivals.set(self.arrivals.get() + 1);
                true
            }
        };
        if changed {
            self.told(mid);
        }
        self.record(mid, &sight, changed);
    }

    /// Which connection brought a book first, and how much later each other one brought the same book — the book Predict
    /// stamped so (it states no time: the one of that version). ``taken`` false: the frame was dropped as older than the book
    /// in hand — it only says how late its connection is, while the book it copies is remembered. (One connection: nothing
    /// to time.)
    fn clock_arrival(&self, n: usize, mid: &str, stamp: i64, version: Option<i64>, taken: bool) {
        if self.conns.len() < 2 || (stamp == 0 && version.is_none()) {
            return;
        }
        let (now, bit) = (mono(), 1u8 << n.min(7));
        let mut recent = self.recent.borrow_mut();
        if !recent.contains_key(mid) {
            recent.insert(mid.to_string(), VecDeque::new());
        }
        let Some(books) = recent.get_mut(mid) else { return };
        let known =
            books.iter_mut().rev().find(|b| if stamp > 0 || b.stamp > 0 { b.stamp == stamp } else { b.version == version });
        match known {
            Some(b) if b.bits & bit == 0 => {
                b.bits |= bit;
                if let Some(c) = self.conns.get(n) {
                    push_cap(&mut c.behind.borrow_mut(), (now - b.at) * 1000.0, 300);
                }
            }
            Some(_) => {}
            None if taken => {
                books.push_back(Seen { stamp, version, at: now, bits: bit });
                if books.len() > RECENT {
                    books.pop_front();
                }
                if let Some(c) = self.conns.get(n) {
                    c.firsts.set(c.firsts.get() + 1);
                }
            }
            None => {}
        }
    }

    /// With more than one connection: how many books each brought first, and how much later the others brought the same book
    /// (ms, the median; None before any) with how many such copies — what the extra connections save. None with one.
    pub fn hedge(&self) -> Option<(Vec<u64>, Option<f64>, usize)> {
        if self.conns.len() < 2 {
            return None;
        }
        let firsts = self.conns.iter().map(|c| c.firsts.get()).collect();
        let mut behind: Vec<f64> =
            self.conns.iter().flat_map(|c| c.behind.borrow().iter().copied().collect::<Vec<_>>()).collect();
        let copies = behind.len();
        Some((firsts, crate::util::median(&mut behind), copies))
    }

    pub fn forget(&self, mid: &str) {
        if self.conns.iter().all(|c| !c.subscribed.borrow().contains(mid)) {
            self.recent.borrow_mut().remove(mid);
            self.here.borrow_mut().remove(mid);
            self.books.borrow_mut().remove(mid);
            self.versions.borrow_mut().remove(mid);
            self.stamps.borrow_mut().remove(mid);
            self.changed.borrow_mut().remove(mid);
        }
    }

    pub fn headers(&self) -> Vec<(String, String)> {
        if self.key.is_empty() { vec![] } else { vec![("x-api-key".to_string(), self.key.clone())] }
    }

    /// The events of the wallet's own orders, on a connection of their own for as long as the feed is held (a test's stream:
    /// the feed it was given, else one with nothing behind it — never a connection).
    pub fn wallet_feed(&self, jwt: &str) -> Rc<WalletFeed> {
        if let Some(feed) = self.fake_feed.borrow().clone() {
            return feed;
        }
        if self.fake_alive.get().is_some() {
            return WalletFeed::detached("没有推送连接");
        }
        WalletFeed::open(&self.url, self.headers(), jwt)
    }

    pub fn stop(&self) {
        self.stopping.set();
    }

    pub async fn run(self: Rc<Self>) {
        let tasks: Vec<_> = (0..self.conns.len()).map(|n| tokio::task::spawn_local(Self::conn_loop(self.clone(), n))).collect();
        self.stopping.wait().await;
        for t in tasks {
            t.abort();
        }
    }

    async fn conn_loop(self: Rc<Self>, n: usize) {
        let c = &self.conns[n];
        while !self.stopping.is_set() {
            if self.wanted.borrow().is_empty() {
                c.wake.clear();
                tokio::select! {
                    _ = c.wake.wait_for(5.0) => {}
                    _ = self.stopping.wait() => {}
                }
                continue;
            }
            let headers = self.headers();
            let ws = tokio::select! {
                got = ws_connect(&self.url, &headers) => got,
                _ = self.stopping.wait() => return,
            };
            let ws = match ws {
                Ok(ws) => ws,
                Err(error) => {
                    *c.error.borrow_mut() = clean_error(&error);
                    self.pause(c.backoff.get()).await;
                    c.backoff.set((c.backoff.get() * 2.0).min(Self::BACKOFF.1));
                    continue;
                }
            };
            let since = mono();
            self.connected_anew(n);
            let why = self.session(n, ws).await;
            c.connected.set(false);
            let gone: Vec<String> = std::mem::take(&mut *c.subscribed.borrow_mut()).into_iter().collect();
            for mid in gone {
                self.forget(&mid);
            }
            if self.stopping.is_set() {
                return;
            }
            *c.error.borrow_mut() = if why.is_empty() { "连接结束".into() } else { why };
            crate::warn!("Predict 推送连接 {n} 断开：{}", c.error.borrow());
            c.backoff.set(if mono() - since >= 60.0 { Self::BACKOFF.0 } else { (c.backoff.get() * 2.0).min(Self::BACKOFF.1) });
            self.pause(c.backoff.get()).await;
        }
    }

    /// Connection ``n`` (re)opened: its own subscriptions start over. The versions and the stamps stay — another connection
    /// may be serving the same markets, and a frame older than the book it brought must never replace it (a market no
    /// connection serves any more was forgotten when its last one went); and this connection is behind the books in hand again
    /// until it brings them: what it had brought, it brought in a life before.
    fn connected_anew(&self, n: usize) {
        let c = &self.conns[n];
        c.last_frame.set(mono());
        c.connected.set(true);
        c.connects.set(c.connects.get() + 1);
        c.subscribed.borrow_mut().clear();
        c.pending.borrow_mut().clear();
        let bit = 1u8 << n.min(7);
        for hand in self.here.borrow_mut().values_mut() {
            hand.1 &= !bit;
        }
    }

    async fn pause(&self, seconds: f64) {
        let _ = self.stopping.wait_for(seconds).await;
    }

    async fn sync(&self, n: usize, sink: &mut SplitSink<Ws, Message>) -> Result<(), String> {
        let c = &self.conns[n];
        c.wake.clear();
        let wanted = self.wanted.borrow().clone();
        let add: Vec<String> = wanted.difference(&c.subscribed.borrow()).cloned().collect();
        for mid in add {
            self.request(n, sink, "subscribe", &mid).await?;
            c.subscribed.borrow_mut().insert(mid);
        }
        let drop: Vec<String> = c.subscribed.borrow().difference(&wanted).cloned().collect();
        for mid in drop {
            self.request(n, sink, "unsubscribe", &mid).await?;
            c.subscribed.borrow_mut().remove(&mid);
            self.forget(&mid);
        }
        Ok(())
    }

    async fn request(&self, n: usize, sink: &mut SplitSink<Ws, Message>, method: &str, mid: &str) -> Result<(), String> {
        let c = &self.conns[n];
        let id = c.request_id.get() + 1;
        c.request_id.set(id);
        c.pending.borrow_mut().insert(id, (method.to_string(), mid.to_string()));
        let text = json!({"method": method, "requestId": id, "params": [format!("{TOPIC}{mid}")]}).to_string();
        sink.send(Message::text(text)).await.map_err(|e| clean_error(e.to_string()))
    }

    async fn session(&self, n: usize, ws: Ws) -> String {
        let c = &self.conns[n];
        let (mut sink, mut source): (SplitSink<Ws, Message>, SplitStream<Ws>) = ws.split();
        let mut last_sync = mono();
        let mut ping_at = mono() + Self::PING_S;
        let mut pong_due: Option<f64> = None;
        let mut last_message = mono();
        if let Err(e) = self.sync(n, &mut sink).await {
            return e;
        }
        let why = loop {
            if self.stopping.is_set() {
                break String::new();
            }
            let now = mono();
            let silent = last_message + Self::SILENT_S - now;
            let next_sync = last_sync + Self::SYNC_S - now;
            let next_ping = pong_due.unwrap_or(ping_at) - now;
            let wait = silent.min(next_sync).min(next_ping).max(0.0);
            tokio::select! {
                frame = source.next() => {
                    let Some(frame) = frame else { break "连接结束".to_string() };
                    let frame = match frame { Ok(f) => f, Err(e) => break clean_error(e.to_string()) };
                    match frame {
                        Message::Text(text) => {
                            // (a data frame alone vouches for the books in hand: a pong says the line is up, not that the
                            // server still pushes — Python's recv() sees data frames only)
                            c.frames.set(c.frames.get() + 1);
                            c.last_frame.set(mono());
                            last_message = mono();
                            if let Err(e) = self.handle(n, &mut sink, text.as_str()).await { break e; }
                        }
                        Message::Binary(bytes) => {
                            c.frames.set(c.frames.get() + 1);
                            c.last_frame.set(mono());
                            last_message = mono();
                            if let Ok(text) = std::str::from_utf8(&bytes) {
                                if let Err(e) = self.handle(n, &mut sink, text).await { break e; }
                            }
                        }
                        Message::Pong(_) => { pong_due = None; }
                        Message::Ping(_) => {}
                        Message::Close(_) => break "连接结束".to_string(),
                        Message::Frame(_) => {}
                    }
                }
                _ = c.wake.wait() => {
                    if let Err(e) = self.sync(n, &mut sink).await { break e; }
                    last_sync = mono();
                }
                _ = self.stopping.wait() => break String::new(),
                _ = tokio::time::sleep(Duration::from_secs_f64(wait)) => {
                    let now = mono();
                    if now - last_message >= Self::SILENT_S {
                        break format!("{:.0} 秒没有收到任何帧", Self::SILENT_S);
                    }
                    if let Some(due) = pong_due {
                        if now >= due { break "keepalive ping timeout".to_string(); }
                    } else if now >= ping_at {
                        if let Err(e) = sink.send(Message::Ping(Vec::new().into())).await { break clean_error(e.to_string()); }
                        pong_due = Some(now + Self::PING_S);
                        ping_at = now + Self::PING_S;
                    }
                    if now - last_sync >= Self::SYNC_S {
                        if let Err(e) = self.sync(n, &mut sink).await { break e; }
                        last_sync = mono();
                    }
                }
            }
        };
        let _ = tokio::time::timeout(Duration::from_secs(1), sink.close()).await;
        why
    }

    async fn handle(&self, n: usize, sink: &mut SplitSink<Ws, Message>, raw: &str) -> Result<(), String> {
        let Ok(msg) = serde_json::from_str::<Value>(raw) else { return Ok(()) };
        let Some(obj) = msg.as_object() else { return Ok(()) };
        let c = &self.conns[n];
        match obj.get("type").and_then(Value::as_str) {
            Some("M") => {
                let topic = obj.get("topic").and_then(Value::as_str).unwrap_or("");
                if let Some(mid) = topic.strip_prefix(TOPIC) {
                    let subscribed = c.subscribed.borrow().contains(mid);
                    if subscribed {
                        self.take_from(n, mid, obj.get("data").unwrap_or(&Value::Null));
                    }
                } else if topic == HEARTBEAT {
                    let echo =
                        json!({"method": "heartbeat", "data": obj.get("data").cloned().unwrap_or(Value::Null)}).to_string();
                    sink.send(Message::text(echo)).await.map_err(|e| clean_error(e.to_string()))?;
                }
            }
            Some("R") => {
                let id = obj.get("requestId").and_then(|v| v.as_i64().or_else(|| v.as_str().and_then(|s| s.parse().ok())));
                if let Some(id) = id {
                    let found = c.pending.borrow_mut().remove(&id);
                    if let Some((method, mid)) = found {
                        let success = obj.get("success");
                        let failed = matches!(success, Some(Value::Bool(false)))
                            || (matches!(success, None | Some(Value::Null))
                                && obj.get("error").map(crate::util::truthy).unwrap_or(false));
                        if !mid.is_empty() && failed {
                            if method == "subscribe" {
                                c.subscribed.borrow_mut().remove(&mid); // asked for again at the next sync
                            }
                            let said = obj
                                .get("error")
                                .filter(|e| crate::util::truthy(e))
                                .map(crate::util::py_str)
                                .unwrap_or_else(|| "拒绝".into());
                            *c.error.borrow_mut() = format!("{method} {mid}：{said}");
                        }
                    }
                }
            }
            _ => {}
        }
        Ok(())
    }
}

// --- the wallet's own events ------------------------------------------------------------------------------------------------
pub const WALLET_TOPIC: &str = "predictWalletEvents/";

/// What one frame of the wallet events' connection says.
#[derive(Debug, PartialEq)]
pub enum WalletFrame {
    /// the subscription taken
    Subscribed,
    /// the subscription refused: why
    Refused(String),
    /// the server's heartbeat: the text to send back
    Heartbeat(String),
    /// an event of one of the wallet's orders
    Event(Value),
    Other,
}

/// One frame read: the answer to the subscription (request 1), a heartbeat to echo, an event of the wallet's — anything else
/// (another topic, another request's answer, no JSON) is nothing.
pub fn wallet_frame(raw: &str, topic: &str) -> WalletFrame {
    let Ok(msg) = serde_json::from_str::<Value>(raw) else { return WalletFrame::Other };
    let Some(obj) = msg.as_object() else { return WalletFrame::Other };
    match obj.get("type").and_then(Value::as_str) {
        Some("R") => {
            let id = obj.get("requestId").and_then(|v| v.as_i64().or_else(|| v.as_str().and_then(|s| s.parse().ok())));
            if id != Some(1) {
                return WalletFrame::Other;
            }
            if obj.get("success") == Some(&Value::Bool(true)) {
                return WalletFrame::Subscribed;
            }
            let error = obj.get("error").cloned().unwrap_or(Value::Null);
            let said = match &error {
                Value::Object(e) => {
                    let part = |k: &str| e.get(k).filter(|v| crate::util::truthy(v)).map(crate::util::py_str).unwrap_or_default();
                    [part("code"), part("message")].into_iter().filter(|p| !p.is_empty()).collect::<Vec<_>>().join("：")
                }
                e if crate::util::truthy(e) => crate::util::py_str(e),
                _ => String::new(),
            };
            WalletFrame::Refused(if said.is_empty() { "拒绝".into() } else { said })
        }
        Some("M") => match obj.get("topic").and_then(Value::as_str) {
            Some(HEARTBEAT) => WalletFrame::Heartbeat(
                json!({"method": "heartbeat", "data": obj.get("data").cloned().unwrap_or(Value::Null)}).to_string(),
            ),
            Some(t) if t == topic => match obj.get("data") {
                Some(data) if data.is_object() => WalletFrame::Event(data.clone()),
                _ => WalletFrame::Other,
            },
            _ => WalletFrame::Other,
        },
        _ => WalletFrame::Other,
    }
}

/// The events of the wallet's own orders (predictWalletEvents/<the sign-in's token>: an order taken or not, a market order's
/// plan, its settlements), each with the moment it arrived (wall ms) — on a connection of its own, until close(); nothing is
/// sent again of what came while it was not open.
pub struct WalletFeed {
    pub events: RefCell<Vec<(i64, Value)>>,
    /// "": still opening; "ok": subscribed; anything else: why there are no events (never with the token in it)
    pub state: RefCell<String>,
    task: RefCell<Option<tokio::task::JoinHandle<()>>>,
}

impl WalletFeed {
    /// A feed with no connection behind it: ``state`` as given (a test's, with "ok": its events put there by the test).
    pub fn detached(state: &str) -> Rc<WalletFeed> {
        Rc::new(WalletFeed { events: RefCell::new(vec![]), state: RefCell::new(state.to_string()), task: RefCell::new(None) })
    }

    pub fn open(url: &str, headers: Vec<(String, String)>, jwt: &str) -> Rc<WalletFeed> {
        let feed = WalletFeed::detached("");
        let task = tokio::task::spawn_local(WalletFeed::session(feed.clone(), url.to_string(), headers, jwt.to_string()));
        *feed.task.borrow_mut() = Some(task);
        feed
    }

    pub fn ok(&self) -> bool {
        *self.state.borrow() == "ok"
    }

    /// Subscribed within ``seconds``? (A feed that could not be opened says so in ``state`` at once.)
    pub async fn ready(&self, seconds: f64) -> bool {
        let until = mono() + seconds;
        while self.state.borrow().is_empty() && mono() < until {
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
        self.ok()
    }

    pub fn close(&self) {
        if let Some(task) = self.task.borrow_mut().take() {
            task.abort();
        }
    }

    async fn session(feed: Rc<WalletFeed>, url: String, headers: Vec<(String, String)>, jwt: String) {
        // (whatever is said of this connection goes to the operator: the token is never in it)
        let hide = |text: String| if jwt.is_empty() { text } else { text.replace(&jwt, "…") };
        let ws = match ws_connect(&url, &headers).await {
            Ok(ws) => ws,
            Err(error) => {
                *feed.state.borrow_mut() = hide(format!("没连上：{}", clean_error(&error)));
                return;
            }
        };
        let (mut sink, mut source): (SplitSink<Ws, Message>, SplitStream<Ws>) = ws.split();
        let topic = format!("{WALLET_TOPIC}{jwt}");
        let ask = json!({"method": "subscribe", "requestId": 1, "params": [topic]}).to_string();
        let mut why = match sink.send(Message::text(ask)).await {
            Ok(()) => String::new(),
            Err(e) => hide(format!("订阅没发出去：{}", clean_error(e.to_string()))),
        };
        while why.is_empty() {
            let text = match source.next().await {
                Some(Ok(Message::Text(text))) => text.as_str().to_string(),
                Some(Ok(Message::Binary(bytes))) => String::from_utf8_lossy(&bytes).into_owned(),
                Some(Ok(Message::Close(_))) | None => break,
                Some(Ok(_)) => continue,
                Some(Err(e)) => {
                    why = hide(format!("连接断了：{}", clean_error(e.to_string())));
                    break;
                }
            };
            match wallet_frame(&text, &topic) {
                WalletFrame::Subscribed => *feed.state.borrow_mut() = "ok".into(),
                WalletFrame::Refused(said) => why = hide(format!("订阅被拒绝：{}", clean_error(&said))),
                WalletFrame::Heartbeat(echo) => {
                    if let Err(e) = sink.send(Message::text(echo)).await {
                        why = hide(format!("连接断了：{}", clean_error(e.to_string())));
                    }
                }
                WalletFrame::Event(data) => feed.events.borrow_mut().push((now_ms(), data)),
                WalletFrame::Other => {}
            }
        }
        *feed.state.borrow_mut() = if why.is_empty() { "连接断了".into() } else { why };
        let _ = tokio::time::timeout(Duration::from_secs(1), sink.close()).await;
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn the_wallet_s_frames() {
        let topic = "predictWalletEvents/tok";
        let frame = |raw: &str| wallet_frame(raw, topic);
        assert_eq!(frame(r#"{"type":"R","requestId":1,"success":true}"#), WalletFrame::Subscribed);
        assert_eq!(frame(r#"{"type":"R","requestId":"1","success":true}"#), WalletFrame::Subscribed);
        // (another request's answer is not the subscription's)
        assert_eq!(frame(r#"{"type":"R","requestId":2,"success":true}"#), WalletFrame::Other);
        assert_eq!(frame(r#"{"type":"R","success":true}"#), WalletFrame::Other);
        assert_eq!(
            frame(r#"{"type":"R","requestId":1,"success":false,"error":{"code":"invalid_credentials","message":"jwt expired"}}"#),
            WalletFrame::Refused("invalid_credentials：jwt expired".into())
        );
        assert_eq!(
            frame(r#"{"type":"R","requestId":1,"success":false,"error":{"message":"jwt expired"}}"#),
            WalletFrame::Refused("jwt expired".into())
        );
        assert_eq!(frame(r#"{"type":"R","requestId":1,"success":false,"error":"no"}"#), WalletFrame::Refused("no".into()));
        assert_eq!(frame(r#"{"type":"R","requestId":1,"success":false}"#), WalletFrame::Refused("拒绝".into()));
        // (an answer that does not say it was taken was not)
        assert_eq!(frame(r#"{"type":"R","requestId":1}"#), WalletFrame::Refused("拒绝".into()));
        assert_eq!(frame(r#"{"type":"R","requestId":1,"success":"true"}"#), WalletFrame::Refused("拒绝".into()));
        assert_eq!(
            frame(r#"{"type":"M","topic":"heartbeat","data":1700000000000}"#),
            WalletFrame::Heartbeat(r#"{"method":"heartbeat","data":1700000000000}"#.into())
        );
        assert_eq!(frame(r#"{"type":"M","topic":"heartbeat"}"#), WalletFrame::Heartbeat(r#"{"method":"heartbeat","data":null}"#.into()));
        let event = r#"{"type":"M","topic":"predictWalletEvents/tok","data":{"type":"orderNotAccepted","reason":"noMarketMatch"}}"#;
        assert_eq!(frame(event), WalletFrame::Event(json!({"type": "orderNotAccepted", "reason": "noMarketMatch"})));
        // (another wallet's topic, a book, an event with no content, what is no JSON object: nothing)
        assert_eq!(frame(&event.replace("/tok", "/other")), WalletFrame::Other);
        assert_eq!(frame(r#"{"type":"M","topic":"predictOrderbook/7","data":{"asks":[]}}"#), WalletFrame::Other);
        assert_eq!(frame(r#"{"type":"M","topic":"predictWalletEvents/tok","data":"x"}"#), WalletFrame::Other);
        assert_eq!(frame(r#"{"type":"M","topic":"predictWalletEvents/tok"}"#), WalletFrame::Other);
        assert_eq!(frame(r#"{"type":"X","topic":"heartbeat"}"#), WalletFrame::Other);
        assert_eq!(frame("[1]"), WalletFrame::Other);
        assert_eq!(frame("not json"), WalletFrame::Other);
    }

    #[test]
    fn a_test_s_stream_never_opens_a_connection_for_the_wallet_s_events() {
        let s = BookStream::new("k", 1);
        s.fake_alive.set(Some(true));
        let feed = s.wallet_feed("tok");
        assert_eq!((feed.state.borrow().as_str(), feed.ok(), feed.events.borrow().len()), ("没有推送连接", false, 0));
        let given = WalletFeed::detached("ok");
        *s.fake_feed.borrow_mut() = Some(given.clone());
        assert!(Rc::ptr_eq(&s.wallet_feed("tok"), &given) && given.ok());
    }

    #[test]
    fn pushes() {
        let s = BookStream::new("", 1);
        s.fake_alive.set(Some(true));
        let told = Rc::new(Cell::new(0));
        let seen = told.clone();
        *s.on_change.borrow_mut() = Some(Rc::new(move |_mid: &str| {
            seen.set(seen.get() + 1);
            true
        }));
        s.want(&["7".to_string()].into_iter().collect());
        s.take("7", &json!({"version": 2, "asks": [[0.58, 10]], "bids": [[0.40, 5]], "updateTimestampMs": now_ms() - 5}));
        assert_eq!(told.get(), 1);
        s.take("7", &json!({"version": 1, "asks": [[0.50, 10]]})); // older: dropped
        assert_eq!(s.book("7").unwrap().1[0].0.to_string(), "0.58");
        s.take("7", &json!({"version": 3, "bids": [[0.41, 5]]})); // the asks kept
        let (bids, asks) = s.book("7").unwrap();
        assert_eq!((bids[0].0.to_string(), asks[0].0.to_string()), ("0.41".to_string(), "0.58".to_string()));
        assert_eq!(told.get(), 2);
        s.take("8", &json!({"asks": [[0.5, 1]]})); // not wanted
        assert!(s.held("8").is_none());
        assert!(!s.merge("7", (*bids).clone(), (*asks).clone(), mono(), 0));
        assert_eq!(told.get(), 2);
    }

    #[test]
    fn a_connection_coming_back_never_lets_an_older_book_in() {
        let s = BookStream::new("", 2);
        s.fake_alive.set(Some(true));
        s.want(&["7".to_string()].into_iter().collect());
        s.conns[0].subscribed.borrow_mut().insert("7".into()); // connection 0 serves it
        let now = now_ms();
        s.take("7", &json!({"version": 102, "asks": [[0.60, 10]], "updateTimestampMs": now - 5}));
        s.connected_anew(1); // connection 1 comes back...
        s.take("7", &json!({"version": 101, "asks": [[0.55, 10]], "updateTimestampMs": now - 50})); // ...an older book arrives
        assert_eq!(s.book("7").unwrap().1[0].0.to_string(), "0.6");
        // a book whose counter started over (restarted): the server's own later clock lets it in
        s.take("7", &json!({"version": 3, "asks": [[0.62, 10]], "updateTimestampMs": now + 10}));
        assert_eq!(s.book("7").unwrap().1[0].0.to_string(), "0.62");
        // without a stamp the version alone decides
        s.take("7", &json!({"version": 2, "asks": [[0.50, 10]]}));
        assert_eq!(s.book("7").unwrap().1[0].0.to_string(), "0.62");
        // ...and so it does against a book in hand that stated no time: a stamp on the frame alone says nothing
        s.take("7", &json!({"version": 9, "asks": [[0.63, 10]]}));
        s.take("7", &json!({"version": 8, "asks": [[0.50, 10]], "updateTimestampMs": now + 20}));
        assert_eq!(s.book("7").unwrap().1[0].0.to_string(), "0.63");
    }

    /// A stream of ``connections`` that counts how often the taker is told, market "7" wanted; and a frame of it as Predict
    /// sends them — one version for every book, the book told by its stamp (``at`` ms after a moment a second ago) — offering
    /// ``size`` at 59¢ (0: nothing on offer).
    fn watched(connections: usize) -> (BookStream, Rc<Cell<u32>>, impl Fn(i64, f64) -> Value) {
        let s = BookStream::new("", connections);
        s.fake_alive.set(Some(true));
        let told = Rc::new(Cell::new(0));
        let seen = told.clone();
        *s.on_change.borrow_mut() = Some(Rc::new(move |_mid: &str| {
            seen.set(seen.get() + 1);
            true
        }));
        s.want(&["7".to_string()].into_iter().collect());
        let t0 = now_ms() - 1_000;
        let frame = move |at: i64, size: f64| {
            let asks = if size > 0.0 { json!([[0.59, size]]) } else { json!([]) };
            json!({"version": 1, "updateTimestampMs": t0 + at, "bids": [], "asks": asks})
        };
        (s, told, frame)
    }

    /// What market "7" offers in the book in hand ("": nothing).
    fn offered(s: &BookStream) -> String {
        s.book("7").unwrap().1.first().map(|l| l.1.normalize().to_string()).unwrap_or_default()
    }

    #[test]
    fn a_book_another_connection_brings_late_never_takes_the_newer_one_s_place() {
        // (12-09 06:30, as recorded: the book stamped +240 ms came through one connection 3 ms after another had brought the
        // one stamped +292 ms — and stood in its place for a millisecond; Predict's frames tell the two apart by the stamp only)
        let (s, told, frame) = watched(3);
        let t0 = frame(0, 0.0)["updateTimestampMs"].as_i64().unwrap();
        s.take_from(1, "7", &frame(240, 208.0));
        s.take_from(2, "7", &frame(240, 208.0)); // (the same book through another connection: nothing new)
        s.take_from(2, "7", &frame(292, 100.5));
        assert_eq!((told.get(), offered(&s)), (2, "100.5".to_string()));
        s.take_from(0, "7", &frame(240, 208.0)); // the older book, late: dropped — the taker not told, the book as it was
        assert_eq!((told.get(), offered(&s)), (2, "100.5".to_string()));
        assert_eq!(s.stamp("7").unwrap().0, t0 + 292);
        s.take_from(0, "7", &frame(292, 100.5)); // (that connection's own copy of the newer one)
        // a book older than any remembered, from the connection still behind: dropped as well — and counted for nothing
        s.take_from(1, "7", &frame(-5_000, 1.0));
        assert_eq!((told.get(), offered(&s)), (2, "100.5".to_string()));
        assert_eq!(s.hedge().unwrap().2, 3);
        s.take_from(1, "7", &frame(292, 100.5));
        assert_eq!((told.get(), offered(&s)), (2, "100.5".to_string()));
        // which connection brought each book first, and the four copies — the dropped one among them
        let (firsts, _, copies) = s.hedge().unwrap();
        assert_eq!((firsts, copies), (vec![0, 1, 1], 4));
    }

    #[test]
    fn the_connection_that_brought_the_book_in_hand_is_believed_over_the_clock() {
        let (s, told, frame) = watched(3);
        s.take_from(0, "7", &frame(315, 50.0));
        s.take_from(0, "7", &frame(300, 40.0)); // its own next frame, stamped earlier: its order is the truth
        assert_eq!((told.get(), offered(&s)), (2, "40".to_string()));
        s.take_from(1, "7", &frame(292, 100.5)); // another connection, older than the book in hand (+300): dropped
        assert_eq!((told.get(), offered(&s)), (2, "40".to_string()));
        s.take_from(1, "7", &frame(310, 30.0)); // ...and newer than it: taken — that connection alone has brought it now
        assert_eq!((told.get(), offered(&s)), (3, "30".to_string()));
        s.take_from(0, "7", &frame(305, 45.0));
        assert_eq!((told.get(), offered(&s)), (3, "30".to_string()));
        // the same book stamped later (sent again, or changed and changed back): nothing to tell the taker, but the clock moves
        // on with it — the connections that brought the earlier one are behind
        s.take_from(2, "7", &frame(400, 30.0));
        assert_eq!(told.get(), 3);
        s.take_from(1, "7", &frame(350, 99.0));
        assert_eq!((told.get(), offered(&s)), (3, "30".to_string()));
        s.take_from(1, "7", &frame(400, 30.0)); // (its copy: with the book in hand again, its next frame is believed)
        s.take_from(1, "7", &frame(390, 98.0));
        assert_eq!((told.get(), offered(&s)), (4, "98".to_string()));
    }

    #[test]
    fn a_copy_leaves_the_connections_that_brought_the_book_with_it() {
        let (s, _, frame) = watched(3);
        s.take_from(0, "7", &frame(500, 10.0));
        s.take_from(1, "7", &frame(500, 10.0)); // connection 1's copy: both have brought the book in hand
        // (the same reading again with no time stated, or an earlier one: the book in hand is of the time it was)
        s.take_from(1, "7", &json!({"version": 1, "bids": [], "asks": [[0.59, 10]]}));
        s.take_from(1, "7", &frame(450, 10.0));
        s.take_from(2, "7", &frame(480, 9.0));
        assert_eq!(offered(&s), "10");
        s.take_from(0, "7", &frame(490, 11.0)); // ...so the first one's next frame is believed as before
        assert_eq!(offered(&s), "11");
        s.take_from(1, "7", &frame(480, 12.0)); // (a book connection 1 has not brought: the clock decides for it again)
        assert_eq!(offered(&s), "11");
        // a frame that states no time is never the older by the clock, whichever connection brings it
        s.take_from(2, "7", &json!({"version": 1, "bids": [], "asks": [[0.59, 13]]}));
        assert_eq!(offered(&s), "13");
        // (and nothing is older than a book of no stated time)
        s.take_from(1, "7", &frame(100, 14.0));
        assert_eq!(offered(&s), "14");
    }

    #[test]
    fn a_market_forgotten_starts_over() {
        let (s, _, frame) = watched(2);
        s.take_from(0, "7", &frame(500, 10.0));
        s.take_from(1, "7", &frame(400, 9.0)); // (older than the book in hand: dropped)
        assert_eq!((offered(&s), s.hedge().unwrap()), ("10".to_string(), (vec![1, 0], None, 0)));
        s.forget("7"); // (no connection serves it any more)
        assert!(s.held("7").is_none() && s.stamp("7").is_none());
        s.take_from(1, "7", &frame(400, 9.0)); // nothing is older than no book
        assert_eq!(offered(&s), "9");
        // ...and the books remembered went with it: what connection 0 brought before is no copy now
        s.take_from(1, "7", &frame(500, 10.0));
        assert_eq!((offered(&s), s.hedge().unwrap()), ("10".to_string(), (vec![1, 2], None, 0)));
    }

    #[test]
    fn a_push_older_than_the_book_a_rest_read_brought_is_dropped() {
        let (s, told, frame) = watched(2);
        let t0 = frame(0, 0.0)["updateTimestampMs"].as_i64().unwrap();
        s.take_from(0, "7", &frame(100, 30.0));
        // a read finds a newer book before any push of it: no connection has brought the book in hand
        let asks = predict_levels(&json!([[0.59, 20]]), false);
        assert!(s.merge("7", vec![], asks, mono(), t0 + 450));
        assert_eq!((told.get(), offered(&s)), (2, "20".to_string()));
        s.take_from(0, "7", &frame(300, 25.0)); // the pushes still on an earlier book — the connection that brought +100 too
        assert_eq!((told.get(), offered(&s)), (2, "20".to_string()));
        assert!(s.via_rest("7"));
        s.take_from(0, "7", &frame(450, 20.0)); // the push of that very book: its copy
        assert_eq!((told.get(), offered(&s)), (2, "20".to_string()));
        s.take_from(0, "7", &frame(440, 15.0)); // (and now this connection has brought the book in hand)
        assert_eq!(offered(&s), "15");
        // a read that states no time: nothing is older than its book
        let asks = predict_levels(&json!([[0.59, 12]]), false);
        assert!(s.merge("7", vec![], asks, mono(), 0));
        s.take_from(1, "7", &frame(300, 25.0));
        assert_eq!(offered(&s), "25");
    }

    #[test]
    fn a_connection_that_comes_back_is_behind_again() {
        let (s, _, frame) = watched(2);
        s.take_from(1, "7", &frame(500, 10.0));
        s.take_from(0, "7", &frame(500, 10.0));
        s.connected_anew(1); // connection 1 comes back: the book it starts with, older than the one in hand, is dropped...
        s.take_from(1, "7", &frame(480, 77.0));
        assert_eq!(offered(&s), "10");
        s.take_from(0, "7", &frame(470, 66.0)); // ...while the one that stayed is believed as before
        assert_eq!(offered(&s), "66");
    }

    #[test]
    fn a_book_in_hand_stamped_ahead_of_this_clock_shuts_nothing_out() {
        let (s, _, frame) = watched(2);
        s.take_from(0, "7", &frame(100, 9.0));
        s.take_from(0, "7", &frame(1_000 + 6_000, 5.0)); // a stamp gone wrong: six seconds ahead of this clock
        s.take_from(1, "7", &frame(600, 6.0)); // the other connection's book, earlier than that: taken all the same
        assert_eq!(offered(&s), "6");
        s.take_from(0, "7", &frame(550, 7.0)); // (and from there the clock is believed again)
        assert_eq!(offered(&s), "6");
        // a stamp less than a second ahead of this clock is believed (the two clocks are never quite one)
        s.take_from(0, "7", &frame(1_000 + 700, 4.0));
        s.take_from(1, "7", &frame(700, 8.0));
        assert_eq!(offered(&s), "4");
    }
}

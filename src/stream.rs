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
//!
//! Compression: every connection offers permessage-deflate (crate::ws) — from 2026-12-14 22:00 (Beijing) Predict refuses a
//! handshake that does not (HTTP 400). What each connection agreed to, and a notice Predict puts on a subscription's answer
//! (compression_required), are kept for the status and the self-check.
use crate::predict::{predict_levels, push_cap};
use crate::record::Sight;
use crate::rules::Level;
use crate::sync::Event;
use crate::util::{clean_error, mono, now_ms};
pub use crate::ws::Ws;
use crate::ws::{Msg, REFUSED};
use serde_json::{Value, json};
use std::cell::{Cell, RefCell};
use std::collections::{BTreeSet, HashMap, HashSet, VecDeque};
use std::rc::Rc;
use std::time::Duration;

pub const PREDICT_WS_URL: &str = "wss://ws.predict.fun/ws";
pub const TOPIC: &str = "predictOrderbook/";
pub const HEARTBEAT: &str = "heartbeat";
/// A connection's loop that ended by itself (a panic) is started again at once — the next time not before this long (s).
const AGAIN_S: f64 = 5.0;
/// A handshake Predict refused (no 101) is not tried again for this long at the least (s): retrying soon mends nothing, and
/// Predict asks for no busy retries.
pub const REFUSED_WAIT_S: f64 = 30.0;

/// A connection to Predict's WebSocket: permessage-deflate offered, TCP_NODELAY, 15 s to open.
pub async fn ws_connect(url: &str, headers: &[(String, String)]) -> Result<Ws, String> {
    crate::ws::connect(url, headers, true).await
}

/// What a close from the server says.
pub fn closed_text(code: Option<u16>, words: &str) -> String {
    match code {
        None => "连接结束".into(),
        Some(code) if words.is_empty() => format!("连接结束（服务器关闭：{code}）"),
        Some(code) => format!("连接结束（服务器关闭：{code} {}）", words.chars().take(80).collect::<String>()),
    }
}

/// A notice Predict put on a subscription's answer ({"notice": {"code", "message", "requiredFromMs"}}), in words: "" when
/// there is none.
pub fn notice_text(answer: &Value) -> String {
    let Some(notice) = answer.get("notice").filter(|n| crate::util::truthy(n)) else { return String::new() };
    let Some(n) = notice.as_object() else { return clean_error(crate::util::py_str(notice)) };
    let part = |k: &str| n.get(k).filter(|v| crate::util::truthy(v)).map(crate::util::py_str).unwrap_or_default();
    let mut said: Vec<String> = [part("code"), part("message")].into_iter().filter(|p| !p.is_empty()).collect();
    if let Some(from) = n.get("requiredFromMs").and_then(|v| v.as_i64().or_else(|| v.as_f64().map(|x| x as i64))) {
        said.push(format!("自北京时间 {} 起", crate::util::bj(from, true)));
    }
    clean_error(said.join("："))
}

pub struct Book {
    pub bids: Rc<Vec<Level>>,
    pub asks: Rc<Vec<Level>>,
    /// monotonic time of the push (or the REST read)
    pub at: f64,
}

impl Book {
    /// What tells a book from another of the same stamp (Predict's stamp is to the millisecond: two books may share one).
    pub fn digest(bids: &[Level], asks: &[Level]) -> u64 {
        use std::hash::{Hash, Hasher};
        let mut h = std::collections::hash_map::DefaultHasher::new();
        (bids, asks).hash(&mut h);
        h.finish()
    }
}

/// A book the pushes brought lately: Predict's stamp on it (0: none stated) and its version, when its first copy came
/// (monotonic), and the connections that have brought it (a bit each).
struct Seen {
    stamp: i64,
    version: Option<i64>,
    at: f64,
    bits: u8,
}

/// The books remembered of a market, for timing the connections against each other (clock_arrival); and the books replaced
/// within the stamp of the book in hand (Book::digest), at the most.
const RECENT: usize = 8;
/// A book in hand stamped further ahead of this machine's clock than this is not believed: nothing is dropped as older than
/// it (a stamp gone wrong must never shut the pushes out).
const AHEAD_MS: i64 = 1_000;

pub type OnChange = Rc<dyn Fn(&str) -> bool>;

/// A request of a connection's not answered yet.
struct Asked {
    method: &'static str,
    mid: String,
    /// when (monotonic)
    at: f64,
    /// how many for the same subscription went unanswered before it, one after another
    lost: u32,
}

#[derive(Default)]
pub struct ConnState {
    pub subscribed: RefCell<BTreeSet<String>>,
    /// request id -> what was asked: the requests not answered yet
    pending: RefCell<HashMap<i64, Asked>>,
    request_id: Cell<i64>,
    /// the requests answered on the connection as it is
    answered: Cell<u64>,
    pub connected: Cell<bool>,
    pub connects: Cell<u64>,
    /// books this connection brought first (with more than one connection)
    pub firsts: Cell<u64>,
    /// how much later (ms) this connection brought a book another one had brought first
    pub behind: RefCell<VecDeque<f64>>,
    pub frames: Cell<u64>,
    pub last_frame: Cell<f64>,
    pub error: RefCell<String>,
    /// the compression the connection agreed to when it last opened, in the server's words: None before it ever opened,
    /// "" opened without (Predict refuses such a connection from 2026-12-14 22:00 on)
    pub agreed: RefCell<Option<String>>,
    /// the messages that came compressed on the connection as it is: how many, their bytes as they came and inflated
    pub packed: Cell<crate::ws::Packed>,
    /// a notice Predict put on a subscription's answer (compression_required…), in words; "" none
    pub notice: RefCell<String>,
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
    /// market id -> (the stamp of the book in hand, the books in hand before it that Predict stamped the same — replaced
    /// within that millisecond, their digests): one of these brought again at that stamp, by a connection that has not
    /// brought the book in hand, or by a REST read, is a copy of an older book — dropped as one stamped earlier would be
    replaced: RefCell<HashMap<String, (i64, Vec<u64>)>>,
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
    /// how long after Predict's stamp on it a pushed book was here (ms), and when (monotonic): the last 300 changes
    lags: RefCell<VecDeque<(f64, i64)>>,
    /// a request was answered, on any connection since the start: Predict answers them, so one left unanswered is lost
    answers: Cell<bool>,
    /// ANSWER_S (the tests' shorter)
    answer_s: Cell<f64>,
    pub conns: Vec<ConnState>,
    pub stopping: Event,
    /// the tests' stand-in for a live connection
    #[cfg(test)]
    pub fake_alive: Cell<Option<bool>>,
    /// a busy stretch is on or near (the taker's word, each turn): a connection that is down is tried again within HURRY_S, not
    /// after the whole of its backoff
    pub hurry: Cell<bool>,
    /// the connections' loops that ended by themselves (a panic) and were started again
    pub ended: Cell<u64>,
    /// the tests' stand-in for the wallet's events (wallet_feed)
    #[cfg(test)]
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
    pub const HURRY_S: f64 = 3.0;
    pub const SYNC_S: f64 = 30.0;
    pub const PING_S: f64 = 20.0;
    /// A subscription neither answered nor followed by a book of its market within this long (s) is lost: asked for again — on
    /// a connection that has answered nothing at all, by opening it anew.
    pub const ANSWER_S: f64 = 5.0;
    /// One asked for again and again in vain: twice as long each time, up to this (s) — with a busy stretch on or near, up to
    /// ASK_HURRY_S.
    pub const ASK_MOST_S: f64 = 60.0;
    pub const ASK_HURRY_S: f64 = 10.0;
    /// The clocks told apart (clock_off) on this many pushed books at the least, of the last CLOCK_WITHIN_S seconds.
    pub const CLOCK_FEW: usize = 10;
    pub const CLOCK_WITHIN_S: f64 = 600.0;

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
            replaced: RefCell::new(HashMap::new()),
            changed: RefCell::new(HashSet::new()),
            arrivals: Cell::new(0),
            pushed: Event::new(),
            on_change: RefCell::new(None),
            stamps: RefCell::new(HashMap::new()),
            rest_books: RefCell::new(HashSet::new()),
            lags: RefCell::new(VecDeque::new()),
            answers: Cell::new(false),
            answer_s: Cell::new(Self::ANSWER_S),
            conns: (0..connections.max(1))
                .map(|_| ConnState { backoff: Cell::new(Self::BACKOFF.0), ..Default::default() })
                .collect(),
            stopping: Event::new(),
            #[cfg(test)]
            fake_alive: Cell::new(None),
            hurry: Cell::new(false),
            ended: Cell::new(0),
            #[cfg(test)]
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
        #[cfg(test)]
        if let Some(v) = self.fake_alive.get() {
            return v;
        }
        self.conns.iter().any(ConnState::alive)
    }

    pub fn connected(&self) -> bool {
        #[cfg(test)]
        if let Some(v) = self.fake_alive.get() {
            return v;
        }
        self.conns.iter().any(|c| c.connected.get())
    }

    /// The pushes' own delays, the last 300 changes (ms).
    pub fn lags_ms(&self) -> Vec<f64> {
        self.lags.borrow().iter().map(|(_, ms)| *ms as f64).collect()
    }

    /// How far this machine's clock is ahead of Predict's (ms; under zero: behind), as the books pushed in the last
    /// CLOCK_WITHIN_S seconds tell: Predict stamps each as it changes and it is here some tens of milliseconds later, so the
    /// middle one's delay is the clocks' difference and that little more. None on fewer than CLOCK_FEW of them. (Every push
    /// late reads the same as a clock ahead.)
    pub fn clock_off(&self) -> Option<i64> {
        let from = mono() - Self::CLOCK_WITHIN_S;
        let mut late: Vec<f64> = self.lags.borrow().iter().filter(|(at, _)| *at >= from).map(|(_, ms)| *ms as f64).collect();
        if late.len() < Self::CLOCK_FEW {
            return None;
        }
        crate::util::median(&mut late).map(|m| m as i64)
    }

    #[cfg(test)]
    pub fn push_lag(&self, at: f64, ms: i64) {
        self.lags.borrow_mut().push_back((at, ms));
    }

    pub fn error(&self) -> String {
        self.conns.iter().map(|c| c.error.borrow().clone()).find(|e| !e.is_empty()).unwrap_or_default()
    }

    pub fn connects(&self) -> u64 {
        self.conns.iter().map(|c| c.connects.get()).sum()
    }

    /// What is amiss with the connections' compression, in words: a connection that opened without it, a notice Predict put
    /// on a subscription's answer. None: nothing (every connection that opened agreed to it, or none has opened yet).
    pub fn compression_trouble(&self) -> Option<String> {
        let notice = self.conns.iter().map(|c| c.notice.borrow().clone()).find(|n| !n.is_empty());
        let plain = self.conns.iter().filter(|c| c.agreed.borrow().as_deref() == Some("")).count();
        let mut said = vec![];
        if plain > 0 {
            said.push(format!(
                "{plain} 条推送连接没有压缩（permessage-deflate）：Predict 从 12-14 22:00（北京时间）起拒绝这样的连接"
            ));
        }
        if let Some(n) = notice {
            said.push(format!("Predict 的提醒：{n}"));
        }
        if said.is_empty() { None } else { Some(said.join("；")) }
    }

    /// The compression of the connections that have opened: (how many agreed to it, how many opened, bytes as they came,
    /// bytes inflated).
    pub fn compression(&self) -> (usize, usize, u64, u64) {
        let opened = self.conns.iter().filter(|c| c.agreed.borrow().is_some()).count();
        let agreed = self.conns.iter().filter(|c| c.agreed.borrow().as_deref().is_some_and(|a| !a.is_empty())).count();
        let wire = self.conns.iter().map(|c| c.packed.get().wire).sum();
        let inflated = self.conns.iter().map(|c| c.packed.get().inflated).sum();
        (agreed, opened, wire, inflated)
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
        if !self.wanted.borrow().contains(mid) {
            // (let go while the read was out: not held, as a push of it is not — nothing would take it away again)
            return false;
        }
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
            // a read Predict answered from a book older than the one in hand — stamped earlier, or one replaced within its
            // stamp —: dropped, as a push of it would be (it came after the push that brought the newer one). The same book
            // as in hand, whatever its stamp: kept fresh by it, as ever
            if !same && self.older(mid, stamp, seen, false, || Book::digest(&bids, &asks)) {
                drop(books);
                if let Some(recorder) = self.recorder.borrow().clone() {
                    recorder.seen(mid, &sight, true);
                }
                return false;
            }
            let had = old.is_some();
            if !same {
                self.replacing(mid, old, stamp);
            }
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

    /// take_from(), the tests' connection the first.
    #[cfg(test)]
    pub fn take(&self, mid: &str, data: &Value) {
        self.take_from(0, mid, data);
    }

    /// A pushed book as connection ``n`` brought it: kept (one older than the book in hand dropped, a side left out keeps its
    /// own), the taker told when it changed.
    pub fn take_from(&self, n: usize, mid: &str, data: &Value) {
        if !self.wanted.borrow().contains(mid) || !data.is_object() {
            return;
        }
        // when this frame came, and what it says of itself — Predict's own time of the book (0: none stated, or one no
        // clock could have given), its version: read once, for the book's keeping and for the recording
        let wall = now_ms();
        let stated = data.get("updateTimestampMs").and_then(Value::as_f64).unwrap_or(0.0);
        let stamp = if stated > 0.0 && stated <= (wall + 60_000) as f64 { stated as i64 } else { 0 };
        if stamp == 0 && stated > 0.0 && stated <= (wall + 86_400_000) as f64 {
            // (no stamp to order books by, but it tells of a clock here that is minutes behind: clock_off)
            push_cap(&mut self.lags.borrow_mut(), (mono(), wall - stated as i64), 300);
        }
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
        let (bids, asks, same) = {
            let books = self.books.borrow();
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
            (bids, asks, same)
        };
        let by_clock = there & bit == 0 && self.older(mid, stamp, wall, same, || Book::digest(&bids, &asks));
        // the book in hand again, but it was in hand earlier within its stamp too (back to what it was within a millisecond):
        // which of the two this connection brings cannot be told — it is not counted among those that brought the book in
        // hand (what it brings next is judged by the clock)
        let twice = same && stamp > 0 && stamp == in_hand && self.replaced_within(mid, stamp, || Book::digest(&bids, &asks));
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
            let had = old.is_some();
            if !same {
                self.replacing(mid, old, stamp);
            }
            books.insert(mid.to_string(), Book { bids, asks, at: mono() });
            {
                // (the book in hand as this frame leaves it: another book — it reads otherwise, or Predict stamped it later —
                // that this connection alone has brought so far; or the same one, brought by this connection too)
                let hand = if !same || stamp > in_hand {
                    (stamp, bit)
                } else if twice {
                    (in_hand, there)
                } else {
                    (in_hand, there | bit)
                };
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
                    push_cap(&mut self.lags.borrow_mut(), (mono(), wall - stamp), 300);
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

    /// A book Predict stamped ``stamp`` (0: none stated), brought at ``wall``: older than the book in hand by Predict's clock
    /// — stamped earlier; or within its stamp, another (not ``same`` as it) and one of those it replaced (``digest``: the
    /// book's). Never against a book in hand whose stamp cannot be right (AHEAD_MS).
    fn older(&self, mid: &str, stamp: i64, wall: i64, same: bool, digest: impl Fn() -> u64) -> bool {
        let (in_hand, _) = self.here.borrow().get(mid).copied().unwrap_or((0, 0));
        if stamp <= 0 || stamp > in_hand || in_hand > wall + AHEAD_MS {
            return false;
        }
        stamp < in_hand || (!same && self.replaced_within(mid, stamp, digest))
    }

    /// Whether a book of ``digest`` was in hand within ``stamp`` and replaced since. (The digest worked out only when a book
    /// was: the other connections' copies of the book in hand — two of every three frames — pass with a look-up.)
    fn replaced_within(&self, mid: &str, stamp: i64, digest: impl Fn() -> u64) -> bool {
        self.replaced.borrow().get(mid).is_some_and(|(at, gone)| *at == stamp && gone.contains(&digest()))
    }

    /// The book in hand (``old``) about to be replaced by another Predict stamped ``stamp``: remembered when the two share
    /// their stamp (a copy of it brought later is older); a book of another stamp starts the list afresh.
    fn replacing(&self, mid: &str, old: Option<&Book>, stamp: i64) {
        let in_hand = self.here.borrow().get(mid).map(|h| h.0).unwrap_or(0);
        let mut replaced = self.replaced.borrow_mut();
        match old {
            Some(o) if stamp > 0 && stamp == in_hand => {
                let d = Book::digest(&o.bids, &o.asks);
                let entry = replaced.entry(mid.to_string()).or_insert_with(|| (stamp, vec![]));
                if entry.0 != stamp {
                    *entry = (stamp, vec![]);
                }
                if !entry.1.contains(&d) {
                    entry.1.push(d);
                    if entry.1.len() > RECENT {
                        entry.1.remove(0);
                    }
                }
            }
            _ => {
                replaced.remove(mid);
            }
        }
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
            self.replaced.borrow_mut().remove(mid);
            self.rest_books.borrow_mut().remove(mid);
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
        #[cfg(test)]
        if let Some(feed) = self.fake_feed.borrow().clone() {
            return feed;
        }
        #[cfg(test)]
        if self.fake_alive.get().is_some() {
            return WalletFeed::detached("没有推送连接");
        }
        WalletFeed::open(&self.url, self.headers(), jwt)
    }

    pub fn stop(&self) {
        self.stopping.set();
    }

    pub async fn run(self: Rc<Self>) {
        let start = |n: usize| tokio::task::spawn_local(Self::conn_loop(self.clone(), n));
        // (each connection's loop, and when it was last started again)
        let mut tasks: Vec<_> = (0..self.conns.len()).map(|n| (start(n), f64::NEG_INFINITY)).collect();
        while !self.stopping.wait_for(1.0).await {
            for (n, (task, again)) in tasks.iter_mut().enumerate() {
                if task.is_finished() && mono() - *again >= AGAIN_S && !self.stopping.is_set() {
                    // (no loop ends while the service runs: this one panicked — its markets are nobody's until it is back)
                    *again = mono();
                    self.ended.set(self.ended.get() + 1);
                    self.dropped(n);
                    *task = start(n);
                }
            }
        }
        for (t, _) in tasks {
            t.abort();
        }
    }

    /// Connection ``n`` is gone: its markets forgotten, unless another one serves them.
    fn dropped(&self, n: usize) {
        let c = &self.conns[n];
        c.connected.set(false);
        let gone: Vec<String> = std::mem::take(&mut *c.subscribed.borrow_mut()).into_iter().collect();
        for mid in gone {
            self.forget(&mid);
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
                    let refused = error.starts_with(REFUSED);
                    if refused {
                        // (refused: no retry mends it soon — and Predict asks for none)
                        crate::warn!("Predict 推送连接 {n} 握手被拒：{}", c.error.borrow());
                        c.backoff.set(c.backoff.get().max(REFUSED_WAIT_S));
                    }
                    self.pause(c.backoff.get(), if refused { REFUSED_WAIT_S } else { Self::HURRY_S }).await;
                    c.backoff.set((c.backoff.get() * 2.0).min(Self::BACKOFF.1));
                    continue;
                }
            };
            let since = mono();
            if ws.agreed.is_empty() && c.agreed.borrow().as_deref() != Some("") {
                crate::warn!("Predict 推送连接 {n} 没有协商到压缩：Predict 从 12-14 22:00（北京时间）起拒绝这样的连接");
            }
            *c.agreed.borrow_mut() = Some(ws.agreed.clone());
            c.packed.set(crate::ws::Packed::default());
            self.connected_anew(n);
            let why = self.session(n, ws).await;
            self.dropped(n);
            if self.stopping.is_set() {
                return;
            }
            *c.error.borrow_mut() = if why.is_empty() { "连接结束".into() } else { why };
            crate::warn!("Predict 推送连接 {n} 断开：{}", c.error.borrow());
            c.backoff.set(if mono() - since >= 60.0 { Self::BACKOFF.0 } else { (c.backoff.get() * 2.0).min(Self::BACKOFF.1) });
            self.pause(c.backoff.get(), Self::HURRY_S).await;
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
        c.answered.set(0);
        let bit = 1u8 << n.min(7);
        for hand in self.here.borrow_mut().values_mut() {
            hand.1 &= !bit;
        }
    }

    /// The wait before a connection is tried again: ``seconds`` — with a busy stretch on or near (hurry), ``least`` of them.
    async fn pause(&self, seconds: f64, least: f64) {
        let began = mono();
        loop {
            let left = began + if self.hurry.get() { seconds.min(least) } else { seconds } - mono();
            if left <= 0.0 || self.stopping.wait_for(left.min(1.0)).await {
                return;
            }
        }
    }

    async fn sync(&self, n: usize, ws: &mut Ws) -> Result<(), String> {
        let c = &self.conns[n];
        c.wake.clear();
        let wanted = self.wanted.borrow().clone();
        let add: Vec<String> = wanted.difference(&c.subscribed.borrow()).cloned().collect();
        for mid in add {
            self.request(n, ws, "subscribe", &mid, 0).await?;
            c.subscribed.borrow_mut().insert(mid);
        }
        let drop: Vec<String> = c.subscribed.borrow().difference(&wanted).cloned().collect();
        for mid in drop {
            c.pending.borrow_mut().retain(|_, p| p.mid != mid); // (a subscription still unanswered: not to be asked for again)
            self.request(n, ws, "unsubscribe", &mid, 0).await?;
            c.subscribed.borrow_mut().remove(&mid);
            self.forget(&mid);
        }
        Ok(())
    }

    /// Connection ``n``'s subscription that has waited longest for its answer: when it is given up (monotonic) and its request's
    /// id; None while none waits — or Predict has answered no request yet, on any connection.
    fn unanswered(&self, n: usize) -> Option<(f64, i64)> {
        let pending = self.conns[n].pending.borrow();
        if pending.is_empty() || !self.answers.get() {
            return None;
        }
        let most = if self.hurry.get() { Self::ASK_HURRY_S } else { Self::ASK_MOST_S };
        let due = |p: &Asked| p.at + (self.answer_s.get() * f64::from(1u32 << p.lost.min(8))).min(most.max(self.answer_s.get()));
        pending.iter().filter(|(_, p)| p.method == "subscribe").map(|(id, p)| (due(p), *id)).min_by(|a, b| a.0.total_cmp(&b.0))
    }

    /// The subscription of request ``id`` lost (unanswered): Err on a connection that has answered nothing — it is deaf, and
    /// serves no market: opened anew —; else asked for again, taken off first in case it does stand (a second one of a
    /// market may be refused), its answer given twice as long each time (at most ASK_MOST_S). The other markets of the
    /// connection are not disturbed.
    async fn ask_again(&self, n: usize, ws: &mut Ws, id: i64) -> Result<(), String> {
        let c = &self.conns[n];
        let Some(Asked { mid, lost, at, .. }) = c.pending.borrow_mut().remove(&id) else { return Ok(()) };
        if c.answered.get() == 0 {
            return Err(format!("订阅 {} 秒没有应答", crate::util::g(self.answer_s.get())));
        }
        crate::warn!("Predict 推送连接 {n}：市场 {mid} 的订阅 {:.0} 秒没有应答，重新订阅（第 {} 次）", mono() - at, lost + 1);
        c.pending.borrow_mut().retain(|_, p| p.mid != mid); // (its earlier requests' answers: nothing to wait for any more)
        self.request(n, ws, "unsubscribe", &mid, 0).await?;
        self.request(n, ws, "subscribe", &mid, lost + 1).await
    }

    /// ``lost``: how many requests for the same subscription, one after another, went unanswered before this one.
    async fn request(&self, n: usize, ws: &mut Ws, method: &'static str, mid: &str, lost: u32) -> Result<(), String> {
        let c = &self.conns[n];
        let id = c.request_id.get() + 1;
        c.request_id.set(id);
        c.pending.borrow_mut().insert(id, Asked { method, mid: mid.to_string(), at: mono(), lost });
        let text = json!({"method": method, "requestId": id, "params": [format!("{TOPIC}{mid}")]}).to_string();
        ws.send_text(&text).await.map_err(|e| clean_error(&e))
    }

    async fn session(&self, n: usize, mut ws: Ws) -> String {
        let c = &self.conns[n];
        let mut last_sync = mono();
        let mut ping_at = mono() + Self::PING_S;
        let mut pong_due: Option<f64> = None;
        let mut last_message = mono();
        if let Err(e) = self.sync(n, &mut ws).await {
            return e;
        }
        enum Got {
            Frame(Option<Result<Msg, String>>),
            Wake,
            Stop,
            Tick,
        }
        let why = loop {
            if self.stopping.is_set() {
                break String::new();
            }
            let now = mono();
            let mut answer = f64::INFINITY;
            if let Some((due, id)) = self.unanswered(n) {
                if now >= due {
                    if let Err(e) = self.ask_again(n, &mut ws, id).await {
                        break e;
                    }
                    continue;
                }
                answer = due - now;
            }
            let silent = last_message + Self::SILENT_S - now;
            let next_sync = last_sync + Self::SYNC_S - now;
            let next_ping = pong_due.unwrap_or(ping_at) - now;
            let wait = silent.min(next_sync).min(next_ping).min(answer).max(0.0);
            // (the read may be given up when another branch wins: nothing read is lost — crate::ws)
            let got = tokio::select! {
                frame = ws.recv() => Got::Frame(frame),
                _ = c.wake.wait() => Got::Wake,
                _ = self.stopping.wait() => Got::Stop,
                _ = tokio::time::sleep(Duration::from_secs_f64(wait)) => Got::Tick,
            };
            match got {
                Got::Frame(None) => break "连接结束".to_string(),
                Got::Frame(Some(Err(e))) => break clean_error(&e),
                Got::Frame(Some(Ok(Msg::Text(text)))) => {
                    // (a data frame alone vouches for the books in hand: a pong says the line is up, not that the server
                    // still pushes — Python's recv() sees data frames only)
                    c.frames.set(c.frames.get() + 1);
                    c.last_frame.set(mono());
                    last_message = mono();
                    c.packed.set(ws.packed);
                    if let Err(e) = self.handle(n, &mut ws, &text).await {
                        break e;
                    }
                }
                Got::Frame(Some(Ok(Msg::Binary(bytes)))) => {
                    c.frames.set(c.frames.get() + 1);
                    c.last_frame.set(mono());
                    last_message = mono();
                    c.packed.set(ws.packed);
                    if let Ok(text) = std::str::from_utf8(&bytes) {
                        if let Err(e) = self.handle(n, &mut ws, text).await {
                            break e;
                        }
                    }
                }
                Got::Frame(Some(Ok(Msg::Pong(_)))) => pong_due = None,
                Got::Frame(Some(Ok(Msg::Ping(_)))) => {}
                Got::Frame(Some(Ok(Msg::Close(code, words)))) => break closed_text(code, &words),
                Got::Wake => {
                    if let Err(e) = self.sync(n, &mut ws).await {
                        break e;
                    }
                    last_sync = mono();
                }
                Got::Stop => break String::new(),
                Got::Tick => {
                    let now = mono();
                    if now - last_message >= Self::SILENT_S {
                        break format!("{:.0} 秒没有收到任何帧", Self::SILENT_S);
                    }
                    if let Some(due) = pong_due {
                        if now >= due {
                            break "keepalive ping timeout".to_string();
                        }
                    } else if now >= ping_at {
                        if let Err(e) = ws.ping().await {
                            break clean_error(&e);
                        }
                        pong_due = Some(now + Self::PING_S);
                        ping_at = now + Self::PING_S;
                    }
                    if now - last_sync >= Self::SYNC_S {
                        if let Err(e) = self.sync(n, &mut ws).await {
                            break e;
                        }
                        last_sync = mono();
                    }
                }
            }
        };
        let _ = tokio::time::timeout(Duration::from_secs(1), ws.close()).await;
        why
    }

    async fn handle(&self, n: usize, ws: &mut Ws, raw: &str) -> Result<(), String> {
        let Ok(msg) = serde_json::from_str::<Value>(raw) else { return Ok(()) };
        let Some(obj) = msg.as_object() else { return Ok(()) };
        let c = &self.conns[n];
        match obj.get("type").and_then(Value::as_str) {
            Some("M") => {
                let topic = obj.get("topic").and_then(Value::as_str).unwrap_or("");
                if let Some(mid) = topic.strip_prefix(TOPIC) {
                    let subscribed = c.subscribed.borrow().contains(mid);
                    if !c.pending.borrow().is_empty() {
                        // (its books come: the subscription stands, whatever became of its answer)
                        c.pending.borrow_mut().retain(|_, p| p.method != "subscribe" || p.mid != mid);
                    }
                    if subscribed {
                        self.take_from(n, mid, obj.get("data").unwrap_or(&Value::Null));
                    }
                } else if topic == HEARTBEAT {
                    let echo =
                        json!({"method": "heartbeat", "data": obj.get("data").cloned().unwrap_or(Value::Null)}).to_string();
                    ws.send_text(&echo).await.map_err(|e| clean_error(&e))?;
                }
            }
            Some("R") => {
                let notice = notice_text(&msg);
                if !notice.is_empty() && *c.notice.borrow() != notice {
                    crate::warn!("Predict 推送连接 {n} 收到提醒：{notice}");
                    *c.notice.borrow_mut() = notice;
                }
                let id = obj.get("requestId").and_then(|v| v.as_i64().or_else(|| v.as_str().and_then(|s| s.parse().ok())));
                if let Some(id) = id {
                    self.answers.set(true);
                    c.answered.set(c.answered.get() + 1);
                    let found = c.pending.borrow_mut().remove(&id);
                    if let Some(Asked { method, mid, .. }) = found {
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
        WalletFeed::open_within(url, headers, jwt, WALLET_LIMITS)
    }

    /// open, the connection's time limits as given (s: the subscription's answer, a frame, a ping's answer).
    pub fn open_within(url: &str, headers: Vec<(String, String)>, jwt: &str, limits: [f64; 3]) -> Rc<WalletFeed> {
        let feed = WalletFeed::detached("");
        let task = tokio::task::spawn_local(WalletFeed::session(feed.clone(), url.to_string(), headers, jwt.to_string(), limits));
        *feed.task.borrow_mut() = Some(task);
        feed
    }

    pub fn ok(&self) -> bool {
        *self.state.borrow() == "ok" && !self.ended()
    }

    /// Its session is over without a word of why (it panicked: every other end says so in ``state``): "ok" would be believed
    /// for good — every pre-sent order's fate waited for —, "still opening" waited on for good.
    pub fn ended(&self) -> bool {
        self.task.borrow().as_ref().is_some_and(|task| task.is_finished()) && ["", "ok"].contains(&self.state.borrow().as_str())
    }

    /// Why there are no events ("" while it opens, "ok" subscribed), for the operator.
    pub fn why(&self) -> String {
        if self.ended() { "连接意外结束了".into() } else { self.state.borrow().clone() }
    }

    /// A feed whose session is over, ``state`` as it left it (a test's).
    #[cfg(test)]
    pub async fn over(state: &str) -> Rc<WalletFeed> {
        let feed = WalletFeed::detached(state);
        let task = tokio::task::spawn_local(async {});
        while !task.is_finished() {
            tokio::task::yield_now().await;
        }
        *feed.task.borrow_mut() = Some(task);
        feed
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

    async fn session(feed: Rc<WalletFeed>, url: String, headers: Vec<(String, String)>, jwt: String, limits: [f64; 3]) {
        let [answer_s, silent_s, ping_s] = limits;
        // (whatever is said of this connection goes to the operator: the token is never in it — taken out before the words
        // are cut short, so no part of it is left either)
        let hide = |text: &str| clean_error(&if jwt.is_empty() { text.to_string() } else { text.replace(&jwt, "…") });
        let mut ws = match ws_connect(&url, &headers).await {
            Ok(ws) => ws,
            Err(error) => {
                *feed.state.borrow_mut() = format!("没连上：{}", hide(&error));
                return;
            }
        };
        let topic = format!("{WALLET_TOPIC}{jwt}");
        let ask = json!({"method": "subscribe", "requestId": 1, "params": [topic]}).to_string();
        let mut why = match ws.send_text(&ask).await {
            Ok(()) => String::new(),
            Err(e) => format!("订阅没发出去：{}", hide(&e)),
        };
        // a subscription unanswered, a line gone quiet (Predict's heartbeat comes every 15 s), a ping unanswered: the feed
        // says so — never "still opening" for good, never "ok" over a dead line
        let asked = mono();
        let mut last_message = mono();
        let mut ping_at = mono() + ping_s;
        let mut pong_due: Option<f64> = None;
        while why.is_empty() {
            let now = mono();
            let mut wait = (last_message + silent_s - now).min(pong_due.unwrap_or(ping_at) - now);
            if feed.state.borrow().is_empty() {
                wait = wait.min(asked + answer_s - now);
            }
            let got = tokio::time::timeout(Duration::from_secs_f64(wait.max(0.0)), ws.recv()).await;
            let text = match got {
                Ok(Some(Ok(Msg::Text(text)))) => text,
                Ok(Some(Ok(Msg::Binary(bytes)))) => String::from_utf8_lossy(&bytes).into_owned(),
                Ok(Some(Ok(Msg::Pong(_)))) => {
                    pong_due = None;
                    continue;
                }
                Ok(Some(Ok(Msg::Ping(_)))) => continue,
                Ok(Some(Ok(Msg::Close(..)))) | Ok(None) => break,
                Ok(Some(Err(e))) => {
                    why = format!("连接断了：{}", hide(&e));
                    break;
                }
                Err(_) => {
                    let now = mono();
                    if feed.state.borrow().is_empty() && now - asked >= answer_s {
                        why = format!("订阅 {} 秒没有应答", crate::util::g(answer_s));
                    } else if now - last_message >= silent_s {
                        why = format!("{} 秒没有收到任何帧", crate::util::g(silent_s));
                    } else if pong_due.is_some_and(|due| now >= due) {
                        why = "keepalive ping timeout".into();
                    } else if pong_due.is_none() && now >= ping_at {
                        if let Err(e) = ws.ping().await {
                            why = format!("连接断了：{}", hide(&e));
                        }
                        pong_due = Some(now + ping_s);
                        ping_at = now + ping_s;
                    }
                    continue;
                }
            };
            last_message = mono();
            match wallet_frame(&text, &topic) {
                WalletFrame::Subscribed => *feed.state.borrow_mut() = "ok".into(),
                WalletFrame::Refused(said) => why = format!("订阅被拒绝：{}", hide(&said)),
                WalletFrame::Heartbeat(echo) => {
                    if let Err(e) = ws.send_text(&echo).await {
                        why = format!("连接断了：{}", hide(&e));
                    }
                }
                WalletFrame::Event(data) => feed.events.borrow_mut().push((now_ms(), data)),
                WalletFrame::Other => {}
            }
        }
        *feed.state.borrow_mut() = if why.is_empty() { "连接断了".into() } else { why };
        let _ = tokio::time::timeout(Duration::from_secs(1), ws.close()).await;
    }
}

/// The wallet events' connection: its subscription answered within 10 s, some frame within 45 s (Predict's heartbeat comes
/// every 15 s), a ping every 20 s answered within as long.
pub const WALLET_LIMITS: [f64; 3] = [10.0, 45.0, 20.0];

#[cfg(test)]
mod tests {
    use super::*;

    async fn stand_in(answer: String, notice: Value) -> (u16, Rc<RefCell<Vec<String>>>) {
        stand_in_ending(answer, notice, 0).await
    }

    /// A stand-in for Predict's WebSocket: each handshake answered ``answer`` (ACCEPT made right in it) — a refusal ends
    /// there —, the subscription answered with ``notice`` on it (none when null), one book pushed: compressed when the
    /// answer agreed to it. The first ``ends`` connections end right after it. What each handshake offered is kept.
    async fn stand_in_ending(answer: String, notice: Value, ends: usize) -> (u16, Rc<RefCell<Vec<String>>>) {
        use crate::ws::tests::{Deflater, frame, read_request, written};
        use tokio::io::{AsyncReadExt, AsyncWriteExt};
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let port = listener.local_addr().unwrap().port();
        let offered = Rc::new(RefCell::new(vec![]));
        let kept = offered.clone();
        tokio::task::spawn_local(async move {
            while let Ok((mut tcp, _)) = listener.accept().await {
                let asked = read_request(&mut tcp).await;
                let said = |name: &str| asked.lines().find_map(|l| l.strip_prefix(name)).unwrap_or("").to_string();
                kept.borrow_mut().push(said("Sec-WebSocket-Extensions: "));
                let head = answer.replace("ACCEPT", &crate::ws::accept_of(&said("Sec-WebSocket-Key: ")));
                tcp.write_all(head.as_bytes()).await.unwrap();
                if !head.starts_with("HTTP/1.1 101") {
                    continue;
                }
                let packed = head.contains("permessage-deflate");
                let mut d = Deflater::new();
                let ask: Value = serde_json::from_slice(&written(&mut tcp, 1).await[0].2).unwrap();
                let mut reply = json!({"type": "R", "requestId": ask["requestId"], "success": true});
                if !notice.is_null() {
                    reply["notice"] = notice.clone();
                }
                let book = json!({"type": "M", "topic": ask["params"][0], "data": {"version": 1, "updateTimestampMs": now_ms(),
                                  "asks": [[0.55, 10]], "bids": [[0.45, 5]]}});
                for m in [reply, book] {
                    let text = m.to_string();
                    let f = if packed {
                        frame(true, true, 0x1, &d.pack(text.as_bytes()))
                    } else {
                        frame(true, false, 0x1, text.as_bytes())
                    };
                    tcp.write_all(&f).await.unwrap();
                }
                if kept.borrow().len() <= ends {
                    continue;
                }
                // (held open until the stream lets go)
                let mut rest = [0u8; 1024];
                while matches!(tcp.read(&mut rest).await, Ok(n) if n > 0) {}
            }
        });
        (port, offered)
    }

    const SWITCHING: &str = "HTTP/1.1 101 Switching Protocols\r\nUpgrade: websocket\r\nConnection: Upgrade\r\n\
                             Sec-WebSocket-Accept: ACCEPT\r\nSec-WebSocket-Extensions: permessage-deflate\r\n\r\n";

    async fn within(seconds: f64, done: impl Fn() -> bool) -> bool {
        let began = mono();
        while !done() && mono() - began < seconds {
            crate::sync::sleep(0.005).await;
        }
        done()
    }

    /// A connection that ends is opened again and asks for its markets again — after minutes of failures too, within HURRY_S of
    /// a busy stretch coming near.
    #[test]
    fn a_connection_that_ends_is_opened_again_soon_with_a_busy_stretch_near() {
        crate::tests::run(async {
            let (port, offered) = stand_in_ending(SWITCHING.into(), Value::Null, 1).await;
            let s = Rc::new(BookStream::with_url("k", 1, &format!("ws://127.0.0.1:{port}/ws")));
            s.want(&BTreeSet::from(["m1".to_string()]));
            s.conns[0].backoff.set(60.0); // (as after many failures in a row)
            let task = tokio::task::spawn_local(s.clone().run());
            assert!(within(2.0, || s.conns[0].error.borrow().as_str() != "").await);
            assert!(!s.connected() && !s.books.borrow().contains_key("m1"), "a book nobody serves any more is forgotten");
            crate::sync::sleep(0.3).await;
            assert_eq!(offered.borrow().len(), 1, "minutes to wait, nothing near");
            let began = mono();
            s.hurry.set(true);
            assert!(within(6.0, || s.books.borrow().contains_key("m1")).await);
            let took = mono() - began;
            assert!(took < BookStream::HURRY_S + 1.0, "{took}");
            assert_eq!((offered.borrow().len(), s.conns[0].connects.get(), s.ended.get()), (2, 2, 0));
            s.stop();
            task.await.unwrap();
        });
    }

    /// A subscription Predict never answers, no book of its market coming: on a connection that answers others it is asked for
    /// again — taken off first —, the connection and its other markets undisturbed; on one that has answered nothing the
    /// connection is opened anew. While Predict has answered nothing at all since the start, nothing is made of it.
    #[test]
    fn a_subscription_left_unanswered_is_asked_for_again_or_the_connection_opened_anew() {
        use crate::ws::tests::{frame, read_request, written};
        use tokio::io::AsyncWriteExt;
        // (a server that hears each request — (connection, method, market) — and answers with a book those ``answers`` says; a
        // market named "mute…" gets its book with no answer)
        async fn serve(answers: impl Fn(usize, usize, &str) -> bool + 'static) -> (u16, Rc<RefCell<Vec<(usize, String, String)>>>) {
            let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
            let port = listener.local_addr().unwrap().port();
            let heard = Rc::new(RefCell::new(vec![]));
            let (kept, answers) = (heard.clone(), Rc::new(answers));
            tokio::task::spawn_local(async move {
                let mut conn = 0;
                while let Ok((mut tcp, _)) = listener.accept().await {
                    conn += 1;
                    let (n, kept, answers) = (conn, kept.clone(), answers.clone());
                    tokio::task::spawn_local(async move {
                        let asked = read_request(&mut tcp).await;
                        let key = asked.lines().find_map(|l| l.strip_prefix("Sec-WebSocket-Key: ")).unwrap_or("").to_string();
                        let head = format!(
                            "HTTP/1.1 101 Switching Protocols\r\nUpgrade: websocket\r\nConnection: Upgrade\r\nSec-WebSocket-Accept: {}\r\n\r\n",
                            crate::ws::accept_of(&key)
                        );
                        tcp.write_all(head.as_bytes()).await.unwrap();
                        loop {
                            let frames = written(&mut tcp, 1).await;
                            if frames.is_empty() {
                                return;
                            }
                            for (_, op, data) in frames {
                                let Ok(ask) = serde_json::from_slice::<Value>(&data) else { continue };
                                if op != 0x1 {
                                    continue;
                                }
                                let topic = ask["params"][0].as_str().unwrap().to_string();
                                let mid = topic.strip_prefix(TOPIC).unwrap().to_string();
                                let method = ask["method"].as_str().unwrap().to_string();
                                kept.borrow_mut().push((n, method.clone(), mid.clone()));
                                let times = kept.borrow().iter().filter(|h| **h == (n, method.clone(), mid.clone())).count();
                                if !answers(n, times, &mid) {
                                    continue;
                                }
                                let reply = json!({"type": "R", "requestId": ask["requestId"], "success": true}).to_string();
                                if !mid.starts_with("mute") {
                                    tcp.write_all(&frame(true, false, 0x1, reply.as_bytes())).await.unwrap();
                                }
                                if method == "subscribe" {
                                    let book = json!({"type": "M", "topic": topic, "data": {"version": 1, "updateTimestampMs": now_ms(),
                                                      "asks": [[0.55, 10]], "bids": [[0.45, 5]]}});
                                    tcp.write_all(&frame(true, false, 0x1, book.to_string().as_bytes())).await.unwrap();
                                }
                            }
                        }
                    });
                }
            });
            (port, heard)
        }
        let watch = |port: u16| {
            let s = Rc::new(BookStream::with_url("k", 1, &format!("ws://127.0.0.1:{port}/ws")));
            s.answer_s.set(0.2);
            s.hurry.set(true);
            s.want(&BTreeSet::from(["m1".to_string(), "m2".to_string()]));
            let task = tokio::task::spawn_local(s.clone().run());
            (s, task)
        };
        let row = |n: usize, method: &str, mid: &str| (n, method.to_string(), mid.to_string());
        crate::tests::run(async {
            // m2's first request goes unanswered, m1's is answered
            let (port, heard) = serve(|_, times, mid| mid == "m1" || times > 1).await;
            let (s, task) = watch(port);
            let both = || s.books.borrow().len() == 2;
            assert!(within(3.0, both).await, "{:?}", heard.borrow());
            let asked = heard.borrow().clone();
            assert_eq!(asked, [row(1, "subscribe", "m1"), row(1, "subscribe", "m2"), row(1, "unsubscribe", "m2"), row(1, "subscribe", "m2")]);
            assert_eq!((s.conns[0].connects.get(), s.conns[0].error.borrow().as_str()), (1, ""));
            // nothing left waiting: not asked again
            crate::sync::sleep(0.5).await;
            assert_eq!(heard.borrow().len(), 4);
            s.stop();
            task.await.unwrap();
            // the first connection answers nothing — Predict has answered before: opened anew at once
            let (port, heard) = serve(|conn, _, _| conn > 1).await;
            let (s, task) = watch(port);
            s.answers.set(true);
            let began = mono();
            assert!(within(BookStream::HURRY_S + 2.0, || s.books.borrow().len() == 2).await, "{:?}", heard.borrow());
            assert_eq!(s.conns[0].connects.get(), 2, "{:?} after {:.2} s", heard.borrow(), mono() - began);
            assert!(!heard.borrow().iter().any(|h| h.1 == "unsubscribe"));
            assert_eq!(*s.conns[0].error.borrow(), "订阅 0.2 秒没有应答");
            s.stop();
            task.await.unwrap();
            // one market never answered on a connection that answers the others: asked for less and less often — and not at all
            // once it is wanted no more
            let (port, heard) = serve(|_, _, mid| mid == "m1").await;
            let (s, task) = watch(port);
            let asks = || heard.borrow().iter().filter(|h| h.1 == "subscribe" && h.2 == "m2").count();
            crate::sync::sleep(2.5).await;
            assert_eq!(asks(), 4, "{:?}", heard.borrow()); // (at 0, 0.2, 0.6 and 1.4 s; the next at 3.0)
            assert_eq!(s.conns[0].connects.get(), 1);
            assert!(s.conns[0].pending.borrow().len() <= 2, "requests of the past still waited for");
            s.want(&BTreeSet::from(["m1".to_string()]));
            assert!(within(2.0, || heard.borrow().last().is_some_and(|h| h.1 == "unsubscribe" && h.2 == "m2")).await);
            crate::sync::sleep(1.0).await;
            assert_eq!(asks(), 4, "asked for a market nobody wants: {:?}", heard.borrow());
            s.stop();
            task.await.unwrap();
            // twice as long each time, but never longer than a minute — ten seconds with a busy stretch near
            let s = BookStream::new("k", 1);
            s.answers.set(true);
            let wait = |lost: u32, hurry: bool| {
                s.hurry.set(hurry);
                let asked = Asked { method: "subscribe", mid: "m".into(), at: 100.0, lost };
                s.conns[0].pending.borrow_mut().insert(1, asked);
                s.unanswered(0).map(|(at, id)| (at - 100.0, id))
            };
            let waits: Vec<_> = [(0, false), (1, false), (3, false), (4, false), (40, false), (0, true), (1, true), (2, true)]
                .iter()
                .map(|(lost, hurry)| wait(*lost, *hurry))
                .collect();
            assert_eq!(waits, [5.0, 10.0, 40.0, 60.0, 60.0, 5.0, 10.0, 10.0].map(|s| Some((s, 1))));
            // no request ever answered: nothing to measure a lost one by — left as it is
            let (port, heard) = serve(|_, _, _| false).await;
            let (s, task) = watch(port);
            crate::sync::sleep(0.7).await;
            assert_eq!((heard.borrow().len(), s.conns[0].connects.get()), (2, 1));
            assert_eq!(*s.conns[0].error.borrow(), "", "given up on for want of an answer nobody gets");
            s.stop();
            task.await.unwrap();
            // a book of its own come, its answer never: subscribed all the same
            let (port, heard) = serve(|_, _, _| true).await;
            let (s, task) = watch(port);
            s.want(&BTreeSet::from(["m1".to_string(), "mute2".to_string()]));
            assert!(within(3.0, || s.books.borrow().contains_key("mute2")).await, "{:?}", heard.borrow());
            crate::sync::sleep(0.5).await;
            assert_eq!(heard.borrow().iter().filter(|h| h.2 == "mute2").count(), 1, "{:?}", heard.borrow());
            s.stop();
            task.await.unwrap();
        });
    }

    #[test]
    fn the_clocks_are_told_apart_by_the_middle_push() {
        let s = BookStream::new("k", 1);
        s.want(&BTreeSet::from(["m1".to_string()]));
        let now = mono();
        let lags = |ms: &[i64], at: f64| ms.iter().for_each(|x| s.push_lag(at, *x));
        lags(&[40; 9], now);
        assert_eq!(s.clock_off(), None, "too few");
        lags(&[2_500], now);
        assert_eq!(s.clock_off(), Some(40), "one late push is no clock");
        lags(&[-1_300; 30], now);
        assert_eq!(s.clock_off(), Some(-1_300));
        // only the last minutes' count
        s.lags.borrow_mut().clear();
        lags(&[-1_300; 30], now - BookStream::CLOCK_WITHIN_S - 1.0);
        assert_eq!(s.clock_off(), None);
        // a clock here minutes behind: Predict's stamps look impossible — no order of the books by them, but told
        for i in 0..12i64 {
            let ahead = now_ms() + 300_000;
            s.take("m1", &json!({"version": i, "updateTimestampMs": ahead, "asks": [[0.5, 10 + i]], "bids": []}));
        }
        assert!(s.clock_off().is_some_and(|off| (-301_000..=-299_000).contains(&off)), "{:?}", s.clock_off());
        assert_eq!(s.stamp("m1").map(|x| x.0), Some(0));
    }

    /// A connection's loop that falls over (a bug in what a push sets off) is started again, and counted.
    #[test]
    fn a_connection_s_loop_that_falls_over_is_started_again() {
        crate::tests::run(async {
            let (port, offered) = stand_in(SWITCHING.into(), Value::Null).await;
            let s = Rc::new(BookStream::with_url("k", 1, &format!("ws://127.0.0.1:{port}/ws")));
            s.want(&BTreeSet::from(["m1".to_string()]));
            let falls = Rc::new(Cell::new(true));
            let fall = falls.clone();
            *s.on_change.borrow_mut() = Some(Rc::new(move |_: &str| {
                assert!(!fall.replace(false), "a bug");
                false
            }));
            let task = tokio::task::spawn_local(s.clone().run());
            assert!(within(4.0, || s.ended.get() == 1).await);
            assert!(within(2.0, || s.connected() && s.books.borrow().contains_key("m1")).await);
            assert_eq!((offered.borrow().len(), falls.get()), (2, false));
            s.stop();
            task.await.unwrap();
        });
    }

    #[test]
    fn the_connections_offer_compression_read_compressed_books_and_keep_predict_s_notice() {
        crate::tests::run(async {
            let ok = "HTTP/1.1 101 Switching Protocols\r\nUpgrade: websocket\r\nConnection: Upgrade\r\nSec-WebSocket-Accept: ACCEPT\r\n";
            let watch = |port: u16| {
                let s = Rc::new(BookStream::with_url("k", 1, &format!("ws://127.0.0.1:{port}/ws")));
                s.want(&BTreeSet::from(["m1".to_string()]));
                let task = tokio::task::spawn_local(s.clone().run());
                (s, task)
            };
            async fn wait_for(done: impl Fn() -> bool) -> bool {
                let began = mono();
                while !done() && mono() - began < 5.0 {
                    crate::sync::sleep(0.005).await;
                }
                done()
            }
            // compression agreed: the books read inflated; Predict's notice on the subscription's answer kept, in words
            let notice = json!({"code": "compression_required", "message": "enable permessage-deflate", "requiredFromMs": 1_797_256_800_000i64});
            let (port, offered) = stand_in(format!("{ok}Sec-WebSocket-Extensions: permessage-deflate\r\n\r\n"), notice).await;
            let (s, task) = watch(port);
            assert!(wait_for(|| s.books.borrow().contains_key("m1")).await);
            let asks: Vec<String> = s.books.borrow()["m1"].asks.iter().map(|l| format!("{}×{}", l.0, l.1)).collect();
            assert_eq!(asks, ["0.55×10"]);
            assert_eq!(*offered.borrow(), ["permessage-deflate; client_max_window_bits"]);
            assert_eq!(s.conns[0].agreed.borrow().as_deref(), Some("permessage-deflate"));
            assert_eq!(s.conns[0].packed.get().messages, 2);
            assert_eq!(*s.conns[0].notice.borrow(), "compression_required：enable permessage-deflate：自北京时间 12-14 22:00 起");
            assert_eq!(s.compression().0..=s.compression().1, 1..=1);
            assert_eq!(
                s.compression_trouble().as_deref(),
                Some("Predict 的提醒：compression_required：enable permessage-deflate：自北京时间 12-14 22:00 起")
            );
            s.stop();
            task.await.unwrap();
            // not agreed: the books read as they come, and said to be at risk
            let (port, _) = stand_in(format!("{ok}\r\n"), Value::Null).await;
            let (s, task) = watch(port);
            assert!(wait_for(|| s.books.borrow().contains_key("m1")).await);
            assert_eq!(s.conns[0].agreed.borrow().as_deref(), Some(""));
            assert_eq!((s.compression().0, s.compression().1, s.conns[0].packed.get().messages), (0, 1, 0));
            let trouble = s.compression_trouble().unwrap_or_default();
            assert!(trouble.starts_with("1 条推送连接没有压缩（permessage-deflate）"), "{trouble}");
            s.stop();
            task.await.unwrap();
            // refused (as Predict refuses a handshake with no compression from 12-14 22:00 on): said why, not asked again
            // for REFUSED_WAIT_S at the least
            let (port, offered) = stand_in("HTTP/1.1 400 Bad Request\r\nContent-Length: 0\r\n\r\n".into(), Value::Null).await;
            let (s, task) = watch(port);
            assert!(wait_for(|| !s.conns[0].error.borrow().is_empty()).await);
            assert_eq!(*s.conns[0].error.borrow(), "握手被拒：HTTP 400 Bad Request");
            assert!(s.conns[0].backoff.get() >= REFUSED_WAIT_S);
            crate::sync::sleep(0.3).await;
            assert_eq!(offered.borrow().len(), 1);
            assert!(s.conns[0].agreed.borrow().is_none() && s.compression_trouble().is_none());
            s.stop();
            task.await.unwrap();
        });
    }

    #[test]
    fn the_wallet_s_feed_says_so_when_its_line_goes_unanswered_or_quiet() {
        use crate::ws::tests::{frame, read_request, written};
        use tokio::io::{AsyncReadExt, AsyncWriteExt};
        crate::tests::run(async {
            // (a server per case: "mute" answers no subscription; "quiet" answers it and says nothing more, though it
            // answers pings; "deaf" answers it and sends heartbeats, but reads nothing — no ping answered)
            async fn serve(how: &'static str) -> u16 {
                let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
                let port = listener.local_addr().unwrap().port();
                tokio::task::spawn_local(async move {
                    let (mut tcp, _) = listener.accept().await.unwrap();
                    let asked = read_request(&mut tcp).await;
                    let key = asked.lines().find_map(|l| l.strip_prefix("Sec-WebSocket-Key: ")).unwrap_or("").to_string();
                    let head = format!(
                        "HTTP/1.1 101 Switching Protocols\r\nUpgrade: websocket\r\nConnection: Upgrade\r\nSec-WebSocket-Accept: {}\r\n\r\n",
                        crate::ws::accept_of(&key)
                    );
                    tcp.write_all(head.as_bytes()).await.unwrap();
                    let _ = written(&mut tcp, 1).await;
                    if how != "mute" {
                        let yes = json!({"type": "R", "requestId": 1, "success": true}).to_string();
                        tcp.write_all(&frame(true, false, 0x1, yes.as_bytes())).await.unwrap();
                    }
                    match how {
                        "quiet" => {
                            // (each ping answered)
                            while let Some((_, op, data)) = written(&mut tcp, 1).await.pop() {
                                if op == 0x9 && tcp.write_all(&frame(true, false, 0xA, &data)).await.is_err() {
                                    break;
                                }
                                if op == 0x8 {
                                    break;
                                }
                            }
                        }
                        "deaf" => loop {
                            let beat = json!({"type": "M", "topic": "heartbeat", "data": 1}).to_string();
                            if tcp.write_all(&frame(true, false, 0x1, beat.as_bytes())).await.is_err() {
                                break;
                            }
                            crate::sync::sleep(0.05).await;
                        },
                        _ => {
                            let mut rest = [0u8; 1024];
                            while matches!(tcp.read(&mut rest).await, Ok(n) if n > 0) {}
                        }
                    }
                });
                port
            }
            async fn ends(how: &'static str, limits: [f64; 3]) -> String {
                let feed = WalletFeed::open_within(&format!("ws://127.0.0.1:{}/ws", serve(how).await), vec![], "tok", limits);
                let began = mono();
                while (feed.state.borrow().is_empty() || feed.ok()) && mono() - began < 5.0 {
                    crate::sync::sleep(0.01).await;
                }
                let said = feed.state.borrow().clone();
                feed.close();
                said
            }
            assert_eq!(ends("mute", [0.2, 45.0, 20.0]).await, "订阅 0.2 秒没有应答");
            assert_eq!(ends("quiet", [10.0, 0.4, 0.1]).await, "0.4 秒没有收到任何帧");
            assert_eq!(ends("deaf", [10.0, 45.0, 0.2]).await, "keepalive ping timeout");
        });
    }

    #[test]
    fn what_a_close_and_a_notice_say() {
        assert_eq!(closed_text(None, ""), "连接结束");
        assert_eq!(closed_text(Some(1001), ""), "连接结束（服务器关闭：1001）");
        assert_eq!(closed_text(Some(4000), "compression required"), "连接结束（服务器关闭：4000 compression required）");
        assert_eq!(notice_text(&json!({"type": "R", "success": true})), "");
        assert_eq!(notice_text(&json!({"type": "R", "notice": null})), "");
        assert_eq!(notice_text(&json!({"notice": "turn on compression"})), "turn on compression");
        assert_eq!(notice_text(&json!({"notice": {"code": "compression_required"}})), "compression_required");
        assert_eq!(
            notice_text(&json!({"notice": {"code": "compression_required", "requiredFromMs": 1_797_256_800_000i64}})),
            "compression_required：自北京时间 12-14 22:00 起"
        );
    }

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
        let t0 = frame(0, 0.0)["updateTimestampMs"].as_i64().unwrap();
        s.take_from(0, "7", &frame(500, 10.0));
        s.take_from(1, "7", &frame(400, 9.0)); // (older than the book in hand: dropped)
        assert_eq!((offered(&s), s.hedge().unwrap()), ("10".to_string(), (vec![1, 0], None, 0)));
        // (a REST read that replaced it within its stamp: one replaced, the book in hand a read's)
        assert!(s.merge("7", vec![], predict_levels(&json!([[0.59, 11]]), false), mono(), t0 + 500));
        assert!(!s.replaced.borrow().is_empty() && s.via_rest("7"));
        s.forget("7"); // (no connection serves it any more)
        assert!(s.held("7").is_none() && s.stamp("7").is_none());
        assert!(s.replaced.borrow().is_empty() && !s.via_rest("7"));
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
    fn a_rest_read_of_a_book_older_than_the_one_in_hand_is_dropped() {
        let (s, told, frame) = watched(2);
        let t0 = frame(0, 0.0)["updateTimestampMs"].as_i64().unwrap();
        let asks = |n: i64| predict_levels(&json!([[0.59, n]]), false);
        s.take_from(0, "7", &frame(300, 30.0));
        // a read asked after that push came, answered from a book Predict stamped earlier (a REST server behind the pushes):
        // dropped — the book in hand stays, the taker is not told
        assert!(!s.merge("7", vec![], asks(25), mono(), t0 + 200));
        assert_eq!((told.get(), offered(&s), s.via_rest("7")), (1, "30".to_string(), false));
        // the same book as in hand, whatever its stamp: it keeps the book fresh as ever
        let held = s.held("7").unwrap().2;
        assert!(!s.merge("7", vec![], asks(30), mono(), t0 + 200));
        assert!(s.held("7").unwrap().2 > held);
        // stamped later: taken
        assert!(s.merge("7", vec![], asks(20), mono(), t0 + 400));
        assert_eq!((told.get(), offered(&s), s.via_rest("7")), (2, "20".to_string(), true));
    }

    #[test]
    fn a_book_replaced_within_its_millisecond_is_not_brought_back_by_a_connection_behind() {
        // (Predict's stamp is to the millisecond: two books of the same one are told apart by what they hold)
        let (s, told, frame) = watched(3);
        let t0 = frame(0, 0.0)["updateTimestampMs"].as_i64().unwrap();
        s.take_from(0, "7", &frame(300, 30.0));
        s.take_from(0, "7", &frame(300, 0.0)); // (the offer taken within that millisecond)
        assert_eq!((told.get(), offered(&s)), (2, String::new()));
        s.take_from(1, "7", &frame(300, 30.0)); // connection 1, behind, with the first of them: dropped
        assert_eq!((told.get(), offered(&s)), (2, String::new()));
        assert!(!s.merge("7", vec![], predict_levels(&json!([[0.59, 30]]), false), mono(), t0 + 300)); // a REST read of it too
        assert_eq!((told.get(), offered(&s)), (2, String::new()));
        // a book not seen before, though of that millisecond — connection 2's first, just connected: the newer, taken
        s.take_from(2, "7", &frame(300, 12.0));
        assert_eq!((told.get(), offered(&s)), (3, "12".to_string()));
        s.take_from(1, "7", &frame(300, 0.0)); // (connection 1's next: replaced too)
        assert_eq!(offered(&s), "12");
        // a millisecond later: what was replaced before no longer counts — the clock alone tells, nothing kept of it
        s.take_from(1, "7", &frame(301, 30.0));
        assert_eq!(offered(&s), "30");
        assert!(s.replaced.borrow().get("7").is_none());
        // replaced within that millisecond; then the book in hand stamped anew as it is (the same book, a later stamp) and
        // replaced within that one: what it replaced there is what counts
        s.take_from(1, "7", &frame(301, 5.0));
        s.take_from(1, "7", &frame(302, 5.0));
        s.take_from(1, "7", &frame(302, 9.0));
        s.take_from(0, "7", &frame(302, 5.0)); // (connection 0, behind)
        assert_eq!(offered(&s), "9");
        // a REST read that replaced the book within its stamp: a push of the one it replaced is older too (stamped as this
        // stream's frames are: each stream's own start — a millisecond may have gone by since the first's)
        let (s, _, frame) = watched(2);
        let t1 = frame(0, 0.0)["updateTimestampMs"].as_i64().unwrap();
        s.take_from(0, "7", &frame(400, 30.0));
        assert!(s.merge("7", vec![], predict_levels(&json!([[0.59, 8]]), false), mono(), t1 + 400));
        s.take_from(1, "7", &frame(400, 30.0));
        assert_eq!(offered(&s), "8");

        // back to what it was within a millisecond, on the connection ahead: each taken
        let (s, _, frame) = watched(2);
        for n in [30.0, 0.0, 30.0] {
            s.take_from(0, "7", &frame(500, n));
        }
        assert_eq!(offered(&s), "30");
        // the connection behind brings the three in turn: its first one is the book in hand again — which of the two it is
        // cannot be told, so its next is judged by the clock and the books replaced: the one between them dropped
        s.take_from(1, "7", &frame(500, 30.0));
        s.take_from(1, "7", &frame(500, 0.0));
        assert_eq!(offered(&s), "30");
        s.take_from(1, "7", &frame(500, 30.0));
        assert_eq!(offered(&s), "30");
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

//! The index the in-play rules (盘中) are judged by.
//!
//! The windows settle on Chainlink's stream of the index price (field i) of Binance's USDⓈ-M futures mark price stream: the
//! index is pushed every second (<symbol>@markPrice@1s on wss://fstream.binance.com/market), read over REST (premiumIndex) while
//! the push is late, and each window's start line is the close of the index's 1-minute candle that ends at the start
//! (indexPriceKlines). An index is as fresh as its own event time (E), not its arrival.
use crate::predict::dec_of;
use crate::sync::Event;
use crate::util::{RemoteError, Res, as_i64, clean_error, mono, now_ms};
use crate::ws::Msg;
use futures_util::future::LocalBoxFuture;
use rust_decimal::Decimal;
use serde_json::Value;
use std::cell::{Cell, RefCell};
use std::collections::{BTreeMap, HashMap};
use std::rc::Rc;
use std::time::Duration;

pub const CANDLE_GRACE_MS: i64 = 1_500;
/// An index older than this is not traded on (ms), whatever is left of the window: one bound for every rule that judges by it.
pub const STALE_MS: i64 = 5_000;
pub const REST_EVERY_S: f64 = 1.0;
/// Binance's REST asked nothing more for this long at the least after a 429 or a 418 (s; longer when its Retry-After says
/// so): read on every second while limited, it bans the address (418) for minutes to days.
pub const LIMITED_WAIT_S: f64 = 60.0;

/// Who a REST read of Binance's is for: each holds off by itself after a 429 (IndexFeed::read).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum For {
    /// gold and oil: the index, the start lines, the premium
    Cards,
    /// the US stock rule: the minutes and the last trades of a dozen symbols at once
    Stock,
}
/// The US stock rule's minutes (IndexFeed::stock_bars), oldest first.
#[derive(Clone, Debug, Default)]
pub struct StockBars {
    /// (open ms, the perpetual's close, the index's close)
    pub pairs: Vec<(i64, f64, f64)>,
    /// (open ms, the index's close): from further back
    pub index: Vec<(i64, f64)>,
}
pub const PUSH_LATE_MS: i64 = 2_500;
/// The pushes down while a window needs the index: tried again within this long (s), not after the whole of their backoff.
pub const HURRY_S: f64 = 3.0;

pub type Getter = Rc<dyn Fn(String, Vec<(String, String)>) -> LocalBoxFuture<'static, Res<Value>>>;

pub struct IndexFeed {
    pub symbols: Vec<String>,
    pub fapi: String,
    pub ws_base: String,
    /// (path, params) -> JSON: the tests' stand-in for Binance's REST
    pub getter: RefCell<Option<Getter>>,
    pub prices: RefCell<HashMap<String, Decimal>>,
    pub index_ms: RefCell<HashMap<String, i64>>,
    pub priced_ms: RefCell<HashMap<String, i64>>,
    pub candles: RefCell<BTreeMap<(String, i64), Decimal>>,
    /// the perpetual's mark price (field p of the same pushes, markPrice over REST) and its own time (E): a follow rule's premium
    pub marks: RefCell<HashMap<String, (Decimal, i64)>>,
    /// when the index last changed (as priced_ms: this machine's clock, never past the index's own time) — a follow rule stands
    /// down while it does not move (CME's break before 2026-05-11: the index stood still)
    pub moved_ms: RefCell<HashMap<String, i64>>,
    pub candle_error: RefCell<BTreeMap<(String, i64), String>>,
    /// (symbol, the index's own time) — the in-play looks
    pub on_change: RefCell<Option<Rc<dyn Fn(&str, i64)>>>,
    /// (symbol, its own time): a newer sample that moved neither price — the windows that count samples (RULE_INDEX_HOLD_S)
    pub on_same: RefCell<Option<Rc<dyn Fn(&str, i64)>>>,
    /// whether an in-play window needs the index now (the REST read's pace)
    pub needed: RefCell<Option<Rc<dyn Fn() -> bool>>>,
    /// whether any rule buys in its windows' course at all: connected only then
    pub wanted: RefCell<Option<Rc<dyn Fn() -> bool>>>,
    pub connected: Cell<bool>,
    /// its loops that ended by themselves (a panic) and were started again
    pub ended: Cell<u64>,
    pub error: RefCell<String>,
    pub pushes: Cell<u64>,
    pub reads: Cell<u64>,
    /// no REST request to Binance before these (mono s; [For::Cards, For::Stock]): limited (429) or banned (418)
    pub held_until: [Cell<f64>; 2],
    pub stopping: Event,
}

impl IndexFeed {
    pub fn new(symbols: &[&str], fapi: &str, ws_base: &str) -> IndexFeed {
        let mut symbols: Vec<String> = symbols.iter().map(|s| s.to_uppercase()).collect();
        symbols.sort();
        symbols.dedup();
        IndexFeed {
            symbols,
            fapi: fapi.trim_end_matches('/').to_string(),
            ws_base: ws_base.trim_end_matches('/').to_string(),
            getter: RefCell::new(None),
            prices: RefCell::new(HashMap::new()),
            index_ms: RefCell::new(HashMap::new()),
            priced_ms: RefCell::new(HashMap::new()),
            candles: RefCell::new(BTreeMap::new()),
            marks: RefCell::new(HashMap::new()),
            moved_ms: RefCell::new(HashMap::new()),
            candle_error: RefCell::new(BTreeMap::new()),
            on_change: RefCell::new(None),
            on_same: RefCell::new(None),
            needed: RefCell::new(None),
            wanted: RefCell::new(None),
            connected: Cell::new(false),
            ended: Cell::new(0),
            error: RefCell::new(String::new()),
            pushes: Cell::new(0),
            reads: Cell::new(0),
            held_until: [Cell::new(0.0), Cell::new(0.0)],
            stopping: Event::new(),
        }
    }

    fn needed(&self) -> bool {
        let f = self.needed.borrow().clone();
        f.map(|f| f()).unwrap_or(true)
    }

    fn wanted(&self) -> bool {
        let f = self.wanted.borrow().clone();
        f.map(|f| f()).unwrap_or(true)
    }

    fn told(&self, symbol: &str, at: i64) {
        let f = self.on_change.borrow().clone();
        if let Some(f) = f {
            f(symbol, at);
        }
    }

    // -- what the taker asks --
    pub fn price(&self, symbol: &str) -> Option<Decimal> {
        self.prices.borrow().get(&symbol.to_uppercase()).copied()
    }

    /// How old the index in hand is at ``now_ms`` when that is too old to trade on (STALE_MS), whole seconds; None while it is
    /// not.
    pub fn stale_s(&self, symbol: &str, now_ms: i64) -> Option<i64> {
        let age = now_ms - *self.priced_ms.borrow().get(&symbol.to_uppercase()).unwrap_or(&0);
        (age > STALE_MS).then_some((age + 999) / 1000)
    }

    /// The mark price held and its own time (ms).
    pub fn mark(&self, symbol: &str) -> Option<(Decimal, i64)> {
        self.marks.borrow().get(&symbol.to_uppercase()).copied()
    }

    /// The index's own time (ms) of the index held; 0 — none.
    pub fn index_at(&self, symbol: &str) -> i64 {
        *self.index_ms.borrow().get(&symbol.to_uppercase()).unwrap_or(&0)
    }

    /// How long the index has stood still at ``now_ms`` (ms); None before it was seen to move once (its first value is no move:
    /// one taken just after a start may be one that stands still).
    pub fn still_ms(&self, symbol: &str, now_ms: i64) -> Option<i64> {
        self.moved_ms.borrow().get(&symbol.to_uppercase()).map(|at| (now_ms - at).max(0))
    }

    /// A mark price (pushed, or read) at its own time: taken when newer than the one held; true when it moved (a premium a
    /// look judges on changed with it).
    pub fn push_mark(&self, symbol: &str, mark: Decimal, at_ms: i64) -> bool {
        let symbol = symbol.to_uppercase();
        let mut marks = self.marks.borrow_mut();
        let held = marks.get(&symbol).copied();
        if mark <= Decimal::ZERO || held.is_some_and(|(_, at)| at >= at_ms) {
            return false;
        }
        marks.insert(symbol, (mark, at_ms));
        held.map(|(m, _)| m) != Some(mark)
    }

    /// A pushed or read pair: the mark price first (one that moved alone wakes the looks as an index that moved does — a
    /// premium changed), then the index. Neither moved, but newer: told apart (on_same).
    fn push_pair(&self, symbol: &str, index: Decimal, mark: Option<Decimal>, at_ms: i64, now_ms: i64) {
        let newer = at_ms > self.index_at(symbol) && index > Decimal::ZERO;
        let marked = mark.is_some_and(|m| self.push_mark(symbol, m, at_ms));
        if self.push_index(symbol, index, at_ms, now_ms) {
            return;
        }
        if marked {
            self.told(&symbol.to_uppercase(), at_ms);
        } else if newer {
            let same = self.on_same.borrow().clone();
            if let Some(f) = same {
                f(&symbol.to_uppercase(), at_ms);
            }
        }
    }

    /// The start line of the window starting at ``start_ms``: the close of the index's 1-minute candle ending there.
    pub fn close_of(&self, symbol: &str, start_ms: i64) -> Option<Decimal> {
        self.candles.borrow().get(&(symbol.to_uppercase(), start_ms - 60_000)).copied()
    }

    /// An index (pushed, or read): taken when newer than the one held; true when it moved.
    pub fn push_index(&self, symbol: &str, price: Decimal, at_ms: i64, now_ms: i64) -> bool {
        let symbol = symbol.to_uppercase();
        if at_ms <= *self.index_ms.borrow().get(&symbol).unwrap_or(&0) || price <= Decimal::ZERO {
            return false;
        }
        let before = self.prices.borrow().get(&symbol).copied();
        let moved = before != Some(price);
        self.index_ms.borrow_mut().insert(symbol.clone(), at_ms);
        self.prices.borrow_mut().insert(symbol.clone(), price);
        self.priced_ms.borrow_mut().insert(symbol.clone(), now_ms.min(at_ms));
        if moved {
            if before.is_some() {
                self.moved_ms.borrow_mut().insert(symbol.clone(), now_ms.min(at_ms));
            }
            self.told(&symbol, at_ms);
        }
        moved
    }

    pub async fn get(&self, path: &str, params: Vec<(String, String)>) -> Res<Value> {
        self.read(For::Cards, path, params).await
    }

    /// One read of Binance's REST for ``who``. A 429 holds off the reads of the one that met it for LIMITED_WAIT_S at the
    /// least; the other's only for as long as Binance asked — with nothing asked, till the clock's minute is over, by which its
    /// weight is counted: the stock rule's burst of reads never costs gold and oil their index for longer than it must. A 418
    /// (the address banned) holds off every read.
    async fn read(&self, who: For, path: &str, params: Vec<(String, String)>) -> Res<Value> {
        let left = self.held_until[who as usize].get() - mono();
        if left > 0.0 {
            return Err(RemoteError::new(format!("币安限流中，{} 秒后再读", left.ceil() as i64)));
        }
        let getter = self.getter.borrow().clone();
        let answer = if let Some(g) = getter {
            g(path.to_string(), params).await
        } else {
            let query: Vec<String> = params.iter().map(|(k, v)| format!("{k}={}", crate::predict::quote(v))).collect();
            let url = format!("{}/fapi/v1/{path}?{}", self.fapi, query.join("&"));
            crate::http::http().request_json(&url, None, 8.0, &[]).await
        };
        if let Err(error) = &answer {
            if matches!(error.status(), 429 | 418) {
                let asked = error.retry_after as f64;
                let own = asked.max(LIMITED_WAIT_S);
                let other = if error.status() == 418 {
                    own
                } else if asked > 0.0 {
                    asked
                } else {
                    (60_000 - now_ms().rem_euclid(60_000)) as f64 / 1000.0 + 1.0
                };
                for (i, held) in self.held_until.iter().enumerate() {
                    held.set(held.get().max(mono() + if i == who as usize { own } else { other }));
                }
            }
        }
        answer
    }

    /// The close of exactly the index's 1-minute candle that opens at open_ms (a neighbouring minute is never taken).
    pub async fn read_candle(&self, symbol: &str, open_ms: i64) -> Res<Decimal> {
        let params = vec![
            ("pair".to_string(), symbol.to_string()),
            ("interval".to_string(), "1m".to_string()),
            ("startTime".to_string(), open_ms.to_string()),
            ("endTime".to_string(), (open_ms + 59_999).to_string()),
            ("limit".to_string(), "1".to_string()),
        ];
        let rows = self.get("indexPriceKlines", params).await?;
        let row = rows
            .as_array()
            .and_then(|rs| rs.iter().find(|r| r.as_array().map(|a| a.len() > 6 && as_i64(&a[0]) == open_ms).unwrap_or(false)));
        let Some(row) = row.and_then(Value::as_array).filter(|r| as_i64(&r[6]) == open_ms + 59_999) else {
            return Err(RemoteError::new(format!("币安没有返回 {symbol} 这根 1 分钟指数 K 线")));
        };
        match dec_of(&row[4]) {
            Some(close) if close > Decimal::ZERO => Ok(close),
            _ => Err(RemoteError::new(format!("{symbol} 指数 K 线收盘价无效"))),
        }
    }

    /// The US stock rule's minutes: the perpetual's 1-minute closes of the minutes opening in [from_ms, to_ms), its index's of
    /// those in [index_from_ms, to_ms). A minute Binance lacks is left out (rules::stock_d and stock_vol tell it).
    pub async fn stock_bars(&self, symbol: &str, from_ms: i64, index_from_ms: i64, to_ms: i64) -> Res<StockBars> {
        let span = |key: &str, from_ms: i64| {
            vec![
                (key.to_string(), symbol.to_string()),
                ("interval".to_string(), "1m".to_string()),
                ("startTime".to_string(), from_ms.to_string()),
                ("endTime".to_string(), (to_ms - 1).to_string()),
                // (120 and 255 of them: a limit under 500 weighs 2, not 5)
                ("limit".to_string(), "300".to_string()),
            ]
        };
        let perp = self.read(For::Stock, "klines", span("symbol", from_ms)).await?;
        let index = self.read(For::Stock, "indexPriceKlines", span("pair", index_from_ms)).await?;
        let closes = |rows: &Value, from_ms: i64| -> BTreeMap<i64, f64> {
            let mut out = BTreeMap::new();
            for row in rows.as_array().map(Vec::as_slice).unwrap_or(&[]) {
                let Some(a) = row.as_array().filter(|a| a.len() > 6) else { continue };
                let open = as_i64(&a[0]);
                let close = dec_of(&a[4]).and_then(|c| c.to_string().parse::<f64>().ok()).unwrap_or(0.0);
                if (from_ms..to_ms).contains(&open) && as_i64(&a[6]) == open + 59_999 && close > 0.0 {
                    out.insert(open, close);
                }
            }
            out
        };
        let (perp, index) = (closes(&perp, from_ms), closes(&index, index_from_ms));
        Ok(StockBars {
            pairs: perp.iter().filter_map(|(open, p)| index.get(open).map(|i| (*open, *p, *i))).collect(),
            index: index.into_iter().collect(),
        })
    }

    /// The US stock rule's index now: (its own time, its price).
    pub async fn stock_index(&self, symbol: &str) -> Res<(i64, f64)> {
        let data = self.read(For::Stock, "premiumIndex", vec![("symbol".to_string(), symbol.to_string())]).await?;
        let price = data.get("indexPrice").and_then(dec_of).and_then(|p| p.to_string().parse::<f64>().ok()).filter(|p| *p > 0.0);
        match (data.get("time").map(as_i64).filter(|at| *at > 0), price) {
            (Some(at), Some(price)) => Ok((at, price)),
            _ => Err(RemoteError::new(format!("币安没有返回 {symbol} 的指数价和时间"))),
        }
    }

    /// The US stock rule's last trade: the perpetual's last aggregate trade at or before ``at_ms`` — looked for in the spans
    /// before it, the narrowest first — (its time, its price); None: none in the widest. Binance gives a span's first 1000
    /// (oldest first): a full page is followed by the next, from its last trade's time on, till one is not full.
    pub async fn last_trade(&self, symbol: &str, at_ms: i64, spans: &[i64]) -> Res<Option<(i64, f64)>> {
        const PAGE: usize = 1000;
        for span in spans {
            let mut from = at_ms - span;
            let mut last: Option<(i64, i64, f64)> = None; // (time, aggregate id, price)
            for _ in 0..20 {
                let params = vec![
                    ("symbol".to_string(), symbol.to_string()),
                    ("startTime".to_string(), from.to_string()),
                    ("endTime".to_string(), at_ms.to_string()),
                    ("limit".to_string(), PAGE.to_string()),
                ];
                let rows = self.read(For::Stock, "aggTrades", params).await?;
                let rows = rows.as_array().map(Vec::as_slice).unwrap_or(&[]);
                for r in rows {
                    let (Some(at), Some(id)) = (r.get("T").map(as_i64), r.get("a").map(as_i64)) else { continue };
                    let Some(price) = r.get("p").and_then(dec_of).and_then(|p| p.to_string().parse::<f64>().ok()) else {
                        continue;
                    };
                    // (the latest: the last time, and of trades at one millisecond the last made)
                    if at <= at_ms && price > 0.0 && last.is_none_or(|(t, a, _)| (at, id) > (t, a)) {
                        last = Some((at, id, price));
                    }
                }
                let next = last.map(|(t, _, _)| t).unwrap_or(from);
                if rows.len() < PAGE || next <= from {
                    break;
                }
                from = next;
            }
            if let Some((at, _, price)) = last {
                return Ok(Some((at, price)));
            }
        }
        Ok(None)
    }

    /// The premium (the mark price over the index, basis points) of each 1-minute candle in [from_ms, to_ms): Binance's index
    /// and mark-price klines, closes paired by minute; an error while either cannot be read or a minute of them is missing.
    pub async fn premium_closes(&self, symbol: &str, from_ms: i64, to_ms: i64) -> Res<Vec<f64>> {
        let span = |key: &str| {
            vec![
                (key.to_string(), symbol.to_string()),
                ("interval".to_string(), "1m".to_string()),
                ("startTime".to_string(), from_ms.to_string()),
                ("endTime".to_string(), (to_ms - 1).to_string()),
                ("limit".to_string(), "30".to_string()),
            ]
        };
        let index = self.get("indexPriceKlines", span("pair")).await?;
        let mark = self.get("markPriceKlines", span("symbol")).await?;
        let closes = |rows: &Value| -> BTreeMap<i64, f64> {
            let mut out = BTreeMap::new();
            for row in rows.as_array().map(Vec::as_slice).unwrap_or(&[]) {
                let Some(a) = row.as_array().filter(|a| a.len() > 6) else { continue };
                let open = as_i64(&a[0]);
                let close = dec_of(&a[4]).and_then(|c| c.to_string().parse::<f64>().ok()).unwrap_or(0.0);
                if as_i64(&a[6]) == open + 59_999 && close > 0.0 {
                    out.insert(open, close);
                }
            }
            out
        };
        let (index, mark) = (closes(&index), closes(&mark));
        let mut out = vec![];
        let mut open = from_ms;
        while open < to_ms {
            let (Some(i), Some(m)) = (index.get(&open), mark.get(&open)) else {
                return Err(RemoteError::new(format!("币安没有返回 {symbol} 的 1 分钟指数或标记价 K 线（{open}）")));
            };
            out.push((m / i - 1.0) * 1e4);
            open += 60_000;
        }
        Ok(out)
    }

    /// The window's start line, read once its minute is over (and CANDLE_GRACE_MS more); None until then or while it fails.
    pub async fn ensure_start(&self, symbol: &str, start_ms: i64, now_ms: i64) -> Option<Decimal> {
        let key = (symbol.to_uppercase(), start_ms - 60_000);
        if let Some(c) = self.candles.borrow().get(&key) {
            return Some(*c);
        }
        if now_ms < start_ms + CANDLE_GRACE_MS {
            return None;
        }
        match self.read_candle(&key.0, key.1).await {
            Ok(close) => {
                {
                    let mut candles = self.candles.borrow_mut();
                    candles.insert(key.clone(), close);
                    if candles.len() > 400 {
                        // (the 100 oldest by their minute, whatever their symbol: the keys' own order is the symbol's first)
                        let mut old: Vec<(String, i64)> = candles.keys().cloned().collect();
                        old.sort_by_key(|k| k.1);
                        for k in old.into_iter().take(100) {
                            candles.remove(&k);
                        }
                    }
                }
                self.candle_error.borrow_mut().remove(&key);
                self.told(&key.0, 0); // (the first look of a course waits for it: looked at now, whatever the index's age)
                Some(close)
            }
            Err(error) => {
                let mut errors = self.candle_error.borrow_mut();
                errors.insert(key, clean_error(&error));
                // (as the candles themselves: the oldest let go — a window whose minute never reads adds one only)
                while errors.len() > 400 {
                    errors.pop_first();
                }
                None
            }
        }
    }

    pub async fn read_price(&self, symbol: &str) -> Res<()> {
        let data = self.get("premiumIndex", vec![("symbol".to_string(), symbol.to_string())]).await?;
        let now = now_ms();
        let at = data.get("time").map(as_i64).filter(|t| *t != 0).unwrap_or(now);
        self.reads.set(self.reads.get() + 1);
        let price = data.get("indexPrice").and_then(dec_of).ok_or_else(|| RemoteError::new("币安指数应答没有 indexPrice"))?;
        self.push_pair(symbol, price, data.get("markPrice").and_then(dec_of), at, now);
        Ok(())
    }

    // -- the loops --
    pub fn stop(&self) {
        self.stopping.set();
    }

    pub async fn run(self: Rc<Self>) {
        let mut pushes = tokio::task::spawn_local(Self::stream_loop(self.clone()));
        let mut reads = tokio::task::spawn_local(Self::rest_loop(self.clone()));
        while !self.stopping.wait_for(5.0).await {
            // (neither ends while the service runs: one that did panicked)
            if pushes.is_finished() {
                self.ended.set(self.ended.get() + 1);
                self.connected.set(false);
                pushes = tokio::task::spawn_local(Self::stream_loop(self.clone()));
            }
            if reads.is_finished() {
                self.ended.set(self.ended.get() + 1);
                reads = tokio::task::spawn_local(Self::rest_loop(self.clone()));
            }
        }
        pushes.abort();
        reads.abort();
    }

    async fn rest_loop(self: Rc<Self>) {
        while !self.stopping.is_set() {
            let now = now_ms();
            if self.needed() {
                for symbol in self.symbols.clone() {
                    let priced = *self.priced_ms.borrow().get(&symbol).unwrap_or(&0);
                    if now - priced > PUSH_LATE_MS {
                        if let Err(e) = self.read_price(&symbol).await {
                            *self.error.borrow_mut() = format!("REST 指数：{}", clean_error(&e));
                        }
                    }
                }
            }
            let _ = self.stopping.wait_for(if self.needed() { REST_EVERY_S } else { 15.0 }).await;
        }
    }

    pub fn stream_url(&self) -> String {
        let streams: Vec<String> = self.symbols.iter().map(|s| format!("{}@markPrice@1s", s.to_lowercase())).collect();
        format!("{}/stream?streams={}", self.ws_base, streams.join("/"))
    }

    /// The wait before the pushes are tried again: ``seconds`` — while a window needs the index, HURRY_S at the most.
    async fn pause(&self, seconds: f64) {
        let began = mono();
        loop {
            let left = began + if self.needed() { seconds.min(HURRY_S) } else { seconds } - mono();
            if left <= 0.0 || self.stopping.wait_for(left.min(1.0)).await {
                return;
            }
        }
    }

    async fn stream_loop(self: Rc<Self>) {
        let mut backoff = 2.0f64;
        let url = self.stream_url();
        while !self.stopping.is_set() {
            if !self.wanted() {
                let _ = self.stopping.wait_for(3.0).await;
                continue;
            }
            // (Binance: no compression asked for — a frame is read the moment it lands)
            let mut ws = match crate::ws::connect(&url, &[], false).await {
                Ok(ws) => ws,
                Err(error) => {
                    *self.error.borrow_mut() = format!("币安推送连不上：{}", clean_error(&error));
                    self.pause(backoff).await;
                    backoff = (backoff * 2.0).min(120.0);
                    continue;
                }
            };
            let began = mono();
            self.connected.set(true);
            self.error.borrow_mut().clear();
            let why: String = loop {
                if self.stopping.is_set() || !self.wanted() {
                    break String::new();
                }
                let frame = tokio::select! {
                    f = tokio::time::timeout(Duration::from_secs(30), ws.recv()) => f,
                    _ = self.stopping.wait() => break String::new(),
                };
                match frame {
                    Err(_) => break "TimeoutError".into(),
                    Ok(None) => break "连接结束".into(),
                    Ok(Some(Err(e))) => break clean_error(&e),
                    Ok(Some(Ok(Msg::Text(text)))) => self.take(&text),
                    Ok(Some(Ok(Msg::Close(code, words)))) => break crate::stream::closed_text(code, &words),
                    Ok(Some(Ok(_))) => {}
                }
            };
            self.connected.set(false);
            let _ = tokio::time::timeout(Duration::from_secs(1), ws.close()).await;
            if !why.is_empty() {
                *self.error.borrow_mut() = format!("币安推送断开：{why}");
                crate::warn!("{}", self.error.borrow());
            }
            backoff = if mono() - began > 60.0 { 2.0 } else { (backoff * 2.0).min(120.0) };
            self.pause(backoff).await;
        }
    }

    pub fn take(&self, raw: &str) {
        let Ok(msg) = serde_json::from_str::<Value>(raw) else { return };
        let data = match msg.get("data") {
            Some(d @ Value::Object(_)) => d,
            _ => &msg,
        };
        if data.get("e").and_then(Value::as_str) != Some("markPriceUpdate") {
            return;
        }
        let (Some(symbol), Some(price), Some(at)) = (
            data.get("s").map(crate::util::py_str),
            data.get("i").and_then(dec_of),
            data.get("E").and_then(|e| e.as_i64().or_else(|| e.as_f64().map(|x| x as i64))),
        ) else {
            return;
        };
        self.pushes.set(self.pushes.get() + 1);
        self.push_pair(&symbol, price, data.get("p").and_then(dec_of), at, now_ms());
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::str::FromStr;

    #[test]
    fn index() {
        let f = IndexFeed::new(&["xauusdt"], "https://fapi.binance.com", "wss://fstream.binance.com/market");
        assert_eq!(f.stream_url(), "wss://fstream.binance.com/market/stream?streams=xauusdt@markPrice@1s");
        let now = now_ms();
        f.take(&format!(r#"{{"stream":"x","data":{{"e":"markPriceUpdate","s":"XAUUSDT","i":"4012.5","E":{now}}}}}"#));
        assert_eq!(f.price("XAUUSDT"), Some(Decimal::from_str("4012.5").unwrap()));
        assert_eq!(f.pushes.get(), 1);
        assert!(!f.push_index("XAUUSDT", Decimal::from_str("4013").unwrap(), now - 1, now)); // older
        // (its age by its own time: STALE_MS at the most, whatever is left of the window)
        assert_eq!(f.stale_s("XAUUSDT", now + STALE_MS), None);
        assert_eq!(f.stale_s("XAUUSDT", now + STALE_MS + 1), Some(6));
        assert_eq!(f.stale_s("XAUUSDT", now + 30_000), Some(30));
        assert!(f.stale_s("CLUSDT", now).is_some(), "none held is as old as can be");
    }

    /// The pushes down while a window needs the index: tried again within HURRY_S — with none, after the whole of the wait.
    #[test]
    fn a_window_that_needs_the_index_cuts_the_wait_to_try_again_short() {
        let feed = |needed: bool| {
            let f = IndexFeed::new(&["xauusdt"], "https://fapi.binance.com", "wss://fstream.binance.com/market");
            *f.needed.borrow_mut() = Some(Rc::new(move || needed));
            f
        };
        let (wanted, idle) = (feed(true), feed(false));
        crate::tests::run(async {
            let whole = std::time::Duration::from_secs_f64(HURRY_S + 0.6);
            let began = mono();
            let (took, waited) = tokio::join!(
                async {
                    wanted.pause(60.0).await;
                    mono() - began
                },
                tokio::time::timeout(whole, idle.pause(60.0))
            );
            assert!((HURRY_S - 0.01..HURRY_S + 0.5).contains(&took), "{took}");
            assert!(waited.is_err());
        });
    }

    #[test]
    fn the_mark_price_rides_with_the_index_and_a_still_index_is_timed() {
        let d = |x: &str| Decimal::from_str(x).unwrap();
        let f = IndexFeed::new(&["clusdt"], "https://fapi.binance.com", "wss://fstream.binance.com/market");
        let now = now_ms();
        let push = |i: &str, p: &str, at: i64| {
            f.take(&format!(r#"{{"stream":"x","data":{{"e":"markPriceUpdate","s":"CLUSDT","i":"{i}","p":"{p}","E":{at}}}}}"#))
        };
        let woken = Rc::new(Cell::new(0));
        let count = woken.clone();
        *f.on_change.borrow_mut() = Some(Rc::new(move |_: &str, _: i64| count.set(count.get() + 1)));
        assert_eq!((f.mark("CLUSDT"), f.still_ms("CLUSDT", now)), (None, None));
        push("60.00", "60.06", now - 2_000);
        assert_eq!(f.mark("CLUSDT"), Some((d("60.06"), now - 2_000)));
        // (its first index is no move — one taken just after a start may be one standing still —, the looks woken all the same)
        assert_eq!((f.index_at("CLUSDT"), f.still_ms("CLUSDT", now), woken.get()), (now - 2_000, None, 1));
        // the same index a second on, the mark price moved: no move of the index — the looks woken (the premium changed)
        push("60.00", "60.05", now - 1_000);
        assert_eq!(f.mark("CLUSDT"), Some((d("60.05"), now - 1_000)));
        assert_eq!((f.still_ms("CLUSDT", now), woken.get()), (None, 2));
        // neither moved: nothing woken
        push("60.00", "60.05", now - 900);
        assert_eq!(woken.get(), 2);
        // a mark older than the one held is not taken; a moved index starts the still time (this machine's clock, never past
        // the index's own)
        f.push_mark("CLUSDT", d("61"), now - 5_000);
        assert_eq!(f.mark("CLUSDT").unwrap().0, d("60.05"));
        push("60.01", "60.07", now - 500);
        assert_eq!((f.still_ms("CLUSDT", now), woken.get()), (Some(500), 3));
        // over REST (premiumIndex) the mark comes as markPrice beside indexPrice
        let rt = tokio::runtime::Builder::new_current_thread().enable_all().build().unwrap();
        rt.block_on(async {
            let at = now + 1_000;
            let getter: Getter = Rc::new(move |_, _| {
                Box::pin(async move { Ok(serde_json::json!({"indexPrice": "60.02", "markPrice": "60.10", "time": at})) })
            });
            *f.getter.borrow_mut() = Some(getter);
            f.read_price("CLUSDT").await.unwrap();
        });
        assert_eq!((f.price("CLUSDT"), f.mark("CLUSDT")), (Some(d("60.02")), Some((d("60.10"), now + 1_000))));
    }

    #[test]
    fn binance_limiting_holds_rest_reads_off_for_the_wait_it_asks() {
        let rt = tokio::runtime::Builder::new_current_thread().enable_all().build().unwrap();
        rt.block_on(async {
            let f = IndexFeed::new(&["xauusdt"], "https://fapi.binance.test", "wss://fstream.binance.test/market");
            let left = |who: For| f.held_until[who as usize].get() - mono();
            let free = || f.held_until.iter().for_each(|h| h.set(0.0));
            let asked = Rc::new(Cell::new(0));
            let seen = asked.clone();
            let getter: Getter = Rc::new(move |_, _| {
                seen.set(seen.get() + 1);
                Box::pin(async { Err(crate::http::remote_error("fapi.binance.com", 429, "7", b"")) })
            });
            *f.getter.borrow_mut() = Some(getter);
            assert!(f.read_price("XAUUSDT").await.is_err());
            assert_eq!(asked.get(), 1);
            // the price, a candle: neither asked of it again while held — a minute at the least, its own 7 s notwithstanding
            for _ in 0..5 {
                let e = f.read_price("XAUUSDT").await.unwrap_err();
                assert!(e.msg.starts_with("币安限流中"), "{e}");
            }
            assert!(f.read_candle("XAUUSDT", 1_795_039_140_000).await.is_err());
            assert_eq!(asked.get(), 1);
            assert!(left(For::Cards) > LIMITED_WAIT_S - 1.0);
            // the stock rule's reads: for the 7 s asked, no longer
            assert!((6.0..7.1).contains(&left(For::Stock)), "{}", left(For::Stock));
            // met by the stock rule's read, the other way round: gold and oil read again after the 7 s
            free();
            assert!(f.stock_bars("AAPLUSDT", 0, 0, 60_000).await.is_err());
            assert_eq!(asked.get(), 2);
            assert!(left(For::Stock) > LIMITED_WAIT_S - 1.0);
            assert!((6.0..7.1).contains(&left(For::Cards)), "{}", left(For::Cards));
            assert!(f.last_trade("AAPLUSDT", 1_000, &[1_000]).await.unwrap_err().msg.starts_with("币安限流中"));
            assert!(f.stock_index("AAPLUSDT").await.unwrap_err().msg.starts_with("币安限流中"));
            assert_eq!(asked.get(), 2);
            // no wait stated: the others' till the clock's minute is over, by which Binance counts
            free();
            let getter: Getter =
                Rc::new(|_, _| Box::pin(async { Err(crate::http::remote_error("fapi.binance.com", 429, "", b"")) }));
            *f.getter.borrow_mut() = Some(getter);
            assert!(f.last_trade("AAPLUSDT", 1_000, &[1_000]).await.is_err());
            assert!(left(For::Stock) > LIMITED_WAIT_S - 1.0);
            let turn = (60_000 - now_ms().rem_euclid(60_000)) as f64 / 1000.0 + 1.0;
            assert!((left(For::Cards) - turn).abs() < 0.5 || turn > 60.5, "{} {turn}", left(For::Cards));
            // a ban (418) asks longer: every read held for as long
            free();
            let getter: Getter =
                Rc::new(|_, _| Box::pin(async { Err(crate::util::RemoteError::retry("HTTP 418: banned", 600)) }));
            *f.getter.borrow_mut() = Some(getter);
            assert!(f.read_price("XAUUSDT").await.is_err());
            assert!(left(For::Cards) > 599.0 && left(For::Stock) > 599.0);
            // … and one that names no wait: every read all the same for a minute, whatever is left of the clock's
            free();
            let getter: Getter = Rc::new(|_, _| Box::pin(async { Err(crate::util::RemoteError::new("HTTP 418: banned")) }));
            *f.getter.borrow_mut() = Some(getter);
            assert!(f.read_price("XAUUSDT").await.is_err());
            assert!((left(For::Cards) - left(For::Stock)).abs() < 0.01 && left(For::Stock) > LIMITED_WAIT_S - 1.0);
            // anything else (a 503): no hold
            free();
            let getter: Getter = Rc::new(|_, _| Box::pin(async { Err(crate::util::RemoteError::new("HTTP 503: down")) }));
            *f.getter.borrow_mut() = Some(getter);
            assert!(f.read_price("XAUUSDT").await.is_err());
            assert!(f.held_until.iter().all(|h| h.get() == 0.0));
        });
    }

    #[test]
    fn the_oldest_candles_are_let_go_whatever_their_symbol() {
        let rt = tokio::runtime::Builder::new_current_thread().enable_all().build().unwrap();
        rt.block_on(async {
            let f = IndexFeed::new(&["xauusdt", "clusdt"], "https://fapi.binance.test", "wss://fstream.binance.test/market");
            let getter: Getter = Rc::new(|_, params| {
                let open = params.iter().find(|(k, _)| k == "startTime").map(|(_, v)| v.parse::<i64>().unwrap()).unwrap();
                Box::pin(async move { Ok(serde_json::json!([[open, "1", "1", "1", "2", "0", open + 59_999]])) })
            });
            *f.getter.borrow_mut() = Some(getter);
            let start = 1_795_039_200_000i64;
            // gold's windows first, then oil's — oil's the newest, and its symbol the first of the keys' order
            for (symbol, from) in [("XAUUSDT", 0), ("CLUSDT", 390)] {
                for i in from..from + 30 {
                    let at = start + i * 900_000;
                    assert!(f.ensure_start(symbol, at, at + 2_000).await.is_some());
                }
            }
            for i in 30..390 {
                let at = start + i * 900_000;
                assert!(f.ensure_start("XAUUSDT", at, at + 2_000).await.is_some());
            }
            // (420 read: at the 401st the 100 oldest let go, 19 more after)
            let candles = f.candles.borrow();
            assert_eq!(candles.len(), 401 - 100 + 19);
            // oil's, the newest, all kept; gold's oldest let go
            assert_eq!(candles.keys().filter(|k| k.0 == "CLUSDT").count(), 30);
            let oldest = candles.keys().map(|k| k.1).min().unwrap();
            assert_eq!(oldest, start + 100 * 900_000 - 60_000);
        });
    }

    #[test]
    fn a_start_line_that_never_reads_is_kept_as_a_few_errors_only() {
        let rt = tokio::runtime::Builder::new_current_thread().enable_all().build().unwrap();
        rt.block_on(async {
            let f = IndexFeed::new(&["xauusdt"], "https://fapi.binance.test", "wss://fstream.binance.test/market");
            let getter: Getter = Rc::new(|_, _| Box::pin(async { Err(crate::util::RemoteError::new("HTTP 503: down")) }));
            *f.getter.borrow_mut() = Some(getter);
            let start = 1_795_039_200_000i64;
            for i in 0..450 {
                let at = start + i * 900_000;
                assert!(f.ensure_start("XAUUSDT", at, at + 2_000).await.is_none());
            }
            let errors = f.candle_error.borrow();
            assert_eq!(errors.len(), 400);
            assert!(errors.keys().all(|(_, minute)| *minute >= start + 50 * 900_000 - 60_000), "the oldest let go");
        });
    }
}

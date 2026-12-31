//! The rule taker, in a process of its own (huice rules.RuleTaker 1.154.27, as the Python version has it).
//!
//! One loop works out the rules' windows of the next day, finds each one's market as Predict lists it, watches its matching
//! status and book before the start, buys what the rule allows, follows its orders to Predict's final word and settles each
//! window on Predict's result. What is kept from huice as it was: the windows and the prices, the sizes and the caps, the order
//! itself (a LIMIT at the rule's price, for all the window may still buy when enough is on offer; its rest withdrawn
//! FILL_READ_MS after its answer; signed to expire EXPIRY_BEFORE_S before the start — in the last two minutes, when Predict
//! would refuse that, two minutes past it: expiry_for), the hash on disk before the request
//! leaves, an answer gone missing (or a 409) looked for by the hash and never sent again, the late fills, the fee taken in
//! shares, the race's clock, the per-second hours, the makers' moment, the wait for matching to open, the in-play rules.
//!
//! For speed: a pushed book is looked at in the very turn that brought it (the WebSocket's reading task calls the look and
//! the order's request starts writing before that task reads the next frame); the order a window would place when the makers'
//! ladder shows is signed beforehand; the connection to Predict is kept warm through the busy stretches; no garbage collector.
//!
//! State lives in ``Taker`` behind a RefCell (``Me``); the async steps borrow it only between their waits, never across one.
pub mod control;
pub mod flow;
pub mod journal;
pub mod look;
pub mod orders;
pub mod presend;
pub mod records;
pub mod stock;
pub mod text;
pub mod trial;
pub mod watch;

use crate::config::{Config, Env, RuleSettings};
use crate::console::{self, Saved};
use crate::index::IndexFeed;
use crate::predict::{Chain, PredictApi};
use crate::rules::{PREFIX, Recs, Rule, is_final, mode_name, never_placed, orders as rec_orders, rid, rule_of};
use crate::store::Store;
use crate::stream::BookStream;
use crate::sync::Event;
use crate::telegram::Telegram;
use crate::util::{DAY_MS, Obj, Py, Shared, clean_error, day_of, jf, money, mono, now_ms};
use crate::wallet::{Wallet, from_wei};
use indexmap::IndexMap;
use rust_decimal::Decimal;
use serde_json::{Value, json};
use std::cell::{Cell, RefCell};
use std::collections::{HashMap, HashSet, VecDeque};
use std::rc::{Rc, Weak};
use tokio::task::JoinHandle;

pub const TICK_S: f64 = 1.0;
pub const PLAN_EVERY_MS: i64 = 60_000;
pub const HORIZON_MS: i64 = 24 * 3_600_000 + 10 * 60_000;
pub const LISTED_AHEAD_MS: i64 = 24 * 3_600_000;
pub const PROBE_EARLY_MS: i64 = 120_000;
pub const PROBE_FAST_S: f64 = 2.0;
pub const PROBE_SLOW_S: f64 = 30.0;
pub const PROBE_LATE_MS: i64 = 5 * 60_000;
/// A US stock window's market not listed: looked for after 2, 4, 8 and then every PROBE_STOCK_S seconds (twelve a batch, and on a
/// day Predict lists none, every batch of it: at PROBE_FAST_S each that is 360 requests a minute of the races' budget).
pub const PROBE_STOCK_S: f64 = 15.0;
pub const NEAR_MS: i64 = 15 * 60_000;
pub const FAST_S: f64 = 2.0;
pub const SLOW_S: f64 = 30.0;
pub const CLOSED_SLOW_S: f64 = 60.0;
pub const OFFER_STATUS_S: f64 = 10.0;
pub const STATUS_RUSH_S: f64 = 0.25;
pub const STATUS_RUSH_MS: i64 = 20_000;
pub const RUSH_READS_MAX: i64 = 240;
pub const QUIET_BEFORE_MS: i64 = 1_000;
pub const QUIET_AFTER_MS: i64 = 15_000;
pub const COURSE_QUIET_MS: i64 = 12_000;
pub const RUSH_QUIET_MS: i64 = 3_000;
pub const RACE_WAIT_S: f64 = 30.0; // the status text and the CSV wait out the race's seconds this long at the most
pub const INDEX_FRESH_MS: i64 = 1_500;
pub const STOP_MS: i64 = 15_000;
/// What a window of a rule switched off says (its market's switch off, or its price 0), and an order of its refused.
pub const RULE_OFF_WORD: &str = "这条规则现在没开（市场开关关了，或价格是 0）";
/// The pre-break premium: Binance's gold mark price over its index in the PREOPEN_MINUTES before CME's daily break (16:55-17:00
/// New York, 05:55-06:00 Beijing in winter), the median of those minutes' closes — read once the break began (PREOPEN_AFTER_MS
/// on, again each PREOPEN_RETRY_MS while it fails, to PREOPEN_UNTIL_MS), kept by day (control:preopen, PREOPEN_KEPT days).
/// XAUUSDT 2026-05-08 … 12-16: under PREOPEN_LOW_BPS (8 mornings) the break's four windows went Up 56% — at rules::PREOPEN_HIGH_BPS
/// or more (58) 91%, the first of them 58 times in 58.
pub const PREOPEN_MINUTES: i64 = 5;
pub const PREOPEN_AFTER_MS: i64 = 5_000;
pub const PREOPEN_UNTIL_MS: i64 = 15 * 60_000;
pub const PREOPEN_RETRY_MS: i64 = 30_000;
pub const PREOPEN_LOW_BPS: f64 = crate::rules::PREOPEN_LOW_BPS;
pub const PREOPEN_KEPT: usize = 90;

/// 黄金休市开场溢价 (Rule::opening): the last ms after the start its orders go out …
pub const OPENING_UNTIL_MS: i64 = 60_000;
/// … how long before the start it begins to look at Binance's samples, over RULE_INDEX_HOLD_S (its run of them may begin
/// before the start) …
pub const OPENING_AHEAD_MS: i64 = 5_000;
/// … the oldest a sample may be at the start to stand for the premium there, and how long after the start one is waited for.
pub const OPENING_OLD_MS: i64 = 2_500;
pub const OPENING_LATE_MS: i64 = 10_000;
/// 黄金休市跌后买跌 (a momentum rule): its seconds around the start — from HEDGE_FROM_MS before it (to STOP_MS before it), and
/// its first HEDGE_UNTIL_MS (from LIVE_START_MS).
pub const HEDGE_FROM_MS: i64 = 60_000;
pub const HEDGE_UNTIL_MS: i64 = 60_000;
/// Before the start: the index this far under the start of the quarter before — XAUUSDT 2026-05-08 … 11-30, a minute ahead:
/// that quarter closed Down 27 times in 27, this one went Down 74% (all Down after a Down quarter: 72%).
pub const HEDGE_MARGIN_BPS: f64 = 0.5;
/// In the course: none bought once the index stands this far over the start (Up leading).
pub const HEDGE_AGAINST_BPS: f64 = 0.5;
/// A 黄金休市 4 档 window set to 0 of its own (RULE_GOLD_SHUT_17xx_CENTS), the rule buying before others.
pub const WINDOW_OFF_WORD: &str = "这一场单独设了 0：开场前不买";

/// Why window ``start_ms`` of ``rule`` is not bought before its start: the rule off, or that window alone.
pub fn off_word(settings: &crate::config::RuleSettings, rule: &crate::rules::Rule) -> &'static str {
    if crate::rules::live_rule(settings, rule) { WINDOW_OFF_WORD } else { RULE_OFF_WORD }
}
pub const RULE_OFF: &str = "这条规则现在没开（市场开关关了，或价格是 0），这张单不发了";
pub const EXPIRY_BEFORE_S: i64 = 5;
/// Predict takes no order signed to expire sooner than this after it arrives ("expiry is too soon (minimum 2 minutes from
/// now)"); EXPIRY_SLACK_S more for the clocks and the way there.
pub const PREDICT_EXPIRY_MIN_S: i64 = 120;
pub const EXPIRY_SLACK_S: i64 = 10;
/// None is sent with less than this left to its signed expiry: Predict would refuse it (it waited on its way; the next look
/// signs it afresh).
pub const SEND_MIN_LEFT_MS: i64 = (PREDICT_EXPIRY_MIN_S + 2) * 1000;
pub const FILL_READ_MS: i64 = 1_500;
pub const LATE_FILL_MS: i64 = 60_000;
pub const REST_MIN_S: f64 = 0.1;
pub const REST_SOON_S: f64 = 0.005;
pub const FOLLOW_EVERY_MS: i64 = 1_000;
/// A fill's real price is in Predict's match events (its record of the order states the shares, not what they cost): read
/// the moment the fill is seen, then again while they do not account for every share of it — EXEC_RETRY_MS on, doubling up
/// to EXEC_RETRY_MAX_MS — and given up when Predict answers EXEC_GIVE_UP_MS after the fill and they still do not (the shares
/// they never named stay booked at the order's limit: never under what they cost). A read that failed is no answer: tried
/// again.
pub const EXEC_RETRY_MS: i64 = 1_000;
pub const EXEC_RETRY_MAX_MS: i64 = 600_000;
pub const EXEC_GIVE_UP_MS: i64 = DAY_MS;
/// A fill is told at the price it was executed at; that price not read this long after the fill was seen, it is told at the
/// order's limit, and said to be.
pub const FILL_TELL_MS: i64 = 3_000;
pub const UNKNOWN_EVERY_MS: i64 = 10_000;
/// A withdrawal Predict confirmed with its record still open this long on (its record may lag the cancel a moment): it did
/// not take — the order is on the book, counted as open, and asked to be withdrawn again.
pub const REMOVE_SETTLE_MS: i64 = 3_000;
/// Asks to withdraw an order still on the book at the follow's pace (FOLLOW_EVERY_MS); past them, every UNKNOWN_EVERY_MS
/// (the key's budget kept for the races) — never given up while it is open, until its signed expiry is GIVE_UP_MS gone.
pub const REMOVE_TRIES: i64 = 5;
pub const GIVE_UP_MS: i64 = 15 * 60_000;
pub const REJECT_PAUSE_MS: i64 = 30_000;
pub const CONNECT_RETRY_MS: i64 = 2_000; // an order that got no connection (nothing sent): the window looks again this soon
pub const MAX_REJECTS: usize = 5;
pub const SETTLE_AFTER_MS: i64 = 120_000;
pub const SETTLE_EVERY_MS: i64 = 60_000;
pub const KEEP_DAYS: i64 = 90;
pub const WARM_MS: i64 = 60_000;
pub const WARM_EVERY_MS: i64 = 30_000;
pub const FAST_LOOK_S: f64 = 1.0;
pub const FAST_STALE_S: f64 = 20.0;
pub const VERIFY_AGAIN_S: f64 = 1.0;
pub const LIVE_START_MS: i64 = 3_000;
pub const LIVE_FULL_MS: i64 = 60_000;
pub const LIVE_STOP_MS: i64 = 15_000;
/// A follow rule (原油休市 4 档 on Binance's premium) buys only on an index and a mark price that are fresh (index::STALE_MS),
/// the two of one moment (their own times this close, ms) …
pub const FOLLOW_PAIR_MS: i64 = 3_000;
/// … and an index that moved within this (ms): in CME's break it creeps on every second; one standing still (as it did before
/// 2026-05-11) says nothing of where the window settles.
pub const FOLLOW_STILL_MS: i64 = 60_000;
/// A follow rule's window is reviewed at these moments (ms before its start: 5 minutes, 2 minutes, 15 seconds — the last its
/// orders may leave before the start), whether it buys or not (Taker::follow_marks) …
pub const FOLLOW_MARKS_MS: [i64; 3] = [300_000, 120_000, 15_000];
/// … each within this after its moment (ms): one missed by more (the service down then) is not taken late.
pub const FOLLOW_MARK_LATE_MS: i64 = 30_000;
/// The status shows this many of those windows' reviews, the latest first (two mornings of the oil break rule).
pub const FOLLOW_REVIEW_SHOWN: usize = 8;

/// A follow rule's side for a window now (Taker::lean): "up" / "down", "" — none, and ``why``; the premium it was judged on
/// (Binance's mark price over its index, basis points; None — not read) and the lead it expects on the side, RULE_OIL_SHUT_MID_BPS
/// taken off (the larger of the two without one).
#[derive(Clone, Debug, PartialEq)]
pub struct Lean {
    pub side: &'static str,
    pub premium: Option<f64>,
    pub edge: f64,
    pub why: String,
}

/// How block() begins when the day's loss line refuses an order (the worst case counted: everything not settled lost).
pub const LOSS_LINE_WORD: &str = "算上没结算的仓位";

/// What kept a look at a follow rule's window from an order — on the window as the look ends (Win::miss), on its record's review
/// after it (look::note_miss): the review then says why a window that chose a side bought nothing. Told, never read by
/// anything that orders.
#[derive(Clone, Debug, PartialEq)]
pub enum Miss {
    /// nothing offered at the price in force (``cents``): the cheapest offer of the side (None: nobody sold it)
    Price { best: Option<f64>, cents: i64 },
    /// an offer at the price that no order takes — under a share, or under Predict's least order —: its shares
    Crumb { shares: f64, cents: i64 },
    /// the day's loss line, all that is not settled counted lost (Taker::risk_left): the day's settled result, the money not
    /// settled, the line and what is left above it
    Stop { pnl: f64, open: f64, floor: f64, left: f64 },
    /// the day's cap (RULE_MAX_DAY_USD): what was spent, the cap
    Cap { spent: f64, cap: f64 },
    /// USDT: what could be spent
    Money { usd: f64 },
    /// matching not open: the status Predict gave
    Closed { status: String },
    /// an order on the market's other side still out
    Other,
    /// no side any more, as the look said it (Lean.why) — one only after a side was chosen
    NoSide { why: String },
    /// no real order at all (Taker::block), an approval too small, a token not told: as the look said it
    Blocked { why: String },
}

impl Miss {
    /// The kind's name on the record.
    pub fn kind(&self) -> &'static str {
        match self {
            Miss::Price { .. } => "price",
            Miss::Crumb { .. } => "crumb",
            Miss::Stop { .. } => "stop",
            Miss::Cap { .. } => "cap",
            Miss::Money { .. } => "money",
            Miss::Closed { .. } => "closed",
            Miss::Other => "other",
            Miss::NoSide { .. } => "noside",
            Miss::Blocked { .. } => "blocked",
        }
    }

    /// The kind's bit among those a window has on its record (Win::missed): one before the start, one in the course.
    pub fn bit(&self, live: bool) -> u32 {
        let at = match self {
            Miss::Price { .. } => 0,
            Miss::Crumb { .. } => 1,
            Miss::Stop { .. } => 2,
            Miss::Cap { .. } => 3,
            Miss::Money { .. } => 4,
            Miss::Closed { .. } => 5,
            Miss::Other => 6,
            Miss::NoSide { .. } => 7,
            Miss::Blocked { .. } => 8,
        };
        1 << (at * 2 + u32::from(live))
    }
}

/// Win::missed: the window bought — nothing more is told of what kept its looks from an order.
pub const MISS_OVER: u32 = 1 << 31;

/// Binance's numbers for a window as a rule on its premium judges them (Taker::premium_view): how far the index is expected to
/// end ahead of the start on each side — (Up, Down), basis points (rules::follow_edges) —, the mark price's premium over the index
/// as read, and in the course where the index stands against the start line each side is judged by — (above the Up one, below
/// the Down one).
#[derive(Clone, Debug, PartialEq)]
pub struct PremiumView {
    pub edges: (f64, f64),
    pub raw: f64,
    pub stands: Option<(f64, f64)>,
}
pub const SWEEP_SHARES: i64 = 20;
pub const SWEEP_PART: i64 = 4;
pub const MAX_OPEN_ORDERS: usize = 3;
pub const LAG_EVERY_S: f64 = 0.1;
pub const SPRINT_MS: i64 = 15 * 60_000;
pub const HOT_BEFORE_MS: i64 = 10_000;
pub const HOT_AFTER_MS: i64 = 120_000;
/// RULE_SNIPE_MS's reads: the seconds after a window's makers' moment they run in (most offers recorded showed 2–15 s after
/// the quarter hour, 7 s the median), at most SNIPE_PARALLEL on their way at once, the whole burst within SNIPE_SHARE of a
/// minute's budget (PREDICT_RATE_PER_MIN) — the key's limit is a minute's: a burst of 15 s spends from it what it takes,
/// not the steady pace the other requests keep — through the main key alone (a spare may be another program's too), and
/// only while that key is free and its budget left this minute (Predict's ratelimit-remaining) stays above SNIPE_RESERVE —
/// an order never refused for reads spent.
pub const SNIPE_FROM_MS: i64 = 500;
pub const SNIPE_UNTIL_MS: i64 = 15_000;
pub const SNIPE_PARALLEL: usize = 3;
pub const SNIPE_SHARE: f64 = 0.5;
pub const SNIPE_RESERVE: i64 = 300;
/// RULE_PRESEND_MS's orders (presend.rs): the wallet's events (each one's fate) subscribed PRESEND_FEED_LEAD_MS ahead of a
/// window's pre-send seconds and kept PRESEND_FEED_TAIL_MS past them, a subscription that failed tried again
/// PRESEND_FEED_RETRY_MS on; one taken with no event of its fate PRESEND_READ_MS on read by its hash — the time a match takes to
/// be settled and shown (2.5 s on 12-04) well past, so a read that finds it cancelled with nothing filled has the whole of it.
/// The key's tokens are never taken below PRESEND_FLOOR by one (half the burst the orders may borrow ahead of the reads kept
/// for the window's own order and the cancels), its budget left this minute never below PRESEND_RESERVE.
pub const PRESEND_FEED_LEAD_MS: i64 = 30_000;
pub const PRESEND_FEED_TAIL_MS: i64 = 10_000;
pub const PRESEND_FEED_RETRY_MS: i64 = 5_000;
pub const PRESEND_READ_MS: i64 = 10_000;
/// How long a pre-sent order holds its shares: from its leaving to the event of its fate (0.27 to 0.30 s on the gold markets,
/// 12-09 … 12-23) — for the pace the status names.
pub const PRESEND_FLIGHT_MS: i64 = 280;
/// Predict's word of a pre-sent order come this long after its leaving (twice the usual) or later is slow: its window's
/// pre-sent orders leave evenly through that wait from then on (presend::presend_spread), and the race's line says so
/// (12-24 02:00: 1.5 s a word — three on their way, the next 1.4 s later). A wait past PRESEND_TOLD_MOST_MS, or one that
/// ends before it began, is no measure of Predict (two clocks that do not go together) and counts for nothing.
pub const PRESEND_SLOW_MS: i64 = 2 * PRESEND_FLIGHT_MS;
pub const PRESEND_TOLD_MOST_MS: i64 = 60_000;
/// How old the moment a pre-sent order's fate left shares free may be for a look to go by it (ms): past that the look was
/// not set off by it — and a word's arrival further back than that, or ahead of the clock, is not taken for the moment at
/// all (the taker's own clock then: Win.freed).
pub const FREED_FRESH_MS: i64 = 2_000;
/// A pre-sent order's expiry from its signing (s): it is matched or cancelled within its speed bump, never rests — an order
/// lost to sight is given up GIVE_UP_MS after it, not hours on at the window's start (Predict's least: PREDICT_EXPIRY_MIN_S)
pub const PRESEND_EXPIRY_S: i64 = 300;
/// The reads in a row that find no order Predict gave an id to — or say nothing of one whose answer was lost — read again at
/// FOLLOW_EVERY_MS; then at UNKNOWN_EVERY_MS
pub const UNSEEN_FAST: i64 = 5;
pub const PRESEND_FLOOR: f64 = 1.0 - crate::predict::Pacer::BURST / 2.0;
pub const PRESEND_RESERVE: i64 = 300;
/// The REST reads' own clock: looked at this often while the taker checks every second — a quiet book wakes no turn, and the
/// reads went no faster than the turns (one a second) before.
pub const VERIFY_POLL_S: f64 = 0.01;
pub const ALLOWANCE_MS: i64 = 60_000;
/// (the Python version's 10**40 is past u128: an allowance read on-chain saturates at u128::MAX, so 10**37 tells the same apart —
/// the "approve max" allowance from any finite one an order could spend)
pub const ALLOWANCE_UNLIMITED: u128 = 10_000_000_000_000_000_000_000_000_000_000_000_000;
pub const ALLOWANCE_LONG_MS: i64 = 3_600_000;
/// The last check's refusals whose window is looked at again at once (HELD_BACK_MAX times in a row at the most) rather than
/// REJECT_PAUSE_MS on: nothing wrong with the window — settings changed under the order, the course's guard, the order's
/// signed expiry come too near on its way (signed again at the next look), the taker busy at that instant.
/// (Known by the words they begin with: each said by these names alone.)
pub const RECHECKED: [&str; 7] = [SETTINGS_MOVED, BY_COURSE, BY_PREMIUM, BY_QUARTER, BY_SIGNAL, EXPIRY_NEAR, STATE_BUSY];
pub const SETTINGS_MOVED: &str = "规则吃单的设置刚改过，这张单不发了（下一轮按新设置重新判断）";
pub const EXPIRY_NEAR: &str = "距订单签的到期时间不足 2 分钟（Predict 不收这样的单）：这张不发了，下一轮重新签";
pub const STATE_BUSY: &str = "内部状态正忙，这张单不发了（下一轮重新判断）";
pub const BY_COURSE: &str = "盘中：";
pub const BY_PREMIUM: &str = "按价差：";
pub const BY_QUARTER: &str = "上一个 15 分钟：";
pub const BY_SIGNAL: &str = "美股信号：";
pub const HELD_BACK_MAX: i64 = 3;
pub const CONFLICT_GRACE_MS: i64 = 90_000;
pub const CONFLICT_MISSES: i64 = 6;
/// The withdrawals at a stop, asked again each second until every order is off the book: LAST_WITHDRAW_S at the most — within
/// systemd's TimeoutStopSec, with SEND_WAIT_S and the flushes —, no round of them longer than WITHDRAW_ROUND_S (s).
pub const LAST_WITHDRAW_S: f64 = 12.0;
pub const WITHDRAW_ROUND_S: f64 = 5.0;
/// The read before an open order's withdrawal may keep it waiting this long (s): past it the order is withdrawn unread.
pub const READ_PATIENCE_S: f64 = 2.0;
/// A turn waits this long at the most for the orders it follows (s): one slow answer holds up neither the others nor the loop.
pub const FOLLOW_HOLD_S: f64 = 2.5;
pub const BALANCE_BUSY_MS: i64 = 20_000;
pub const BALANCE_IDLE_MS: i64 = 120_000;
/// A balance read that failed is tried again this long on, twice that after a second failure in a row, … at most
/// BALANCE_RETRY_MAX_MS (on its own clock: the busy stretches' BALANCE_BUSY_MS never hurries it).
pub const BALANCE_RETRY_MS: i64 = 15_000;
pub const BALANCE_RETRY_MAX_MS: i64 = 60_000;
pub const BALANCE_LAG_MS: i64 = 10_000;
pub const RECENT_MS: i64 = 2 * DAY_MS;

/// The CME holiday calendar's last days, told in /check, the status and once a day.
pub const CALENDAR_WARN_DAYS: i64 = 30;
/// What the operator is to do about it: the days after, added while the service runs.
pub const CALENDAR_ADD: &str = "把之后的日子加上，当场生效：给机器人发 /set CME_CLOSED_DAYS 日期（全天休市）、/set CME_EARLY_DAYS 日期（提前收市），几天用逗号分开";
pub const SEND_WAIT_S: f64 = 25.0;
pub const READY_RETRY_MS: i64 = 60_000;
pub const STRIKE_EVERY_MS: i64 = 5_000;
pub const STRIKE_FOR_MS: i64 = 180_000;
pub const WARM_CONN_S: f64 = 2.0;
/// Connections kept ready for the orders that go out one on another's heels: from WARM_AHEAD_MS before the first of them
/// (an order's POST takes a connection 3 s fresh at the most) WARM_CONNS for a window's pre-sending, one for each US stock
/// window about to be bought, WARM_CONNS_MOST at the most.
pub const WARM_AHEAD_MS: i64 = 2_000;
pub const WARM_CONNS: usize = 4;
pub const WARM_CONNS_MOST: usize = 8;
/// A market seen open for matching is asked its status again once that was so long ago (ms), its window's makers' moment or
/// start near (flow::warm): one Predict halted meanwhile would refuse every order.
pub const STATUS_OLD_MS: i64 = 20 * 60_000;
pub const SIGN_CACHE: usize = 64;

/// What a market on a protocol of Predict's that this version does not know is not bought for.
pub const UNKNOWN_PROTOCOL: &str = "市场在 Predict 的一种新协议上，这个版本不认识，不做";

pub fn mode_rank(mode: &str) -> i32 {
    match mode {
        "paper" => 1,
        "on" => 2,
        _ => 0,
    }
}

/// A window the taker follows (the Python version's ``w`` dict): one object a window, shared by the steps that look at it.
#[derive(Default)]
pub struct Win {
    pub rule: &'static str,
    pub start: i64,
    pub market: Option<Obj>,
    /// Predict lists its market on a protocol unknown here (predict::protocol_of): not taken as its market
    pub unknown_protocol: bool,
    /// how often its market was let go because Predict moved it to its other protocol (flow::find_again)
    pub moves: u32,
    pub listed_ms: i64,
    pub open_ms: i64,
    pub probe_ms: i64,
    /// how many looks for its market found none yet
    pub probes: u32,
    pub look_ms: i64,
    pub status_ms: i64,
    pub offer: bool,
    /// that offer worth an order of the window's own (Predict's least, 1 USDT: look::orderable) — what holds the pre-sending back
    /// and, in its seconds, ends it; a crumb no order takes does neither
    pub offer_orderable: bool,
    pub word: String,
    /// the watch: the offers' coming and going (WATCH)
    pub seen: Option<Obj>,
    pub busy: bool,
    pub again: bool,
    /// its market's book changed and another window of the market took the mark (Taker::take_mark): this one's look is due
    /// all the same — the change is each window's to see
    pub changed: bool,
    pub kept: bool,
    pub look_wall: i64,
    pub fresh: bool,
    pub index_wall: i64,
    pub indexed: i64,
    pub book_at: (i64, i64),
    /// the book of the last look a REST read brought (no push had it then)
    pub book_rest: bool,
    pub there: f64,
    /// monotonic: the window's last REST read beside the pushes
    pub rest_at: Option<f64>,
    pub open_wall: i64,
    pub rush_wall: i64,
    pub rush_reads: i64,
    pub rushed: bool,
    pub rush_error: String,
    pub rush_task: Option<JoinHandle<()>>,
    /// the look's status read of a market not yet open, beside it (flow::verify_status): one at a time
    pub status_task: Option<JoinHandle<()>>,
    pub open_told: bool,
    pub held_back: i64,
    pub strike: Option<Decimal>,
    pub strike_ms: i64,
    pub strike_task: Option<JoinHandle<()>>,
    pub candle_task: Option<JoinHandle<()>>,
    /// RULE_PRESEND_MS: the window's last pre-sent order (the clock's ms), how many it sent this run, and none more (an offer
    /// at its price seen, one of them matched, Predict refused one)
    pub presend_last: i64,
    pub presend_n: u64,
    pub presend_over: bool,
    /// its pre-sent orders that met nothing: how long Predict's word of the last took from its leaving (ms) and when it came
    /// (the clock's ms) — the pace follows it while it is slow (presend::presend_spread) —, and every one's wait, the
    /// shortest first (their count, median and longest on the record: presend_told)
    pub presend_told: Option<(i64, i64)>,
    pub presend_tolds: Vec<i64>,
    /// where those waits went, by Predict's own stamps of its words (rules::word_parts; the shortest first each): from the
    /// order's leaving to Predict's deciding, from that to the word's coming here — and from Predict's taking the order to
    /// its deciding, by its clock alone, with the rest of each such wait (rules::rest_of: both ways together; their counts
    /// and medians on the record: presend_parts, presend_bump)
    pub presend_decided: Vec<i64>,
    pub presend_way: Vec<i64>,
    pub presend_bump: Vec<i64>,
    pub presend_rest: Vec<i64>,
    /// when a pre-sent order's fate left shares of the window free with an offer in its last sight (the wall's ms — the word's
    /// arrival, not the taker's getting round to it: what lies between is the taker's own time; 0: none since its last look,
    /// or since a look not run let it go), and the one the look under way was set off by: its order waited for that word,
    /// not for the taker
    pub freed: i64,
    pub freed_wall: i64,
    /// a follow rule's side for the window as its last look chose it from Binance's premium ("" — none yet): side()
    pub chosen: &'static str,
    /// that look's premium (the mark price over the index) and the lead it expects on the side chosen, basis points: on the order
    pub lean: Option<(f64, f64)>,
    /// a follow rule's window: what kept the look just run from an order (set where the look ends without one, taken after it:
    /// look::note_miss); the kinds its record's review holds so far (Miss::bit; MISS_OVER once it bought) and the cheapest
    /// offer written there for a price too high (tenths of a cent, 0: none) — before the start, in the course —, and the side
    /// those of a side were told for
    pub miss: Option<Miss>,
    pub missed: u32,
    pub miss_low: [i64; 2],
    pub miss_side: &'static str,
    /// RULE_INDEX_HOLD_S: the go Binance's samples have said without a break ("": none — a follow rule's side, or the rule's own
    /// side for a judge's or the hedge's yes), the first sample's own time and the last's (flow::hold_left)
    pub streak: &'static str,
    pub streak_from: i64,
    pub streak_seen: i64,
    /// a US stock window's numbers and steps (stock.rs): D and the close it ended on (or why not), S and M, the side its signal
    /// set and why not, the steps asked for
    pub stock: Option<Obj>,
    /// a US stock window's speed record while it is followed — how long Binance took, when its look was made, what its book
    /// held at the rule's price meanwhile —, on its record once it is let go (Taker::stock_out). Told only
    pub speed: stock::StockSpeed,
}

impl Win {
    pub fn rule(&self) -> &'static Rule {
        rule_of(self.rule).expect("a window's rule is one of RULES")
    }
    /// The side the window buys: a follow rule's as its last look chose it ("" before any), a fixed rule's own.
    pub fn side(&self) -> &'static str {
        let rule = self.rule();
        if rule.follow || rule.stock() { self.chosen } else { rule.side }
    }
    pub fn mid(&self) -> Option<String> {
        self.market.as_ref().map(|m| m.get("id").map(crate::util::py_str).unwrap_or_default())
    }
    pub fn watch(&mut self) -> &mut Obj {
        self.seen.get_or_insert_with(crate::rules::watch_default)
    }
    pub fn end(&self) -> i64 {
        self.rule().spec().end_of(self.start)
    }
}

pub type W = Rc<RefCell<Win>>;
pub type Me = Rc<RefCell<Taker>>;

/// What the fills told at one price and booked at another since came to: how many orders, their cost as told and as booked
/// now, and what the settled P&L changed by.
#[derive(Clone, Copy, Debug, Default, PartialEq)]
pub struct Repriced {
    pub orders: usize,
    pub before: f64,
    pub after: f64,
    pub pnl: f64,
}

/// (hash, signature) of the orders signed beforehand, by what makes the order.
pub type Signed = IndexMap<String, (String, String)>;

pub struct Taker {
    pub config: Config,
    pub store: Store,
    pub clock: Option<Rc<Cell<i64>>>,
    pub env_mode: String,
    pub base_env: Env,
    pub settings: Shared<RuleSettings>,
    pub loss_cap: f64,
    pub saved_settings: Saved,
    pub settings_dropped: Vec<String>,
    /// counted up at every change of the settings: the page reads them again when it moved
    pub settings_epoch: u64,
    pub review_held: HashMap<i64, (i64, Value)>,
    /// the last 30 days' order timing as last worked out (when, what): speed_30d
    pub speed_held: RefCell<Option<(i64, Option<Obj>)>>,
    pub wallet: Option<Rc<Wallet>>,
    pub api: Rc<PredictApi>,
    pub chain: Option<Rc<Chain>>,
    pub stream: Rc<BookStream>,
    pub index: Option<Rc<IndexFeed>>,
    pub telegram: Option<Rc<Telegram>>,
    pub paused: String,
    pub loss_floor_at: Obj,
    /// The day the loss stop was reached on ({"day", "pnl", "floor", "at"}): it holds that whole day (control:loss_stop).
    pub loss_stop: Obj,
    pub ready_error: String,
    pub account_checked: bool,
    pub account_error: String,
    pub ready_ms: i64,
    pub usdt: Option<u128>,
    pub bnb: Option<u128>,
    pub balance_ms: i64,
    pub balance_asked_ms: i64,
    pub balance_error: String,
    /// no balance read before this (the clock's ms): a failed read's backoff; 0 when the last read was good
    pub balance_retry_ms: i64,
    /// failed balance reads in a row
    pub balance_fails: u32,
    pub allowance: HashMap<String, (i64, u128)>,
    pub allowance_task: Option<JoinHandle<()>>,
    pub fast: bool,
    pub warm_ms: i64,
    pub warmed: bool,
    pub warming: Option<JoinHandle<()>>,
    pub verifying: Option<JoinHandle<()>>,
    /// RULE_SNIPE_MS's reads on their way (at most SNIPE_PARALLEL)
    pub sniping: Vec<JoinHandle<()>>,
    /// monotonic: the last of them asked
    pub snipe_at: f64,
    pub snipes: u64,
    /// RULE_PRESEND_MS: the wallet's events (each pre-sent order's fate: taken out as they are read), when they were last opened
    pub presend_feed: Option<Rc<crate::stream::WalletFeed>>,
    pub presend_feed_ms: i64,
    /// the pre-sent orders whose fate the events have yet to tell: their hash -> their record's key
    pub presend_live: HashMap<String, String>,
    /// of those, the ones Predict's event says it took: their hash -> its own stamp of that (its clock's ms) — for the
    /// order's fate, which says how long Predict took from there; forgotten with the order
    pub presend_taken: HashMap<String, i64>,
    /// the markets whose windows had shares come free (a pre-sent order let go) with an offer at the rule's price last seen:
    /// looked at as soon as the taker is free (presend_tick)
    pub presend_freed: Vec<String>,
    /// the pre-sent orders sent, matched, skipped for the key's tokens; why they are held ("" while they may go)
    pub presends: u64,
    pub presend_matched: u64,
    pub presend_waits: u64,
    pub presend_held: String,
    /// a connection being opened to be kept ready (flow::keep_warm, out of the busy stretches)
    pub prewarming: Option<JoinHandle<()>>,
    pub verify_at: f64,
    pub verifies: u64,
    pub verify_diffs: u64,
    pub fast_looks: u64,
    pub status_reads: u64,
    pub first_ticks: u64,
    pub index_looks: u64,
    pub index_late: u64,
    pub verify_error: String,
    pub verify_ms: VecDeque<i64>,
    pub loop_lags: VecDeque<f64>,
    pub side_tasks: Vec<JoinHandle<()>>,
    pub sends: Vec<JoinHandle<()>>,
    pub running: bool,
    pub started_ms: i64,
    pub ticks: u64,
    pub looked: u64,
    pub track: IndexMap<String, W>,
    pub by_market: HashMap<String, String>,
    /// the followed markets' books and this taker's orders written down as they happen (RULE_RECORD); None: not recorded
    pub recorder: Option<Rc<crate::record::Recorder>>,
    pub planned_ms: i64,
    /// hash -> slug while its request is out
    pub sending: HashMap<String, String>,
    /// ...and the settings its look decided it under
    pub decided: HashMap<String, Shared<RuleSettings>>,
    pub signed: Signed,
    pub presigned: u64,
    pub presign_hits: u64,
    pub journal: journal::Journal,
    /// the pre-sent orders let go, by their hash, until they were looked for once more in the match events (journal.rs)
    pub let_go: IndexMap<String, journal::LetGo>,
    pub checking_let_go: Option<JoinHandle<()>>,
    /// the operator's own tests of the last days (/test, /trial): when, and what each spent
    pub tests: HashMap<String, (i64, f64)>,
    /// Predict named an order by another hash than ours: told once
    pub hash_told: bool,
    pub errors: VecDeque<(i64, String)>,
    pub error: String,
    pub stop: Rc<Event>,
    pub wakeup: Rc<Event>,
    pub reads: u64,
    pub region: String,
    /// This process's own program, as /proc names it (util::replaced; a test has a link of its own)
    pub exe: std::path::PathBuf,
    pub recs: records::Records,
    /// The real orders (record id, hash) with a fill whose price is still to be read from Predict's match events, or still
    /// to be told (orders::executions).
    pub pricing: std::collections::BTreeSet<(String, String)>,
    /// the orders a read of the match events asks about (MATCH_HASHES; fewer while a read's pages do not hold all of theirs)
    pub exec_batch: usize,
    /// The fills told at one price and booked at another since: gathered for one line.
    pub repriced: Repriced,
    /// The rule each window key is (rules::rule_for_key), kept: a key's rule never changes
    pub key_rules: RefCell<HashMap<String, Option<&'static str>>>,
    /// The rules whose recent form is under their price's break-even, alarmed once each until it is not (check_form)
    pub form_alarmed: std::collections::BTreeSet<String>,
    /// Each morning's pre-break premium by its Beijing day: {"start", "bps" (the median), "min", "max", "n"} (PREOPEN_*)
    pub preopen: std::collections::BTreeMap<String, Obj>,
    pub preopen_task: Option<JoinHandle<()>>,
    pub preopen_tried: i64,
    /// the US stock rule's last batches (stock.rs: control:stock) and its reads on their way
    pub stock_log: VecDeque<Obj>,
    pub stock_tasks: Vec<JoinHandle<()>>,
    /// how long an order with no journal line waits for its record to reach the disk (s)
    pub flush_wait_s: f64,
    /// the pause between the order test's looks for an order whose answer was lost (s)
    pub lookup_s: f64,
    /// how long a trial waits for the wallet's events to be subscribed before its first order (s)
    pub feed_wait_s: f64,
    /// an order test under way (one at a time: a second asked meanwhile is told so, not run)
    pub testing: bool,
    /// a /speed measurement under way (one at a time)
    pub speeding: bool,
    /// a /trial under way (one at a time, and neither the order test nor the speed test beside it)
    pub trialing: bool,
    /// a recording read for /replay (one at a time: each takes a few times its size in memory while it is worked out)
    pub replaying: bool,
    /// the orders (their hashes) being followed now: one read at a time each
    pub following: HashSet<String>,
    /// the state database's daily copy: the day (Beijing) one was last made or found, when one was last tried, the try under way
    pub backup_day: String,
    pub backup_ms: i64,
    pub backing_up: Option<JoinHandle<()>>,
    pub backup_error: String,
    /// what the account has won and nobody claimed for a day, the day it was read (watch::mind_claims), the read's last try
    /// and its task
    pub claims: Option<(String, crate::predict::Unclaimed)>,
    pub claims_ms: i64,
    pub claiming: Option<JoinHandle<()>>,
    /// the failures that last (watch.rs), by name, and when they were last looked for
    pub troubles: IndexMap<&'static str, watch::Trouble>,
    pub troubles_ms: i64,
    /// what the exchanges were last needed for by real orders (Taker::needs)
    pub needed: std::collections::BTreeMap<&'static str, watch::RealOrders>,
    /// the last turn's moment on this machine's clock (ms) and on the one that only goes on (s): mind_clock
    pub clock_seen: (i64, f64),
    /// the push and index connections' loops that ended by themselves (BookStream::ended, IndexFeed::ended), those said
    pub ended_seen: u64,
    /// a /peers comparison under way (one at a time: each is pages of match events)
    pub comparing: bool,
    /// a self-check under way (one at a time)
    pub checking: bool,
    /// the last day of the CME holiday calendar (CME_CLOSED_DAYS / CME_EARLY_DAYS, as set at the start), and the Beijing day
    /// its running out was last told
    pub cal_last: Option<crate::util::Date>,
    pub cal_told: String,
    /// The last holiday evening told of (plan(): its hour's start), and when they are looked for next
    pub holiday_told: i64,
    pub holiday_next_ms: i64,
}

pub struct Parts {
    pub config: Config,
    pub store: Store,
    pub api: Option<Rc<PredictApi>>,
    pub wallet: Option<Rc<Wallet>>,
    pub chain: Option<Option<Rc<Chain>>>,
    pub stream: Option<Rc<BookStream>>,
    pub index: Option<Rc<IndexFeed>>,
    pub telegram: Option<Rc<Telegram>>,
    pub clock: Option<Rc<Cell<i64>>>,
    pub base_env: Option<Env>,
}

impl Taker {
    pub fn new(p: Parts) -> Result<Taker, String> {
        let Parts { config, mut store, api, wallet, chain, stream, index, telegram, clock, base_env } = p;
        // the rows the store could not read: moved aside as they were (unreadable:<key>) and, when one held the taker's state or
        // a record, the taker started paused — a pause, a loss stop, a setting or an order of it missed would let it buy what it
        // should not
        let mut damaged = vec![];
        for (key, text) in std::mem::take(&mut store.unreadable) {
            store.put(&format!("unreadable:{key}"), &json!(text));
            store.delete_keys(std::slice::from_ref(&key));
            if key.starts_with("control:") || key.starts_with(PREFIX) {
                damaged.push(key);
            }
        }
        let env_mode = config.rules.mode.clone();
        let saved_mode = store.get_str("control:mode");
        let mode = if mode_rank(&saved_mode) < mode_rank(&env_mode)
            && !saved_mode.is_empty()
            && ["off", "paper", "on"].contains(&saved_mode.as_str())
        {
            saved_mode
        } else {
            env_mode.clone()
        };
        let base_env: Env = base_env
            .unwrap_or_else(|| console::current(&config.rules, config.max_daily_loss_usd).into_iter().collect())
            .into_iter()
            .filter(|(k, _)| crate::config::rule_name(k) && k != "RULE_TAKER")
            .collect();
        let saved: Saved = store
            .get(console::SAVED)
            .and_then(|v| v.as_object().cloned())
            .map(|o| o.iter().map(|(k, v)| (k.clone(), crate::util::py_str(v))).collect())
            .unwrap_or_default();
        let (settings, loss_cap, saved_settings, settings_dropped) = console::settle_saved(&base_env, &saved, &mode)?;
        crate::clock::configure(Some(settings.cme_early.days.clone()), Some(settings.cme_closed.days.clone()));
        if !settings_dropped.is_empty() {
            let as_json: serde_json::Map<String, Value> = saved_settings.iter().map(|(k, v)| (k.clone(), json!(v))).collect();
            store.put(console::SAVED, &Value::Object(as_json));
        }
        let wallet = match wallet {
            Some(w) => Some(w),
            None if !config.private_key.is_empty() => {
                Some(Rc::new(Wallet::new(&config.private_key, config.chain_id, &config.account)?))
            }
            None => None,
        };
        let live: Rc<dyn crate::predict::Transport> = Rc::new(crate::predict::Live);
        let api = api.unwrap_or_else(|| {
            Rc::new(
                PredictApi::new(
                    crate::predict::api_base(config.chain_id),
                    &config.api_key,
                    wallet.clone(),
                    config.rate_per_min,
                    live.clone(),
                )
                .with_spares(&config.api_spares),
            )
        });
        let chain = match chain {
            Some(c) => c,
            None => wallet.clone().map(|w| {
                let url = if config.rpc_url.is_empty() {
                    crate::predict::rpc_url(config.chain_id).to_string()
                } else {
                    config.rpc_url.clone()
                };
                Rc::new(Chain::new(&url, w, live.clone()))
            }),
        };
        let stream = stream.unwrap_or_else(|| Rc::new(BookStream::new(&config.api_key, config.ws_connections)));
        // the books written down as they arrive, beside the state database (none for a state kept in memory)
        let recorder = match crate::record::folder_of(&store.path).filter(|_| config.record) {
            Some(dir) => match crate::record::Recorder::open(&dir, config.record_days, crate::record::CAP_BYTES) {
                Ok(r) => Some(Rc::new(r)),
                Err(e) => {
                    crate::warn!("规则吃单：盘口录制的文件夹打不开（{}），这次运行不录制", e.kind());
                    None
                }
            },
            None => None,
        };
        *stream.recorder.borrow_mut() = recorder.clone();
        let paused = store.get_str("control:paused");
        let loss_floor_at = store.get("control:loss_floor").and_then(|v| v.as_object().cloned()).unwrap_or_default();
        let loss_stop = store.get("control:loss_stop").and_then(|v| v.as_object().cloned()).unwrap_or_default();
        let stock_log: VecDeque<Obj> = store
            .get("control:stock")
            .and_then(|v| v.as_array().cloned())
            .map(|a| a.into_iter().filter_map(|v| v.as_object().cloned()).collect())
            .unwrap_or_default();
        let preopen: std::collections::BTreeMap<String, Obj> = store
            .get("control:preopen")
            .and_then(|v| v.as_object().cloned())
            .map(|m| m.into_iter().filter_map(|(k, v)| v.as_object().cloned().map(|o| (k, o))).collect())
            .unwrap_or_default();
        let account_checked = !wallet.as_ref().map(|w| !w.predict_account.is_empty()).unwrap_or(false);
        let recs: Recs = store
            .take_prefix(PREFIX)
            .into_iter()
            .filter_map(|(k, v)| v.as_object().cloned().map(|o| (k[PREFIX.len()..].to_string(), o)))
            .collect();
        let region = config.region.clone();
        let mut t = Taker {
            config,
            store,
            clock,
            env_mode,
            base_env,
            settings: settings.into(),
            loss_cap,
            saved_settings,
            settings_dropped,
            settings_epoch: crate::util::now_ms() as u64, // (no number of an earlier run's: a page left open reads the settings anew)
            review_held: HashMap::new(),
            speed_held: RefCell::new(None),
            wallet,
            api,
            chain,
            stream,
            index,
            telegram,
            paused,
            loss_floor_at,
            loss_stop,
            ready_error: "尚未登录 Predict".into(),
            account_checked,
            account_error: String::new(),
            ready_ms: 0,
            usdt: None,
            bnb: None,
            balance_ms: 0,
            balance_asked_ms: 0,
            balance_error: String::new(),
            balance_retry_ms: 0,
            balance_fails: 0,
            allowance: HashMap::new(),
            allowance_task: None,
            fast: false,
            warm_ms: 0,
            warmed: false,
            warming: None,
            verifying: None,
            sniping: vec![],
            snipe_at: 0.0,
            snipes: 0,
            presend_feed: None,
            presend_feed_ms: 0,
            presend_live: HashMap::new(),
            presend_taken: HashMap::new(),
            presend_freed: vec![],
            presends: 0,
            presend_matched: 0,
            presend_waits: 0,
            presend_held: String::new(),
            prewarming: None,
            verify_at: 0.0,
            verifies: 0,
            verify_diffs: 0,
            fast_looks: 0,
            status_reads: 0,
            first_ticks: 0,
            index_looks: 0,
            index_late: 0,
            verify_error: String::new(),
            verify_ms: VecDeque::new(),
            loop_lags: VecDeque::new(),
            side_tasks: vec![],
            sends: vec![],
            running: false,
            started_ms: 0,
            ticks: 0,
            looked: 0,
            track: IndexMap::new(),
            by_market: HashMap::new(),
            recorder,
            planned_ms: 0,
            sending: HashMap::new(),
            decided: HashMap::new(),
            signed: IndexMap::new(),
            presigned: 0,
            presign_hits: 0,
            journal: Default::default(),
            let_go: IndexMap::new(),
            checking_let_go: None,
            tests: HashMap::new(),
            hash_told: false,
            errors: VecDeque::new(),
            error: String::new(),
            stop: Rc::new(Event::new()),
            wakeup: Rc::new(Event::new()),
            reads: 0,
            region,
            exe: "/proc/self/exe".into(),
            recs: records::Records::new(recs),
            pricing: Default::default(),
            exec_batch: crate::predict::MATCH_HASHES,
            repriced: Repriced::default(),
            key_rules: RefCell::new(HashMap::new()),
            form_alarmed: std::collections::BTreeSet::new(),
            preopen,
            preopen_task: None,
            preopen_tried: 0,
            stock_log,
            stock_tasks: vec![],
            flush_wait_s: 10.0,
            lookup_s: control::TEST_LOOKUP_S,
            feed_wait_s: trial::TRIAL_FEED_WAIT_S,
            testing: false,
            speeding: false,
            trialing: false,
            replaying: false,
            following: HashSet::new(),
            backup_day: String::new(),
            backup_ms: 0,
            backing_up: None,
            backup_error: String::new(),
            claims: None,
            claims_ms: 0,
            claiming: None,
            troubles: IndexMap::new(),
            troubles_ms: 0,
            needed: Default::default(),
            clock_seen: (0, 0.0),
            ended_seen: 0,
            comparing: false,
            checking: false,
            cal_last: crate::clock::calendar().last_day(),
            cal_told: String::new(),
            holiday_told: 0,
            holiday_next_ms: 0,
        };
        let mut held = vec![];
        if !damaged.is_empty() {
            held.push(format!("数据库里 {} 读不出来（原样移到了 unreadable: 开头的键下）", damaged.join("、")));
        }
        if let Some(why) = t.recover() {
            held.push(why);
        }
        if !held.is_empty() {
            t.paused = format!("{}：先暂停，查清后 /resume", held.join("；"));
            let paused = json!(t.paused);
            t.store.put("control:paused", &paused);
            t.alarm(&format!("⛔ 规则吃单启动时已暂停：{}", t.paused));
        }
        let tests: Vec<(String, Value)> =
            ["test:", "trial:"].iter().flat_map(|p| t.store.items(p)).map(|(k, v)| (k.clone(), v.clone())).collect();
        for (key, found) in tests {
            t.count_test(&key, &found);
        }
        // the fills whose price is not Predict's own yet — those of a version that booked them at the order's limit among them
        t.pricing = t
            .recs
            .iter()
            .flat_map(|(k, r)| {
                rec_orders(r)
                    .filter(|o| crate::rules::price_wanted(o) || crate::rules::untold(o) > crate::util::DUST)
                    .map(|o| (k.clone(), o.s("hash")))
                    .collect::<Vec<_>>()
            })
            .collect();
        Ok(t)
    }

    // -- plumbing --
    pub fn now(&self) -> i64 {
        self.clock.as_ref().map(|c| c.get()).unwrap_or_else(now_ms)
    }

    pub fn key_of(&self, slug: &str, mode: Option<&str>) -> String {
        rid(slug, mode.unwrap_or_else(|| self.mode_for(slug)))
    }

    /// The pre-break premium of the break begun at ``start``, from its minutes' ``closes`` (bps): kept by day, saved, alarmed
    /// when under PREOPEN_LOW_BPS.
    pub fn note_preopen(&mut self, start: i64, closes: &[f64]) {
        if closes.is_empty() {
            return;
        }
        let mut sorted = closes.to_vec();
        sorted.sort_by(|a, b| a.partial_cmp(b).unwrap_or(std::cmp::Ordering::Equal));
        let n = sorted.len();
        let median = if n % 2 == 1 { sorted[n / 2] } else { (sorted[n / 2 - 1] + sorted[n / 2]) / 2.0 };
        let mut kept = Obj::new();
        kept.insert("start".into(), json!(start));
        kept.insert("bps".into(), jf(crate::util::round_to(median, 3)));
        kept.insert("min".into(), jf(crate::util::round_to(sorted[0], 3)));
        kept.insert("max".into(), jf(crate::util::round_to(sorted[n - 1], 3)));
        kept.insert("n".into(), json!(n));
        self.preopen.insert(day_of(start), kept);
        while self.preopen.len() > PREOPEN_KEPT {
            self.preopen.pop_first();
        }
        let saved: serde_json::Map<String, Value> =
            self.preopen.iter().map(|(k, v)| (k.clone(), Value::Object(v.clone()))).collect();
        self.store.put("control:preopen", &Value::Object(saved));
        if median < PREOPEN_LOW_BPS {
            self.alarm(&format!(
                "⚠️ 规则吃单：今天黄金休市前 {PREOPEN_MINUTES} 分钟溢价 {median:+.1} 基点（低于 {}）。2026-05 以来这种早上休市 4 档涨约一半（平常约 85%）；盘中按价差判断会少买或不买涨，跌后买跌在这种早上更准",
                crate::util::g(PREOPEN_LOW_BPS)
            ));
        }
    }

    /// The latest pre-break premium kept, within a day of ``now``: (its Beijing day, the median); None without one.
    pub fn preopen_latest(&self, now: i64) -> Option<(String, f64)> {
        self.preopen.iter().next_back().filter(|(_, p)| now - p.i("start") < DAY_MS).map(|(day, p)| (day.clone(), p.f("bps")))
    }

    /// After a real window of rule ``key`` settled: its last FORM_WINDOWS settled windows won less than their average price
    /// needs (rules::recent_form) — alarmed once, until the form is back over it.
    pub fn check_form(&mut self, key: &str) {
        let form = crate::rules::recent_form(&self.recs, key, crate::rules::FORM_WINDOWS);
        match form.filter(|f| f.t("below")) {
            Some(f) => {
                if self.form_alarmed.insert(key.to_string()) {
                    let name = rule_of(key).map(|r| r.name).unwrap_or(key);
                    self.alarm(&format!(
                        "⚠️ 规则吃单：{name} {}：最近的结果不够这个价格要的胜率。看看要不要先停（价格设 0）或改成只记录（RULE_PAPER_RULES），/review 看明细",
                        crate::rules::form_text(&f)
                    ));
                }
            }
            None => {
                self.form_alarmed.remove(key);
            }
        }
    }

    /// The mode ``rule``'s windows trade in: the service's — a rule of RULE_PAPER_RULES records only while it is on.
    pub fn mode_of(&self, rule: &Rule) -> &str {
        if self.settings.mode == "on" && self.settings.paper_rule(rule.key) { "paper" } else { &self.settings.mode }
    }

    /// mode_of() the rule of window key ``slug`` (rules::rule_for_key, kept); the service's for a key of none.
    pub fn mode_for(&self, slug: &str) -> &str {
        if self.settings.one_mode() || self.settings.mode != "on" {
            return &self.settings.mode;
        }
        let known = self.key_rules.borrow().get(slug).copied();
        let rule = match known {
            Some(rule) => rule,
            None => {
                let rule = crate::rules::rule_for_key(slug).map(|r| r.key);
                let mut kept = self.key_rules.borrow_mut();
                if kept.len() > 2_000 {
                    kept.clear();
                }
                kept.insert(slug.to_string(), rule);
                rule
            }
        };
        match rule.and_then(rule_of) {
            Some(rule) => self.mode_of(rule),
            None => &self.settings.mode,
        }
    }

    pub fn record(&self, slug: &str, mode: Option<&str>) -> Option<&Obj> {
        self.recs.get(&self.key_of(slug, mode))
    }

    /// A record (by its id) written to the store as it now stands.
    pub fn save_key(&mut self, key: &str) {
        let Some(rec) = self.recs.get(key) else { return };
        let stored = format!("{PREFIX}{key}");
        self.store.put_record(&stored, rec);
    }

    pub fn save(&mut self, rec: Obj) -> String {
        let key = rid(&rec.s("slug"), &rec.s("mode"));
        self.recs.insert(key.clone(), rec);
        self.save_key(&key);
        key
    }

    /// What the orders placed today (Beijing) cost in USDT, those of ``mode`` — the fills at their price, and the whole of an
    /// order whose word is not final at its limit —: the rules' own, and with the real ones the operator's tests that bought
    /// (RULE_MAX_DAY_USD). (Every order placed today is on the record of a window of the last two days, or of one to come.)
    pub fn spent_today(&self, now: i64, mode: &str) -> f64 {
        let day = crate::util::day_span(&day_of(now));
        let tests: f64 = self.tests.values().filter(|(at, _)| mode == "on" && day.contains(at)).map(|(_, usd)| usd).sum();
        let recent = self.recs.since(now - RECENT_MS);
        let placed = recent.iter().filter(|c| c.mode == mode).flat_map(|c| &c.orders).filter(|o| day.contains(&o.at));
        placed.fold(0.0, |sum, o| sum + o.cost()) + tests
    }

    /// One of the operator's tests (its record's key) counted in the day's spending; one more than two days old is not.
    pub fn count_test(&mut self, key: &str, found: &Value) {
        let recent = self.now() - RECENT_MS;
        self.tests.retain(|_, (at, _)| *at >= recent);
        if found.i("at") >= recent {
            self.tests.insert(key.to_string(), (found.i("at"), control::test_spent(key, found)));
        }
    }

    /// One of the operator's tests' records written, and counted.
    pub fn keep_test(&mut self, key: &str, found: &Obj) {
        let found = Value::Object(found.clone());
        self.count_test(key, &found);
        self.store.put(key, &found);
    }

    /// Predict's own hash of an order just taken, beside ours: were they not the same, no order could be found by its hash —
    /// told, once a run.
    pub fn check_hash(&mut self, ours: &str, theirs: &str) {
        if theirs.is_empty() || theirs.trim().eq_ignore_ascii_case(ours) || std::mem::replace(&mut self.hash_told, true) {
            return;
        }
        let short = |h: &str| h.chars().take(12).collect::<String>();
        self.alarm(&format!(
            "🚨 规则吃单：Predict 给这张单的哈希（{}…）和这边算的（{}…）不一样：按哈希核对会找不到单，成交可能漏记。请先 /pause，再到 Predict 网站核对持仓",
            short(theirs.trim()),
            short(ours)
        ));
    }

    /// The real records' P&L settled today (Beijing).
    pub fn today_pnl(&self) -> f64 {
        self.recs.settled_on(&day_of(self.now()))
    }

    pub fn note(&mut self, text: &str) {
        self.error = text.to_string();
        if !text.is_empty() {
            let now = self.now();
            self.errors.push_back((now, text.to_string()));
            while self.errors.len() > 20 {
                self.errors.pop_front();
            }
            crate::warn!("规则吃单：{text}");
        }
    }

    pub fn notify(&self, text: &str) {
        crate::info!("{text}");
        if let Some(t) = &self.telegram {
            if self.settings.notify {
                t.send(text);
            }
        }
    }

    /// The same for what the admin was already told by the bot's own reply: to the other chats alone.
    pub fn notify_others(&self, text: &str) {
        crate::info!("{text}");
        if let Some(t) = &self.telegram {
            if self.settings.notify {
                t.send_others(text);
            }
        }
    }

    /// A problem the operator must see: pushed whatever RULE_NOTIFY says, and kept until Telegram takes it.
    pub fn alarm(&self, text: &str) {
        crate::warn!("{text}");
        if let Some(t) = &self.telegram {
            t.alarm(text);
        }
    }

    pub fn cooling(&self) -> f64 {
        self.api.cooling()
    }

    /// The USDT this taker may still spend: the balance last read on-chain, less what that read could not have seen — an
    /// order placed, or filled, since just before the read began: its fills at their price once its word is final, its limit
    /// in full while not; any other order not final yet: its unfilled rest at its limit (resting, or its answer lost: it may
    /// still take the money) — until a read begun GIVE_UP_MS past the order's signed expiry (at its window's start, or its
    /// end: Predict matches nothing after it, so that read has all it ever took, however long its answer stays lost). A window
    /// a day older than the read holds no order that may take anything: not looked at. None before a read. ``excluding``: the
    /// hash of an order not to count.
    pub fn usd(&self, excluding: Option<&str>) -> Option<f64> {
        let usdt = self.usdt?;
        let since = self.balance_asked_ms - BALANCE_LAG_MS;
        let mut spent = 0.0;
        for o in self.recs.since(since - DAY_MS).iter().flat_map(|c| c.real(excluding)) {
            let unseen = o.at >= since || o.filled_ms >= since;
            let expired = o.expires_ms > 0 && since >= o.expires_ms + GIVE_UP_MS;
            spent += match (o.over || expired, unseen) {
                (true, true) => o.spent,
                (true, false) => 0.0,
                (false, true) => o.whole,
                (false, false) => o.rest,
            };
        }
        Some(from_wei(usdt) - spent)
    }

    pub fn ready(&self) -> bool {
        self.wallet.is_some() && self.ready_error.is_empty() && self.account_error.is_empty() && self.account_checked
    }

    pub fn not_ready_why(&self) -> String {
        if self.wallet.is_none() {
            return "没有设置 PREDICT_PRIVATE_KEY".into();
        }
        if !self.ready_error.is_empty() {
            return self.ready_error.clone();
        }
        if !self.account_error.is_empty() {
            return self.account_error.clone();
        }
        if !self.account_checked { "Predict 账户的链上核对还没完成".into() } else { String::new() }
    }

    pub fn healthy(&self) -> bool {
        self.running && !self.stop.is_set()
    }

    pub fn configure(&mut self, settings: impl Into<Shared<RuleSettings>>) {
        let settings = settings.into();
        if (&settings.cme_early.days, &settings.cme_closed.days) != (&self.settings.cme_early.days, &self.settings.cme_closed.days) {
            crate::clock::configure(Some(settings.cme_early.days.clone()), Some(settings.cme_closed.days.clone()));
            self.cal_last = crate::clock::calendar().last_day();
            // (what was told of the calendar before: looked at again)
            self.cal_told.clear();
            (self.holiday_told, self.holiday_next_ms) = (0, 0);
        }
        self.settings = settings;
        self.settings_epoch += 1;
        self.signed.clear();
        // (planned again at once: the windows of a rule switched off — its market's switch, its price — let go now, not at
        // the next turn, which a look waiting on Predict may hold up for seconds)
        let now = self.now();
        self.plan(now);
        self.planned_ms = now;
        // (the recordings' window lines say the prices in force)
        for (slug, w) in &self.track {
            self.record_window(slug, &w.borrow());
        }
    }

    pub fn index_market(&mut self, slug: &str, w: &Win) {
        if let Some(mid) = w.mid() {
            // (a momentum rule's window, an opening rule's: it leaves the market to the market's own rule when one follows it)
            if !w.rule().suffix().is_empty() {
                self.by_market.entry(mid).or_insert_with(|| slug.to_string());
            } else {
                self.by_market.insert(mid, slug.to_string());
            }
        }
        self.record_window(slug, w);
    }

    /// Market ``mid``'s change mark taken by the window that looks now (whether there was one). A market may be two rules' — a
    /// momentum or an opening rule's window beside the market's own —: the mark is one a market, so the others are told the
    /// change is theirs to see as well, and the one under way at this moment looks again when it ends. (The window that takes
    /// it is borrowed by its look: it is none of the others.)
    pub fn take_mark(&self, mid: &str) -> bool {
        if !self.stream.changed.borrow_mut().remove(mid) {
            return false;
        }
        for w in self.track.values() {
            let Ok(mut b) = w.try_borrow_mut() else { continue };
            if b.mid().as_deref() == Some(mid) {
                b.changed = true;
                b.again |= b.busy;
            }
        }
        true
    }

    /// A window followed no more had market ``mid``: out of by_market and the recording — kept (under the window still on it)
    /// while another window follows the same market (one rule's and a momentum rule's).
    pub fn let_go_market(&mut self, mid: &str) {
        let other = self
            .track
            .iter()
            .find(|(_, w)| w.try_borrow().map(|b| b.mid().as_deref() == Some(mid)).unwrap_or(false))
            .map(|(slug, _)| slug.clone());
        match other {
            Some(slug) => {
                self.by_market.insert(mid.to_string(), slug);
            }
            None => {
                self.by_market.remove(mid);
                if let Some(recorder) = &self.recorder {
                    recorder.forget(mid);
                }
            }
        }
    }

    /// The window as it is followed now, for its recording (its books are recorded from this on; written again only when
    /// something of it changed — a price saved on the console).
    pub fn record_window(&self, slug: &str, w: &Win) {
        let (Some(recorder), Some(mid)) = (&self.recorder, w.mid()) else { return };
        let rule = w.rule();
        if !rule.suffix().is_empty() || rule.stock() {
            // (a momentum rule's market's books, an opening rule's, are the other rule's window's recording: one market, one
            // recording; a US stock window's are not recorded: a thousand of them a day)
            return;
        }
        let mut head = serde_json::Map::new();
        head.insert("name".into(), json!(rule.spec().name_of(w.start)));
        head.insert("rule".into(), json!(rule.key));
        head.insert("rule_name".into(), json!(rule.name));
        // (a follow rule's: the side the premium chose for the window — "" before it chose one —, written again as it does)
        head.insert("side".into(), json!(if rule.follow { w.side() } else { rule.side }));
        if rule.follow {
            head.insert("follow".into(), json!(true));
        }
        head.insert("start".into(), json!(w.start));
        head.insert("moment".into(), json!(self.moment(w)));
        head.insert("limit".into(), json!(self.settings.price_at(rule.key, w.start)));
        head.insert("live".into(), json!(self.live_cents(rule)));
        head.insert("shares".into(), json!(self.settings.shares_for(rule)));
        // (the market's speed bump, where it states one: what the replay sets Predict's own time on an order beside)
        if let Some(ms) = w.market.as_ref().and_then(crate::predict::speed_bump) {
            head.insert("bump".into(), json!(ms));
        }
        recorder.window(&mid, slug, head);
    }

    /// Something of an order of ours, for its window's recording: ``event`` "order" (its bytes handed to the network),
    /// "answer" (Predict's answer to it), "cancel" (its rest asked to be withdrawn) — what the order's record says then.
    pub fn record_order(&self, key: &str, hash: &str, event: &str) {
        let Some(recorder) = &self.recorder else { return };
        let Some(rec) = self.recs.get(key) else { return };
        let Some(o) = self.order_of(key, hash) else { return };
        let mut fields = serde_json::Map::new();
        let mut at = crate::util::now_ms();
        let copy = |fields: &mut serde_json::Map<String, Value>, names: &[&str]| {
            for name in names {
                if let Some(v) = o.get(*name).filter(|v| crate::util::truthy(v)) {
                    fields.insert((*name).to_string(), v.clone());
                }
            }
        };
        match event {
            "order" => {
                if o.t("sent_wall") {
                    at = o.i("sent_wall");
                }
                copy(
                    &mut fields,
                    &["shares", "limit", "seen_wall", "book_ts", "via", "first", "presigned", "live", "presend", "freed_wall"],
                );
            }
            "answer" => {
                if o.t("answered_wall") {
                    at = o.i("answered_wall");
                }
                fields.insert("state".into(), json!(o.state()));
                copy(&mut fields, &["id", "error", "sent_wall", "wrote_wall"]);
            }
            _ => {
                fields.insert("state".into(), json!(o.state()));
                copy(&mut fields, &["id", "removes", "error"]);
            }
        }
        recorder.order(&rec.s("market_id"), event, at, hash, Value::Object(fields));
    }

    pub fn new_win(&mut self, rule: &'static str, start: i64) -> W {
        Rc::new(RefCell::new(Win { rule, start, ..Default::default() }))
    }

    // -- the gates --
    /// The day's settled P&L at which no new order goes out; None with no cap.
    pub fn loss_floor(&self) -> Option<f64> {
        if self.loss_cap == 0.0 {
            return None;
        }
        let today = day_of(self.now());
        if self.loss_floor_at.s("day") == today {
            // resumed today: the cap counted from the P&L then — the cap in force now (one changed since applies at once);
            // a record of an earlier version holds its floor alone (0 among them: a floor, not a missing one)
            if let Some(base) = self.loss_floor_at.get("base").and_then(Value::as_f64) {
                return Some(base - self.loss_cap);
            }
            if let Some(floor) = self.loss_floor_at.get("floor").and_then(Value::as_f64) {
                return Some(floor);
            }
        }
        Some(-self.loss_cap)
    }

    /// The day's loss stop, once reached, holds for the rest of the (Beijing) day: a profit settled afterwards does not lift
    /// it — /resume does (another cap from the P&L then), and the next day. Latched and saved here, where the P&L or the floor
    /// changes (a settlement, a saved setting) and at every turn: true when that is now.
    pub fn hold_loss_stop(&mut self) -> bool {
        let Some(floor) = self.loss_floor() else { return false };
        let today = day_of(self.now());
        if self.loss_stop.s("day") == today {
            return false;
        }
        let pnl = self.today_pnl();
        if pnl <= floor {
            self.loss_stop = crate::obj! {"day" => today, "pnl" => jf(pnl), "floor" => jf(floor), "at" => self.now()};
            let saved = Value::Object(self.loss_stop.clone());
            self.store.put("control:loss_stop", &saved);
            return true;
        }
        false
    }

    /// The day's loss stop, told when it latches (hold_loss_stop()) — once, however many windows settle after it. ``why``:
    /// what moved the P&L or the line, "" for a settlement.
    pub fn check_loss_stop(&mut self, why: &str) {
        if self.hold_loss_stop() {
            let today = self.today_pnl();
            self.alarm(&format!(
                "⛔ {why}规则吃单今日已结算 {}，到了 RULE_MAX_DAILY_LOSS_USD 的停机线：今天不再开新单（明天自动恢复；/resume 从现在的盈亏起再给一个额度）",
                money(today)
            ));
        }
    }

    /// The real windows' money still at stake (not settled, however long that takes — but for those the operator set aside:
    /// orders::stuck): their fills at cost, their orders not final at their limit (``excluding`` an order's hash — the one being
    /// judged — and orders over that bought nothing). Lost whole at worst.
    pub fn open_risk(&self, excluding: Option<&str>) -> f64 {
        self.recs.unsettled().iter().flat_map(|c| c.real(excluding)).fold(0.0, |sum, o| sum + o.cost())
    }

    /// RULE_MAX_DAILY_LOSS_USD by the worst case: what may still go on new orders today — the day's settled P&L, less all the
    /// money at stake not yet settled (open_risk, lost whole), above the day's floor. None with no cap.
    pub fn risk_left(&self, excluding: Option<&str>) -> Option<f64> {
        let floor = self.loss_floor()?;
        Some(self.today_pnl() - self.open_risk(excluding) - floor)
    }

    /// Why the day's loss stop holds now ("" when it does not): the P&L at the floor, or there earlier today.
    pub fn loss_stop_why(&self) -> String {
        let Some(floor) = self.loss_floor() else { return String::new() };
        let pnl = self.today_pnl();
        if pnl <= floor {
            return format!(
                "今日已结算 {} 已到 RULE_MAX_DAILY_LOSS_USD 的停机线（{}），今天不再开新单",
                money(pnl),
                money(floor)
            );
        }
        if self.loss_stop.s("day") == day_of(self.now()) {
            return format!(
                "今日已结算到过 RULE_MAX_DAILY_LOSS_USD 的停机线（{}，当时 {}）：之后的盈利不解除，今天不再开新单（现在 {}；/resume 从现在的盈亏起再给一个额度）",
                money(floor),
                money(self.loss_stop.f("pnl")),
                money(pnl)
            );
        }
        String::new()
    }

    /// Why no real order goes out now ("" to send): the mode, the deploy's switch, the pause, the day's loss stop, the
    /// readiness, the records' store, the API's cooldown, the balance (spendable beside ``excluding``).
    pub fn block(&self, usd: f64, excluding: Option<&str>) -> String {
        if self.settings.mode != "on" {
            return format!("规则吃单是“{}”，不下单", mode_name(&self.settings.mode));
        }
        if self.stop.is_set() {
            // (no order made once the service is stopping: the last check before each request refuses it anyway)
            return "服务正在停止，不再发单".into();
        }
        if !self.config.trading_allowed {
            return "部署变量 LIVE_TRADING_ALLOWED 不是 on，不下单".into();
        }
        if !self.paused.is_empty() {
            return format!("已暂停（{}）", self.paused);
        }
        let stop = self.loss_stop_why();
        if !stop.is_empty() {
            return stop;
        }
        // (the worst case: everything not settled lost, this order with it — the stop's floor never passed by orders that were
        // all bought before the first of them settled)
        if let Some(left) = self.risk_left(excluding) {
            if left < usd - 1e-9 {
                return format!(
                    "{LOSS_LINE_WORD} ${}，再下这张 ${}，今天最坏亏到 {}，过了 RULE_MAX_DAILY_LOSS_USD 的停机线 {}：不开新单",
                    crate::util::comma(self.open_risk(excluding), 2),
                    crate::util::comma(usd, 2),
                    money(self.today_pnl() - self.open_risk(excluding) - usd),
                    money(self.loss_floor().unwrap_or(0.0))
                );
            }
        }
        let why = self.calendar_why(self.now());
        if !why.is_empty() {
            return why;
        }
        if !self.ready() {
            return format!("真实交易未就绪：{}", self.not_ready_why());
        }
        let error = self.store.error();
        if !error.is_empty() {
            return format!("记录写不进数据库（{error}），不开新单");
        }
        let left = self.cooling();
        if left > 0.0 {
            return format!("Predict 接口限流冷却中（{} 秒后重试）", left as i64 + 1);
        }
        if let Some(usd_left) = self.usd(excluding) {
            if usd_left < usd - 1e-9 {
                return format!("USDT 余额 ${} 不足本单 ${}", crate::util::comma(usd_left, 2), crate::util::comma(usd, 2));
            }
        }
        String::new()
    }

    /// The day's loss line as it stands now, for a follow rule's review (Miss::Stop); None with no line set.
    pub fn stop_miss(&self) -> Option<Miss> {
        let (floor, left) = (self.loss_floor()?, self.risk_left(None)?);
        Some(Miss::Stop { pnl: self.today_pnl(), open: self.open_risk(None), floor, left })
    }

    /// block()'s refusal ``why`` for a follow rule's review: the day's loss line in numbers when that is what it said (its words
    /// begin with LOSS_LINE_WORD), else the words as they are.
    pub fn block_miss(&self, why: &str) -> Miss {
        let stop = if why.starts_with(LOSS_LINE_WORD) { self.stop_miss() } else { None };
        stop.unwrap_or_else(|| Miss::Blocked { why: why.to_string() })
    }

    /// An offer worth an order that the look cut to under Predict's least one: which of the money's limits left the least —
    /// the day's loss line, the day's cap, the USDT at hand (the look's own order of cutting, the tightest told) —, for a follow
    /// rule's review; None when none of them is that short (``least``: what the least order costs).
    pub fn short_miss(&self, now: i64, least: f64) -> Option<Miss> {
        let mut found: Option<(f64, Miss)> = None;
        let mut take = |left: f64, miss: Option<Miss>| {
            if let (true, Some(miss)) = (left < least && found.as_ref().is_none_or(|(l, _)| left < *l), miss) {
                found = Some((left, miss));
            }
        };
        if let Some(left) = self.risk_left(None) {
            take(left, self.stop_miss());
        }
        if self.settings.max_day_usd != 0.0 {
            let spent = self.spent_today(now, "on");
            take(self.settings.max_day_usd - spent, Some(Miss::Cap { spent, cap: self.settings.max_day_usd }));
        }
        if let Some(usd) = self.usd(None) {
            take(usd, Some(Miss::Money { usd }));
        }
        found.map(|(_, miss)| miss)
    }

    /// Why not even the least order Predict takes could go out now ("" when one could): block() with its cost, and the day's
    /// cap — what the status, the self-check and the page say, an account with nothing left no longer called able to buy.
    pub fn least_block(&self) -> String {
        let least = crate::wallet::MIN_ORDER_USD;
        let why = self.block(least, None);
        if !why.is_empty() || self.settings.max_day_usd == 0.0 {
            return why;
        }
        let spent = self.spent_today(self.now(), &self.settings.mode);
        if spent + least > self.settings.max_day_usd + 0.005 {
            return format!(
                "今天已花 ${}，每天上限 ${}（RULE_MAX_DAY_USD）剩下的不够一张最小的单（${}）：明天再买",
                crate::util::comma(spent, 2),
                crate::util::g(self.settings.max_day_usd),
                crate::util::g(least)
            );
        }
        String::new()
    }

    /// Real orders with neither of the day's caps set: said where the operator looks ("" when one is, or in another mode).
    pub fn uncapped(&self) -> String {
        if self.settings.mode != "on" || self.loss_cap != 0.0 || self.settings.max_day_usd != 0.0 {
            return String::new();
        }
        "日亏损停机线和每天花费上限都没设（0 = 不限）：连输的一天会一直买到余额用完。设一条：/set RULE_MAX_DAILY_LOSS_USD 数字".into()
    }

    /// Days the CME holiday calendar still covers from ``now`` (0 once its last listed day is over); None without one.
    pub fn calendar_left(&self, now: i64) -> Option<i64> {
        self.cal_last.map(|last| (last.0 + 1 - now.div_euclid(DAY_MS)).max(0))
    }

    /// Why no real order goes out for the calendar: its last listed day over, a holiday after it is not known (a day missing
    /// trades a standing index). "" while it covers today.
    pub fn calendar_why(&self, now: i64) -> String {
        match (self.calendar_left(now), self.cal_last) {
            (Some(0), Some(last)) => format!(
                "CME 休市日历只排到 {last}，之后哪天休市不知道（错过一天就会在不动的指数上下单）：{CALENDAR_ADD}"
            ),
            _ => String::new(),
        }
    }

    /// No real order may be opened now by the operator's word or the service's stop.
    pub fn halted(&self) -> bool {
        if self.settings.mode != "on" || !self.config.trading_allowed || !self.paused.is_empty() || self.stop.is_set() {
            return true;
        }
        !self.loss_stop_why().is_empty()
    }

    /// Judged right before an order's bytes go out: the gates again, the settings the look decided under, the window's start
    /// not passed, in a window's course the index still on the rule's side.
    pub fn before_send(&self, digest: &str) -> String {
        let digest = digest.to_lowercase();
        let Some(slug) = self.sending.get(&digest) else { return "不是规则吃单这一刻要发的订单".into() };
        if self.stop.is_set() {
            return "服务正在停止，不再发单".into();
        }
        if let Some(decided) = self.decided.get(&digest) {
            if *decided != self.settings {
                return SETTINGS_MOVED.into();
            }
        }
        let empty = Obj::new();
        let rec = self.record(slug, Some("on")).unwrap_or(&empty);
        let Some(order) = rec_orders(rec).find(|o| o.sv("hash") == digest) else { return "订单记录不见了".into() };
        if let Some(rule) = rule_of(&rec.s("rule")) {
            // (decided under the settings in force, and they have the rule off — its market's switch, its price)
            let on = if order.t("live") {
                self.live_cents(rule) > 0
            } else {
                crate::rules::live_rule_at(&self.settings, rule, rec.i("start_ms"))
            };
            if !on {
                return RULE_OFF.into();
            }
        }
        let now = self.now();
        if order.t("live") {
            if now > rec.i("end_ms") - LIVE_STOP_MS {
                return "离这一场结束不足 15 秒，盘中的单不再发送".into();
            }
        } else if now > rec.i("start_ms") - rule_of(&rec.s("rule")).map(flow::stop_of).unwrap_or(STOP_MS) {
            return format!(
                "离开场不足 {} 秒，这张单不再发送（它在路上等了太久）",
                rule_of(&rec.s("rule")).map(flow::stop_of).unwrap_or(STOP_MS) / 1000
            );
        }
        if order.i("expires") * 1000 - now < SEND_MIN_LEFT_MS {
            return EXPIRY_NEAR.into();
        }
        let why = self.block(crate::rules::order_most(order, order.f("shares")), Some(&digest));
        if !why.is_empty() {
            return why;
        }
        if self.settings.max_day_usd != 0.0 {
            // (the day's spend with this order in it: those decided beside it, in another window's look in the same instant,
            // never take it past RULE_MAX_DAY_USD)
            let spent = self.spent_today(now, &self.settings.mode);
            if spent > self.settings.max_day_usd + 0.005 {
                return format!(
                    "算上这张单，今天要花 ${}，超过每天上限 ${}（RULE_MAX_DAY_USD）：这张不发了",
                    crate::util::comma(spent, 2),
                    crate::util::g(self.settings.max_day_usd)
                );
            }
        }
        if let Some(rule) = rule_of(&rec.s("rule")) {
            if rule.follow {
                // (the premium still says the record's side, by the threshold: before the start as in the course)
                let mut why = self.follow_guard(slug, &rec.s("side"), now);
                if why.is_empty() {
                    why = self.hold_guard(slug, &rec.s("side"));
                }
                if !why.is_empty() {
                    return format!("{BY_PREMIUM}{why}");
                }
            } else if rule.momentum {
                // (the quarter before still gone its way, the seconds still its: before the start as in the course)
                let why = match self.track.get(slug).map(|w| w.try_borrow()) {
                    Some(Ok(b)) => self.hedge_why(&b, now),
                    Some(Err(_)) => STATE_BUSY.into(),
                    None => "这一场不在跟踪".into(),
                };
                // (its quarter closed by the start: a result, no sample to hold — flow::hold_left)
                let why = if why.is_empty() && !order.t("live") { self.hold_guard(slug, rule.side) } else { why };
                if !why.is_empty() {
                    return format!("{BY_QUARTER}{why}");
                }
            } else if rule.stock() {
                // (its signal's side by the settings in force, the start's cost with it within RULE_STOCK_MOST_USD)
                let why = self.stock_guard(slug, &rec.s("side"), rec.i("start_ms"));
                if !why.is_empty() {
                    return format!("{BY_SIGNAL}{why}");
                }
            } else if order.t("live") {
                let mut why = self.live_guard(slug, rule, now);
                if why.is_empty() {
                    why = self.hold_guard(slug, rule.side);
                }
                if !why.is_empty() {
                    return format!("{BY_COURSE}{why}");
                }
            }
        }
        String::new()
    }

    pub fn mode_text(&self) -> String {
        let why = if self.settings.mode == "on" { self.least_block() } else { String::new() };
        format!(
            "{}{}",
            mode_name(&self.settings.mode),
            if why.is_empty() { String::new() } else { format!("（现在不下单：{why}）") }
        )
    }

    /// An order of a record (by its hash), to change.
    pub fn order_mut(&mut self, key: &str, hash: &str) -> Option<&mut Obj> {
        self.recs
            .get_mut(key)?
            .get_mut("orders")?
            .as_array_mut()?
            .iter_mut()
            .filter_map(Value::as_object_mut)
            .find(|o| o.sv("hash") == hash)
    }

    pub fn order_of(&self, key: &str, hash: &str) -> Option<&Obj> {
        rec_orders(self.recs.get(key)?).find(|o| o.sv("hash") == hash)
    }
}

/// The taker made, its hooks put on the stream, the index and the API (a weak hold: no cycle).
pub fn install(taker: Taker) -> Me {
    let me: Me = Rc::new(RefCell::new(taker));
    let weak: Weak<RefCell<Taker>> = Rc::downgrade(&me);
    let (stream, index, api) = {
        let t = me.borrow();
        (t.stream.clone(), t.index.clone(), t.api.clone())
    };
    let w = weak.clone();
    *stream.on_change.borrow_mut() =
        Some(Rc::new(move |mid: &str| w.upgrade().map(|me| flow::on_change(&me, mid)).unwrap_or(false)));
    if let Some(index) = index {
        let w = weak.clone();
        *index.on_change.borrow_mut() = Some(Rc::new(move |symbol: &str, at: i64| {
            if let Some(me) = w.upgrade() {
                flow::on_index(&me, symbol, at, true);
            }
        }));
        let w = weak.clone();
        *index.on_same.borrow_mut() = Some(Rc::new(move |symbol: &str, at: i64| {
            if let Some(me) = w.upgrade() {
                flow::on_index(&me, symbol, at, false);
            }
        }));
        let w = weak.clone();
        *index.needed.borrow_mut() =
            Some(Rc::new(move || w.upgrade().and_then(|me| me.try_borrow().ok().map(|t| t.index_needed())).unwrap_or(false)));
        let w = weak.clone();
        *index.wanted.borrow_mut() =
            Some(Rc::new(move || w.upgrade().and_then(|me| me.try_borrow().ok().map(|t| t.index_wanted())).unwrap_or(false)));
    }
    let w = weak;
    *api.before_send.borrow_mut() = Some(Rc::new(move |digest: &str| match w.upgrade() {
        Some(me) => match me.try_borrow() {
            Ok(t) => t.before_send(digest),
            Err(_) => STATE_BUSY.to_string(),
        },
        None => "服务正在停止，不再发单".to_string(),
    }));
    me
}

/// A record's fresh order list entry as JSON.
pub fn push_order(rec: &mut Obj, order: Obj) {
    match rec.get_mut("orders") {
        Some(Value::Array(list)) => list.push(Value::Object(order)),
        _ => {
            rec.insert("orders".into(), json!([Value::Object(order)]));
        }
    }
}

pub fn clean(error: &crate::util::RemoteError) -> String {
    let text = clean_error(error);
    if text.is_empty() { "RemoteError".into() } else { text }
}

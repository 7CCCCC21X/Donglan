//! The taker's records — each window's, by its id —, and what is kept beside them, so that no turn and no order's last check
//! walks the ninety days of them: those with something still to do; what the orders of each count for in the sums made before
//! an order, their numbers read out of the record once, not looked up by name in every sum; and the days' P&L.
//!
//! A record is changed through get_mut, insert and shift_remove alone: each marks it, and the lists are put right before they
//! are next read. Nothing has to remember to tell them.
use super::orders::review_due;
use crate::rules::{Recs, filled, in_flight, is_final, never_placed, order_cost, order_most, orders};
use crate::util::{DUST, Obj, Py};
use std::cell::RefCell;
use std::collections::{BTreeMap, HashMap, HashSet};
use std::rc::Rc;

/// An order as the sums made before one count it.
#[derive(Clone, Debug, PartialEq)]
pub struct Counted {
    pub hash: String,
    /// Predict has it, or may: no paper one, none that never got there
    pub real: bool,
    /// its word is final
    pub over: bool,
    /// what its fills cost; the whole of it, and what of it is not filled, at the most it may (USDT)
    pub spent: f64,
    pub whole: f64,
    pub rest: f64,
    /// when it went out, when it was last seen filled, its signed expiry (ms; 0: none)
    pub at: i64,
    pub filled_ms: i64,
    pub expires_ms: i64,
}

impl Counted {
    /// None for an order over that bought nothing — most pre-sent ones —: it counts in no sum.
    fn of(o: &Obj) -> Option<Counted> {
        let (state, filled) = (o.state(), o.f("filled"));
        let over = is_final(state);
        if over && filled <= 0.0 {
            return None;
        }
        let shares = o.f("shares");
        Some(Counted {
            hash: o.s("hash"),
            real: !o.t("paper") && !never_placed(state),
            over,
            spent: order_cost(o),
            whole: order_most(o, shares),
            rest: order_most(o, (shares - filled).max(0.0)),
            at: o.i("at"),
            filled_ms: o.i("filled_ms"),
            expires_ms: o.i("expires") * 1000,
        })
    }

    /// What it cost, or may yet: its fills once it is over, the whole of it before that.
    pub fn cost(&self) -> f64 {
        if self.over { self.spent } else { self.whole }
    }
}

/// A record's orders that count, and the mode it is of.
#[derive(Clone, Debug, PartialEq)]
pub struct Counts {
    pub mode: String,
    pub orders: Vec<Counted>,
}

impl Counts {
    /// A real record's orders that Predict has, or may (``excluding`` one, by its hash).
    pub fn real<'a>(&'a self, excluding: Option<&'a str>) -> impl Iterator<Item = &'a Counted> {
        let out = excluding.filter(|h| !h.is_empty());
        self.orders.iter().filter(move |o| self.mode == "on" && o.real && out != Some(o.hash.as_str()))
    }
}

#[derive(Default)]
struct Lists {
    /// changed since the lists were last put right
    changed: HashSet<String>,
    open: HashSet<String>,
    /// those with orders, by their window's start; of them the ones not settled; and the start each stands there under
    placed: BTreeMap<(i64, String), Rc<Counts>>,
    unsettled: BTreeMap<(i64, String), Rc<Counts>>,
    starts: HashMap<String, i64>,
    /// the real ones settled, by the day that was: their P&L; and the day each stands there under
    settled: BTreeMap<(String, String), f64>,
    days: HashMap<String, String>,
}

#[derive(Default)]
pub struct Records {
    all: Recs,
    lists: RefCell<Lists>,
}

/// Something is still to be done for a record: an order without Predict's final word, fills not settled yet, or a window that
/// bought nothing whose result the review wants.
pub fn unfinished(rec: &Obj) -> bool {
    in_flight(rec) || (rec.none("pnl") && (filled(rec) > DUST || review_due(rec)))
}

impl Records {
    pub fn new(all: Recs) -> Records {
        let changed = all.keys().cloned().collect();
        Records { all, lists: RefCell::new(Lists { changed, ..Default::default() }) }
    }

    fn mark(&mut self, key: &str) {
        let changed = &mut self.lists.get_mut().changed;
        if !changed.contains(key) {
            changed.insert(key.to_string());
        }
    }

    pub fn get_mut(&mut self, key: &str) -> Option<&mut Obj> {
        if self.all.contains_key(key) {
            self.mark(key);
        }
        self.all.get_mut(key)
    }

    pub fn insert(&mut self, key: String, rec: Obj) -> Option<Obj> {
        self.mark(&key);
        self.all.insert(key, rec)
    }

    pub fn shift_remove(&mut self, key: &str) -> Option<Obj> {
        self.mark(key);
        self.all.shift_remove(key)
    }

    fn put_right(&self) {
        let mut held = self.lists.borrow_mut();
        let Lists { changed, open, placed, unsettled, starts, settled, days } = &mut *held;
        for key in changed.drain() {
            if let Some(old) = starts.remove(&key) {
                let at = (old, key.clone());
                placed.remove(&at);
                unsettled.remove(&at);
            }
            if let Some(day) = days.remove(&key) {
                settled.remove(&(day, key.clone()));
            }
            let Some(rec) = self.all.get(&key) else {
                open.remove(&key);
                continue;
            };
            let mode = rec.s("mode");
            let day = rec.s("settled_day");
            if mode == "on" && !day.is_empty() {
                settled.insert((day.clone(), key.clone()), rec.f("pnl"));
                days.insert(key.clone(), day);
            }
            if !rec.arr("orders").is_empty() {
                let at = (rec.i("start_ms"), key.clone());
                let counts = Rc::new(Counts { mode, orders: orders(rec).filter_map(Counted::of).collect() });
                if rec.none("pnl") && !rec.t("set_aside") {
                    unsettled.insert(at.clone(), counts.clone());
                }
                starts.insert(key.clone(), at.0);
                placed.insert(at, counts);
            }
            if unfinished(rec) {
                open.insert(key);
            } else {
                open.remove(&key);
            }
        }
    }

    /// The records with something still to do (unfinished), with their ids, the first made first.
    pub fn open(&self) -> Vec<(&String, &Obj)> {
        self.put_right();
        let lists = self.lists.borrow();
        let mut at: Vec<usize> = lists.open.iter().filter_map(|key| self.all.get_index_of(key)).collect();
        at.sort_unstable();
        at.into_iter().filter_map(|i| self.all.get_index(i)).collect()
    }

    /// What the records with orders count for, those of the windows starting at ``from`` (ms) or later, by their start.
    pub fn since(&self, from: i64) -> Vec<Rc<Counts>> {
        self.put_right();
        self.lists.borrow().placed.range((from, String::new())..).map(|(_, counts)| counts.clone()).collect()
    }

    /// The same of those not settled yet, however old — but for those the operator set aside (orders::stuck()).
    pub fn unsettled(&self) -> Vec<Rc<Counts>> {
        self.put_right();
        self.lists.borrow().unsettled.values().cloned().collect()
    }

    /// The real records' P&L settled on a (Beijing) day.
    pub fn settled_on(&self, day: &str) -> f64 {
        self.put_right();
        let lists = self.lists.borrow();
        lists.settled.range((day.to_string(), String::new())..).take_while(|((on, _), _)| on == day).map(|(_, pnl)| pnl).sum()
    }
}

/// The review and the statistics read the records one after another, none of them copied.
impl crate::rules::Rows for Records {
    fn rows(&self) -> impl Iterator<Item = &Obj> {
        self.all.values()
    }
}

/// Read as the map they are.
impl std::ops::Deref for Records {
    type Target = Recs;
    fn deref(&self) -> &Recs {
        &self.all
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::{Value, json};

    /// What is kept: the ids of those with something to do, what those since ``from`` and the unsettled ones count for, and the
    /// P&L of a day.
    type Kept = (Vec<String>, Vec<Counts>, Vec<Counts>, f64);

    /// The same worked out anew from every record.
    fn anew(recs: &Records, from: i64, day: &str) -> Kept {
        let open = recs.iter().filter(|(_, r)| unfinished(r)).map(|(k, _)| k.clone()).collect();
        let mut with: Vec<(&String, &Obj)> = recs.iter().filter(|(_, r)| !r.arr("orders").is_empty()).collect();
        with.sort_by_key(|(k, r)| (r.i("start_ms"), (*k).clone()));
        let counted = |o: &Value| {
            let n = |k: &str| o[k].as_f64().unwrap_or(0.0);
            let ms = |k: &str| o[k].as_i64().unwrap_or(0);
            let state = o["state"].as_str().unwrap();
            let over = ["final", "rejected"].contains(&state);
            // (a buy of the second protocol: the fee in USDT on top of its fills, and as much as its rate asks held for the rest)
            let second = o["protocol"] == json!("PREDICT");
            let avg = if n("avg") > 0.0 { n("avg") } else { n("limit") };
            let (fee, most) = if second { (0.02 * avg * (1.0 - avg), 1.02) } else { (0.0, 1.0) };
            (!over || n("filled") > 0.0).then(|| Counted {
                hash: o["hash"].as_str().unwrap().into(),
                real: state != "rejected" && o["paper"] != json!(true),
                over,
                spent: n("filled") * avg + n("filled") * fee,
                whole: n("shares") * (n("limit") * most),
                rest: (n("shares") - n("filled")) * (n("limit") * most),
                at: ms("at"),
                filled_ms: ms("filled_ms"),
                expires_ms: ms("expires") * 1000,
            })
        };
        let counts = |r: &Obj| Counts { mode: r.s("mode"), orders: r.arr("orders").iter().filter_map(counted).collect() };
        let since = with.iter().filter(|(_, r)| r.i("start_ms") >= from).map(|(_, r)| counts(r)).collect();
        let aside = |r: &Obj| r.get("set_aside") == Some(&json!(true));
        let unsettled = with.iter().filter(|(_, r)| r["pnl"].is_null() && !aside(r)).map(|(_, r)| counts(r)).collect();
        let settled = recs.values().filter(|r| r.sv("mode") == "on" && r.sv("settled_day") == day);
        (open, since, unsettled, settled.map(|r| r.f("pnl")).sum())
    }

    fn told(recs: &Records, from: i64, day: &str) -> Kept {
        let own = |all: Vec<Rc<Counts>>| all.iter().map(|c| Counts::clone(c)).collect();
        let told: Kept = (
            recs.open().into_iter().map(|(k, _)| k.clone()).collect(),
            own(recs.since(from)),
            own(recs.unsettled()),
            recs.settled_on(day),
        );
        // (nothing left in the lists of a record gone)
        let (lists, placed) = (recs.lists.borrow(), recs.values().filter(|r| !r.arr("orders").is_empty()).count());
        let settled = recs.values().filter(|r| r.sv("mode") == "on" && !r.sv("settled_day").is_empty()).count();
        assert_eq!((lists.open.len(), lists.unsettled.len()), (told.0.len(), told.2.len()));
        assert_eq!((lists.placed.len(), lists.starts.len(), lists.settled.len(), lists.days.len()), (placed, placed, settled, settled));
        told
    }

    #[test]
    fn what_is_kept_is_what_a_walk_over_every_record_finds_after_any_change() {
        let mut seed = 20_261_223_u64;
        let mut roll = move |n: u64| {
            seed ^= seed << 13;
            seed ^= seed >> 7;
            seed ^= seed << 17;
            (seed % n) as usize
        };
        let rec = |slug: &str, mode: &str, start: i64| {
            crate::obj! {"slug" => slug, "mode" => mode, "start_ms" => start, "orders" => json!([]), "pnl" => Value::Null,
                         "market_id" => "7", "result" => ""}
        };
        let mut recs = Records::new((0..5).map(|i| (format!("w{i}"), rec(&format!("w{i}"), "on", i * 100))).collect());
        assert_eq!(told(&recs, 0, "a day"), (vec![], vec![], vec![], 0.0));
        let mut most = (0, 0, 0, 0.0_f64);
        for step in 0..6_000 {
            let slug = format!("w{}", roll(40));
            match roll(9) {
                0 => {
                    recs.insert(slug.clone(), rec(&slug, ["on", "on", "paper"][roll(3)], roll(4_000) as i64));
                }
                1 => {
                    recs.shift_remove(&slug);
                }
                n => {
                    if let Some(r) = recs.get_mut(&slug) {
                        let state = ["placing", "open", "unknown", "final", "final", "rejected"][roll(6)];
                        let filled = [0.0, 0.0, 20.0, 60.0][roll(4)];
                        match n {
                            2..=4 => super::super::push_order(
                                r,
                                crate::obj! {"hash" => format!("o{step}"), "state" => state, "filled" => filled, "shares" => 60.0,
                                    "limit" => 0.5, "avg" => [0.0, 0.25][roll(2)], "at" => step, "filled_ms" => [0, step][roll(2)],
                                    "expires" => roll(3) * step as usize, "paper" => roll(4) == 0,
                                    "protocol" => if roll(2) == 0 { Value::Null } else { json!("PREDICT") }},
                            ),
                            5 if roll(4) == 0 => {
                                r.insert("orders".into(), json!([]));
                            }
                            6 => {
                                // (settled on one day or another, or not after all)
                                let on = ["", "2026-12-22", "2026-12-23"][roll(3)];
                                r.insert("pnl".into(), if on.is_empty() { Value::Null } else { json!(roll(9) as f64 - 4.5) });
                                r.insert("settled_day".into(), json!(on));
                            }
                            7 => {
                                r.insert("seen".into(), json!({"offer_ms": roll(2)}));
                                r.insert("result".into(), json!(["", "up"][roll(2)]));
                                r.insert("set_aside".into(), json!(roll(3) == 0));
                                r.insert("start_ms".into(), json!(roll(4_000)));
                            }
                            _ => {
                                if let Some(o) = r.get_mut("orders").and_then(|o| o.as_array_mut()).and_then(|a| a.last_mut()) {
                                    o["state"] = json!(state);
                                    o["filled"] = json!(filled);
                                }
                            }
                        }
                    }
                }
            }
            // (read after some of the changes only: many at once put right together)
            if roll(3) == 0 {
                let (from, day) = (roll(4_000) as i64, ["2026-12-22", "2026-12-23"][roll(2)]);
                let now = told(&recs, from, day);
                assert_eq!(now, anew(&recs, from, day), "step {step}");
                most = (most.0.max(now.0.len()), most.1.max(now.1.len()), most.2.max(now.2.len()), most.3.max(now.3.abs()));
            }
        }
        assert!(most.0 > 5 && most.1 > 5 && most.2 > 5 && most.3 > 5.0, "{most:?}");
    }

    #[test]
    fn one_order_is_left_out_by_its_hash_and_only_a_real_one_s_money_counts() {
        let order = |hash: &str, paper: bool| crate::obj! {"hash" => hash, "state" => "open", "shares" => 10.0, "limit" => 0.5, "paper" => paper};
        let of = |mode: &str| Counts { mode: mode.into(), orders: [order("a", false), order("b", false), order("c", true)].iter().filter_map(Counted::of).collect() };
        let named = |c: &Counts, out: Option<&str>| c.real(out).map(|o| o.hash.clone()).collect::<String>();
        let real = of("on");
        assert_eq!((named(&real, None), named(&real, Some("a"))), ("ab".into(), "b".into()));
        // (no hash to leave out: none is — not even one whose own was lost)
        let lost = Counts { mode: "on".into(), orders: Counted::of(&order("", false)).into_iter().collect() };
        assert_eq!((named(&real, Some("")), lost.real(Some("")).count()), ("ab".into(), 1));
        assert_eq!(named(&of("paper"), None), "");
    }
}

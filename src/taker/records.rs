//! The taker's records — each window's, by its id —, and two lists kept beside them, so that no turn and no order's last check
//! walks the ninety days of them: those with something still to do, and those with orders by their window's start.
//!
//! A record is changed through get_mut, insert and shift_remove alone: each marks it, and the lists are put right before they
//! are next read. Nothing has to remember to tell them.
use super::orders::review_due;
use crate::rules::{Recs, filled, in_flight};
use crate::util::{DUST, Obj, Py};
use std::cell::RefCell;
use std::collections::{BTreeSet, HashMap, HashSet};

#[derive(Default)]
struct Lists {
    /// changed since the lists were last put right
    changed: HashSet<String>,
    open: HashSet<String>,
    placed: BTreeSet<(i64, String)>,
    /// the start each record of ``placed`` stands there under
    starts: HashMap<String, i64>,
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
        let Lists { changed, open, placed, starts } = &mut *held;
        for key in changed.drain() {
            let rec = self.all.get(&key);
            let start = rec.filter(|r| !r.arr("orders").is_empty()).map(|r| r.i("start_ms"));
            if starts.get(&key).copied() != start {
                if let Some(old) = starts.remove(&key) {
                    placed.remove(&(old, key.clone()));
                }
                if let Some(new) = start {
                    placed.insert((new, key.clone()));
                    starts.insert(key.clone(), new);
                }
            }
            if rec.is_some_and(unfinished) {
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

    /// The records with orders of the windows starting at ``from`` (ms) or later, by their start.
    pub fn placed(&self, from: i64) -> Vec<&Obj> {
        self.put_right();
        self.lists.borrow().placed.range((from, String::new())..).filter_map(|(_, key)| self.all.get(key)).collect()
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
    use serde_json::json;

    /// The lists worked out anew from every record.
    fn anew(recs: &Records, from: i64) -> (Vec<String>, Vec<String>) {
        let open = recs.iter().filter(|(_, r)| unfinished(r)).map(|(k, _)| k.clone()).collect();
        let mut placed: Vec<(i64, String)> = recs
            .iter()
            .filter(|(_, r)| !r.arr("orders").is_empty() && r.i("start_ms") >= from)
            .map(|(k, r)| (r.i("start_ms"), k.clone()))
            .collect();
        placed.sort();
        (open, placed.into_iter().map(|p| p.1).collect())
    }

    fn told(recs: &Records, from: i64) -> (Vec<String>, Vec<String>) {
        let name = |r: &&Obj| r.s("slug");
        let told: (Vec<String>, Vec<String>) =
            (recs.open().into_iter().map(|(k, _)| k.clone()).collect(), recs.placed(from).iter().map(name).collect());
        // (nothing left in the lists of a record gone)
        let (lists, placed) = (recs.lists.borrow(), recs.values().filter(|r| !r.arr("orders").is_empty()).count());
        assert_eq!((lists.open.len(), lists.placed.len(), lists.starts.len()), (told.0.len(), placed, placed));
        told
    }

    #[test]
    fn the_lists_are_what_a_walk_over_every_record_finds_after_any_change() {
        let mut seed = 20_261_223_u64;
        let mut roll = move |n: u64| {
            seed ^= seed << 13;
            seed ^= seed >> 7;
            seed ^= seed << 17;
            seed % n
        };
        let rec = |slug: &str, start: i64| {
            crate::obj! {"slug" => slug, "mode" => "on", "start_ms" => start, "orders" => json!([]), "pnl" => serde_json::Value::Null,
                         "market_id" => "7", "result" => ""}
        };
        let mut recs = Records::new((0..5).map(|i| (format!("w{i}"), rec(&format!("w{i}"), i * 100))).collect());
        assert_eq!(told(&recs, 0), (vec![], vec![]));
        for step in 0..4_000 {
            let slug = format!("w{}", roll(40));
            match roll(7) {
                0 => {
                    recs.insert(slug.clone(), rec(&slug, roll(4_000) as i64));
                }
                1 => {
                    recs.shift_remove(&slug);
                }
                n => {
                    if let Some(r) = recs.get_mut(&slug) {
                        let state = ["placing", "open", "unknown", "final", "rejected"][roll(5) as usize];
                        let filled = [0.0, 0.0, 60.0][roll(3) as usize];
                        match n {
                            2 => super::super::push_order(r, crate::obj! {"state" => state, "filled" => filled, "shares" => 60.0}),
                            3 => {
                                r.insert("orders".into(), json!([]));
                            }
                            4 => {
                                r.insert("pnl".into(), if roll(2) == 0 { serde_json::Value::Null } else { json!(1.5) });
                            }
                            5 => {
                                r.insert("seen".into(), json!({"offer_ms": roll(2)}));
                                r.insert("result".into(), json!(["", "up"][roll(2) as usize]));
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
                let from = roll(4_000) as i64;
                assert_eq!(told(&recs, from), anew(&recs, from), "step {step}");
            }
        }
        assert!(!recs.open().is_empty() && !recs.placed(0).is_empty() && recs.open().len() < recs.len());
    }
}

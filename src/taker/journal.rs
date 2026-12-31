//! The order journal, ``<db>.rule-orders``: a real order's record on a line of its own before its request leaves — what a restart
//! finds it by should the process end before the store has it —, a line more for each pre-sent order let go; read back at the
//! start, emptied once nothing in it is wanted any more. And those let-go orders, looked for once more in Predict's match
//! events when they can no longer trade.
//!
//! A line is the kernel's before the request leaves: a crash of the process loses none. A thread has it on the disk itself a
//! moment later: a power cut within those milliseconds may lose the line of an order already on its way.
use super::*;
use crate::predict::{MATCH_HASHES, order_execution};
use crate::rules::order_protocol;
use crate::sync::spawn;
use crate::util::{DUST, g};
use crate::wallet::Protocol;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};

pub const JOURNAL_SUFFIX: &str = ".rule-orders";
/// The journal is emptied this long after its last line, off the busy stretches, once the store has all of its orders and none
/// of those let go is still to be checked.
pub const JOURNAL_QUIET_MS: i64 = 10 * 60_000;
/// A pre-sent order let go (Predict's word: it bought nothing) is looked for in the match events this long after its signed
/// expiry — it can no longer trade then —; a read that failed is made again LET_GO_RETRY_MS on, for LET_GO_GIVE_UP_MS.
pub const LET_GO_AFTER_MS: i64 = 60_000;
pub const LET_GO_RETRY_MS: i64 = 60_000;
pub const LET_GO_GIVE_UP_MS: i64 = DAY_MS;

/// What the syncing thread did: how often, and whether the last time failed.
#[derive(Default)]
pub struct Synced {
    pub done: AtomicU64,
    pub failed: AtomicBool,
}

#[derive(Default)]
pub struct Journal {
    pub file: Option<std::fs::File>,
    /// its last line was cut short: the next one begins on a line of its own
    cut: bool,
    sync: Option<std::sync::mpsc::Sender<()>>,
    pub synced: Arc<Synced>,
    /// the lines in it, and when the last one was written (ms)
    pub lines: u64,
    wrote_ms: i64,
    /// it could not be read at the start: what it held stays, whatever is written after it
    unread: bool,
}

/// A pre-sent order let go: its record's key, the order as it stood, and when it is looked for in the match events (ms).
pub struct LetGo {
    pub key: String,
    pub order: Obj,
    pub due_ms: i64,
}

impl LetGo {
    pub fn new(key: &str, order: Obj) -> LetGo {
        let due_ms = order.i("expires") * 1000 + LET_GO_AFTER_MS;
        LetGo { key: key.into(), order, due_ms }
    }
}

/// A thread making the journal's lines durable when asked (lines written meanwhile covered by the one sync); it ends with the
/// taker (its sender dropped).
fn syncer(file: std::fs::File, synced: Arc<Synced>) -> Option<std::sync::mpsc::Sender<()>> {
    let (tx, rx) = std::sync::mpsc::channel::<()>();
    std::thread::Builder::new()
        .name("rt-journal-sync".into())
        .spawn(move || {
            while rx.recv().is_ok() {
                while rx.try_recv().is_ok() {}
                synced.failed.store(file.sync_data().is_err(), Ordering::SeqCst);
                synced.done.fetch_add(1, Ordering::SeqCst);
            }
        })
        .ok()?;
    Some(tx)
}

impl Taker {
    pub fn journal_path(&self) -> String {
        if self.store.path.is_empty() || self.store.path == ":memory:" {
            String::new()
        } else {
            format!("{}{JOURNAL_SUFFIX}", self.store.path)
        }
    }

    /// A real order's record in a line of the journal file, before its request leaves: what a restart needs to look for it by
    /// its hash should the process end before the store has it. False without such a file (the caller flushes the store).
    pub fn journal_write(&mut self, key: &str, order: &Obj) -> bool {
        use std::io::Write;
        let now = self.now();
        let journal = &mut self.journal;
        let Some(file) = journal.file.as_mut() else { return false };
        let Some(rec) = self.recs.get(key) else { return false };
        let head: Obj = rec.iter().filter(|(k, _)| *k != "orders").map(|(k, v)| (k.clone(), v.clone())).collect();
        let mut line = if journal.cut { b"\n".to_vec() } else { vec![] };
        line.extend(serde_json::to_vec(&json!({"key": key, "rec": head, "order": order})).unwrap_or_default());
        line.push(b'\n');
        journal.lines += 1;
        journal.wrote_ms = now;
        match file.write(&line) {
            Err(e) => {
                let text = format!("订单日志写入失败（{}），改为等数据库写完再发单", e.kind());
                self.note(&text);
                false
            }
            Ok(wrote) if wrote != line.len() => {
                journal.cut = !matches!(file.write(b"\n"), Ok(1));
                let text = format!("订单日志只写进 {wrote}/{} 字节（磁盘满了？），改为等数据库写完再发单", line.len());
                self.note(&text);
                false
            }
            Ok(_) => {
                journal.cut = false;
                if let Some(sync) = &journal.sync {
                    let _ = sync.send(()); // (on the disk itself a moment after the request leaves)
                }
                true
            }
        }
    }

    /// A line of the journal saying one of its orders is done with for good (a pre-sent one that bought nothing): a restart
    /// does not look for it. (Lost — the disk refused it: looked for once more after a restart, and dropped again.)
    pub fn journal_gone(&mut self, key: &str, hash: &str) {
        use std::io::Write;
        let now = self.now();
        let journal = &mut self.journal;
        let Some(file) = journal.file.as_mut() else { return };
        let mut line = if journal.cut { b"\n".to_vec() } else { vec![] };
        line.extend(serde_json::to_vec(&json!({"key": key, "gone": hash})).unwrap_or_default());
        line.push(b'\n');
        journal.lines += 1;
        journal.wrote_ms = now;
        if let Ok(wrote) = file.write(&line) {
            journal.cut = wrote != line.len(); // (a part of it: the next line begins on a line of its own)
        }
    }

    /// At the start: the journal's orders the records do not hold onto their records as orders whose answer is unknown (looked
    /// for by their hash, never sent again) — but those a later line says are done with (journal_gone), taken off the records
    /// too should their record have been written before that, and looked for in the match events (check_let_go); a record the
    /// store never had is made of the line itself. Then, the store written, the journal begun anew — unless some of those are
    /// still to be looked for. Lines that cannot be read, or belong to no window, are told, the file as it was kept beside.
    /// Some: the journal could not be read (kept as it is, never emptied) — why.
    pub fn recover(&mut self) -> Option<String> {
        let path = self.journal_path();
        if path.is_empty() {
            return None;
        }
        let mut problem = None;
        let text = match std::fs::read(&path) {
            Ok(bytes) => String::from_utf8_lossy(&bytes).to_string(),
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => String::new(),
            Err(e) => {
                problem = Some(format!(
                    "订单日志 {path} 读不出来（{}）：重启前发出、记录里还没有的单可能没找回，日志原样留着",
                    e.kind()
                ));
                String::new()
            }
        };
        let lines: Vec<&str> = text.lines().filter(|line| !line.trim().is_empty()).collect();
        let entries: Vec<Value> =
            lines.iter().filter_map(|line| serde_json::from_str::<Value>(line).ok()).filter(Value::is_object).collect();
        let gone: HashSet<String> = entries.iter().filter(|e| e.t("gone")).map(|e| e.s("gone").to_lowercase()).collect();
        self.recover_gone(&gone);
        let unplaced = entries.iter().filter(|entry| !self.recover_order(entry, &gone)).count();
        // (lines that do not read, kept beside as they were — that copy failing, the journal itself is what is left of them:
        // never emptied, as one that could not be read)
        let mut unkept = false;
        if entries.len() < lines.len() || unplaced > 0 {
            unkept = !self.tell_unread(&path, lines.len() - entries.len(), unplaced, lines.len(), !text.ends_with('\n'));
        }
        let written = self.store.flush(10.0);
        use std::os::unix::fs::OpenOptionsExt;
        let mut options = std::fs::OpenOptions::new();
        options.append(true).create(true).mode(0o600);
        self.journal.unread = problem.is_some() || unkept;
        if written && problem.is_none() && !unkept && self.let_go.is_empty() {
            // (append and truncate cannot be asked together: the file is emptied first)
            let _ = std::fs::OpenOptions::new().write(true).create(true).truncate(true).mode(0o600).open(&path);
        } else {
            self.journal.lines = lines.len() as u64;
            // (unread, it may end in the middle of a line too)
            self.journal.cut = problem.is_some() || (!text.is_empty() && !text.ends_with('\n'));
        }
        match options.open(&path) {
            Ok(f) => {
                // the file and its folder's entry on the disk now (once, at the start), its lines after each order
                let _ = f.sync_all();
                if let Some(dir) = std::path::Path::new(&path).parent().filter(|d| !d.as_os_str().is_empty()) {
                    if let Ok(d) = std::fs::File::open(dir) {
                        let _ = d.sync_all();
                    }
                }
                self.journal.sync = f.try_clone().ok().and_then(|copy| syncer(copy, self.journal.synced.clone()));
                self.journal.file = Some(f);
            }
            Err(e) => crate::warn!("规则吃单：订单日志打不开（{}），发单前改为等数据库写完", e.kind()),
        }
        problem
    }

    /// ``bad`` of the journal's ``all`` lines could not be read (``torn``: it ends in the middle of one, as a power cut leaves
    /// it), or the orders of ``unplaced`` belong to no window there is: the file kept beside as it was, and told — an order may
    /// be among them. False: the copy beside could not be made (the journal itself is then all there is of those lines).
    fn tell_unread(&self, path: &str, bad: usize, unplaced: usize, all: usize, torn: bool) -> bool {
        let (day, h, m, s, _) = crate::util::wall(self.now(), crate::util::BEIJING_MS);
        let kept = format!("{path}.bad-{day}-{h:02}{m:02}{s:02}");
        let copied = std::fs::copy(path, &kept);
        let mut why = vec![];
        if bad > 0 {
            why.push(format!("有 {bad} 行读不出来{}", if torn { "（最后一行没写完，多半是断电）" } else { "" }));
        }
        if unplaced > 0 {
            why.push(format!("有 {unplaced} 张单对不上哪一场"));
        }
        self.alarm(&format!(
            "🚨 规则吃单：订单日志 {all} 行里{}：里面的单可能没找回来，请到 Predict 网站核对持仓和挂单（{}）",
            why.join("、"),
            match &copied {
                Ok(_) => format!("原样存了一份：{kept}"),
                Err(e) => format!("另存一份也没成：{}，日志原样留着不清空，下次启动再试", e.kind()),
            }
        ));
        copied.is_ok()
    }

    /// The pre-sent orders let go (they bought nothing) whose record was written with them and not again before the restart:
    /// taken off now, as they were then. (Not one taken back since.)
    fn recover_gone(&mut self, gone: &HashSet<String>) {
        let let_go = |o: &Obj| {
            o.t("presend") && !o.t("matched") && o.f("filled") <= 0.0 && gone.contains(&o.s("hash").to_lowercase())
        };
        let keys: Vec<String> = self.recs.iter().filter(|(_, r)| rec_orders(r).any(let_go)).map(|(k, _)| k.clone()).collect();
        for key in keys {
            let Some(rec) = self.recs.get_mut(&key) else { continue };
            let Some(Value::Array(list)) = rec.get_mut("orders") else { continue };
            let before = list.len();
            list.retain(|o| !o.as_object().is_some_and(let_go));
            let count = rec.i("presend_gone") + (before - rec.arr("orders").len()) as i64;
            rec.insert("presend_gone".into(), json!(count));
            self.save_key(&key);
        }
    }

    /// One of the journal's lines: its order put back on its record when it is not there — or, let go of since, listed to be
    /// looked for in the match events, its record there for it (the store may have had none of the window yet: the process
    /// ended before its writes were through). False: an order of no window there is — its record's own words do not fit.
    fn recover_order(&mut self, entry: &Value, gone: &HashSet<String>) -> bool {
        let key = entry.s("key");
        let Some(mut order) = entry.get("order").and_then(Value::as_object).cloned() else { return true };
        let hash = order.s("hash");
        if hash.is_empty() {
            return false;
        }
        let kept = self.recs.get(&key);
        if kept.is_some_and(|r| rec_orders(r).any(|o| o.s("hash") == hash)) {
            return true;
        }
        let let_go = gone.contains(&hash.to_lowercase());
        let go = LetGo::new(&key, order.clone());
        if let_go && go.due_ms + LET_GO_GIVE_UP_MS <= self.now() {
            return true;
        }
        let made = kept.is_none();
        let mut rec = match kept {
            Some(rec) => rec.clone(),
            None => match record_of(entry, &key) {
                Some(rec) if rec.i("start_ms") < self.now() - KEEP_DAYS * DAY_MS => return true,
                Some(rec) => rec,
                None => return false,
            },
        };
        if let_go {
            if made {
                self.recs.insert(key.clone(), rec);
                crate::warn!("规则吃单：订单日志里有一场数据库里还没有的记录，按日志建回来（{key}）");
            }
            self.let_go.insert(hash.to_lowercase(), go);
            // (its count of those let go: at the least the ones listed here — the store's may be older than them)
            let listed = self.let_go.values().filter(|go| go.key == key).count() as i64;
            if let Some(rec) = self.recs.get_mut(&key) {
                rec.insert("presend_gone".into(), json!(rec.i("presend_gone").max(listed)));
            }
            self.save_key(&key);
            return true;
        }
        order.insert("state".into(), json!("unknown"));
        order.insert("error".into(), json!("重启前发出的单，记录里还没有：按哈希核对"));
        order.insert("next_ms".into(), json!(0));
        push_order(&mut rec, order);
        self.recs.insert(key.clone(), rec);
        self.save_key(&key);
        crate::warn!("规则吃单：订单日志里有一张记录里没有的单（{}），按哈希核对", &hash[..hash.len().min(12)]);
        true
    }

    /// A pre-sent order let go that Predict filled all the same (its match events — ``executed`` —, or its word come late): on
    /// its record again as a matched one — never let go of again, however long Predict's record of it stays at nothing filled —,
    /// its shares held until it is read to its end, the window's pre-sending over; and told. ``shares``: how many are named (0:
    /// an event of it that does not read).
    pub fn take_back(&mut self, hash: &str, shares: f64, executed: bool) {
        let now = self.now();
        let Some(LetGo { key, mut order, .. }) = self.let_go.shift_remove(hash) else { return };
        let Some(rec) = self.recs.get_mut(&key) else { return };
        order.insert("state".into(), json!("unknown"));
        order.insert("matched".into(), if shares > DUST { jf(shares) } else { json!(true) });
        if executed && shares > DUST {
            order.insert("exec_over".into(), jf(shares)); // (its record still short of them at its end: told, orders::tell_over)
        }
        order.insert("error".into(), json!("Predict 先说它没碰到卖单，后来又有它的成交：按哈希核对"));
        order.insert("next_ms".into(), json!(now + FILL_READ_MS));
        push_order(rec, order);
        let count = (rec.i("presend_gone") - 1).max(0);
        rec.insert("presend_gone".into(), json!(count));
        let (name, slug) = (if rec.t("name") { rec.s("name") } else { rec.s("slug") }, rec.s("slug"));
        self.presend_matched += 1;
        self.presend_stop(&slug, "");
        self.save_key(&key);
        self.alarm(&format!(
            "⚠️ 规则吃单：{name} 有一张预发单，Predict 先说没碰到卖单，后来又有它的成交（{}）：已经记回这一场，正在核对",
            if shares > DUST { format!("{} 份", g(shares)) } else { "份数读不出来".into() }
        ));
    }
}

/// The record a journal's line was written with, its orders left out — None when its own words do not make a window's: the key
/// that of its slug and mode, a rule, a start.
fn record_of(entry: &Value, key: &str) -> Option<Obj> {
    let mut rec = entry.get("rec").and_then(Value::as_object).cloned()?;
    let whole = rec.t("slug") && rec.t("rule") && rec.i("start_ms") > 0 && crate::rules::rid(&rec.s("slug"), &rec.s("mode")) == key;
    rec.insert("orders".into(), json!([]));
    whole.then_some(rec)
}

/// The pre-sent orders let go looked for in Predict's match events once they can no longer trade: MATCH_HASHES of them a read,
/// off the race's seconds, beside the turns. One that is there bought after all (take_back); the others are done with — by a
/// read that came to its end: else they are looked for again (LET_GO_RETRY_MS).
pub fn check_let_go(me: &Me) {
    let hashes: Vec<String> = {
        let t = me.borrow();
        let now = t.now();
        if t.let_go.is_empty() || t.cooling() > 0.0 || t.quiet_ms(now) > 0 || t.checking_let_go.as_ref().is_some_and(|c| !c.is_finished()) {
            return;
        }
        t.let_go.iter().filter(|(_, go)| now >= go.due_ms).map(|(hash, _)| hash.clone()).take(MATCH_HASHES).collect()
    };
    if hashes.is_empty() {
        return;
    }
    let task = spawn(look_for_let_go(me.clone(), hashes));
    me.borrow_mut().checking_let_go = Some(task);
}

async fn look_for_let_go(me: Me, hashes: Vec<String>) {
    // (each protocol's orders in its own match events)
    let (legacy, predict): (Vec<String>, Vec<String>) = {
        let t = me.borrow();
        let legacy = |h: &String| t.let_go.get(h).is_none_or(|go| order_protocol(&go.order) == Protocol::Legacy);
        hashes.into_iter().partition(legacy)
    };
    for (protocol, hashes) in [(Protocol::Legacy, legacy), (Protocol::Predict, predict)] {
        if !hashes.is_empty() {
            look_among(&me, protocol, &hashes).await;
        }
    }
}

async fn look_among(me: &Me, protocol: Protocol, hashes: &[String]) {
    let api = {
        let mut t = me.borrow_mut();
        t.reads += 1;
        t.api.clone()
    };
    let read = api.matches(protocol, hashes).await;
    let mut t = me.borrow_mut();
    let now = t.now();
    let (rows, short) = match read {
        Ok((rows, cut)) => (rows, if cut { "成交记录太多，没读到头".to_string() } else { String::new() }),
        Err(e) => (vec![], clean(&e)),
    };
    let mut given_up = 0;
    for hash in hashes {
        let exec = order_execution(&rows, hash);
        if exec.shares > DUST || exec.unread > 0 {
            t.take_back(hash, exec.shares, true);
            continue;
        }
        let Some(go) = t.let_go.get_mut(hash) else { continue };
        if !short.is_empty() && now < go.order.i("expires") * 1000 + LET_GO_AFTER_MS + LET_GO_GIVE_UP_MS {
            go.due_ms = now + LET_GO_RETRY_MS;
            continue;
        }
        t.let_go.shift_remove(hash);
        given_up += usize::from(!short.is_empty());
    }
    if given_up > 0 {
        t.note(&format!("{given_up} 张没碰到卖单的预发单，一天里一直没能到 Predict 的成交记录里再核对一遍（{short}）"));
    }
}

impl Taker {
    /// The journal emptied, once nothing in it is wanted any more: no line for JOURNAL_QUIET_MS, no order on its way, off the
    /// busy stretches, none of the let-go orders still to be looked for, and the store has written everything it was given.
    /// (Looked at after each turn: what does not hold yet is no wait.)
    pub fn empty_journal(&mut self) {
        let (now, journal) = (self.now(), &self.journal);
        if journal.lines == 0
            || journal.unread
            || now - journal.wrote_ms < JOURNAL_QUIET_MS
            || self.busy_in(now).is_some_and(|left| left < JOURNAL_QUIET_MS)
            || !self.sending.is_empty()
            || !self.let_go.is_empty()
            || !self.store.flush(0.0)
        {
            return;
        }
        let journal = &mut self.journal;
        journal.wrote_ms = now; // (one that cannot be emptied is tried again JOURNAL_QUIET_MS on)
        if journal.file.as_ref().is_some_and(|f| f.set_len(0).is_ok()) {
            journal.lines = 0;
            journal.cut = false;
            if let Some(sync) = &journal.sync {
                let _ = sync.send(());
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn the_syncing_thread_says_whether_the_disk_took_it() {
        let synced = Arc::new(Synced::default());
        let done = |want: u64| {
            let from = std::time::Instant::now();
            while synced.done.load(Ordering::SeqCst) < want && from.elapsed().as_secs() < 5 {
                std::thread::sleep(std::time::Duration::from_millis(2));
            }
            (synced.done.load(Ordering::SeqCst), synced.failed.load(Ordering::SeqCst))
        };
        // (a device's file cannot be made durable)
        let bad = syncer(std::fs::OpenOptions::new().write(true).open("/dev/null").unwrap(), synced.clone()).unwrap();
        bad.send(()).unwrap();
        assert_eq!(done(1), (1, true));
        let path = std::env::temp_dir().join(format!("ruletaker-sync-{}", std::process::id()));
        let good = syncer(std::fs::File::create(&path).unwrap(), synced.clone()).unwrap();
        good.send(()).unwrap();
        assert_eq!(done(2), (2, false));
        let _ = std::fs::remove_file(path);
    }
}

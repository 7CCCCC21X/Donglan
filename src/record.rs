//! The books recorded as they arrive, for looking at a race afterwards (RULE_RECORD; bash deploy/gcp/rt.sh replay).
//!
//! One file a window — <the state's folder>/books/<slug>.jsonl —, a JSON object a line, in the order things reached this
//! process ("t": its own clock, wall ms):
//!
//!   {"e":"window","t",…,"slug","market","name","rule","side","start","moment","limit","live","shares"} — the window as it
//!     is followed (written again when one of these changes: a price saved on the console);
//!   {"e":"book","t","src","ts","ver","bids","asks"} — a book that differs from the one in hand: "src" who brought it ("ws0",
//!     "ws1" … a push connection; "rest" a REST read, with "asked": when it was asked for), "ts" Predict's own time of the book
//!     (updateTimestampMs; 0: none stated), "ver" its version (a push's), the levels as [price, size] strings;
//!   {"e":"seen","t","src","ts","ver"} — the same book again (another connection's copy, a read that found nothing new;
//!     "old": a book older than the one in hand, dropped): when each source had it;
//!   {"e":"order","t","hash","shares","limit",…} — an order's bytes handed to the network; {"e":"answer",…} — Predict's
//!     answer to it; {"e":"status",…} — its record as Predict states it, when that changed (the fills); {"e":"price",
//!     "filled","avg","fee"} — what those fills really cost, as Predict's match events state it; {"e":"cancel",…} — its
//!     rest asked to be withdrawn; {"e":"matched","planned","presend","sent_wall"} and {"e":"gone","reason",…} — a
//!     pre-sent order's fate (RULE_PRESEND_MS) as the wallet's events told it, "t" the moment the event arrived.
//!
//! Nothing here is on an order's way: a line is put together after the taker was told of the book (its order is out by
//! then; a book's own line by the writer, its levels' digits being no work for the taker's thread) and written by a
//! thread of this module's own, which looks for lines every WAKE_MS and is never woken by one. A writer that cannot keep
//! up (a disk that hangs) loses lines past MAX_PENDING and holds nothing else up; a line that cannot be written (a full
//! disk, a folder gone) is lost as well. Both are counted, for the self-check to say. Files older than RULE_RECORD_DAYS
//! go, and the oldest first once the folder passes CAP_BYTES.
use crate::rules::Level;
use serde_json::{Value, json};
use std::cell::RefCell;
use std::collections::HashMap;
use std::io::Write;
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, AtomicUsize, Ordering};
use std::sync::mpsc::{Receiver, Sender, TryRecvError, channel};
use std::time::{Duration, Instant, SystemTime};

/// The folder's size past which the oldest recordings go (bytes).
pub const CAP_BYTES: u64 = 500 * 1024 * 1024;
/// Lines waiting for the writer past which new ones are dropped (a disk that hangs: never the memory).
pub const MAX_PENDING: usize = 20_000;
/// How often the writer looks for recordings to drop (s).
const TIDY_EVERY_S: u64 = 3600;
/// A file not written for this long is closed (s): a window's file is open only around its busy stretches.
const IDLE_CLOSE_S: u64 = 600;
/// How often the writer looks for lines to write (ms).
const WAKE_MS: u64 = 20;
/// ...and with nothing handed over for IDLE_AFTER, every this many ms: outside the races hours go by without a line
const WAKE_IDLE_MS: u64 = 250;
const IDLE_AFTER: Duration = Duration::from_secs(5);

enum Msg {
    /// a file's name, the line to write onto its end
    Line(String, String),
    /// ...a book's, put together by the writer: who brought it, its bids, its asks
    Book(String, Sight, Vec<Level>, Vec<Level>),
    Flush(Sender<()>),
}

/// What the writer's thread says of itself.
#[derive(Default)]
struct Shared {
    /// lines handed over it has not taken yet
    waiting: AtomicUsize,
    /// lines it could not write (a full disk, a folder gone)
    failed: AtomicU64,
}

pub struct Recorder {
    pub dir: PathBuf,
    tx: Sender<Msg>,
    /// market id -> its file's name (the window's slug): a market not named is not recorded
    names: RefCell<HashMap<String, String>>,
    /// file -> the window's line written last (without its time): written again only when it changes
    heads: RefCell<HashMap<String, String>>,
    /// order hash -> its status as recorded last
    statuses: RefCell<HashMap<String, String>>,
    /// lines handed to the writer
    pub lines: std::cell::Cell<u64>,
    /// ...and those dropped: the writer had ``max_pending`` of them waiting already
    pub lost: std::cell::Cell<u64>,
    shared: Arc<Shared>,
    max_pending: usize,
}

/// A file's name from a slug: letters, digits, dots, dashes and underscores (anything else an underscore).
pub fn file_stem(slug: &str) -> String {
    let stem: String = slug.chars().map(|c| if c.is_ascii_alphanumeric() || "._-".contains(c) { c } else { '_' }).collect();
    if stem.trim_matches('.').is_empty() { "_".into() } else { stem }
}

/// The folder the books are recorded in, beside the state database ("" for one in memory: nothing is recorded).
pub fn folder_of(state_db: &str) -> Option<PathBuf> {
    if state_db.is_empty() || state_db == ":memory:" {
        return None;
    }
    let dir = Path::new(state_db).parent().filter(|d| !d.as_os_str().is_empty()).unwrap_or(Path::new("."));
    Some(dir.join("books"))
}

/// A book as a source brought it: who ("ws0", "ws1" … a push connection; "rest": a REST read), when it came here (wall ms),
/// Predict's own time of the book (0: none stated), its version (a push's), when it was asked for (a REST read's).
#[derive(Clone, Copy)]
pub struct Sight {
    pub src: &'static str,
    pub seen: i64,
    pub stamp: i64,
    pub version: Option<i64>,
    pub asked: Option<i64>,
}

impl Sight {
    fn line(&self, event: &str) -> Value {
        let mut line = json!({"e": event, "t": self.seen, "src": self.src, "ts": self.stamp});
        if let Some(v) = self.version {
            line["ver"] = json!(v);
        }
        if let Some(a) = self.asked {
            line["asked"] = json!(a);
        }
        line
    }
}

fn levels(side: &[Level]) -> Value {
    Value::Array(side.iter().map(|(p, q)| json!([p.normalize().to_string(), q.normalize().to_string()])).collect())
}

impl Recorder {
    /// The folder made (the service's own alone), the writer started, the old recordings dropped.
    pub fn open(dir: &Path, keep_days: i64, cap_bytes: u64) -> std::io::Result<Recorder> {
        Recorder::open_with(dir, keep_days, cap_bytes, MAX_PENDING)
    }

    /// ...with at most ``max_pending`` lines waiting for the writer.
    pub fn open_with(dir: &Path, keep_days: i64, cap_bytes: u64, max_pending: usize) -> std::io::Result<Recorder> {
        use std::os::unix::fs::DirBuilderExt;
        std::fs::DirBuilder::new().recursive(true).mode(0o700).create(dir)?;
        let (tx, rx) = channel::<Msg>();
        let folder = dir.to_path_buf();
        let shared = Arc::new(Shared::default());
        let its = shared.clone();
        std::thread::Builder::new().name("book-recorder".into()).spawn(move || writer(folder, rx, keep_days, cap_bytes, its))?;
        Ok(Recorder {
            dir: dir.to_path_buf(),
            tx,
            names: RefCell::new(HashMap::new()),
            heads: RefCell::new(HashMap::new()),
            statuses: RefCell::new(HashMap::new()),
            lines: std::cell::Cell::new(0),
            lost: std::cell::Cell::new(0),
            shared,
            max_pending,
        })
    }

    /// A line handed to the writer — or dropped, and counted, with ``max_pending`` of them waiting for it already.
    fn hand(&self, line: Msg) {
        if self.pending() >= self.max_pending {
            self.lost.set(self.lost.get() + 1);
            return;
        }
        // (counted before it is handed over: the writer counts it off as it takes it — and a writer gone, none ever will: the
        // line counted lost at once, never as waiting for good)
        self.shared.waiting.fetch_add(1, Ordering::Relaxed);
        self.lines.set(self.lines.get() + 1);
        if self.tx.send(line).is_err() {
            self.shared.waiting.fetch_sub(1, Ordering::Relaxed);
            self.lost.set(self.lost.get() + 1);
        }
    }

    fn put(&self, file: &str, line: &Value) {
        self.hand(Msg::Line(file.to_string(), line.to_string()));
    }

    /// Lines handed over that the writer has not taken yet.
    pub fn pending(&self) -> usize {
        self.shared.waiting.load(Ordering::Relaxed)
    }

    /// Lines the writer could not write (a full disk, a folder gone).
    pub fn failed(&self) -> u64 {
        self.shared.failed.load(Ordering::Relaxed)
    }

    fn file_of(&self, market: &str) -> Option<String> {
        self.names.borrow().get(market).cloned()
    }

    /// Everything handed over so far written to the disk (the service's stop, a test): false when the writer did not answer
    /// within ``seconds``.
    pub fn flush(&self, seconds: f64) -> bool {
        let (done, wait) = channel();
        self.tx.send(Msg::Flush(done)).is_ok() && wait.recv_timeout(Duration::from_secs_f64(seconds)).is_ok()
    }

    /// A window followed: its market's books recorded from now on under its slug, its line written (again when ``head``
    /// changed). ``head``: the window's fields (name, rule, side, start, moment, limit …).
    pub fn window(&self, market: &str, slug: &str, mut head: serde_json::Map<String, Value>) {
        let file = file_stem(slug);
        self.names.borrow_mut().insert(market.to_string(), file.clone());
        head.insert("slug".into(), json!(slug));
        head.insert("market".into(), json!(market));
        let said = Value::Object(head.clone()).to_string();
        if self.heads.borrow().get(&file) == Some(&said) {
            return;
        }
        self.heads.borrow_mut().insert(file.clone(), said);
        let mut line = serde_json::Map::new();
        line.insert("e".into(), json!("window"));
        line.insert("t".into(), json!(crate::util::now_ms()));
        line.extend(head);
        self.put(&file, &Value::Object(line));
    }

    /// A market no longer followed (its window over): its later books are not recorded.
    pub fn forget(&self, market: &str) {
        if let Some(file) = self.names.borrow_mut().remove(market) {
            self.heads.borrow_mut().remove(&file);
        }
    }

    /// A book that differs from the one in hand, as a source brought it.
    pub fn book(&self, market: &str, sight: &Sight, bids: &[Level], asks: &[Level]) {
        let Some(file) = self.file_of(market) else { return };
        self.hand(Msg::Book(file, *sight, bids.to_vec(), asks.to_vec()));
    }

    /// The book in hand brought again by a source (``old``: an older one, dropped).
    pub fn seen(&self, market: &str, sight: &Sight, old: bool) {
        let Some(file) = self.file_of(market) else { return };
        let mut line = sight.line("seen");
        if old {
            line["old"] = json!(true);
        }
        self.put(&file, &line);
    }

    /// Something of an order of ours in this market: ``event`` "order" (its bytes out), "answer", "price", "cancel" — with
    /// ``fields``.
    pub fn order(&self, market: &str, event: &str, at: i64, hash: &str, fields: Value) {
        let Some(file) = self.file_of(market) else { return };
        let mut line = serde_json::Map::new();
        line.insert("e".into(), json!(event));
        line.insert("t".into(), json!(at));
        line.insert("hash".into(), json!(hash));
        if let Value::Object(more) = fields {
            line.extend(more);
        }
        self.put(&file, &Value::Object(line));
    }

    /// An order's record as Predict states it now: written when it differs from what was written last for it.
    pub fn status(&self, market: &str, at: i64, hash: &str, status: &str, filled: f64, avg: Option<f64>) {
        let said = format!("{status}|{filled}|{avg:?}");
        if self.statuses.borrow().get(hash) == Some(&said) {
            return;
        }
        {
            let mut statuses = self.statuses.borrow_mut();
            if statuses.len() > 2000 {
                statuses.clear();
            }
            statuses.insert(hash.to_string(), said);
        }
        let mut fields = json!({"status": status, "filled": filled});
        if let Some(a) = avg {
            fields["avg"] = json!(a);
        }
        self.order(market, "status", at, hash, fields);
    }
}

struct Open {
    file: std::fs::File,
    used: Instant,
}

/// A line onto the end of its file (opened when it is not: the service's own alone).
fn write_line(dir: &Path, open: &mut HashMap<String, Open>, name: String, line: String) -> std::io::Result<()> {
    use std::collections::hash_map::Entry;
    use std::os::unix::fs::OpenOptionsExt;
    let o = match open.entry(name) {
        Entry::Occupied(held) => held.into_mut(),
        Entry::Vacant(new) => {
            let path = dir.join(format!("{}.jsonl", new.key()));
            let file = std::fs::OpenOptions::new().append(true).create(true).mode(0o600).open(path)?;
            new.insert(Open { file, used: Instant::now() })
        }
    };
    o.used = Instant::now();
    let mut bytes = line.into_bytes();
    bytes.push(b'\n');
    o.file.write_all(&bytes)
}

fn writer(dir: PathBuf, rx: Receiver<Msg>, keep_days: i64, cap_bytes: u64, shared: Arc<Shared>) {
    let mut open: HashMap<String, Open> = HashMap::new();
    let mut tidied = Instant::now();
    let mut handed = Instant::now();
    tidy(&dir, keep_days, cap_bytes, &[]);
    loop {
        // (it looks every WAKE_MS and is never woken by a line: handing one over is no call into the kernel for the taker's
        // thread)
        let nap = if handed.elapsed() < IDLE_AFTER { WAKE_MS } else { WAKE_IDLE_MS };
        std::thread::sleep(Duration::from_millis(nap));
        let mut waiting: Vec<Sender<()>> = vec![];
        let mut batch: Vec<Msg> = vec![];
        let gone = loop {
            match rx.try_recv() {
                Ok(m) => batch.push(m),
                Err(TryRecvError::Empty) => break false,
                Err(TryRecvError::Disconnected) => break true,
            }
        };
        if !batch.is_empty() {
            handed = Instant::now();
        }
        shared.waiting.fetch_sub(batch.iter().filter(|m| !matches!(m, Msg::Flush(_))).count(), Ordering::Relaxed);
        for m in batch {
            let (name, line) = match m {
                Msg::Flush(done) => {
                    waiting.push(done);
                    continue;
                }
                Msg::Line(name, line) => (name, line),
                Msg::Book(name, sight, bids, asks) => {
                    let mut line = sight.line("book");
                    line["bids"] = levels(&bids);
                    line["asks"] = levels(&asks);
                    (name, line.to_string())
                }
            };
            // (a full disk, a folder gone: this line is lost — counted —, the service goes on; the file let go of, opened again
            // for the next line — one that went bad is never written to for good)
            if write_line(&dir, &mut open, name.clone(), line).is_err() {
                shared.failed.fetch_add(1, Ordering::Relaxed);
                open.remove(&name);
            }
        }
        for done in waiting {
            let _ = done.send(());
        }
        if gone {
            break; // (the recorder dropped: what it handed over is written)
        }
        open.retain(|_, o| o.used.elapsed().as_secs() < IDLE_CLOSE_S);
        if tidied.elapsed().as_secs() >= TIDY_EVERY_S {
            tidied = Instant::now();
            let busy: Vec<String> = open.keys().cloned().collect();
            tidy(&dir, keep_days, cap_bytes, &busy);
        }
    }
}

/// The recordings older than ``keep_days`` dropped, then the oldest while the folder is over ``cap_bytes`` — never one being
/// written (``busy``).
pub fn tidy(dir: &Path, keep_days: i64, cap_bytes: u64, busy: &[String]) {
    let Ok(entries) = std::fs::read_dir(dir) else { return };
    let mut files: Vec<(SystemTime, u64, PathBuf)> = vec![];
    for entry in entries.flatten() {
        let path = entry.path();
        if path.extension().and_then(|x| x.to_str()) != Some("jsonl") {
            continue;
        }
        let Ok(meta) = entry.metadata() else { continue };
        if !meta.is_file() {
            continue;
        }
        files.push((meta.modified().unwrap_or(SystemTime::UNIX_EPOCH), meta.len(), path));
    }
    files.sort();
    let is_busy = |p: &Path| p.file_stem().and_then(|s| s.to_str()).is_some_and(|s| busy.iter().any(|b| b == s));
    let limit = Duration::from_secs(keep_days.max(1) as u64 * 86_400);
    let mut total: u64 = files.iter().map(|f| f.1).sum();
    for (modified, size, path) in &files {
        let old = modified.elapsed().map(|age| age > limit).unwrap_or(false);
        if (old || total > cap_bytes) && !is_busy(path) && std::fs::remove_file(path).is_ok() {
            total -= size;
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_file_that_failed_a_write_is_opened_again_for_the_next_line() {
        let dir = std::env::temp_dir().join(format!("rt-record-{}-{}", std::process::id(), crate::util::now_ms()));
        let rec = Recorder::open(&dir, 14, CAP_BYTES).unwrap();
        // (its name a way to a device that takes no byte: every write to it fails, as on a full disk)
        std::os::unix::fs::symlink("/dev/full", dir.join("w.jsonl")).unwrap();
        rec.put("w", &json!({"n": 1}));
        assert!(rec.flush(5.0));
        assert_eq!(rec.failed(), 1);
        // room again (the name a file of its own): the next line opened anew, and written
        std::fs::remove_file(dir.join("w.jsonl")).unwrap();
        rec.put("w", &json!({"n": 2}));
        assert!(rec.flush(5.0));
        assert_eq!(rec.failed(), 1);
        assert_eq!(std::fs::read_to_string(dir.join("w.jsonl")).unwrap(), "{\"n\":2}\n");
        let _ = std::fs::remove_dir_all(&dir);
    }
}

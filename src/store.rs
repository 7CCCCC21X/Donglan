//! The records' store: SQLite (a key -> JSON value table, the Python version's own: either can run on the other's file), every
//! key read into memory at the start, written behind by a thread of its own.
//!
//! ``put`` serialises the value at once and leaves it to the writer, which commits all that waits together with synchronous=FULL;
//! of a key saved again before it was written the newest alone waits, so a disk that refuses for hours holds up no more than one
//! copy of each. ``flush`` waits until everything saved so far is on disk. A real order's hash reaches the disk before its request
//! leaves through the taker's own journal file, not through this store.
use crate::util::now_ms;
use indexmap::IndexMap;
use serde_json::Value;
use std::path::{Path, PathBuf};
use std::sync::{Arc, Condvar, Mutex, MutexGuard};
use std::time::Duration;

/// What waits to be written.
#[derive(Default)]
struct Waiting {
    /// each key's newest text (None: the row is to go)
    rows: IndexMap<String, Option<String>>,
    /// how many saves there were in all, those written among them
    queued: u64,
    /// the store is gone: what waits is written, then the writer ends
    closed: bool,
}

#[derive(Default)]
struct Shared {
    waiting: Mutex<Waiting>,
    more: Condvar,
    /// the saves on disk, counted as Waiting::queued counts them
    written: Mutex<u64>,
    done: Condvar,
    error: Mutex<String>,
}

/// A lock's content, whatever became of the thread that held it last.
fn held<T>(lock: &Mutex<T>) -> MutexGuard<'_, T> {
    lock.lock().unwrap_or_else(|e| e.into_inner())
}

pub struct Store {
    pub path: String,
    /// every key's value as last put (the rule records are taken out at the start: the taker holds them)
    data: IndexMap<String, Value>,
    /// the thread that writes (None: a store in memory)
    writer: Option<std::thread::JoinHandle<()>>,
    shared: Arc<Shared>,
    /// the rows whose value could not be read at the start (key, the value as stored): the taker moves them aside and, when
    /// one was its state or a record, pauses
    pub unreadable: Vec<(String, String)>,
}

/// The one service on a state database: an exclusive lock on ``<path>.lock``, held until it is dropped — the kernel lets go of
/// it with the process, however that ends, so none is ever left behind. Two services on one state would each send the
/// windows' orders, and the second to start would set the first one's journal aside.
pub struct Lock {
    _file: Option<std::fs::File>,
}

/// Lock for the state database ``path`` (none is needed for one in memory); Ok(None) while another service holds it.
pub fn lock(path: &str) -> Result<Option<Lock>, String> {
    if path == ":memory:" {
        return Ok(Some(Lock { _file: None }));
    }
    if let Some(dir) = std::path::Path::new(path).parent().filter(|d| !d.as_os_str().is_empty()) {
        std::fs::create_dir_all(dir).map_err(|e| format!("数据库目录建不了：{e}"))?;
    }
    let name = format!("{path}.lock");
    let file = std::fs::OpenOptions::new()
        .create(true)
        .truncate(false)
        .write(true)
        .open(&name)
        .map_err(|e| format!("锁文件 {name} 打不开：{e}"))?;
    use std::os::fd::AsRawFd;
    // SAFETY: a plain flock(2) on a descriptor this function owns.
    if unsafe { libc::flock(file.as_raw_fd(), libc::LOCK_EX | libc::LOCK_NB) } == 0 {
        return Ok(Some(Lock { _file: Some(file) }));
    }
    let e = std::io::Error::last_os_error();
    if e.raw_os_error() == Some(libc::EWOULDBLOCK) { Ok(None) } else { Err(format!("锁文件 {name} 锁不了：{e}")) }
}

/// One row of a state database a service may be writing to, read beside it (the command line's: nothing is written) — None:
/// no such row, or no database yet.
pub fn peek(path: &str, key: &str) -> Result<Option<Value>, String> {
    if !std::path::Path::new(path).is_file() {
        return Ok(None);
    }
    let conn = rusqlite::Connection::open_with_flags(path, rusqlite::OpenFlags::SQLITE_OPEN_READ_ONLY)
        .and_then(|c| c.busy_timeout(Duration::from_secs(5)).map(|()| c))
        .map_err(|e| format!("数据库打不开：{e}"))?;
    match conn.query_row("SELECT value FROM kv WHERE key = ?1", [key], |row| row.get::<_, String>(0)) {
        Ok(text) => serde_json::from_str(&text).map(Some).map_err(|e| format!("数据库里的 {key} 读不出来：{e}")),
        Err(rusqlite::Error::QueryReturnedNoRows) => Ok(None),
        Err(e) => Err(format!("数据库读不了：{e}")),
    }
}

/// The folder of the state database's daily copies: "backup", beside it. None: a state kept in memory.
pub fn backup_folder(path: &str) -> Option<PathBuf> {
    (path != ":memory:" && !path.is_empty()).then(|| {
        let dir = Path::new(path).parent().filter(|d| !d.as_os_str().is_empty()).unwrap_or(Path::new("."));
        dir.join("backup")
    })
}

/// The daily copies there are of the database ``path``, the oldest first: "<its name>-2026-12-23.sqlite3" each.
pub fn backups(path: &str) -> Vec<PathBuf> {
    let Some(dir) = backup_folder(path) else { return vec![] };
    let stem = Path::new(path).file_stem().unwrap_or_default().to_string_lossy().to_string();
    let ours = |name: &str| {
        let day = name.strip_prefix(&stem).and_then(|n| n.strip_prefix('-')).and_then(|n| n.strip_suffix(".sqlite3")).unwrap_or("");
        let shape = |(i, c): (usize, char)| if i == 4 || i == 7 { c == '-' } else { c.is_ascii_digit() };
        day.len() == 10 && day.chars().enumerate().all(shape)
    };
    let mut out: Vec<PathBuf> = std::fs::read_dir(dir)
        .into_iter()
        .flatten()
        .flatten()
        .map(|e| e.path())
        .filter(|p| p.file_name().is_some_and(|n| ours(&n.to_string_lossy())))
        .collect();
    out.sort();
    out
}

/// A copy of the state database ``path``, as it stands this moment, for ``day`` ("2026-12-23"): made by SQLite itself beside a
/// service that goes on writing, read through before it takes its name, the ``keep`` newest kept. Blocking: for a thread of its
/// own.
pub fn back_up(path: &str, day: &str, keep: usize) -> Result<PathBuf, String> {
    let dir = backup_folder(path).ok_or("状态只在内存里，没有可备份的文件")?;
    let stem = Path::new(path).file_stem().unwrap_or_default().to_string_lossy().to_string();
    std::fs::create_dir_all(&dir).map_err(|e| format!("备份的文件夹建不了：{e}"))?;
    let (to, part) = (dir.join(format!("{stem}-{day}.sqlite3")), dir.join(format!("{stem}.part")));
    let _ = std::fs::remove_file(&part); // (what a copy cut short left)
    let made = (|| -> rusqlite::Result<String> {
        let read = rusqlite::OpenFlags::SQLITE_OPEN_READ_ONLY;
        let conn = rusqlite::Connection::open_with_flags(path, read)?;
        conn.busy_timeout(Duration::from_secs(5))?;
        conn.execute("VACUUM INTO ?1", [part.to_string_lossy()])?;
        let copy = rusqlite::Connection::open_with_flags(&part, read)?;
        copy.query_row("SELECT COUNT(*) FROM kv", [], |row| row.get::<_, i64>(0))?;
        copy.query_row("PRAGMA quick_check", [], |row| row.get(0))
    })();
    let done = match made {
        Ok(word) if word == "ok" => {
            use std::os::unix::fs::PermissionsExt;
            std::fs::set_permissions(&part, std::fs::Permissions::from_mode(0o600))
                .and_then(|()| std::fs::rename(&part, &to))
                .map_err(|e| format!("备份的文件存不下：{e}"))
        }
        Ok(word) => Err(format!("备份出来的文件不完整：{word}")),
        Err(e) => Err(format!("备份没做成：{e}")),
    };
    if let Err(e) = done {
        let _ = std::fs::remove_file(&part);
        return Err(e);
    }
    let all = backups(path);
    for old in &all[..all.len().saturating_sub(keep.max(1))] {
        let _ = std::fs::remove_file(old);
    }
    Ok(to)
}

fn connect(path: &str) -> rusqlite::Result<rusqlite::Connection> {
    let conn = rusqlite::Connection::open(path)?;
    conn.busy_timeout(Duration::from_secs(30))?;
    conn.pragma_update(None, "journal_mode", "WAL")?;
    conn.pragma_update(None, "synchronous", "FULL")?;
    conn.execute("CREATE TABLE IF NOT EXISTS kv (key TEXT PRIMARY KEY, value TEXT NOT NULL, updated REAL NOT NULL)", [])?;
    Ok(conn)
}

impl Store {
    pub fn open(path: &str) -> Result<Store, String> {
        let shared = Arc::new(Shared::default());
        let mut store = Store {
            path: path.to_string(),
            data: IndexMap::new(),
            writer: None,
            shared,
            unreadable: vec![],
        };
        if path == ":memory:" {
            return Ok(store);
        }
        if let Some(dir) = std::path::Path::new(path).parent() {
            if !dir.as_os_str().is_empty() {
                std::fs::create_dir_all(dir).map_err(|e| format!("数据库目录建不了：{e}"))?;
            }
        }
        let conn = connect(path).map_err(|e| format!("数据库打不开：{e}"))?;
        {
            let mut stmt = conn.prepare("SELECT key, value FROM kv").map_err(|e| format!("数据库读不了：{e}"))?;
            // (a row the database cannot give — a damaged file, a read that failed — and nothing starts: a pause, a loss stop, an
            // order's record missed would be taken as never there)
            let rows = stmt
                .query_map([], |row| {
                    let value = row.get_ref(1)?;
                    Ok((row.get::<_, String>(0)?, value.as_bytes().map(<[u8]>::to_vec).unwrap_or_default()))
                })
                .map_err(|e| format!("数据库读不了：{e}"))?;
            for row in rows {
                let (key, bytes) = row.map_err(|e| format!("数据库读不了：{e}"))?;
                match std::str::from_utf8(&bytes).ok().and_then(|text| serde_json::from_str::<Value>(text).ok()) {
                    Some(v) => {
                        store.data.insert(key, v);
                    }
                    None => {
                        crate::warn!("数据库里 {key} 这一条读不出来");
                        store.unreadable.push((key, String::from_utf8_lossy(&bytes).to_string()));
                    }
                }
            }
        }
        drop(conn);
        let shared = store.shared.clone();
        let file = path.to_string();
        let writer = std::thread::Builder::new()
            .name("store-writer".into())
            .spawn(move || write_loop(&file, shared))
            .map_err(|e| format!("数据库写入线程起不来：{e}"))?;
        store.writer = Some(writer);
        Ok(store)
    }

    #[cfg(test)]
    pub fn memory() -> Store {
        Store::open(":memory:").expect("an in-memory store always opens")
    }

    pub fn persistent(&self) -> bool {
        self.writer.is_some()
    }

    /// The tests' stand-in for a disk that refuses the writes.
    #[cfg(test)]
    pub fn fail_for_test(&self, text: &str) {
        *held(&self.shared.error) = text.to_string();
    }

    /// The write that failed last ("" while the writes go through).
    pub fn error(&self) -> String {
        held(&self.shared.error).clone()
    }

    pub fn get(&self, key: &str) -> Option<Value> {
        self.data.get(key).cloned()
    }

    pub fn get_str(&self, key: &str) -> String {
        match self.data.get(key) {
            Some(Value::String(s)) => s.clone(),
            Some(Value::Null) | None => String::new(),
            Some(other) => other.to_string(),
        }
    }

    /// The keys under ``prefix`` and their values, as kept in memory.
    pub fn items<'a>(&'a self, prefix: &'a str) -> impl Iterator<Item = (&'a String, &'a Value)> + 'a {
        self.data.iter().filter(move |(k, _)| k.starts_with(prefix))
    }

    /// The keys under ``prefix`` and their values, taken out of memory (the caller keeps them from now on).
    pub fn take_prefix(&mut self, prefix: &str) -> Vec<(String, Value)> {
        let all = std::mem::take(&mut self.data);
        let (taken, kept): (IndexMap<_, _>, IndexMap<_, _>) = all.into_iter().partition(|(k, _)| k.starts_with(prefix));
        self.data = kept;
        taken.into_iter().collect()
    }

    /// The value written behind; kept in memory unless it is a rule record (the taker holds those).
    pub fn put(&mut self, key: &str, value: &Value) {
        let text = serde_json::to_string(value).unwrap_or_else(|_| "null".into());
        if !key.starts_with(crate::rules::PREFIX) {
            self.data.insert(key.to_string(), value.clone());
        }
        self.enqueue([(key.to_string(), Some(text))]);
    }

    /// A rule record written behind, serialised from the taker's own copy (nothing kept here: the taker holds it).
    pub fn put_record(&mut self, key: &str, rec: &serde_json::Map<String, Value>) {
        let text = serde_json::to_string(rec).unwrap_or_else(|_| "null".into());
        self.enqueue([(key.to_string(), Some(text))]);
    }

    pub fn delete_keys(&mut self, keys: &[String]) {
        for key in keys {
            self.data.shift_remove(key);
        }
        if !keys.is_empty() {
            self.enqueue(keys.iter().map(|k| (k.clone(), None)));
        }
    }

    /// The rows left to the writer, each over what waits under its key.
    fn enqueue(&self, rows: impl IntoIterator<Item = (String, Option<String>)>) {
        let Some(writer) = &self.writer else { return };
        if writer.is_finished() {
            *held(&self.shared.error) = "数据库写入线程已停止".into();
        }
        {
            let mut waiting = held(&self.shared.waiting);
            waiting.rows.extend(rows);
            waiting.queued += 1;
        }
        self.shared.more.notify_one();
    }

    /// How many rows wait to be written, and how many saves there were in all.
    #[cfg(test)]
    pub fn waiting(&self) -> (usize, u64) {
        let waiting = held(&self.shared.waiting);
        (waiting.rows.len(), waiting.queued)
    }

    /// A waiter for everything queued so far: blocks (on a thread of its own) until written; false past ``timeout``.
    pub fn flush_waiter(&self, timeout: f64) -> impl FnOnce() -> bool + Send + 'static {
        let target = held(&self.shared.waiting).queued;
        let shared = self.shared.clone();
        let persistent = self.persistent();
        move || {
            if !persistent {
                return true;
            }
            let (guard, _) = shared
                .done
                .wait_timeout_while(held(&shared.written), Duration::from_secs_f64(timeout.max(0.0)), |w| *w < target)
                .unwrap_or_else(|e| e.into_inner());
            *guard >= target
        }
    }

    /// Wait (blocking) until everything queued so far is written.
    pub fn flush(&self, timeout: f64) -> bool {
        (self.flush_waiter(timeout))()
    }
}

impl Drop for Store {
    fn drop(&mut self) {
        held(&self.shared.waiting).closed = true;
        self.shared.more.notify_one();
    }
}

/// ``flush`` without holding up the loop (the wait on a blocking thread).
pub async fn flush_async(waiter: impl FnOnce() -> bool + Send + 'static) -> bool {
    tokio::task::spawn_blocking(waiter).await.unwrap_or(false)
}

/// What is still to be written, taken over ``rows``: the newest of each key, and the figure they bring the file to. False: the
/// store is gone and nothing is left to write.
fn take_waiting(shared: &Shared, rows: &mut IndexMap<String, Option<String>>, upto: &mut u64, wait: bool) -> bool {
    let mut waiting = held(&shared.waiting);
    if wait {
        waiting = shared.more.wait_while(waiting, |w| w.rows.is_empty() && !w.closed).unwrap_or_else(|e| e.into_inner());
    }
    rows.extend(std::mem::take(&mut waiting.rows));
    *upto = waiting.queued;
    !(rows.is_empty() && waiting.closed)
}

fn write_rows(conn: &mut rusqlite::Connection, rows: &IndexMap<String, Option<String>>) -> rusqlite::Result<()> {
    let tx = conn.transaction()?;
    {
        let mut put = tx.prepare_cached(
            "INSERT INTO kv (key, value, updated) VALUES (?1, ?2, ?3) ON CONFLICT(key) DO UPDATE SET \
             value = excluded.value, updated = excluded.updated",
        )?;
        let mut del = tx.prepare_cached("DELETE FROM kv WHERE key = ?1")?;
        let stamp = now_ms() as f64 / 1000.0;
        for (key, value) in rows {
            match value {
                Some(v) => put.execute(rusqlite::params![key, v, stamp])?,
                None => del.execute(rusqlite::params![key])?,
            };
        }
    }
    tx.commit()
}

/// What waits is written whole in one transaction, or tried again — never counted as written while it is not: flush() says
/// false until it is (a full disk: the taker then sends no order, as nothing could find it after a restart), and error says why
/// meanwhile.
fn write_loop(path: &str, shared: Arc<Shared>) {
    let mut conn: Option<rusqlite::Connection> = None;
    let mut rows = IndexMap::new();
    let (mut upto, mut attempt) = (0u64, 0u32);
    loop {
        let result = match conn.as_mut() {
            None => connect(path).map(|c| conn = Some(c)),
            Some(c) => {
                if rows.is_empty() && !take_waiting(&shared, &mut rows, &mut upto, true) {
                    return;
                }
                write_rows(c, &rows).map(|()| rows.clear())
            }
        };
        match result {
            // (connected anew, what the failed write held still to be written: a failure until it is)
            Ok(()) if !rows.is_empty() => {}
            Ok(()) => {
                attempt = 0;
                held(&shared.error).clear();
                *held(&shared.written) = upto;
                shared.done.notify_all();
            }
            Err(e) => {
                attempt += 1;
                let text = format!("数据库写入失败：{e}");
                crate::error!("{text}（第 {attempt} 次，稍后再试）");
                *held(&shared.error) = text;
                std::thread::sleep(Duration::from_secs_f64((0.5 * attempt as f64).min(30.0)));
                // (what was saved meanwhile goes with it, over the older; a new connection at the next try)
                if !take_waiting(&shared, &mut rows, &mut upto, false) {
                    return;
                }
                conn = None;
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    #[test]
    fn round_trip() {
        let dir = std::env::temp_dir().join(format!("ruletaker-store-{}", std::process::id()));
        let path = dir.join("t.sqlite3").to_string_lossy().to_string();
        {
            let mut s = Store::open(&path).unwrap();
            s.put("control:mode", &json!("paper"));
            s.put("rule:x", &json!({"slug": "x", "orders": []}));
            s.put("gone", &json!(1));
            s.delete_keys(&["gone".to_string()]);
            assert!(s.flush(10.0));
            assert_eq!(s.get_str("control:mode"), "paper");
            assert!(s.get("rule:x").is_none()); // (held by the taker, not here)
        }
        let mut again = Store::open(&path).unwrap();
        assert_eq!(again.get_str("control:mode"), "paper");
        assert!(again.get("gone").is_none());
        let recs = again.take_prefix("rule:");
        assert_eq!(recs.len(), 1);
        assert_eq!(recs[0].1["slug"], "x");
        assert_eq!((again.take_prefix("rule:").len(), again.get_str("control:mode").as_str()), (0, "paper"));
        let _ = std::fs::remove_dir_all(dir);
    }

    #[test]
    fn a_disk_that_refuses_holds_up_one_copy_of_each_row() {
        let dir = std::env::temp_dir().join(format!("ruletaker-stuck-{}", std::process::id()));
        let path = dir.join("t.sqlite3").to_string_lossy().to_string();
        let mut s = Store::open(&path).unwrap();
        s.put("rule:old", &json!({"slug": "old"}));
        assert!(s.flush(10.0) && s.waiting() == (0, 1));
        // (another connection holds the write lock: the writer waits on it, as on a disk that takes nothing)
        let other = rusqlite::Connection::open(&path).unwrap();
        other.execute_batch("BEGIN IMMEDIATE").unwrap();
        s.put("rule:x", &json!({"n": 0}));
        assert!(!s.flush(0.2), "not written: never said to be");
        for n in 1..=20_000 {
            s.put("rule:x", &json!({"n": n}));
        }
        s.put("rule:y", &json!({"n": 1}));
        s.delete_keys(&["rule:y".to_string(), "rule:old".to_string()]);
        let (rows, saves) = s.waiting();
        assert!((3..=3).contains(&rows) && saves == 20_004, "{rows} rows, {saves} saves");
        let before = s.flush_waiter(10.0);
        other.execute_batch("COMMIT").unwrap();
        assert!(before() && s.flush(10.0) && s.waiting().0 == 0);
        let read = |key: &str| peek(&path, key).unwrap();
        assert_eq!((read("rule:x"), read("rule:y"), read("rule:old")), (Some(json!({"n": 20_000})), None, None));
        // the store let go: what was saved last is written all the same
        s.put("rule:x", &json!({"n": -1}));
        let (writer, shared) = (s.writer.take().unwrap(), s.shared.clone());
        drop(s);
        writer.join().unwrap();
        assert_eq!((read("rule:x"), *held(&shared.written)), (Some(json!({"n": -1})), 20_005));
        let _ = std::fs::remove_dir_all(dir);
    }

    #[test]
    fn a_failed_write_is_a_failure_until_its_rows_are_in_the_file() {
        let dir = std::env::temp_dir().join(format!("ruletaker-refused-{}", std::process::id()));
        let path = dir.join("t.sqlite3").to_string_lossy().to_string();
        let mut s = Store::open(&path).unwrap();
        s.put("rule:old", &json!({"n": 1}));
        assert!(s.flush(10.0) && s.error().is_empty());
        // every write refused — the writer connects anew half a second on, and is refused again
        let other = rusqlite::Connection::open(&path).unwrap();
        other.execute_batch("CREATE TRIGGER no BEFORE INSERT ON kv BEGIN SELECT RAISE(ABORT, 'disk full'); END").unwrap();
        s.put("rule:x", &json!({"n": 2}));
        let from = std::time::Instant::now();
        while s.error().is_empty() && from.elapsed().as_secs() < 5 {
            std::thread::sleep(Duration::from_millis(1));
        }
        let failed = std::time::Instant::now();
        while failed.elapsed().as_millis() < 900 {
            assert!(!s.flush(0.0), "said to be written {:?} after it failed", failed.elapsed());
            assert!(s.error().contains("disk full"), "said to be well {:?} after it failed", failed.elapsed());
            std::thread::sleep(Duration::from_micros(200));
        }
        s.put("rule:y", &json!({"n": 3}));
        assert!(!s.flush(0.0), "said to be written");
        assert_eq!(peek(&path, "rule:x").unwrap(), None);
        // the disk takes them again: all that waited, and only then
        other.execute_batch("DROP TRIGGER no").unwrap();
        assert!(s.flush(10.0) && s.error().is_empty());
        assert_eq!((peek(&path, "rule:x").unwrap(), peek(&path, "rule:y").unwrap()), (Some(json!({"n": 2})), Some(json!({"n": 3}))));
        let _ = std::fs::remove_dir_all(dir);
    }
}

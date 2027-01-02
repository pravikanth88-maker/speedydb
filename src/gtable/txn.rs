//! Multi-table transactions (`BEGIN; INSERT INTO a ..; INSERT INTO b ..; COMMIT`).
//!
//! Each table keeps its own WAL. A transaction over several tables commits in two steps:
//! 1. **prepare**: each table writes the transaction's rows to its WAL, tagged with the
//!    transaction's id `g`, and fsyncs. They are held back, invisible (`GTable::prepare`).
//! 2. **commit**: one record `g` goes to the database's commit log (`<data dir>/txlog`) and is
//!    fsynced. From that moment the transaction is durable. Its rows then become visible in
//!    every table at once, under the commit gate (`GTable::resolve`).
//!
//! Recovery replays a table's prepared rows only when the commit log holds their `g`: a crash
//! before step 2 leaves no trace, a crash after it loses nothing.
//!
//! **Snapshot isolation across tables:** readers take the gate's read side while they snapshot
//! their tables (a SQL query, while it is planned), so a query sees a multi-table transaction
//! either in every table or in none. Single-table commits are atomic on their own and do not
//! take the gate.

use std::collections::{HashMap, HashSet};
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex, OnceLock};
use std::time::Duration;

use datafusion::arrow::record_batch::RecordBatch;

use super::GTable;
use crate::storage::wal::{replay_raw_dir, WalWriter};

/// Readers hold the read side while they snapshot tables; a multi-table commit holds the write
/// side while it makes its rows visible (a few microseconds). An async lock: SQL queries hold it
/// across planning; `commit` runs on a blocking thread.
pub fn gate() -> &'static tokio::sync::RwLock<()> {
    static G: OnceLock<tokio::sync::RwLock<()>> = OnceLock::new();
    G.get_or_init(|| tokio::sync::RwLock::new(()))
}

/// The prefix of a prepared record in a table's WAL: magic, then the transaction id.
const MAGIC: &[u8; 8] = b"SPDBTX01";

/// Appends the prepared-record header (`SPDBTX01` + `g`) directly into `out`.
pub(crate) fn write_header(out: &mut Vec<u8>, g: u64) {
    out.extend_from_slice(MAGIC);
    out.extend_from_slice(&g.to_le_bytes());
}

/// A table WAL payload for rows of transaction `g`.
#[allow(dead_code)]
pub fn wrap(g: u64, payload: &[u8]) -> Vec<u8> {
    let mut v = Vec::with_capacity(16 + payload.len());
    write_header(&mut v, g);
    v.extend_from_slice(payload);
    v
}

/// A prepared record's transaction id and rows; None: an ordinary commit.
pub fn unwrap(bytes: &[u8]) -> Option<(u64, &[u8])> {
    if bytes.len() < 16 || &bytes[..8] != MAGIC {
        return None;
    }
    Some((u64::from_le_bytes(bytes[8..16].try_into().unwrap()), &bytes[16..]))
}

/// One database's commit log.
struct TxLog {
    w: WalWriter,
    committed: Mutex<HashSet<u64>>,
    /// The same in the order of the log: a standby asks for those after the ones it knows.
    order: Mutex<Vec<u64>>,
    /// Ids are `boot << 32 | n`: `boot` counts the opens of this log (each start writes a boot
    /// record), so an id prepared before a crash and never committed is never used again.
    boot: u64,
    next: AtomicU64,
}

const BOOT: u8 = b'B';
const COMMIT: u8 = b'C';

fn logs() -> &'static Mutex<HashMap<PathBuf, Arc<TxLog>>> {
    static L: OnceLock<Mutex<HashMap<PathBuf, Arc<TxLog>>>> = OnceLock::new();
    L.get_or_init(|| Mutex::new(HashMap::new()))
}

/// The database directory of a table: its parent (tables live side by side in a data dir).
pub(crate) fn db_dir(table_dir: &Path) -> PathBuf {
    // (a standby reads its tables from <data>/.repl/live/<n>/<table>)
    let mut up = table_dir.ancestors().skip(2);
    if let (Some(live), Some(repl), Some(root)) = (up.next(), up.next(), up.next())
        && live.ends_with(".repl/live")
        && repl.ends_with(".repl")
    {
        return root.to_path_buf();
    }
    table_dir.parent().map(Path::to_path_buf).unwrap_or_else(|| PathBuf::from("."))
}

fn log_for(table_dir: &Path) -> Result<Arc<TxLog>, String> {
    let db = db_dir(table_dir);
    let key = std::fs::canonicalize(&db).unwrap_or_else(|_| db.clone());
    let mut m = logs().lock().unwrap();
    if let Some(l) = m.get(&key) {
        return Ok(l.clone());
    }
    let dir = db.join("txlog");
    let (recs, max_txn, next_seq) = if dir.exists() { replay_raw_dir(&dir, 0)? } else { (vec![], 0, 1) };
    let (mut committed, mut order) = (HashSet::new(), Vec::new());
    let mut boots = 0u64;
    for (_, p) in &recs {
        match p.first() {
            // (a promoted standby goes on after the numbers of the server it followed)
            Some(&BOOT) => boots = (boots + 1).max(p.get(1..9).map_or(0, |b| u64::from_le_bytes(b.try_into().unwrap()))),
            Some(&COMMIT) if p.len() == 9 => {
                let g = u64::from_le_bytes(p[1..9].try_into().unwrap());
                if committed.insert(g) {
                    order.push(g);
                }
            }
            _ => return Err(format!("{}: bad commit log record", dir.display())),
        }
    }
    let w = WalWriter::open(dir, next_seq.max(1), max_txn, Duration::from_millis(1), 1 << 20)?;
    let boot = boots + 1;
    let mut rec = vec![BOOT];
    rec.extend_from_slice(&boot.to_le_bytes());
    w.append_raw(&rec)?.wait()?;
    let l = Arc::new(TxLog { w, committed: Mutex::new(committed), order: Mutex::new(order), boot, next: AtomicU64::new(1) });
    m.insert(key, l.clone());
    Ok(l)
}

/// Forgets the open commit log of a database (tests: as a new process would find it).
#[cfg(test)]
pub fn forget(db: &Path) {
    let key = std::fs::canonicalize(db).unwrap_or_else(|_| db.to_path_buf());
    logs().lock().unwrap().remove(&key);
}

/// Held (read) by every transaction over several tables from its first write to its end. With the
/// write side, each of them is over or not begun.
static DECIDING: std::sync::RwLock<()> = std::sync::RwLock::new(());

pub fn decided() -> std::sync::RwLockWriteGuard<'static, ()> {
    DECIDING.write().unwrap_or_else(|e| e.into_inner())
}

/// The transactions committed after the first `from`, in order, and the number of this start.
/// Call with `decided` held.
pub fn committed_since(root: &Path, from: usize) -> Result<(Vec<u64>, u64), String> {
    let l = log_for(&root.join("t"))?;
    let o = l.order.lock().unwrap();
    Ok((o.get(from..).ok_or("the standby knows more transactions than this server")?.to_vec(), l.boot))
}

/// On a standby: these transactions of the main server committed.
pub fn learn(root: &Path, boot: u64, gs: &[u64]) -> Result<(), String> {
    let l = log_for(&root.join("t"))?;
    let (mut set, mut order) = (l.committed.lock().unwrap(), l.order.lock().unwrap());
    let new: Vec<u64> = gs.iter().copied().filter(|g| !set.contains(g)).collect();
    if new.is_empty() {
        return Ok(());
    }
    let mut rec = vec![BOOT];
    rec.extend_from_slice(&boot.to_le_bytes());
    let mut last = l.w.append_raw(&rec)?;
    for g in &new {
        let mut rec = vec![COMMIT];
        rec.extend_from_slice(&g.to_le_bytes());
        last = l.w.append_raw(&rec)?;
    }
    last.wait()?;
    set.extend(&new);
    order.extend(&new);
    Ok(())
}

static CHANGES: std::sync::LazyLock<AtomicU64> = std::sync::LazyLock::new(|| AtomicU64::new(std::time::SystemTime::now().duration_since(std::time::UNIX_EPOCH).map_or(1, |d| d.as_millis() as u64) << 12));

/// Counts what column tables were given: a later state has a larger number, also after a restart.
pub fn changes() -> u64 {
    CHANGES.load(Ordering::SeqCst)
}

pub(crate) fn changed() {
    CHANGES.fetch_add(1, Ordering::SeqCst);
}

/// With a synchronous standby: whether this server may write, and waiting until the standby has
/// everything up to a number of `changes`.
pub struct Sync {
    pub may: Box<dyn Fn() -> Result<(), String> + Send + std::marker::Sync>,
    pub has: Box<dyn Fn(u64) -> Result<(), String> + Send + std::marker::Sync>,
}

pub static SYNC: OnceLock<Sync> = OnceLock::new();

pub fn may_write() -> Result<(), String> {
    SYNC.get().map_or(Ok(()), |s| (s.may)())
}

/// The last step of a change to column tables: a synchronous standby has it.
pub fn confirmed() -> Result<(), String> {
    SYNC.get().map_or(Ok(()), |s| (s.has)(changes())).map_err(|e| format!("committed on this server, but not confirmed by the standby: {e}"))
}

pub(crate) fn shown_both() {
    BOTH.fetch_add(1, Ordering::SeqCst);
}

/// Whether transaction `g`, prepared in the table at `table_dir`, committed (recovery).
pub fn committed(table_dir: &Path, g: u64) -> Result<bool, String> {
    Ok(log_for(table_dir)?.committed.lock().unwrap().contains(&g))
}

/// Commits rows to several tables as one transaction: all of them are durable and visible
/// when this returns, or none (an error). Returns the rows kept per write (dedup may drop
/// some). Writes to one table are committed as they are (a single commit is atomic already).
pub fn commit(writes: Vec<(Arc<GTable>, RecordBatch)>) -> Result<usize, String> {
    commit_all(writes, None).map_err(|e| e.to_string())
}

/// The same with a transaction's changes to application tables: all of both, or nothing.
pub fn commit_both(writes: Vec<(Arc<GTable>, RecordBatch)>, mut rows: crate::rows::Txn) -> Result<usize, crate::rows::RowError> {
    rows.settle_later()?;
    commit_all(writes, Some(rows))
}

/// Moves on when a transaction over both kinds of table is shown: a query that took its moment
/// for application tables before that, and its column tables after, starts again.
pub fn both() -> u64 {
    BOTH.load(Ordering::SeqCst)
}

static BOTH: AtomicU64 = AtomicU64::new(0);

fn commit_all(writes: Vec<(Arc<GTable>, RecordBatch)>, rows: Option<crate::rows::Txn>) -> Result<usize, crate::rows::RowError> {
    may_write()?;
    let store = rows.as_ref().map(|x| x.store().clone());
    let r = {
        let _open = DECIDING.read().unwrap_or_else(|e| e.into_inner());
        commit_here(writes, rows)
    }?;
    // (waited for with nothing held: the standby's next round needs the transaction to be over)
    if let Some(s) = store {
        s.confirmed(s.visible())?;
    }
    confirmed()?;
    Ok(r)
}

fn commit_here(writes: Vec<(Arc<GTable>, RecordBatch)>, rows: Option<crate::rows::Txn>) -> Result<usize, crate::rows::RowError> {
    // Materialized views (matview.rs): each source's partial rows go in the same transaction,
    // under the source's view gate (a view is attached between commits, never during one).
    // Every written table's gate, taken before looking at its views (in directory order).
    let all: Vec<Arc<GTable>> = {
        let mut v: Vec<Arc<GTable>> = Vec::new();
        for (t, _) in &writes {
            if !v.iter().any(|x| Arc::ptr_eq(x, t)) {
                v.push(t.clone());
            }
        }
        v.sort_by(|a, b| a.dir.cmp(&b.dir));
        v
    };
    let _gates: Vec<_> = all.iter().map(|t| t.view_gate.read().unwrap()).collect();
    let mut writes = writes;
    let mut view_rows = 0usize;
    if all.iter().any(|t| !t.views.read().unwrap().is_empty()) {
        let mut extra = Vec::new();
        for (t, b) in &writes {
            for v in t.views.read().unwrap().iter() {
                if let Some(p) = v.partials(&t.conform(b.clone())?)? {
                    view_rows += p.num_rows();
                    extra.push((v.backing.clone(), p));
                }
            }
        }
        writes.extend(extra);
    }
    let n = match rows {
        None => commit_inner(writes, None)?,
        Some(x) => x.commit_with(|log, show| commit_inner(writes, Some((log, show))))?,
    };
    Ok(n - view_rows)
}

/// How the changes to application tables are logged and shown.
type Rows<'a> = (&'a dyn Fn(u64) -> Result<u64, String>, &'a dyn Fn(u64));

fn commit_inner(writes: Vec<(Arc<GTable>, RecordBatch)>, rows: Option<Rows>) -> Result<usize, String> {
    // one batch per table, in a fixed order (by directory) so two transactions over the same
    // tables never wait on each other the wrong way round
    let mut by: Vec<(Arc<GTable>, Vec<RecordBatch>)> = Vec::new();
    for (t, b) in writes {
        let b = t.conform(b)?;
        match by.iter_mut().find(|x| Arc::ptr_eq(&x.0, &t)) {
            Some(x) => x.1.push(b),
            None => by.push((t, vec![b])),
        }
    }
    if by.is_empty() {
        return Ok(0);
    }
    by.sort_by(|a, b| a.0.dir.cmp(&b.0.dir));
    let merged: Vec<(Arc<GTable>, RecordBatch)> = by
        .into_iter()
        .map(|(t, bs)| {
            let b = datafusion::arrow::compute::concat_batches(&t.schema, &bs).map_err(|e| e.to_string())?;
            Ok((t, b))
        })
        .collect::<Result<_, String>>()?;
    if merged.len() == 1 && rows.is_none() {
        let (t, b) = merged.into_iter().next().unwrap();
        return t.commit_plain(b);
    }
    let log = log_for(&merged[0].0.dir)?;
    for (t, _) in &merged[1..] {
        if !Arc::ptr_eq(&log_for(&t.dir)?, &log) {
            return Err(format!("tables {} and {} are in different databases", merged[0].0.name, t.name));
        }
    }
    // 1. prepare in every table (durable, invisible). One transaction prepares at a time, so
    // transactions are in the same order in every table: one waits only for those before it.
    static PREPARE: Mutex<()> = Mutex::new(());
    let order = PREPARE.lock().unwrap();
    let g = (log.boot << 32) | log.next.fetch_add(1, Ordering::SeqCst);
    let mut prepared = Vec::with_capacity(merged.len());
    for (t, b) in &merged {
        match t.prepare(g, b.clone()) {
            Ok(p) => prepared.push(p),
            Err(e) => {
                for (p, (t, _)) in prepared.into_iter().zip(&merged) {
                    t.resolve(p, false);
                }
                return Err(format!("{}: {e}", t.name));
            }
        }
    }
    // 2. the commit record: from here the transaction is durable
    drop(order);
    let r = (|| {
        let at = rows.map(|r| r.0(g)).transpose()?;
        crate::fault::crash("both_before_decision");
        if crate::fault::fail("txn_commit") || (cfg!(test) && crate::fault::fail(&format!("txn_commit@{}", db_dir(&merged[0].0.dir).display()))) {
            return Err("injected failure writing the commit record".to_string());
        }
        let mut rec = vec![COMMIT];
        rec.extend_from_slice(&g.to_le_bytes());
        let ticket = {
            let mut o = log.order.lock().unwrap();
            let t = log.w.append_raw(&rec)?;
            o.push(g);
            t
        };
        ticket.wait().inspect_err(|_| log.order.lock().unwrap().retain(|x| *x != g))?;
        crate::fault::crash("both_after_decision");
        Ok(at)
    })();
    if let Err(e) = &r {
        for (p, (t, _)) in prepared.into_iter().zip(&merged) {
            t.resolve(p, false);
        }
        return Err(e.clone());
    }
    log.committed.lock().unwrap().insert(g);
    // 3. visible everywhere at once: when no transaction before it is still held back in any of
    // its tables (else it would show in some tables and not others), under the gate
    loop {
        {
            let _g = gate().blocking_write();
            if prepared.iter().zip(&merged).all(|(p, (t, _))| t.can_apply(p)) {
                if let (Some((_, show)), Ok(Some(at))) = (rows, &r) {
                    show(*at);
                    BOTH.fetch_add(1, Ordering::SeqCst);
                }
                return Ok(prepared.into_iter().zip(&merged).map(|(p, (t, _))| t.resolve(p, true)).sum());
            }
        }
        std::thread::sleep(Duration::from_micros(200));
    }
}

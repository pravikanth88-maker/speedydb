//! Application tables: rows changed one at a time, with keys and transactions.
//!
//! Column files (SPB) are right for scans and wrong for changing single rows, so these tables keep
//! their rows in memory by row number, every row with its versions, next to ordered indexes. What
//! makes them durable is one log for all application tables of a database, plus checkpoints:
//!
//! - **Commit.** A transaction gathers its changes privately. `commit` checks them against the
//!   newest rows, appends them as one log record (so a transaction over several tables is all
//!   there or not at all), adds the new versions, and returns once the record is on the disk.
//!   The record's number is the commit's time.
//! - **Reading.** A reader sees the versions committed up to `visible`, which moves forward only
//!   when a commit is on the disk. So nobody reads what a crash could still take back.
//! - **Checkpoint.** All rows as of one moment go to a new file; older log segments are then removed.
//! - **Recovery.** The newest checkpoint, then the log records after it.
//!
//! First version's limit: rows and indexes fit in memory.

pub mod auth;
pub mod cond;
pub mod json;
mod locks;
mod seq;
pub mod value;

use std::collections::{BTreeMap, BTreeSet, HashMap, VecDeque};
use std::fmt;
use std::io::Write;
use std::ops::Bound;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, Condvar, Mutex, RwLock, Weak};
use std::time::Duration;

use crate::storage::wal::{replay_raw_dir, WalWriter};
use crate::plpg::{Code, CodeOp};
use locks::{How, Locks, Thing};
pub use seq::Seq;
use value::{put_bytes, put_row, put_u64, Reader, Row, Type, Value};

#[derive(Debug, Clone, PartialEq)]
pub enum RowError {
    /// A unique key's name and the values that are there already.
    Unique { key: String, values: String },
    NotNull { table: String, column: String },
    Check { table: String, rule: String },
    /// A foreign key: the table changed, the rule, and (a row others point to was removed) theirs.
    Pointer { table: String, rule: String, from: Option<String> },
    /// Another transaction changed the row after this one began.
    Conflict,
    /// Each of two transactions waits for the other.
    Deadlock,
    /// Another transaction has the row, and the statement would not wait.
    Locked,
    /// Raised by a function, with its SQLSTATE.
    Raised { code: String, text: String },
    Other(String),
}

impl RowError {
    /// PostgreSQL's code, which drivers and ORMs act on.
    pub fn sqlstate(&self) -> &str {
        match self {
            RowError::Raised { code, .. } => code,
            RowError::Unique { .. } => "23505",
            RowError::NotNull { .. } => "23502",
            RowError::Check { .. } => "23514",
            RowError::Pointer { .. } => "23503",
            RowError::Conflict => "40001",
            RowError::Deadlock => "40P01",
            RowError::Locked => "55P03",
            RowError::Other(_) => "XX000",
        }
    }
}

impl fmt::Display for RowError {
    fn fmt(&self, f: &mut fmt::Formatter) -> fmt::Result {
        match self {
            RowError::Unique { key, values } => write!(f, "duplicate key value violates unique constraint \"{key}\": {values} already exists"),
            RowError::NotNull { table, column } => write!(f, "null value in column \"{column}\" of relation \"{table}\" violates not-null constraint"),
            RowError::Check { table, rule } => write!(f, "new row for relation \"{table}\" violates check constraint \"{rule}\""),
            RowError::Pointer { table, rule, from: None } => write!(f, "insert or update on table \"{table}\" violates foreign key constraint \"{rule}\""),
            RowError::Pointer { table, rule, from: Some(t) } => write!(f, "update or delete on table \"{table}\" violates foreign key constraint \"{rule}\" on table \"{t}\""),
            RowError::Conflict => write!(f, "could not serialize access due to concurrent update"),
            RowError::Deadlock => write!(f, "deadlock detected"),
            RowError::Locked => write!(f, "could not obtain lock on row"),
            // (the code goes along in the text until the statement ends: `sql::functions::told`)
            RowError::Raised { code, text } => write!(f, "\u{1}{code}\u{1}{text}"),
            RowError::Other(s) => write!(f, "{s}"),
        }
    }
}

impl From<String> for RowError {
    fn from(s: String) -> Self {
        RowError::Other(s)
    }
}

type Res<T> = Result<T, RowError>;

#[derive(Clone, Debug, PartialEq)]
pub struct Column {
    pub name: String,
    pub ty: Type,
    pub not_null: bool,
    /// SQL text, evaluated by the SQL layer when an INSERT leaves the column out.
    pub default: Option<String>,
    /// GENERATED ALWAYS AS IDENTITY: an INSERT may not give a value.
    pub always: bool,
    /// Characters a text may have, `VARCHAR(n)`; 0: any number.
    pub most: u32,
    /// `COMMENT ON COLUMN`.
    pub comment: Option<String>,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum IndexFn {
    Plain = 0,
    Lower = 1,
    Upper = 2,
    Trim = 3,
}

impl IndexFn {
    pub fn from_u8(b: u8) -> Result<Self, String> {
        match b {
            0 => Ok(Self::Plain),
            1 => Ok(Self::Lower),
            2 => Ok(Self::Upper),
            3 => Ok(Self::Trim),
            other => Err(format!("unknown index expression function {other}")),
        }
    }

    pub fn apply(self, v: &Value) -> Value {
        match (self, v) {
            (Self::Lower, Value::Text(s)) => Value::Text(s.to_lowercase().into()),
            (Self::Upper, Value::Text(s)) => Value::Text(s.to_uppercase().into()),
            (Self::Trim, Value::Text(s)) => Value::Text(s.trim().to_string().into()),
            _ => v.clone(),
        }
    }

    pub fn wrap_name(self, col: &str) -> String {
        match self {
            Self::Plain => col.to_string(),
            Self::Lower => format!("lower({col})"),
            Self::Upper => format!("upper({col})"),
            Self::Trim => format!("trim({col})"),
        }
    }
}

#[derive(Clone, Debug, PartialEq)]
pub struct Index {
    pub name: String,
    pub columns: Vec<usize>,
    pub unique: bool,
    pub primary: bool,
    /// The index holds only the rows that fulfil this; unique among those.
    pub only: Option<cond::Cond>,
    /// Optional per-column expression transform (empty = all `Plain`, backward-compatible on disk).
    pub fns: Vec<IndexFn>,
}

impl Index {
    pub fn is_plain(&self) -> bool {
        self.fns.iter().all(|&f| f == IndexFn::Plain)
    }

    pub fn fn_at(&self, pos: usize) -> IndexFn {
        self.fns.get(pos).copied().unwrap_or(IndexFn::Plain)
    }

    fn has(&self, row: &[Value]) -> bool {
        self.only.as_ref().is_none_or(|c| c.holds(row))
    }

    /// Whether the row is in the index, with this key.
    fn has_key(&self, row: &[Value], k: &Key) -> bool {
        key_of(self, row) == *k && self.has(row)
    }
}

#[derive(Clone, Debug, PartialEq)]
pub struct Pointer {
    pub name: String,
    pub columns: Vec<usize>,
    /// The other table's `Meta::number`.
    pub to: u32,
    pub to_columns: Vec<usize>,
    pub on_delete: Then,
    pub on_update: Then,
    pub defer: Defer,
}

/// When a foreign key is tested: after each statement, or (if it may wait) at COMMIT.
#[derive(Clone, Copy, Debug, PartialEq)]
pub enum Defer {
    Never,
    Immediate,
    Deferred,
}

/// What happens to rows whose foreign key points to a row that goes, or changes its key.
#[derive(Clone, Copy, Debug, PartialEq)]
pub enum Then {
    Refuse,
    Follow,
    Null,
    Default,
}

#[derive(Clone, Debug, PartialEq)]
pub struct Meta {
    /// Stays the same through ALTER TABLE, which makes a new `Table`. 0: not given yet.
    pub number: u32,
    pub name: String,
    pub columns: Vec<Column>,
    pub indexes: Vec<Index>,
    /// `CHECK` rules, name and SQL text; the SQL layer tests every new row against them.
    pub checks: Vec<(String, String)>,
    pub pointers: Vec<Pointer>,
    /// `COMMENT ON TABLE`.
    pub comment: Option<String>,
}

impl Meta {
    fn validate(&self) -> Result<(), String> {
        let mut names = BTreeSet::new();
        if self.columns.is_empty() {
            return Err(format!("table {}: no columns", self.name));
        }
        if let Some(c) = self.columns.iter().find(|c| !names.insert(&c.name)) {
            return Err(format!("column \"{}\" specified more than once", c.name));
        }
        if self.indexes.iter().filter(|i| i.primary).count() > 1 {
            return Err(format!("multiple primary keys for table \"{}\" are not allowed", self.name));
        }
        let mut names = BTreeSet::new();
        for i in &self.indexes {
            if i.columns.is_empty() || i.columns.iter().any(|&c| c >= self.columns.len()) {
                return Err(format!("index {}: unknown column", i.name));
            }
            if let Some(c) = &i.only {
                let mut wrong = i.primary;
                c.clone().columns(&mut |c| wrong |= *c >= self.columns.len());
                if wrong {
                    return Err(format!("index {}: its condition does not fit the table", i.name));
                }
            }
            if !names.insert(&i.name) {
                return Err(format!("relation \"{}\" already exists", i.name));
            }
        }
        Ok(())
    }

    fn put(&self, w: &mut Vec<u8>) {
        // (the bit says that a comment follows at the end)
        put_u64(w, self.number as u64 | (self.comment.is_some() as u64) << 32);
        put_bytes(w, self.name.as_bytes());
        put_u64(w, self.columns.len() as u64);
        for c in &self.columns {
            put_bytes(w, c.name.as_bytes());
            c.ty.put(w);
            w.push(c.not_null as u8 | (c.default.is_some() as u8) << 1 | (c.always as u8) << 2 | (c.comment.is_some() as u8) << 3);
            put_u64(w, c.most as u64);
            if let Some(d) = &c.default {
                put_bytes(w, d.as_bytes());
            }
            if let Some(d) = &c.comment {
                put_bytes(w, d.as_bytes());
            }
        }
        put_u64(w, self.indexes.len() as u64);
        for i in &self.indexes {
            put_bytes(w, i.name.as_bytes());
            let has_fns = !i.is_plain();
            w.push(i.unique as u8 | (i.primary as u8) << 1 | (i.only.is_some() as u8) << 2 | (has_fns as u8) << 3);
            put_u64(w, i.columns.len() as u64);
            i.columns.iter().for_each(|&c| put_u64(w, c as u64));
            if let Some(c) = &i.only {
                c.put(w);
            }
            if has_fns {
                for pos in 0..i.columns.len() {
                    w.push(i.fn_at(pos) as u8);
                }
            }
        }
        put_u64(w, self.checks.len() as u64);
        for (n, s) in &self.checks {
            put_bytes(w, n.as_bytes());
            put_bytes(w, s.as_bytes());
        }
        put_u64(w, self.pointers.len() as u64);
        for p in &self.pointers {
            put_bytes(w, p.name.as_bytes());
            put_u64(w, p.to as u64);
            w.push(p.on_delete as u8 | (p.defer as u8) << 2 | (p.on_update as u8) << 4);
            put_u64(w, p.columns.len() as u64);
            p.columns.iter().chain(&p.to_columns).for_each(|&c| put_u64(w, c as u64));
        }
        if let Some(c) = &self.comment {
            put_bytes(w, c.as_bytes());
        }
    }

    fn get(r: &mut Reader) -> Result<Meta, String> {
        let (number, name) = (r.u64()?, r.text()?);
        let mut columns = Vec::new();
        for _ in 0..r.count()? {
            let (name, ty, flags) = (r.text()?, Type::get(r)?, r.u8()?);
            let most = r.u64()? as u32;
            let default = if flags & 2 != 0 { Some(r.text()?) } else { None };
            let comment = if flags & 8 != 0 { Some(r.text()?) } else { None };
            columns.push(Column { name, ty, not_null: flags & 1 != 0, default, always: flags & 4 != 0, most, comment });
        }
        let mut indexes = Vec::new();
        for _ in 0..r.count()? {
            let (name, flags) = (r.text()?, r.u8()?);
            let columns: Vec<usize> = (0..r.count()?).map(|_| r.u64().map(|c| c as usize)).collect::<Result<_, _>>()?;
            let only = if flags & 4 != 0 { Some(cond::Cond::get(r, 0)?) } else { None };
            let fns = if flags & 8 != 0 {
                (0..columns.len()).map(|_| IndexFn::from_u8(r.u8()?)).collect::<Result<Vec<_>, _>>()?
            } else {
                Vec::new()
            };
            indexes.push(Index { name, columns, unique: flags & 1 != 0, primary: flags & 2 != 0, only, fns });
        }
        let checks = (0..r.count()?).map(|_| Ok((r.text()?, r.text()?))).collect::<Result<_, String>>()?;
        let mut pointers = Vec::new();
        for _ in 0..r.count()? {
            let (name, to, how) = (r.text()?, r.u64()? as u32, r.u8()?);
            let then = |x| [Then::Refuse, Then::Follow, Then::Null, Then::Default].get(x as usize).copied().ok_or("unknown foreign key action");
            let n = r.count()?;
            let mut cols = || (0..n).map(|_| r.u64().map(|c| c as usize)).collect::<Result<Vec<_>, _>>();
            pointers.push(Pointer { name, to, columns: cols()?, to_columns: cols()?, on_delete: then(how & 3)?, on_update: then(how >> 4)?, defer: [Defer::Never, Defer::Immediate, Defer::Deferred].get(((how >> 2) & 3) as usize).copied().ok_or("unknown time to test a foreign key")? });
        }
        let comment = if number >> 32 != 0 { Some(r.text()?) } else { None };
        let m = Meta { number: number as u32, name, columns, indexes, checks, pointers, comment };
        m.validate()?;
        Ok(m)
    }
}

pub type Key = Vec<Value>;

fn key_of(ix: &Index, row: &[Value]) -> Key {
    ix.columns.iter().enumerate().map(|(pos, &c)| ix.fn_at(pos).apply(&row[c])).collect()
}

/// Two rows clash on a unique key only if no part of it is NULL.
fn can_clash(k: &Key) -> bool {
    !k.iter().any(Value::is_null)
}

/// One state of a row: from commit `at` on, until the next version. No row: deleted.
#[derive(Clone)]
struct Version {
    at: u64,
    row: Option<Row>,
}

/// A row's versions, oldest first.
type Chain = Vec<Version>;

fn seen(chain: &Chain, at: u64) -> Option<&Row> {
    chain.iter().rev().find(|v| v.at <= at).and_then(|v| v.row.as_ref())
}

struct Data {
    meta: Arc<Meta>,
    rows: BTreeMap<u64, Chain>,
    /// Per index, the keys of every version kept, with their rows. A reader looks its row's
    /// version up and compares the key again, since an entry may belong to another version.
    keys: Vec<BTreeSet<(Key, u64)>>,
}

impl Data {
    fn new(meta: Arc<Meta>) -> Data {
        Data { keys: vec![BTreeSet::new(); meta.indexes.len()], meta, rows: BTreeMap::new() }
    }

    fn add(&mut self, id: u64, at: u64, row: Option<Row>) {
        if let Some(r) = &row {
            for (ix, keys) in self.meta.indexes.iter().zip(&mut self.keys).filter(|x| x.0.has(r)) {
                keys.insert((key_of(ix, r), id));
            }
        }
        self.rows.entry(id).or_default().push(Version { at, row });
    }

    /// Drops the versions of row `id` that no reader at `horizon` or later can see.
    fn tidy(&mut self, id: u64, horizon: u64) {
        let Some(chain) = self.rows.get_mut(&id) else { return };
        let Some(first) = chain.iter().rposition(|v| v.at <= horizon) else { return };
        let gone: Vec<Row> = chain.drain(..first).filter_map(|v| v.row).collect();
        if chain.len() == 1 && chain[0].row.is_none() {
            chain.clear();
        }
        for (ix, keys) in self.meta.indexes.iter().zip(&mut self.keys) {
            for r in &gone {
                let k = key_of(ix, r);
                if !chain.iter().filter_map(|v| v.row.as_ref()).any(|r| ix.has_key(r, &k)) {
                    keys.remove(&(k, id));
                }
            }
        }
        if chain.is_empty() {
            self.rows.remove(&id);
        }
    }

    /// The rows whose newest version has this key.
    fn newest_with(&self, ix: usize, key: &Key) -> Vec<u64> {
        let of = &self.meta.indexes[ix];
        let from = (Bound::Included((key.clone(), 0)), Bound::Included((key.clone(), u64::MAX)));
        self.keys[ix].range(from).map(|e| e.1).filter(|id| self.rows[id].last().and_then(|v| v.row.as_ref()).is_some_and(|r| of.has_key(r, key))).collect()
    }
}

pub struct Table {
    /// When it took the place of an older form of the table (`ALTER TABLE`), and that form.
    before: std::sync::OnceLock<(u64, Weak<Table>)>,
    pub id: u32,
    data: RwLock<Data>,
    next_row: AtomicU64,
    /// The newest commit that changed it since the start.
    changed: AtomicU64,
}

impl Table {
    pub fn meta(&self) -> Arc<Meta> {
        self.data.read().unwrap().meta.clone()
    }

    fn new(id: u32, meta: Meta) -> Arc<Table> {
        Arc::new(Table { before: Default::default(), id, data: RwLock::new(Data::new(Arc::new(meta))), next_row: AtomicU64::new(1), changed: AtomicU64::new(0) })
    }

    /// The form the table had at a moment.
    fn as_of(self: Arc<Self>, at: u64) -> Arc<Table> {
        match self.before.get() {
            Some((born, old)) if *born > at => old.upgrade().map_or(self.clone(), |t| t.as_of(at)),
            _ => self,
        }
    }

    /// `read`: others read the table meanwhile (a standby), so the versions before stay.
    fn replay(&self, id: u64, at: u64, row: Option<Row>, read: bool) {
        self.next_row.fetch_max(id + 1, Ordering::Relaxed);
        let mut d = self.data.write().unwrap();
        d.add(id, at, row);
        if !read {
            d.tidy(id, at);
        }
    }
}

/// How many rows a scan copies out before it lets writers in again.
const STEP: usize = 4096;

const LOG_COMMIT: u8 = 1;
const LOG_SEQ: u8 = 5;
const LOG_SEQ_DROP: u8 = 6;
/// A commit that counts only if the database's commit log has its number: its transaction
/// changed column tables too (`gtable::txn`).
const LOG_COMMIT_IF: u8 = 7;
/// Same as LOG_COMMIT / LOG_COMMIT_IF, prefixed with a Unix millisecond timestamp for PITR.
const LOG_COMMIT_TS: u8 = 8;
const LOG_COMMIT_TS_IF: u8 = 9;

const MAGIC: &[u8; 8] = b"SPDBROW1";
const MAGIC_V2: &[u8; 8] = b"SPDBROW2";
/// With functions and triggers.
const MAGIC_V3: &[u8; 8] = b"SPDBROW3";

pub fn unix_ms() -> u64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map(|d| d.as_millis() as u64)
        .unwrap_or(0)
}

/// A change of the tables themselves, in the order a transaction made them.
#[derive(Clone)]
enum Op {
    Create { id: u32, meta: Meta },
    /// The table and the sequences that belong to it.
    Drop { id: u32, number: Option<u32> },
    /// Table `new` takes the place of `old`; `from`: where each column's values come from (None:
    /// the rows follow as if inserted).
    Alter { old: u32, new: u32, meta: Meta, from: Option<Vec<Source>> },
    /// A sequence made in this transaction; its state is the one at the commit.
    Seq(String),
    DropSeq(String),
    /// A change to users, roles, ownership, or table privileges.
    Auth(auth::AuthOp),
    /// A change of functions or triggers.
    Code(CodeOp),
}

/// Where the values of a column come from in ALTER TABLE.
#[derive(Clone, Debug)]
pub enum Source {
    Column(usize),
    Value(Value),
}

fn moved(r: &Row, from: &[Source]) -> Row {
    from.iter().map(|f| match f {
        Source::Column(c) => r[*c].clone(),
        Source::Value(v) => v.clone(),
    }).collect::<Vec<_>>().into()
}

impl Op {
    fn put(&self, w: &mut Vec<u8>, seqs: &BTreeMap<String, seq::Live>) {
        match self {
            Op::Create { id, meta } => {
                w.push(1);
                put_u64(w, *id as u64);
                meta.put(w);
            }
            Op::Drop { id, number } => {
                w.push(2);
                put_u64(w, *id as u64);
                put_u64(w, number.unwrap_or(0) as u64);
            }
            Op::Alter { old, new, meta, from } => {
                w.push(3);
                put_u64(w, *old as u64);
                put_u64(w, *new as u64);
                meta.put(w);
                put_u64(w, from.as_ref().map_or(0, |f| f.len() as u64 + 1));
                for f in from.iter().flatten() {
                    match f {
                        Source::Column(c) => {
                            w.push(0);
                            put_u64(w, *c as u64);
                        }
                        Source::Value(v) => {
                            w.push(1);
                            put_row(w, std::slice::from_ref(v));
                        }
                    }
                }
            }
            Op::Seq(n) => match seqs.get(n) {
                Some(s) => {
                    w.push(4);
                    s.now.put(w);
                }
                None => w.push(0), // made and dropped again
            },
            Op::DropSeq(n) => {
                w.push(5);
                put_bytes(w, n.as_bytes());
            }
            Op::Auth(a) => {
                w.push(6);
                a.put(w);
            }
            Op::Code(a) => {
                w.push(7);
                a.put(w);
            }
        }
    }
}

/// What the log and a checkpoint are read into.
pub struct Found {
    tables: BTreeMap<String, Arc<Table>>,
    by_id: HashMap<u32, Arc<Table>>,
    next_table: u32,
    seqs: BTreeMap<String, Seq>,
    auth: auth::Acl,
    code: Code,
    /// On a standby, where rows are read meanwhile: changed rows, to drop old versions of later.
    stale: Option<Vec<(u64, Weak<Table>, u64)>>,
    olds: Vec<(u64, Arc<Table>)>,
}

impl Found {
    fn ops(&mut self, at: u64, r: &mut Reader) -> Result<(), String> {
        for _ in 0..r.count()? {
            match r.u8()? {
                0 => {}
                1 => {
                    let id = r.u64()? as u32;
                    let meta = Meta::get(r)?;
                    self.next_table = self.next_table.max(id.max(meta.number) + 1);
                    let (name, t) = (meta.name.clone(), Table::new(id, meta));
                    self.by_id.insert(id, t.clone());
                    self.tables.insert(name, t);
                }
                2 => {
                    let (id, number) = (r.u64()? as u32, r.u64()? as u32);
                    self.by_id.remove(&id);
                    self.tables.retain(|_, t| t.id != id);
                    self.seqs.retain(|_, s| s.owner.is_none_or(|o| o != number));
                    self.code.drop_table(number);
                }
                3 => {
                    let (old, new) = (r.u64()? as u32, r.u64()? as u32);
                    let meta = Meta::get(r)?;
                    let n = r.count()?;
                    let mut from = Vec::new();
                    for _ in 1..n {
                        from.push(match r.u8()? {
                            0 => Source::Column(r.u64()? as usize),
                            _ => Source::Value(r.row()?.first().cloned().ok_or("a value is missing")?),
                        });
                    }
                    let was = self.by_id.remove(&old).ok_or("ALTER of an unknown table")?;
                    self.next_table = self.next_table.max(new + 1);
                    let (name, t) = (meta.name.clone(), Table::new(new, meta));
                    t.next_row.store(was.next_row.load(Ordering::Relaxed), Ordering::Relaxed);
                    if n > 0 {
                        let d = was.data.read().unwrap();
                        for (id, chain) in &d.rows {
                            if let Some(row) = chain.last().and_then(|v| v.row.as_ref()) {
                                t.replay(*id, at, Some(moved(row, &from)), false);
                            }
                        }
                    }
                    if self.stale.is_some() {
                        let _ = t.before.set((at, Arc::downgrade(&was)));
                        self.olds.push((at, was.clone()));
                    }
                    self.tables.retain(|_, x| x.id != old);
                    self.by_id.insert(new, t.clone());
                    self.tables.insert(name, t);
                }
                4 => {
                    let s = Seq::get(r)?;
                    self.seqs.insert(s.name.clone(), s);
                }
                5 => drop(self.seqs.remove(&r.text()?)),
                6 => self.auth.apply(&auth::AuthOp::get(r)?),
                7 => self.code.apply(&CodeOp::get(r)?),
                k => return Err(format!("unknown change {k}")),
            }
        }
        Ok(())
    }

    pub fn record(&mut self, dir: &Path, at: u64, rec: &[u8]) -> Result<(), String> {
        self.record_until(dir, at, rec, None).map(|_| ())
    }

    /// Replays a single record; returns `Ok(false)` if it carries a timestamp past `stop_at_ms`.
    pub fn record_until(&mut self, dir: &Path, at: u64, rec: &[u8], stop_at_ms: Option<u64>) -> Result<bool, String> {
        let mut r = Reader { b: rec };
        let mut kind = r.u8()?;
        if kind == LOG_COMMIT_TS || kind == LOG_COMMIT_TS_IF {
            let ts_ms = r.u64()?;
            if let Some(limit) = stop_at_ms
                && ts_ms > limit
            {
                return Ok(false);
            }
            kind = if kind == LOG_COMMIT_TS_IF { LOG_COMMIT_IF } else { LOG_COMMIT };
        }
        if kind == LOG_COMMIT_IF {
            if !crate::gtable::txn::committed(dir, r.u64()?)? {
                return Ok(true);
            }
            kind = LOG_COMMIT;
        }
        match kind {
            LOG_COMMIT => {
                self.ops(at, &mut r)?;
                for _ in 0..r.count()? {
                    let t = self.by_id.get(&(r.u64()? as u32)).cloned().ok_or("rows of an unknown table")?;
                    for _ in 0..r.count()? {
                        let row_id = r.u64()?;
                        let row = if r.u8()? == 1 { Some(r.row()?) } else { None };
                        t.replay(row_id, at, row, self.stale.is_some());
                        if let Some(s) = &mut self.stale {
                            s.push((at, Arc::downgrade(&t), row_id));
                        }
                    }
                }
            }
            LOG_SEQ => {
                let s = Seq::get(&mut r)?;
                self.seqs.insert(s.name.clone(), s);
            }
            LOG_SEQ_DROP => drop(self.seqs.remove(&r.text()?)),
            t => return Err(format!("unknown kind {t}")),
        }
        if r.b.is_empty() { Ok(true) } else { Err("bytes left over".into()) }
    }
}

/// The transaction over both kinds of table that a log record belongs to.
pub fn both_kinds(rec: &[u8]) -> Option<u64> {
    let at = match *rec.first()? {
        LOG_COMMIT_IF => 1,
        LOG_COMMIT_TS_IF => 9,
        _ => return None,
    };
    Some(u64::from_le_bytes(rec.get(at..at + 8)?.try_into().unwrap()))
}

/// The application tables of one database.
pub struct Store {
    dir: PathBuf,
    log: WalWriter,
    tables: RwLock<BTreeMap<String, Arc<Table>>>,
    next_table: AtomicU64,
    /// One commit at a time is checked, logged and added; they wait for the disk together.
    commit: Mutex<()>,
    visible: AtomicU64,
    /// The newest commit, on the disk or not yet.
    newest: AtomicU64,
    shown: (Mutex<()>, Condvar),
    /// The moments open snapshots read at, with how many read there.
    open: Mutex<BTreeMap<u64, usize>>,
    /// A log write failed: rows in memory are ahead of the disk, so nothing more is accepted.
    broken: AtomicBool,
    since_checkpoint: AtomicU64,
    /// Rows with a version that is dropped once no reader is older than the change, oldest first.
    stale: Mutex<VecDeque<(u64, Weak<Table>, u64)>>,
    /// Tables that others took the place of, while somebody may read them as they were.
    replaced: Mutex<Vec<(u64, Arc<Table>)>>,
    locks: Locks,
    next_txn: AtomicU64,
    /// Locked after `commit`.
    seqs: Mutex<BTreeMap<String, seq::Live>>,
    /// Users, roles, ownership and table privileges (logged via `Op::Auth`).
    auth: RwLock<Arc<auth::Acl>>,
    code: RwLock<Arc<Code>>,
    /// A standby: only what the main server sends is written.
    pub read_only: std::sync::atomic::AtomicBool,
    /// Held while files of checkpoints and log are deleted, or read by a backup.
    pub deleting: Mutex<()>,
    /// The last record a standby has (None: no standby). The log after it stays, up to 1 GB
    /// (`SPEEDYDB_STANDBY_LOG_MB`).
    /// The column tables as they are now, for transactions that read one moment.
    pub columns: std::sync::OnceLock<Box<dyn Fn() -> crate::gtable::Moment + Send + Sync>>,
    pub standby_has: std::sync::OnceLock<Box<dyn Fn() -> Option<u64> + Send + Sync>>,
    /// Where the log was cut: a segment, and the first record in it or after.
    cuts: Mutex<Vec<(u64, u64)>>,
    /// Waits until a commit is safe elsewhere too (a standby has it on its disk).
    pub confirm: std::sync::OnceLock<Box<dyn Fn(u64) -> Result<(), String> + Send + Sync>>,
}

/// A moment to read at. Versions it can see are kept while it lives.
pub struct Snapshot {
    store: Arc<Store>,
    pub at: u64,
}

impl Drop for Snapshot {
    fn drop(&mut self) {
        let mut o = self.store.open.lock().unwrap();
        if let Some(n) = o.get_mut(&self.at) {
            *n -= 1;
            if *n == 0 {
                o.remove(&self.at);
            }
        }
    }
}

impl Store {
    pub fn open(dir: &Path) -> Result<Arc<Store>, String> {
        Self::open_until(dir, None)
    }

    /// Opens the store, optionally stopping WAL replay after the last record at or before
    /// `stop_at_ms` (Unix milliseconds), used by point-in-time restore.
    pub fn open_until(dir: &Path, stop_at_ms: Option<u64>) -> Result<Arc<Store>, String> {
        std::fs::create_dir_all(dir).map_err(|e| format!("{}: {e}", dir.display()))?;
        let (mut f, mut at) = (
            Found { tables: BTreeMap::new(), by_id: HashMap::new(), next_table: 1, seqs: BTreeMap::new(), auth: auth::Acl::default(), code: Code::default(), stale: None, olds: vec![] },
            0u64,
        );
        if let Some((n, path)) = checkpoints(dir)?.pop() {
            (f.tables, f.next_table, f.seqs, f.auth, f.code) = read_checkpoint(&path, n)?;
            at = n;
        }
        let wal = dir.join("wal");
        let (recs, mut max, seq) = if wal.exists() { replay_raw_dir(&wal, at)? } else { (vec![], at, 1) };
        f.by_id = f.tables.values().map(|t: &Arc<Table>| (t.id, t.clone())).collect();
        let mut applied_max = at;
        if stop_at_ms.is_some()
            && let Some(w) = std::iter::once(at).chain(recs.iter().map(|r| r.0)).collect::<Vec<_>>().windows(2).find(|w| w[1] != w[0] + 1)
        {
            return Err(format!("{}: log records between {} and {} are missing", dir.display(), w[0], w[1]));
        }
        for (n, rec) in &recs {
            let keep = f.record_until(dir, *n, rec, stop_at_ms).map_err(|e| format!("{}: log record {n}: {e}", dir.display()))?;
            if !keep {
                break;
            }
            applied_max = applied_max.max(*n);
        }
        if stop_at_ms.is_some() {
            max = applied_max;
        }
        let Found { tables, next_table, seqs, auth, code, .. } = f;
        let log = WalWriter::open(wal, seq.max(1), max, Duration::ZERO, 1 << 20)?;
        Ok(Arc::new(Store {
            dir: dir.to_path_buf(),
            log,
            tables: RwLock::new(tables),
            next_table: AtomicU64::new(next_table as u64),
            commit: Mutex::new(()),
            visible: AtomicU64::new(max),
            newest: AtomicU64::new(max),
            shown: Default::default(),
            open: Mutex::new(BTreeMap::new()),
            broken: AtomicBool::new(false),
            stale: Mutex::new(VecDeque::new()),
            replaced: Default::default(),
            locks: Locks::default(),
            next_txn: AtomicU64::new(1),
            seqs: Mutex::new(seqs.into_iter().map(|(n, s)| (n, seq::Live::new(s))).collect()),
            auth: RwLock::new(Arc::new(auth)),
            code: RwLock::new(Arc::new(code)),
            read_only: Default::default(),
            deleting: Default::default(),
            columns: Default::default(),
            standby_has: Default::default(),
            cuts: Default::default(),
            confirm: Default::default(),
            since_checkpoint: AtomicU64::new(recs.iter().map(|r| r.1.len() as u64).sum()),
        }))
    }

    pub fn dir(&self) -> &Path {
        &self.dir
    }

    pub fn visible(&self) -> u64 {
        self.visible.load(Ordering::SeqCst)
    }

    pub fn acl(&self) -> Arc<auth::Acl> {
        self.auth.read().unwrap().clone()
    }

    /// Functions and triggers.
    pub fn code(&self) -> Arc<Code> {
        self.code.read().unwrap().clone()
    }

    /// Commits one or more auth operations durably to the row store log and updates memory.
    pub fn apply_auth(self: &Arc<Self>, ops: Vec<auth::AuthOp>) -> Result<(), String> {
        if ops.is_empty() {
            return Ok(());
        }
        let mut x = self.begin();
        for op in ops {
            x.ops.push(Op::Auth(op));
        }
        x.commit().map_err(|e| e.to_string())
    }

    /// Applies a single replicated WAL record on a standby: appends it durably to the local WAL,
    /// replays it onto the live store tables/sequences/auth, and advances `visible`.
    pub fn apply_replicated(self: &Arc<Self>, lsn: u64, rec: &[u8]) -> Result<(), String> {
        let _g = self.commit.lock().unwrap();
        let last = self.last_logged()?;
        if lsn <= last {
            return Ok(());
        }
        // both logs count alike, so a missing record shows at once
        if lsn != last + 1 {
            return Err(format!("the main server's log goes on at {lsn}, this one ends at {last}: records between are gone; start the standby again from a new backup"));
        }
        let ticket = self.append_any(rec)?;
        ticket.wait().inspect_err(|_| self.broken.store(true, Ordering::SeqCst))?;
        let mut f = Found {
            tables: self.tables.read().unwrap().clone(),
            by_id: self.tables.read().unwrap().values().map(|t| (t.id, t.clone())).collect(),
            next_table: self.next_table.load(Ordering::SeqCst) as u32,
            seqs: self
                .seqs
                .lock()
                .unwrap()
                .iter()
                .map(|(n, s)| (n.clone(), s.logged.clone()))
                .collect(),
            auth: (**self.auth.read().unwrap()).clone(),
            code: (*self.code()).clone(),
            stale: Some(vec![]),
            olds: vec![],
        };
        f.record(&self.dir, lsn, rec).inspect_err(|_| self.broken.store(true, Ordering::SeqCst))?;
        self.replaced.lock().unwrap().append(&mut f.olds);
        self.stale.lock().unwrap().extend(f.stale.take().into_iter().flatten());
        *self.tables.write().unwrap() = f.tables;
        self.next_table.fetch_max(f.next_table as u64, Ordering::SeqCst);
        {
            let mut seqs = self.seqs.lock().unwrap();
            *seqs = f.seqs.into_iter().map(|(n, s)| (n, seq::Live::new(s))).collect();
        }
        *self.auth.write().unwrap() = Arc::new(f.auth);
        *self.code.write().unwrap() = Arc::new(f.code);
        self.newest.fetch_max(lsn, Ordering::SeqCst);
        self.visible.fetch_max(lsn, Ordering::SeqCst);
        drop(self.shown.0.lock().unwrap());
        self.shown.1.notify_all();
        self.tidy();
        Ok(())
    }

    /// Rotates the WAL and returns `(checkpoint_files, wal_files)` captured at one moment.
    /// The commit lock is held only while rotating and listing files.
    pub fn list_backup_files(&self) -> Result<(Vec<PathBuf>, Vec<PathBuf>), String> {
        self.list_backup_files_held(&self.no_commits())
    }

    /// Nobody commits while this is held. It comes before `txn::gate`, as in a commit.
    pub fn no_commits(&self) -> std::sync::MutexGuard<'_, ()> {
        self.commit.lock().unwrap()
    }

    pub fn list_backup_files_held(&self, _commits: &std::sync::MutexGuard<'_, ()>) -> Result<(Vec<PathBuf>, Vec<PathBuf>), String> {
        self.writable()?;
        let _ = self.log.rotate_marked()?;
        let ckpts = checkpoints(&self.dir)?.into_iter().map(|(_, p)| p).collect();
        let wals = crate::storage::wal::list_wal_segments(&self.dir.join("wal"))?
            .into_iter()
            .map(|(_, p)| p)
            .collect();
        Ok((ckpts, wals))
    }

    /// Makes a checkpoint whenever the log since the last one passes `mb` MB, until the store closes.
    pub fn checkpoint_every(self: &Arc<Self>, mb: u64) {
        let me = Arc::downgrade(self);
        std::thread::Builder::new()
            .name("speedydb-rows-checkpoint".into())
            .spawn(move || {
                let mut wait = Duration::from_millis(200);
                loop {
                    std::thread::sleep(wait);
                    let Some(s) = me.upgrade() else { return };
                    wait = Duration::from_millis(200);
                    if s.log_bytes() >= mb << 20
                        && let Err(e) = s.checkpoint()
                    {
                        // nothing is lost: the log is kept until a checkpoint is in place
                        eprintln!("application tables: {e}; trying again in 10 s");
                        wait = Duration::from_secs(10);
                    }
                }
            })
            .expect("a thread for checkpoints");
    }

    pub fn table(&self, name: &str) -> Option<Arc<Table>> {
        self.tables.read().unwrap().get(name).cloned()
    }

    /// The table that the index `key` is of.
    pub fn key_of_table(&self, key: &str) -> Option<String> {
        self.tables.read().unwrap().values().map(|t| t.meta()).find(|m| m.indexes.iter().any(|i| i.name == key)).map(|m| m.name.clone())
    }

    pub fn names(&self) -> Vec<String> {
        self.tables.read().unwrap().keys().cloned().collect()
    }

    pub fn snapshot(self: &Arc<Self>) -> Snapshot {
        // read under the lock, so `horizon` cannot pass this moment before it is on the list
        let mut o = self.open.lock().unwrap();
        let at = self.visible.load(Ordering::SeqCst);
        *o.entry(at).or_default() += 1;
        Snapshot { store: self.clone(), at }
    }

    /// After a `Conflict`: waits until every commit made so far can be read.
    pub fn catch_up(&self) {
        let to = self.newest.load(Ordering::SeqCst);
        let mut g = self.shown.0.lock().unwrap();
        while self.visible.load(Ordering::SeqCst) < to && !self.broken.load(Ordering::SeqCst) {
            g = self.shown.1.wait_timeout(g, Duration::from_millis(100)).unwrap().0;
        }
    }

    /// No reader, open or to come, reads before this moment.
    fn horizon(&self) -> u64 {
        let o = self.open.lock().unwrap();
        o.keys().next().copied().unwrap_or_else(|| self.visible.load(Ordering::SeqCst))
    }

    /// Whether somebody may read a table in a form it no longer has: plans are not shared then.
    pub fn forms_differ(&self) -> bool {
        !self.replaced.lock().unwrap().is_empty()
    }

    /// `new` takes the place of `old` at `at`: who reads an earlier moment reads `old`.
    fn replace_form(&self, at: u64, old: &Arc<Table>, new: &Arc<Table>) {
        let _ = new.before.set((at, Arc::downgrade(old)));
        self.replaced.lock().unwrap().push((at, old.clone()));
    }

    /// Drops versions nobody can read any more. Call with `commit` held.
    fn tidy(&self) {
        let horizon = self.horizon();
        self.replaced.lock().unwrap().retain(|x| x.0 > horizon);
        let mut q = self.stale.lock().unwrap();
        while q.front().is_some_and(|x| x.0 <= horizon) {
            let (_, t, id) = q.pop_front().unwrap();
            if let Some(t) = t.upgrade() {
                t.data.write().unwrap().tidy(id, horizon);
            }
        }
    }

    fn writable(&self) -> Result<(), String> {
        if self.broken.load(Ordering::SeqCst) { Err("a write to the disk failed earlier: application tables take no more changes until the server restarts".into()) } else { Ok(()) }
    }

    /// Appends a record. Call with `commit` held, and add its changes before letting go of it.
    fn append(&self, rec: &[u8]) -> Result<crate::storage::wal::CommitTicket, String> {
        if self.read_only.load(Ordering::SeqCst) {
            return Err("cannot change tables in a read-only transaction (standby)".into());
        }
        crate::gtable::txn::may_write()?;
        self.append_any(rec)
    }

    pub fn confirmed(&self, at: u64) -> Res<()> {
        match self.confirm.get() {
            Some(f) if at > 0 => f(at).map_err(|e| RowError::Other(format!("committed on this server, but not confirmed by the standby: {e}"))),
            _ => Ok(()),
        }
    }

    fn append_any(&self, rec: &[u8]) -> Result<crate::storage::wal::CommitTicket, String> {
        self.writable()?;
        if crate::fault::fail("rows_log") {
            return Err("injected failure writing the log".into());
        }
        self.since_checkpoint.fetch_add(rec.len() as u64, Ordering::Relaxed);
        self.log.append_raw(rec)
    }

    /// Waits until a record is on the disk, then shows it to readers.
    fn show(&self, t: crate::storage::wal::CommitTicket) -> Result<u64, String> {
        match t.wait() {
            Ok(n) => {
                crate::fault::crash("rows_after_sync");
                self.visible.fetch_max(n, Ordering::SeqCst);
                drop(self.shown.0.lock().unwrap());
                self.shown.1.notify_all();
                Ok(n)
            }
            Err(e) => {
                self.broken.store(true, Ordering::SeqCst);
                Err(e)
            }
        }
    }

    /// One change of the tables as a transaction of its own (tests).
    #[cfg(test)]
    fn alone<T>(self: &Arc<Self>, f: impl FnOnce(&mut Txn) -> Res<T>) -> Res<T> {
        let mut x = self.begin();
        let r = f(&mut x)?;
        x.commit()?;
        Ok(r)
    }

    #[cfg(test)]
    pub fn create(self: &Arc<Self>, meta: Meta) -> Res<Arc<Table>> {
        self.alone(|x| x.create(meta, vec![]))
    }

    #[cfg(test)]
    pub fn drop_table(self: &Arc<Self>, name: &str) -> Res<()> {
        self.alone(|x| x.drop_table(name, false))
    }

    #[cfg(test)]
    pub fn create_index(self: &Arc<Self>, table: &str, ix: Index) -> Res<()> {
        self.alone(|x| x.create_index(table, ix))
    }

    /// Writes all rows as of one moment to a new checkpoint and removes the log before it.
    pub fn checkpoint(self: &Arc<Self>) -> Result<(), String> {
        static ONE: Mutex<()> = Mutex::new(());
        let _one = ONE.lock().unwrap();
        // tables and log position belong together, so no commit or CREATE may come in between
        let (snap, seq, tables, next_table, logged, seqs, acl, code) = {
            let _g = self.commit.lock().unwrap();
            self.writable()?;
            let (seq, first) = self.log.rotate_marked()?;
            self.cuts.lock().unwrap().push((seq, first)); // returns once everything before it is on the disk
            let last = self.last_logged()?;
            self.visible.fetch_max(last, Ordering::SeqCst);
            (
                self.view(),
                seq,
                self.tables.read().unwrap().clone(),
                self.next_table.load(Ordering::SeqCst),
                self.log_bytes(),
                self.seqs.lock().unwrap().values().filter(|s| !s.unborn).map(|s| s.logged.clone()).collect::<Vec<_>>(),
                self.auth.read().unwrap().clone(),
                self.code(),
            )
        };
        let tmp = self.dir.join("checkpoint.tmp");
        let io = |e: std::io::Error| format!("checkpoint: {e}");
        let mut out = Checked { w: std::io::BufWriter::with_capacity(1 << 20, std::fs::File::create(&tmp).map_err(io)?), crc: crc32fast::Hasher::new() };
        let mut buf = MAGIC_V3.to_vec();
        put_u64(&mut buf, snap.snap.at);
        put_u64(&mut buf, next_table);
        acl.put(&mut buf);
        code.put(&mut buf);
        put_u64(&mut buf, seqs.len() as u64);
        seqs.iter().for_each(|s| s.put(&mut buf));
        put_u64(&mut buf, tables.len() as u64);
        for t in tables.values() {
            // an index made since has its own, later log record, and replaying it twice is harmless
            put_u64(&mut buf, t.id as u64);
            t.meta().put(&mut buf);
            let mut fail = Ok(());
            snap.scan(t, |id, row| {
                buf.push(1);
                put_u64(&mut buf, id);
                put_row(&mut buf, row);
                if buf.len() >= 1 << 16 && fail.is_ok() {
                    fail = out.write(&buf);
                    buf.clear();
                }
                fail.is_ok()
            });
            fail.map_err(io)?;
            buf.push(0);
        }
        out.write(&buf).map_err(io)?;
        if crate::fault::fail("rows_checkpoint") {
            return Err("injected failure writing the checkpoint".into());
        }
        let crc = out.crc.clone().finalize();
        out.w.write_all(&crc.to_le_bytes()).map_err(io)?;
        let f = out.w.into_inner().map_err(|e| e.to_string())?;
        crate::storage::disk::written(&tmp);
        f.sync_all().map_err(io)?;
        crate::storage::disk::synced(&tmp);
        drop(f);
        crate::fault::crash("rows_before_rename");
        crate::storage::disk::rename(&tmp, &self.dir.join(format!("checkpoint-{:020}", snap.snap.at))).map_err(io)?;
        crate::format::fsync_dir(&self.dir).map_err(io)?;
        crate::fault::crash("rows_before_prune");
        let _deleting = self.deleting.lock().unwrap();
        for (n, p) in checkpoints(&self.dir)? {
            if n < snap.snap.at {
                crate::storage::disk::remove_file(p).map_err(io)?;
            }
        }
        self.since_checkpoint.fetch_sub(logged, Ordering::Relaxed);
        if let Ok(archive) = std::env::var("SPEEDYDB_WAL_ARCHIVE")
            && !archive.trim().is_empty()
        {
            let dst_dir = PathBuf::from(archive.trim()).join("rows");
            std::fs::create_dir_all(&dst_dir).map_err(io)?;
            for (s, p) in crate::storage::wal::list_wal_segments(&self.dir.join("wal"))? {
                if s < seq {
                    let target = dst_dir.join(p.file_name().unwrap());
                    if !target.exists() {
                        std::fs::copy(&p, &target).map_err(io)?;
                        let f = std::fs::OpenOptions::new().write(true).open(&target).map_err(io)?;
                        f.sync_all().map_err(io)?;
                    }
                }
            }
        }
        self.log.prune_before(self.not_needed(seq)?)
    }

    /// Up to which segment the log can go: what a standby has not fetched yet stays.
    fn not_needed(&self, seq: u64) -> Result<u64, String> {
        let mut cuts = self.cuts.lock().unwrap();
        let mut upto = seq;
        if let Some(has) = self.standby_has.get().and_then(|f| f()) {
            let most = std::env::var("SPEEDYDB_STANDBY_LOG_MB").ok().and_then(|v| v.parse::<u64>().ok()).unwrap_or(1024) << 20;
            let size: u64 = crate::storage::wal::list_wal_segments(&self.dir.join("wal"))?.iter().filter(|s| s.0 < seq).map(|s| std::fs::metadata(&s.1).map_or(0, |m| m.len())).sum();
            if size <= most {
                upto = cuts.iter().filter(|c| c.1 <= has + 1).map(|c| c.0).max().unwrap_or(0);
            } else {
                eprintln!("application tables: the standby is more than {} MB of log behind; the log goes on without it, and it must fetch a new copy (restart it)", most >> 20);
            }
        }
        cuts.retain(|c| c.0 > upto);
        Ok(upto)
    }

    /// The number of the last record logged. Call with `commit` held, after a rotation.
    pub fn last_logged(&self) -> Result<u64, String> {
        Ok(self.log.durable_txn.load(Ordering::SeqCst))
    }

    /// Log written since the last checkpoint, in bytes.
    pub fn log_bytes(&self) -> u64 {
        self.since_checkpoint.load(Ordering::Relaxed)
    }

    /// What a statement outside a transaction reads.
    pub fn view(self: &Arc<Self>) -> View {
        View { snap: Arc::new(self.snapshot()), own: Default::default(), only: None, reads: None, made: Default::default(), code: None, fixed: false, columns: None }
    }

    /// No transaction holds anything (tests).
    #[cfg(test)]
    pub fn idle(&self) -> bool {
        self.locks.idle() && self.open.lock().unwrap().is_empty()
    }

    /// `repeatable`: every statement reads the moment of BEGIN; otherwise its own beginning.
    pub fn begin_as(self: &Arc<Self>, repeatable: bool) -> Txn {
        Txn { store: self.clone(), view: self.view(), id: self.next_txn.fetch_add(1, Ordering::Relaxed), repeatable, held: Vec::new(), ops: Vec::new(), seqs: Vec::new(), forms: Vec::new(), later: Default::default(), when: Vec::new(), lock_timeout: None }
    }

    /// As if transactions ran one after another: one whose reads have changed by its end fails
    /// with `Conflict`.
    pub fn begin_serializable(self: &Arc<Self>) -> Txn {
        let mut x = self.begin_as(true);
        x.view.reads = Some(Default::default());
        x
    }

    pub fn begin(self: &Arc<Self>) -> Txn {
        self.begin_as(false)
    }
}


fn clash(meta: &Meta, ix: &Index, k: &Key) -> RowError {
    let cols: Vec<&str> = ix.columns.iter().map(|&c| meta.columns[c].name.as_str()).collect();
    let vals: Vec<String> = k
        .iter()
        .zip(&ix.columns)
        .map(|(v, &c)| match (v, meta.columns[c].ty) {
            (Value::Text(s), _) => s.to_string(),
            (Value::Int(x), _) => x.to_string(),
            (Value::Bool(x), _) => x.to_string(),
            (Value::Float(x), _) => x.to_string(),
            (Value::Dec(x), Type::Dec(_, s)) if s > 0 => {
                let d = format!("{:0>w$}", x.unsigned_abs(), w = s as usize + 1);
                format!("{}{}.{}", if *x < 0 { "-" } else { "" }, &d[..d.len() - s as usize], &d[d.len() - s as usize..])
            }
            (v, _) => format!("{v:?}"),
        })
        .collect();
    RowError::Unique { key: ix.name.clone(), values: format!("({})=({})", cols.join(", "), vals.join(", ")) }
}

struct Checked {
    w: std::io::BufWriter<std::fs::File>,
    crc: crc32fast::Hasher,
}

impl Checked {
    fn write(&mut self, b: &[u8]) -> std::io::Result<()> {
        self.crc.update(b);
        self.w.write_all(b)
    }
}

/// The checkpoints in `dir`, oldest first.
fn checkpoints(dir: &Path) -> Result<Vec<(u64, PathBuf)>, String> {
    let mut v = Vec::new();
    for e in std::fs::read_dir(dir).map_err(|e| format!("{}: {e}", dir.display()))? {
        let p = e.map_err(|e| e.to_string())?.path();
        if let Some(n) = p.file_name().and_then(|n| n.to_str()).and_then(|n| n.strip_prefix("checkpoint-")).and_then(|n| n.parse().ok()) {
            v.push((n, p));
        }
    }
    v.sort();
    Ok(v)
}

fn read_checkpoint(path: &Path, at: u64) -> Result<(BTreeMap<String, Arc<Table>>, u32, BTreeMap<String, Seq>, auth::Acl, Code), String> {
    let b = std::fs::read(path).map_err(|e| format!("{}: {e}", path.display()))?;
    let bad = |e: &str| format!("{}: {e}", path.display());
    // Its log is gone once a checkpoint is in place, so a damaged one is an error, never skipped.
    let v3 = b.len() >= 12 && &b[..8] == MAGIC_V3;
    let v2 = v3 || b.len() >= 12 && &b[..8] == MAGIC_V2;
    let v1 = b.len() >= 12 && &b[..8] == MAGIC;
    if (!v1 && !v2) || crc32fast::hash(&b[..b.len() - 4]).to_le_bytes() != b[b.len() - 4..] {
        return Err(bad("damaged checkpoint"));
    }
    let mut r = Reader { b: &b[8..b.len() - 4] };
    let mut read = || -> Result<_, String> {
        if r.u64()? != at {
            return Err("not the checkpoint its name says".into());
        }
        let next = r.u64()? as u32;
        let acl = if v2 { auth::Acl::get(&mut r)? } else { auth::Acl::default() };
        let code = if v3 { Code::get(&mut r)? } else { Code::default() };
        let seqs = (0..r.count()?).map(|_| Seq::get(&mut r).map(|s| (s.name.clone(), s))).collect::<Result<_, _>>()?;
        let mut tables = BTreeMap::new();
        for _ in 0..r.count()? {
            let id = r.u64()? as u32;
            let meta = Meta::get(&mut r)?;
            let name = meta.name.clone();
            let t = Table::new(id, meta);
            while r.u8()? == 1 {
                let row_id = r.u64()?;
                t.replay(row_id, at, Some(r.row()?), false);
            }
            tables.insert(name, t);
        }
        Ok((tables, next, seqs, acl, code))
    };
    read().map_err(|e| bad(&e))
}


/// What one transaction changed in one table.
#[derive(Clone, Default)]
struct Own {
    /// The new state of each changed row; no row: deleted.
    rows: BTreeMap<u64, Option<Row>>,
    /// Per index, the keys these rows have or had in this transaction (checked again on use).
    keys: Vec<BTreeSet<(Key, u64)>>,
}

/// What a statement reads: the rows as of a moment, with its transaction's own changes on top.
#[derive(Clone)]
pub struct View {
    snap: Arc<Snapshot>,
    own: Arc<BTreeMap<u32, (Arc<Table>, Own)>>,
    /// Of these tables only these rows (`SELECT .. FOR UPDATE`: the rows that were locked).
    pub only: Option<Arc<BTreeMap<u32, BTreeSet<u64>>>>,
    /// SERIALIZABLE: what the transaction has read so far.
    pub reads: Option<Reads>,
    /// The tables this transaction made, changed or (None) dropped.
    made: Arc<BTreeMap<String, Option<Arc<Table>>>>,
    /// Functions and triggers, if this transaction changed them.
    code: Option<Arc<Code>>,
    /// A transaction's: its moment stays when a query is planned again.
    pub fixed: bool,
    /// REPEATABLE READ: the column tables as of the first statement.
    pub columns: Option<Arc<crate::gtable::Moment>>,
}

pub type Reads = Arc<Mutex<BTreeMap<u32, (Arc<Table>, Read)>>>;

pub enum Read {
    All,
    /// Index and the beginning of the key looked up.
    Keys(BTreeSet<(usize, Key)>),
}

impl View {
    /// What a transaction changed about the table of this name; None: nothing.
    pub fn made(&self, name: &str) -> Option<Option<Arc<Table>>> {
        self.made.get(name).cloned()
    }

    /// The table of this name in the form it has for this reader.
    pub fn find(&self, store: &Store, name: &str) -> Option<Arc<Table>> {
        self.made(name).unwrap_or_else(|| Some(store.table(name)?.as_of(self.snap.at)))
    }

    /// Whether the tables differ from those everyone sees.
    pub fn has_own_tables(&self) -> bool {
        !self.made.is_empty()
    }

    pub fn names(&self, all: &Store) -> Vec<String> {
        let mut n: BTreeSet<String> = all.names().into_iter().collect();
        for (name, t) in self.made.iter() {
            if t.is_some() { n.insert(name.clone()) } else { n.remove(name) };
        }
        n.into_iter().collect()
    }

    /// Notes a read of all of `t`, or of the rows an index has for a key.
    pub fn note(&self, t: &Arc<Table>, key: Option<(usize, &Key)>) {
        let Some(r) = &self.reads else { return };
        let mut r = r.lock().unwrap();
        let had = &mut r.entry(t.id).or_insert_with(|| (t.clone(), Read::Keys(BTreeSet::new()))).1;
        match (had, key) {
            (Read::Keys(k), Some((ix, key))) => drop(k.insert((ix, key.clone()))),
            (had, None) => *had = Read::All,
            (Read::All, _) => {}
        }
    }
}

impl View {
    fn own(&self, t: &Table) -> Option<&Own> {
        self.own.get(&t.id).map(|w| &w.1)
    }

    pub fn get(&self, t: &Table, id: u64) -> Option<Row> {
        match self.own(t).and_then(|w| w.rows.get(&id)) {
            Some(mine) => mine.clone(),
            None => t.data.read().unwrap().rows.get(&id).and_then(|c| seen(c, self.snap.at)).cloned(),
        }
    }

    /// Some rows from number `from` on, by number, and where to go on (None: that was all).
    /// Writers get in between two calls.
    pub fn page(&self, t: &Table, from: u64) -> (Vec<(u64, Row)>, Option<u64>) {
        let (mut got, mut last, mut n) = (Vec::with_capacity(STEP), u64::MAX, 0);
        {
            let d = t.data.read().unwrap();
            for (id, chain) in d.rows.range(from..).take(STEP) {
                (last, n) = (*id, n + 1);
                if let Some(r) = seen(chain, self.snap.at) {
                    got.push((*id, r.clone()));
                }
            }
        }
        if n < STEP {
            last = u64::MAX;
        }
        if let Some(own) = self.own(t) && own.rows.range(from..=last).next().is_some() {
            got.retain(|(id, _)| !own.rows.contains_key(id));
            got.extend(own.rows.range(from..=last).filter_map(|(id, r)| r.clone().map(|r| (*id, r))));
            got.sort_unstable_by_key(|r| r.0);
        }
        (got, last.checked_add(1))
    }

    /// Every row, until `f` says stop.
    pub fn scan(&self, t: &Table, mut f: impl FnMut(u64, &Row) -> bool) {
        let mut from = Some(0);
        while let Some(x) = from {
            let (rows, next) = self.page(t, x);
            if !rows.iter().all(|(id, r)| f(*id, r)) {
                return;
            }
            from = next;
        }
    }

    /// The rows whose key starts with `prefix`, in the index's order.
    pub fn lookup(&self, t: &Table, ix: usize, prefix: &[Value]) -> Vec<(u64, Row)> {
        fn range<'a>(keys: &'a BTreeSet<(Key, u64)>, prefix: &'a [Value]) -> impl Iterator<Item = &'a (Key, u64)> {
            keys.range((prefix.to_vec(), 0)..).take_while(move |(k, _)| k[..prefix.len()] == *prefix)
        }
        let d = t.data.read().unwrap();
        let of = &d.meta.indexes[ix];
        let own = self.own(t);
        let mut out: Vec<(u64, Row)> = Vec::new();
        for (k, id) in range(&d.keys[ix], prefix) {
            if own.is_some_and(|o| o.rows.contains_key(id)) {
                continue;
            }
            if let Some(r) = seen(&d.rows[id], self.snap.at).filter(|r| of.has_key(r, k)) {
                out.push((*id, r.clone()));
            }
        }
        if let Some(own) = own {
            let n = out.len();
            match own.keys.get(ix) {
                Some(keys) => out.extend(range(keys, prefix).filter_map(|(k, id)| own.rows[id].as_ref().filter(|r| of.has_key(r, k)).map(|r| (*id, r.clone())))),
                // an index made after these changes
                None => out.extend(own.rows.iter().filter_map(|(id, r)| r.clone().map(|r| (*id, r))).filter(|(_, r)| of.has(r) && key_of(of, r)[..prefix.len()] == *prefix)),
            }
            if out.len() > n {
                out.sort_by_cached_key(|(id, r)| (key_of(of, r), *id));
            }
        }
        out
    }
}

/// A transaction: reads as of its beginning plus its own changes, which others see at `commit`.
pub struct Txn {
    store: Arc<Store>,
    view: View,
    id: u64,
    repeatable: bool,
    held: Vec<Thing>,
    ops: Vec<Op>,
    seqs: Vec<String>,
    /// Tables whose form this transaction changed, before and after.
    forms: Vec<Arc<Table>>,
    /// Keys that deferred foreign keys still have to find: the table's number, the rule, the key,
    /// and whether it was the row pointed to that went.
    later: BTreeSet<(u32, String, Key, bool)>,
    /// SET CONSTRAINTS: a rule's name (None: all) and whether it waits; the last one counts.
    when: Vec<(Option<String>, bool)>,
    /// Per-session `lock_timeout` (None: wait until granted or deadlock).
    pub lock_timeout: Option<std::time::Duration>,
}

/// A transaction's changes at a savepoint.
#[derive(Clone)]
pub struct Mark(Arc<BTreeMap<u32, (Arc<Table>, Own)>>, Arc<BTreeMap<String, Option<Arc<Table>>>>, usize, usize, Option<Arc<Code>>, BTreeSet<(u32, String, Key, bool)>, Vec<(Option<String>, bool)>);

impl Drop for Txn {
    fn drop(&mut self) {
        self.forget_seqs(0); // (a commit has taken them off the list)
        self.store.locks.release(self.id, self.held.drain(..));
    }
}

impl std::ops::Deref for Txn {
    type Target = View;
    fn deref(&self) -> &View {
        &self.view
    }
}

impl Txn {
    /// The state a statement of this transaction reads. (Changes made while it is still held
    /// copy the transaction's changes first, so a statement never sees its own.)
    pub fn view(&self) -> View {
        View { fixed: true, ..self.view.clone() }
    }

    pub fn is_empty(&self) -> bool {
        self.ops.is_empty() && self.view.own.values().all(|w| w.1.rows.is_empty())
    }

    fn fits(t: &Table, row: &[Value]) -> Res<()> {
        let m = t.meta();
        if row.len() != m.columns.len() {
            return Err(format!("table \"{}\" has {} columns, the row {}", m.name, m.columns.len(), row.len()).into());
        }
        for (i, (c, v)) in m.columns.iter().zip(row).enumerate() {
            if v.is_null() && (c.not_null || m.indexes.iter().any(|x| x.primary && x.columns.contains(&i))) {
                return Err(RowError::NotNull { table: m.name.clone(), column: c.name.clone() });
            }
            let parts = if let Value::List(l) = v { &l[..] } else { std::slice::from_ref(v) };
            for v in parts.iter().filter(|_| c.most > 0) {
                if let Value::Text(x) = v
                && x.len() > c.most as usize
                && x.chars().count() > c.most as usize
            {
                return Err(format!("value too long for type character varying({}): column \"{}\"", c.most, c.name).into());
            }
            }
            if !c.ty.holds(v) {
                return Err(format!("column \"{}\": {v:?} does not fit {:?}", c.name, c.ty).into());
            }
        }
        Ok(())
    }

    fn put(&mut self, t: &Arc<Table>, id: u64, row: Option<Row>) {
        let m = t.meta();
        let own = &mut Arc::make_mut(&mut self.view.own).entry(t.id).or_insert_with(|| (t.clone(), Own { rows: BTreeMap::new(), keys: vec![BTreeSet::new(); m.indexes.len()] })).1;
        if let Some(r) = &row {
            own.keys.iter_mut().zip(&m.indexes).filter(|x| x.1.has(r)).for_each(|(k, ix)| drop(k.insert((key_of(ix, r), id))));
        }
        own.rows.insert(id, row);
    }

    pub fn insert(&mut self, t: &Arc<Table>, row: Row) -> Res<u64> {
        Self::fits(t, &row)?;
        let id = t.next_row.fetch_add(1, Ordering::Relaxed);
        self.put(t, id, Some(row));
        Ok(id)
    }

    /// Changes a row; false if there is none (any more).
    pub fn update(&mut self, t: &Arc<Table>, id: u64, row: Row) -> Res<bool> {
        Self::fits(t, &row)?;
        let there = self.get(t, id).is_some();
        if there {
            self.put(t, id, Some(row));
        }
        Ok(there)
    }

    pub fn delete(&mut self, t: &Arc<Table>, id: u64) -> bool {
        let there = self.get(t, id).is_some();
        if there {
            self.put(t, id, None);
        }
        there
    }

    fn forget_seqs(&mut self, keep: usize) {
        if self.seqs.len() > keep {
            let mut all = self.store.seqs.lock().unwrap();
            self.seqs.drain(keep..).for_each(|n| drop(all.remove(&n)));
        }
    }

    pub fn changes_tables(&self) -> bool {
        !self.ops.is_empty()
    }

    /// The table of this name as the transaction sees it.
    pub fn table(&self, name: &str) -> Option<Arc<Table>> {
        self.view.made(name).unwrap_or_else(|| self.store.table(name))
    }

    /// Every table as the transaction sees it.
    pub fn tables(&self) -> Vec<Arc<Table>> {
        self.view.names(&self.store).iter().filter_map(|n| self.table(n)).collect()
    }

    pub fn numbered(&self, number: u32) -> Option<Arc<Table>> {
        self.tables().into_iter().find(|t| t.meta().number == number)
    }

    /// The foreign keys that point to table `number`, its own included.
    pub fn pointing_to(&self, number: u32) -> Vec<(Arc<Table>, Pointer)> {
        self.tables().iter().flat_map(|t| t.meta().pointers.iter().filter(|p| p.to == number).map(|p| (t.clone(), p.clone())).collect::<Vec<_>>()).collect()
    }

    /// The table of this name, held so that nobody changes its form until this transaction ends.
    pub fn use_table(&mut self, name: &str) -> Res<Arc<Table>> {
        self.use_table_or(name, true)
    }

    /// The same; without `wait`, an error if somebody has the table alone.
    pub fn use_table_or(&mut self, name: &str, wait: bool) -> Res<Arc<Table>> {
        let t = self.take_table_or(name, How::Shared, wait)?;
        // its form changed while this waited (or, for REPEATABLE READ, since the transaction began)
        if t.before.get().is_some_and(|b| b.0 > self.view.snap.at) {
            if self.repeatable {
                return Err(RowError::Conflict);
            }
            self.store.catch_up();
            self.refresh();
        }
        Ok(t)
    }

    fn take_table(&mut self, name: &str, how: How) -> Res<Arc<Table>> {
        self.take_table_or(name, how, true)
    }

    fn take_table_or(&mut self, name: &str, how: How, wait: bool) -> Res<Arc<Table>> {
        loop {
            let t = self.table(name).ok_or_else(|| format!("relation \"{name}\" does not exist"))?;
            self.lock_as(Thing::Table(t.meta().number), how, wait)?;
            if self.table(name).is_some_and(|x| Arc::ptr_eq(&x, &t)) {
                return Ok(t);
            }
        }
    }

    /// A number for a new table, to be known before it is made.
    pub fn new_number(&self) -> u32 {
        self.store.next_table.fetch_add(1, Ordering::SeqCst) as u32
    }

    fn made_mut(&mut self) -> &mut BTreeMap<String, Option<Arc<Table>>> {
        Arc::make_mut(&mut self.view.made)
    }

    /// Claims a name for a table, index or sequence. True: nothing has it.
    fn claim_name(&mut self, name: &str) -> Res<()> {
        self.lock(Thing::Name(name.into()), true)?;
        if self.table(name).is_some() || self.store.seqs.lock().unwrap().contains_key(name) || self.tables().iter().any(|t| t.meta().indexes.iter().any(|i| i.name == name)) {
            return Err(format!("relation \"{name}\" already exists").into());
        }
        Ok(())
    }

    pub fn create(&mut self, mut meta: Meta, seqs: Vec<Seq>) -> Res<Arc<Table>> {
        if meta.number == 0 {
            meta.number = self.new_number();
        }
        meta.validate()?;
        self.claim_name(&meta.name)?;
        for i in &meta.indexes {
            self.claim_name(&i.name)?;
        }
        for p in meta.pointers.iter().filter(|p| p.to != meta.number) {
            let to = self.numbered(p.to).ok_or_else(|| RowError::Other("the table a foreign key points to does not exist".into()))?.meta().name.clone();
            self.use_table(&to)?;
        }
        for s in seqs {
            self.create_seq(Seq { owner: Some(meta.number), ..s })?;
        }
        let t = Table::new(self.new_number(), meta.clone());
        self.made_mut().insert(meta.name.clone(), Some(t.clone()));
        self.ops.push(Op::Create { id: t.id, meta });
        Ok(t)
    }

    /// `cascade`: foreign keys that point to it go too.
    pub fn drop_table(&mut self, name: &str, cascade: bool) -> Res<()> {
        let t = self.take_table(name, How::Alone)?;
        let m = t.meta();
        for (c, p) in self.pointing_to(m.number).into_iter().filter(|(c, _)| c.id != t.id) {
            if !cascade {
                return Err(format!("cannot drop table {name} because other objects depend on it: constraint {} on table {}", p.name, c.meta().name).into());
            }
            let mut cm = (*c.meta()).clone();
            cm.pointers.retain(|x| x.name != p.name);
            let n = cm.name.clone();
            self.alter(&n, cm, None)?;
        }
        Arc::make_mut(&mut self.view.own).remove(&t.id);
        self.made_mut().insert(name.into(), None);
        self.ops.push(Op::Drop { id: t.id, number: Some(m.number) });
        if self.code().of_table(m.number).next().is_some() {
            let mut c = (*self.code()).clone();
            c.drop_table(m.number);
            self.view.code = Some(Arc::new(c));
        }
        // (a later table of this name starts without rights)
        if self.acl().knows(name) {
            self.ops.push(Op::Auth(auth::AuthOp::DropTableAcl(name.into())));
        }
        Ok(())
    }

    /// Gives table `name` another form; `from`: where each new column's values come from (None:
    /// the columns are the same). The caller has tested the rows against new rules, except unique
    /// keys. Others that write to the table are waited for, and wait until this transaction ends.
    pub fn alter(&mut self, name: &str, meta: Meta, from: Option<Vec<Source>>) -> Res<Arc<Table>> {
        let from = from.unwrap_or_else(|| (0..meta.columns.len()).map(Source::Column).collect());
        self.replace(name, meta, Some(from))
    }

    /// The same with every row given anew (a column's type has changed).
    pub fn alter_rows(&mut self, name: &str, meta: Meta, rows: Vec<(u64, Row)>) -> Res<Arc<Table>> {
        let t = self.replace(name, meta, None)?;
        for (id, r) in rows {
            Self::fits(&t, &r)?;
            self.put(&t, id, Some(r));
        }
        self.unique_now(&t)?;
        Ok(t)
    }

    /// Every row as it is now, others' newest commits included. Call after `alone_with`.
    pub fn all_rows(&self, t: &Table) -> Vec<(u64, Row)> {
        let now = View { snap: Arc::new(Snapshot { store: self.store.clone(), at: u64::MAX }), ..self.view.clone() };
        let mut out = Vec::new();
        now.scan(t, |id, r| {
            out.push((id, r.clone()));
            true
        });
        out
    }

    /// Before the rows of a table are read to change its form: nobody else changes them now.
    pub fn alone_with(&mut self, name: &str) -> Res<Arc<Table>> {
        let t = self.take_table(name, How::Alone)?;
        self.store.catch_up();
        self.refresh();
        Ok(t)
    }

    fn replace(&mut self, name: &str, meta: Meta, from: Option<Vec<Source>>) -> Res<Arc<Table>> {
        let old = self.take_table(name, How::Alone)?;
        meta.validate()?;
        if meta.name != name {
            self.claim_name(&meta.name)?;
        }
        for i in &meta.indexes {
            if !old.meta().indexes.iter().any(|x| x.name == i.name) {
                self.claim_name(&i.name)?;
            }
        }
        for g in self.code().of_table(meta.number) {
            if let Some(c) = g.columns.iter().find(|c| !meta.columns.iter().any(|m| m.name == **c)) {
                return Err(format!("trigger \"{}\" is for changes of column \"{c}\": drop the trigger first", g.name).into());
            }
        }
        let t = Table::new(self.new_number(), meta.clone());
        t.next_row.store(old.next_row.load(Ordering::SeqCst), Ordering::SeqCst);
        let mine = Arc::make_mut(&mut self.view.own).remove(&old.id);
        if let Some(from) = &from {
            {
                let (was, mut now) = (old.data.read().unwrap(), t.data.write().unwrap());
                for (id, chain) in &was.rows {
                    if let Some(v) = chain.last().filter(|v| v.row.is_some()) {
                        now.add(*id, v.at, v.row.as_ref().map(|r| moved(r, from)));
                    }
                }
            }
            for (id, r) in mine.into_iter().flat_map(|m| m.1.rows) {
                let r = r.map(|r| moved(&r, from));
                if let Some(r) = &r {
                    Self::fits(&t, r)?;
                }
                self.put(&t, id, r);
            }
            // rows as they are now keep to NOT NULL and the unique keys
            let mut bad = None;
            let now = View { snap: Arc::new(Snapshot { store: self.store.clone(), at: u64::MAX }), ..self.view.clone() };
            now.scan(&t, |_, r| {
                bad = Self::fits(&t, r).err();
                bad.is_none()
            });
            if let Some(e) = bad {
                return Err(match e {
                    RowError::NotNull { column, table } => format!("column \"{column}\" of relation \"{table}\" contains null values").into(),
                    e => e,
                });
            }
            self.unique_now(&t)?;
        }
        if meta.name != name {
            self.made_mut().insert(name.into(), None);
            // rights follow the table to its new name
            let acl = self.acl();
            if acl.knows(name) {
                for (role, privs) in acl.grants.get(name).into_iter().flatten() {
                    self.ops.push(Op::Auth(auth::AuthOp::GrantTable { table: meta.name.clone(), role: role.clone(), privs: *privs }));
                }
                if let Some(owner) = acl.owners.get(name) {
                    self.ops.push(Op::Auth(auth::AuthOp::SetOwner { table: meta.name.clone(), owner: owner.clone() }));
                }
                self.ops.push(Op::Auth(auth::AuthOp::DropTableAcl(name.into())));
            }
        }
        self.made_mut().insert(meta.name.clone(), Some(t.clone()));
        self.forms.extend([old.clone(), t.clone()]);
        self.ops.push(Op::Alter { old: old.id, new: t.id, meta, from });
        Ok(t)
    }

    /// Tests a new table's unique keys over all of its rows.
    fn unique_now(&self, t: &Table) -> Res<()> {
        let m = t.meta();
        let d = t.data.read().unwrap();
        let own = self.own(t);
        for ix in m.indexes.iter().filter(|i| i.unique) {
            let mut seen = BTreeSet::new();
            let there = d.rows.iter().filter(|(id, _)| own.is_none_or(|o| !o.rows.contains_key(id))).filter_map(|(_, c)| c.last()?.row.as_ref());
            for r in there.chain(own.iter().flat_map(|o| o.rows.values().flatten())).filter(|r| ix.has(r)) {
                let k = key_of(ix, r);
                if can_clash(&k) && !seen.insert(k.clone()) {
                    return Err(clash(&m, ix, &k));
                }
            }
        }
        Ok(())
    }

    pub fn create_index(&mut self, table: &str, ix: Index) -> Res<()> {
        let t = self.take_table(table, How::Alone)?;
        self.claim_name(&ix.name)?;
        let mut m = (*t.meta()).clone();
        m.indexes.push(ix);
        self.alter(table, m, None).map(|_| ())
    }

    pub fn create_seq(&mut self, s: Seq) -> Res<()> {
        s.check()?;
        self.claim_name(&s.name)?;
        let name = s.name.clone();
        self.store.seqs.lock().unwrap().insert(name.clone(), seq::Live::unborn(s));
        self.seqs.push(name.clone());
        self.ops.push(Op::Seq(name));
        Ok(())
    }

    pub fn drop_seq(&mut self, name: &str) -> Res<()> {
        self.lock(Thing::Name(name.into()), true)?;
        if !self.store.seqs.lock().unwrap().contains_key(name) || self.ops.iter().any(|o| matches!(o, Op::DropSeq(n) if n == name)) {
            return Err(format!("sequence \"{name}\" does not exist").into());
        }
        let used = |d: &str| d.contains(&format!("nextval('{name}'")) || d.contains(&format!("nextval('\"{name}\"'"));
        if let Some(t) = self.tables().iter().find(|t| t.meta().columns.iter().any(|c| c.default.as_deref().is_some_and(used))) {
            return Err(format!("cannot drop sequence {name} because other objects depend on it: a column's default in table {}", t.meta().name).into());
        }
        self.ops.push(Op::DropSeq(name.into()));
        Ok(())
    }

    /// Users and rights as the transaction sees them: tables it has made have their owner.
    pub fn acl(&self) -> Arc<auth::Acl> {
        let mut a = self.store.acl();
        for op in &self.ops {
            if let Op::Auth(op) = op {
                Arc::make_mut(&mut a).apply(op);
            }
        }
        a
    }

    /// Gives table `name` an owner.
    pub fn set_owner(&mut self, name: &str, owner: &str) {
        self.ops.push(Op::Auth(auth::AuthOp::SetOwner { table: name.into(), owner: owner.into() }));
    }

    /// Functions and triggers as the transaction sees them.
    pub fn code(&self) -> Arc<Code> {
        self.view.code.clone().unwrap_or_else(|| self.store.code())
    }

    pub fn change_code(&mut self, op: CodeOp) -> Res<()> {
        let table = match &op {
            CodeOp::Func(f) => { self.lock(Thing::Name(format!("function {}", f.name)), true)?; None }
            CodeOp::DropFunc(n) => { self.lock(Thing::Name(format!("function {n}")), true)?; None }
            CodeOp::Trigger(t) => { self.lock(Thing::Name(format!("function {}", t.func)), true)?; Some(t.table) }
            CodeOp::DropTrigger(t, _) => Some(*t),
        };
        if let Some(n) = table {
            // whoever changes the table's rows ends first
            let t = self.numbered(n).ok_or_else(|| RowError::Other("the trigger's table is gone".into()))?;
            self.take_table(&t.meta().name, How::Alone)?;
        }
        let mut c = (*self.code()).clone();
        c.apply(&op);
        self.view.code = Some(Arc::new(c));
        self.ops.push(Op::Code(op));
        Ok(())
    }

    pub fn store(&self) -> &Arc<Store> {
        &self.store
    }

    pub fn mark(&self) -> Mark {
        Mark(self.view.own.clone(), self.view.made.clone(), self.ops.len(), self.seqs.len(), self.view.code.clone(), self.later.clone(), self.when.clone())
    }

    /// Takes back every change since `m`. Locks stay until the end, as in PostgreSQL's worst case.
    pub fn back_to(&mut self, m: &Mark) {
        self.view.own = m.0.clone();
        self.view.made = m.1.clone();
        self.view.code = m.4.clone();
        self.later = m.5.clone();
        self.when = m.6.clone();
        self.ops.truncate(m.2);
        self.forget_seqs(m.3);
    }

    /// Only before the first change: what was read or written so far would be of the other kind.
    pub fn set_repeatable(&mut self, on: bool) -> Result<(), String> {
        if on != self.repeatable && !self.held.is_empty() {
            return Err("SET TRANSACTION ISOLATION LEVEL must be called before any query".into());
        }
        self.repeatable = on;
        Ok(())
    }

    pub fn set_serializable(&mut self) -> Result<(), String> {
        self.set_repeatable(true)?;
        self.view.reads.get_or_insert_default();
        Ok(())
    }

    /// The next statement reads what is committed now (unless all read the same moment).
    pub fn refresh(&mut self) {
        if !self.repeatable {
            self.view.snap = Arc::new(self.store.snapshot());
        } else if self.view.columns.is_none()
            && self.view.reads.is_none()
            && self.is_empty()
            && let Some(f) = self.store.columns.get()
        {
            // both kinds of table at the same moment: no transaction is half shown meanwhile
            // (the gate is held for microseconds; this may run where blocking is not allowed)
            let _gate = loop {
                match crate::gtable::txn::gate().try_read() {
                    Ok(g) => break g,
                    Err(_) => std::thread::sleep(std::time::Duration::from_micros(20)),
                }
            };
            self.view.snap = Arc::new(self.store.snapshot());
            self.view.columns = Some(Arc::new(f()));
        }
    }

    fn lock(&mut self, x: Thing, wait: bool) -> Res<bool> {
        self.lock_as(x, How::Alone, wait)
    }

    fn lock_as(&mut self, x: Thing, how: How, wait: bool) -> Res<bool> {
        let new = self.store.locks.take_timeout(self.id, &x, how, wait, self.lock_timeout)?;
        if new {
            self.held.push(x);
        }
        Ok(new)
    }

    fn unlock_last(&mut self) {
        if let Some(x) = self.held.pop() {
            self.store.locks.release(self.id, [x]);
        }
    }

    fn newer(&self, t: &Table, id: u64) -> bool {
        t.data.read().unwrap().rows.get(&id).and_then(|c| c.last()).is_some_and(|v| v.at > self.view.snap.at)
    }

    /// Locks rows a statement found, waiting for others that change them. False: one of them has
    /// changed since the statement's moment, so it must `refresh` and look again (it keeps the
    /// locks it has, so this ends).
    pub fn lock_rows(&mut self, t: &Table, ids: &[u64], wait: bool) -> Res<bool> {
        let mut ids = ids.to_vec();
        ids.sort_unstable(); // two statements over the same rows wait in the same order
        let mut same = true;
        for id in ids {
            self.lock(Thing::Row(t.id, id), wait)?;
            same &= !self.newer(t, id);
        }
        if !same && self.repeatable { Err(RowError::Conflict) } else { Ok(same) }
    }

    /// Locks the first `most` of these rows that nobody else has and that are as this statement
    /// saw them, and returns them.
    pub fn lock_free_rows(&mut self, t: &Table, ids: &[u64], most: usize) -> Vec<u64> {
        let mut got = Vec::new();
        for &id in ids {
            if got.len() == most {
                break;
            }
            if let Ok(new) = self.lock(Thing::Row(t.id, id), false) {
                if !self.newer(t, id) {
                    got.push(id);
                } else if new {
                    self.unlock_last();
                }
            }
        }
        got
    }

    /// Claims the unique keys of rows this transaction has just changed: waits for others that
    /// use the same keys, and fails if a row with one is there.
    pub fn claim_keys(&mut self, t: &Table, ids: &[u64]) -> Res<()> {
        let m = t.meta();
        for (n, ix) in m.indexes.iter().enumerate().filter(|x| x.1.unique) {
            for &id in ids {
                let Some(r) = self.get(t, id) else { continue };
                let Some(k) = Self::key_in(ix, &r) else { continue };
                let before = { t.data.read().unwrap().rows.get(&id).and_then(|c| c.last()).and_then(|v| v.row.as_ref()).is_some_and(|r| ix.has_key(r, &k)) };
                if !before {
                    if self.key_holder(t, n, &k, Some(id))?.is_some() {
                        return Err(clash(&m, ix, &k));
                    }
                }
                // twice in this transaction
                if self.own_with(t, n, &k) > 1 {
                    return Err(clash(&m, ix, &k));
                }
            }
        }
        Ok(())
    }

    /// Claims a unique key, waiting for others that use it, and says which row has it now: one of
    /// this transaction's, or another, which it then holds until it ends. Row `but` does not count.
    pub fn key_holder(&mut self, t: &Table, n: usize, k: &Key, but: Option<u64>) -> Res<Option<u64>> {
        self.lock(Thing::Key(t.id, n, k.clone()), true)?;
        if let Some(id) = self.own_ids(t, n, k).into_iter().find(|id| Some(*id) != but) {
            return Ok(Some(id));
        }
        loop {
            let there = { t.data.read().unwrap().newest_with(n, k) };
            let Some(other) = there.into_iter().find(|id| self.own(t).is_none_or(|o| !o.rows.contains_key(id))) else { return Ok(None) };
            // someone may be deleting that row or changing its key: wait to see
            self.lock(Thing::Row(t.id, other), true)?;
            if { t.data.read().unwrap().newest_with(n, k).contains(&other) } {
                return Ok(Some(other));
            }
        }
    }

    /// The number of an index's key in `row`, if it can clash.
    pub fn key_in(ix: &Index, row: &[Value]) -> Option<Key> {
        Some(key_of(ix, row)).filter(|k| can_clash(k) && ix.has(row))
    }

    /// The rows that now have one of `keys` in `columns`: the newest state, committed or this
    /// transaction's.
    pub fn now_with(&self, t: &Table, columns: &[usize], keys: &BTreeSet<Key>) -> Vec<u64> {
        let of = |r: &Row| columns.iter().map(|&c| r[c].clone()).collect::<Key>();
        let own = self.own(t);
        let d = t.data.read().unwrap();
        let mut out: Vec<u64> = Vec::new();
        match d.meta.indexes.iter().position(|i| i.only.is_none() && i.is_plain() && i.columns.starts_with(columns)) {
            Some(n) => {
                for k in keys {
                    let there = d.keys[n].range((k.clone(), 0)..).take_while(|(x, _)| x.starts_with(k)).map(|x| x.1);
                    out.extend(there.filter(|id| own.is_none_or(|o| !o.rows.contains_key(id)) && d.rows[id].last().and_then(|v| v.row.as_ref()).is_some_and(|r| of(r) == *k)));
                    if let Some(mine) = own.and_then(|o| o.keys.get(n)) {
                        out.extend(mine.range((k.clone(), 0)..).take_while(|(x, _)| x.starts_with(k)).map(|x| x.1).filter(|id| own.unwrap().rows[id].as_ref().is_some_and(|r| of(r) == *k)));
                    }
                }
            }
            None => {
                out.extend(d.rows.iter().filter(|(id, c)| own.is_none_or(|o| !o.rows.contains_key(id)) && c.last().and_then(|v| v.row.as_ref()).is_some_and(|r| keys.contains(&of(r)))).map(|x| *x.0));
                out.extend(own.iter().flat_map(|o| &o.rows).filter(|(_, r)| r.as_ref().is_some_and(|r| keys.contains(&of(r)))).map(|x| *x.0));
            }
        }
        out.sort_unstable();
        out.dedup();
        out
    }

    /// A row is about to point to `key` in `to`: false if nothing there has it. The key stays
    /// until this transaction ends.
    pub fn point(&mut self, to: &Table, columns: &[usize], key: &Key) -> Res<bool> {
        self.lock_as(Thing::Pointed(to.id, columns.to_vec(), key.clone()), How::Shared, true)?;
        Ok(!self.now_with(to, columns, &BTreeSet::from([key.clone()])).is_empty())
    }

    /// Whether the rule is tested at COMMIT rather than now.
    pub fn waits(&self, p: &Pointer) -> bool {
        p.defer != Defer::Never && self.when.iter().rev().find(|w| w.0.as_ref().is_none_or(|n| *n == p.name)).map_or(p.defer == Defer::Deferred, |w| w.1)
    }

    /// Remembers to test a key of table `number` (`gone`: its row was removed or changed).
    pub fn test_later(&mut self, number: u32, rule: &str, key: Key, gone: bool) {
        self.later.insert((number, rule.to_string(), key, gone));
    }

    /// Tests what was put off.
    pub fn settle_later(&mut self) -> Res<()> {
        for (number, rule, key, gone) in std::mem::take(&mut self.later) {
            // (a table or rule dropped since needs nothing)
            let Some(child) = self.numbered(number) else { continue };
            let m = child.meta();
            let Some(p) = m.pointers.iter().find(|p| p.name == rule) else { continue };
            if self.now_with(&child, &p.columns, &BTreeSet::from([key.clone()])).is_empty() {
                continue;
            }
            let Some(to) = self.numbered(p.to) else { continue };
            if !self.point(&to, &p.to_columns, &key)? {
                let (table, from) = if gone { (to.meta().name.clone(), Some(m.name.clone())) } else { (m.name.clone(), None) };
                return Err(RowError::Pointer { table, rule, from });
            }
        }
        Ok(())
    }

    /// `SET CONSTRAINTS`: an empty list means all.
    pub fn set_constraints(&mut self, names: &[String], deferred: bool) -> Res<()> {
        for n in names {
            let found = self.tables().iter().flat_map(|t| t.meta().pointers.clone()).filter(|p| p.name == *n).collect::<Vec<_>>();
            if found.is_empty() {
                return Err(RowError::Other(format!("constraint \"{n}\" does not exist")));
            }
            if found.iter().any(|p| p.defer == Defer::Never) {
                return Err(RowError::Other(format!("constraint \"{n}\" is not deferrable")));
            }
            self.when.push((Some(n.clone()), deferred));
        }
        if names.is_empty() {
            self.when = vec![(None, deferred)];
        }
        if deferred { Ok(()) } else { self.settle_later() }
    }

    /// This transaction has removed `key`: waits for those who are adding pointers to it.
    pub fn unpoint(&mut self, t: &Table, columns: &[usize], key: &Key) -> Res<()> {
        self.lock(Thing::Pointed(t.id, columns.to_vec(), key.clone()), true).map(|_| ())
    }

    /// Locks rows found with `now_with`, and has them in what this statement reads. False: some
    /// have changed; look again.
    pub fn follow(&mut self, t: &Table, ids: &[u64]) -> Res<bool> {
        let same = self.lock_rows(t, ids, true)?;
        if !same {
            self.store.catch_up();
            self.refresh();
        }
        Ok(same)
    }

    /// Rows this transaction changed that now have this key.
    fn own_ids(&self, t: &Table, ix: usize, k: &Key) -> Vec<u64> {
        let Some(own) = self.own(t) else { return vec![] };
        let of = &t.meta().indexes[ix];
        match own.keys.get(ix) {
            Some(keys) => keys.range((k.clone(), 0)..=(k.clone(), u64::MAX)).map(|x| x.1).filter(|id| own.rows[id].as_ref().is_some_and(|r| of.has_key(r, k))).collect(),
            None => own.rows.iter().filter(|(_, r)| r.as_ref().is_some_and(|r| of.has_key(r, k))).map(|x| *x.0).collect(),
        }
    }

    /// How many rows this transaction changed now have this key.
    fn own_with(&self, t: &Table, ix: usize, k: &Key) -> usize {
        self.own_ids(t, ix, k).len()
    }

    /// Makes the changes durable and visible, all or none. `Conflict`: a row changed here was
    /// changed by a commit this transaction does not see.
    pub fn commit(mut self) -> Res<()> {
        self.settle_later()?;
        let store = self.store.clone();
        let at = self.commit_here()?;
        store.confirmed(at)
    }

    /// Commits on this server; gives the log record's number (0: nothing to commit).
    fn commit_here(mut self) -> Res<u64> {
        if self.is_empty() {
            return Ok(0);
        }
        let store = self.store.clone();
        let g = store.commit.lock().unwrap();
        self.check()?;
        let mut rec = vec![LOG_COMMIT_TS];
        put_u64(&mut rec, unix_ms());
        self.write(&mut rec);
        let ticket = store.append(&rec)?;
        if self.ops.is_empty() {
            self.add(ticket.txn_id());
            store.tidy();
            drop(g);
            Ok(store.show(ticket)?)
        } else {
            // tables are there or not, with no moment to read them at: first the disk
            let at = store.show(ticket)?;
            self.add(at);
            store.tidy();
            Ok(at)
        }
    }

    /// Commits together with column tables. `rest` gets two steps to use in this order: one that
    /// writes these changes to the log under the number the whole transaction is decided by, and,
    /// once it is decided, one that shows them. If `rest` fails before the second, nothing is
    /// changed here. No other commit happens meanwhile. The caller waits for the standby (`confirmed`).
    pub fn commit_with<T>(self, rest: impl FnOnce(&dyn Fn(u64) -> Result<u64, String>, &dyn Fn(u64)) -> Result<T, String>) -> Res<T> {
        let store = self.store.clone();
        let me = std::cell::RefCell::new(self);
        let _g = store.commit.lock().unwrap();
        me.borrow().check()?;
        let log = |number: u64| {
            let mut rec = vec![LOG_COMMIT_TS_IF];
            put_u64(&mut rec, unix_ms());
            put_u64(&mut rec, number);
            me.borrow().write(&mut rec);
            store.append(&rec)?.wait().inspect_err(|_| store.broken.store(true, Ordering::SeqCst))
        };
        let show = |at: u64| {
            me.borrow_mut().add(at);
            store.visible.fetch_max(at, Ordering::SeqCst);
            drop(store.shown.0.lock().unwrap());
            store.shown.1.notify_all();
        };
        let r = rest(&log, &show)?;
        store.tidy();
        drop(_g);
        Ok(r)
    }

    fn write(&self, rec: &mut Vec<u8>) {
        put_u64(rec, self.ops.len() as u64);
        {
            let seqs = self.store.seqs.lock().unwrap();
            self.ops.iter().for_each(|o| o.put(rec, &seqs));
        }
        put_u64(rec, self.view.own.len() as u64);
        for (id, (_, own)) in self.view.own.iter() {
            put_u64(rec, *id as u64);
            put_u64(rec, own.rows.len() as u64);
            for (id, row) in &own.rows {
                put_u64(rec, *id);
                rec.push(row.is_some() as u8);
                if let Some(r) = row {
                    put_row(rec, r);
                }
            }
        }
    }

    /// Whether the changes can be committed now. Call with `commit` held.
    fn check(&self) -> Res<()> {
        for (t, own) in self.view.own.values() {
            let rows = &own.rows;
            let d = t.data.read().unwrap();
            if self.table(&d.meta.name).is_none_or(|x| !Arc::ptr_eq(&x, t)) {
                return Err(format!("table \"{}\" was dropped", d.meta.name).into());
            }
            for id in rows.keys() {
                if d.rows.get(id).and_then(|c| c.last()).is_some_and(|v| v.at > self.view.snap.at) {
                    return Err(RowError::Conflict);
                }
            }
            for (n, ix) in d.meta.indexes.iter().enumerate().filter(|x| x.1.unique) {
                let mut mine = BTreeSet::new();
                for r in rows.values().flatten() {
                    let Some(k) = Self::key_in(ix, r) else { continue };
                    if d.newest_with(n, &k).iter().any(|id| !rows.contains_key(id)) || !mine.insert(k.clone()) {
                        return Err(clash(&d.meta, ix, &k));
                    }
                }
            }
        }
        // SERIALIZABLE: what was read is still so, as if all of it had run just now
        let Some(reads) = &self.view.reads else { return Ok(()) };
        for (t, what) in reads.lock().unwrap().values() {
            let d = t.data.read().unwrap();
            let changed = |id: &u64| d.rows.get(id).and_then(|c| c.last()).is_some_and(|v| v.at > self.view.snap.at);
            let any = match what {
                Read::All => t.changed.load(Ordering::SeqCst) > self.view.snap.at,
                Read::Keys(k) => k.iter().any(|(ix, k)| match d.keys.get(*ix) {
                    Some(keys) => keys.range((k.clone(), 0)..).take_while(|(x, _)| x.starts_with(k)).any(|x| changed(&x.1)),
                    None => true,
                }),
            };
            if any {
                return Err(RowError::Conflict);
            }
        }
        Ok(())
    }

    /// Adds the changes as versions of time `at`. Call with `commit` held.
    fn add(&mut self, at: u64) {
        let store = self.store.clone();
        store.newest.store(at, Ordering::SeqCst);
        if !self.ops.is_empty() {
            let mut tables = store.tables.write().unwrap();
            for o in &self.ops {
                if let Op::Alter { old, new, .. } = o
                    && let Some(old) = self.forms.iter().find(|t| t.id == *old)
                    && let Some(new) = self.forms.iter().find(|t| t.id == *new)
                {
                    store.replace_form(at, old, new);
                }
            }
            for (n, t) in self.view.made.iter() {
                match t {
                    Some(t) => drop(tables.insert(n.clone(), t.clone())),
                    None => drop(tables.remove(n)),
                }
            }
            drop(tables);
            let mut seqs = store.seqs.lock().unwrap();
            for n in self.ops.iter().filter_map(|o| if let Op::Drop { number: Some(n), .. } = o { Some(*n) } else { None }) {
                if store.code().of_table(n).next().is_some() {
                    Arc::make_mut(&mut store.code.write().unwrap()).drop_table(n);
                }
            }
            for o in &self.ops {
                match o {
                    Op::Drop { number: Some(n), .. } => seqs.retain(|_, s| s.now.owner != Some(*n)),
                    Op::DropSeq(n) => drop(seqs.remove(n)),
                    Op::Seq(n) => if let Some(s) = seqs.get_mut(n) { s.born() },
                    Op::Auth(a) => Arc::make_mut(&mut store.auth.write().unwrap()).apply(a),
                    Op::Code(a) => Arc::make_mut(&mut store.code.write().unwrap()).apply(a),
                    _ => {}
                }
            }
            self.seqs.clear(); // they stay
        }
        let mut stale = store.stale.lock().unwrap();
        for (t, own) in self.view.own.values() {
            let mut d = t.data.write().unwrap();
            t.changed.store(at, Ordering::SeqCst);
            for (id, r) in &own.rows {
                d.add(*id, at, r.clone());
                if r.is_none() || d.rows[id].len() > 1 {
                    stale.push_back((at, Arc::downgrade(t), *id));
                }
            }
        }
    }
}

#[cfg(test)]
mod powercut;
#[cfg(test)]
mod tests;

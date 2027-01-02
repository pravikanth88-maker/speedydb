// General live tables: any Arrow schema, durable ingest, spilled to Vortex parts, queried by SQL
// and by the dashboard index.
//
// Layout of a table directory:
//   table.spec     roles: `time <col>`, `value <col>`..., `group <col>`...
//   schema.arrow   the Arrow schema (an IPC stream with no batches)
//   MANIFEST       `format <n>` (backup.rs), `hwm <txn>`, `next <seq>`, and one `part <seq> <rows> <dash> <file>...` line
//                  per part, in commit order (written to a temporary file, fsynced, renamed)
//   dict-<j>.bin   dictionary of group column j (append-only; ids are stable)
//   parts/         part-<seq>-<k>.vortex data files and part-<seq>.dash index side files
//   wal/           write-ahead log of Arrow IPC batches (`storage::wal` raw records)
//
// Write path: a batch is cast to the table schema, its index columns encoded, its IPC bytes
// appended to the WAL (group commit), and once fsynced it is applied to the in-memory tail in
// commit order: ack = durable = visible. A background step folds the tail into a part once it
// holds `fold_rows` rows: Vortex file(s) + .dash file + dictionaries + MANIFEST, then the rows
// leave memory and old WAL segments are deleted. Another step merges runs of small parts.
// Memory is bounded by the tail (`max_tail_rows`, ingest answers "busy" beyond it) and the
// granule tables of the parts.

pub mod asof_stream;
pub mod backup;
pub mod matview;
pub mod window_join;
pub mod budget;
pub mod grid;
pub mod http;
pub mod ilp;
pub mod index;
pub mod replacing;
pub mod skip;
pub mod sql;
pub mod txn;

use datafusion::arrow::array::{Array, ArrayRef, AsArray, RecordBatch};
use datafusion::arrow::compute::cast;
use datafusion::arrow::datatypes::{DataType, Field, Schema, SchemaRef, TimeUnit};
use datafusion::arrow::ipc::reader::StreamReader;
use datafusion::arrow::ipc::writer::StreamWriter;
use datafusion::datasource::file_format::{FileFormatFactory, format_as_file_type};
use datafusion::datasource::listing::{ListingOptions, ListingTable, ListingTableConfig, ListingTableUrl};
use datafusion::execution::runtime_env::RuntimeEnv;
use datafusion::logical_expr::LogicalPlanBuilder;
use datafusion::prelude::{SessionConfig, SessionContext};
use index::{DashPart, Dict, IndexCols, Key, View};
use std::collections::{BTreeMap, HashMap};
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex, OnceLock, RwLock};
use std::time::{Duration, Instant};
use vortex_datafusion::VortexFormatFactory;

use crate::storage::wal::{replay_raw_dir, WalWriter};

/// Which columns play which role in the dashboard index.
#[derive(Clone, Debug, Default)]
pub struct Spec {
    pub time: String,
    pub values: Vec<String>,
    pub groups: Vec<String>,
    /// `pin=1`: keep this table's decoded `.dash` blocks resident (reserved from the memory
    /// budget, never evicted) for sub-millisecond grid pages and crossfiltering.
    pub pin: bool,
    /// Columns with a Bloom skip index (`c = x`, `c IN (..)`) / a trigram one (`c LIKE '%x%'`).
    pub bloom: Vec<String>,
    pub ngram: Vec<String>,
    /// Rows older than this many seconds (by the time column, a date or timestamp) are dropped
    /// in the background (`ttl=7d`); 0: kept forever.
    pub ttl_secs: u64,
    /// Deduplication keys (`dedup=sym` or `dedup=time`): a row equal on the time column and up
    /// to two group columns to a row already in the table is dropped at commit (keep the first,
    /// as INSERT .. ON CONFLICT DO NOTHING: retried batches are idempotent). None: off.
    pub dedup: Option<Vec<String>>,
    /// `primary_key=sym` (or `time`): the dedup keys are a primary key: a commit with a row
    /// equal to an existing row (or another of its own) on them fails, nothing of it committed,
    /// instead of dropping the row.
    pub unique: bool,
    /// Time-ranged parts (`partition=hour|day|week|month|year`, a date or timestamp time column):
    /// a fold writes one part per period its rows fall in, and merges join parts of one period
    /// only, so dropping old data (TTL, DELETE by time) drops whole parts and late rows rewrite
    /// only their own period's parts. None: parts span any time.
    pub partition: Option<Period>,
    /// Latest-version table (`ReplacingMergeTree`): `replace_key=k1,k2` (any columns) and
    /// optional `version=ver`. Reads always return only the highest-version row per key
    /// (ties keep the last committed row); `FROM tbl FINAL` is accepted on such tables.
    pub replace_key: Option<Vec<String>>,
    pub version: Option<String>,
}

#[derive(Clone, Copy, PartialEq, Eq, Debug)]
pub enum Period {
    Hour,
    Day,
    Week,
    Month,
    Year,
}

impl Period {
    pub fn parse(v: &str) -> Result<Option<Period>, String> {
        Ok(Some(match v.trim().to_ascii_lowercase().as_str() {
            "none" | "" => return Ok(None),
            "hour" => Period::Hour,
            "day" => Period::Day,
            "week" => Period::Week,
            "month" => Period::Month,
            "year" => Period::Year,
            o => return Err(format!("partition={o}: expected hour, day, week, month, year or none")),
        }))
    }
    fn name(self) -> &'static str {
        match self {
            Period::Hour => "hour",
            Period::Day => "day",
            Period::Week => "week",
            Period::Month => "month",
            Period::Year => "year",
        }
    }
    /// The period holding second `s` since 1970 (UTC), numbered from 1970.
    pub fn of_secs(self, s: i64) -> i64 {
        let days = s.div_euclid(86_400);
        match self {
            Period::Hour => s.div_euclid(3600),
            Period::Day => days,
            // weeks from Monday, 5 Jan 1970
            Period::Week => (days - 4).div_euclid(7),
            Period::Month | Period::Year => {
                // civil date from days (Howard Hinnant's algorithm)
                let z = days + 719_468;
                let era = z.div_euclid(146_097);
                let doe = z - era * 146_097;
                let yoe = (doe - doe / 1460 + doe / 36_524 - doe / 146_096) / 365;
                let doy = doe - (365 * yoe + yoe / 4 - yoe / 100);
                let mp = (5 * doy + 2) / 153;
                let m = if mp < 10 { mp + 3 } else { mp - 9 };
                let y = yoe + era * 400 + i64::from(m <= 2);
                if self == Period::Year { y - 1970 } else { (y - 1970) * 12 + (m - 1) }
            }
        }
    }
}

/// `dedup=` value: group column names (`time`, or the time column itself, is always a key).
pub fn parse_dedup(v: &str) -> Vec<String> {
    v.split(',').map(str::trim).filter(|x| !x.is_empty() && *x != "time").map(str::to_string).collect()
}

/// `90s`, `15m`, `12h`, `7d`, `2w` or plain seconds.
pub fn parse_duration_secs(v: &str) -> Result<u64, String> {
    let v = v.trim();
    let (num, mul) = match v.char_indices().last() {
        Some((i, 's')) => (&v[..i], 1),
        Some((i, 'm')) => (&v[..i], 60),
        Some((i, 'h')) => (&v[..i], 3600),
        Some((i, 'd')) => (&v[..i], 86_400),
        Some((i, 'w')) => (&v[..i], 604_800),
        _ => (v, 1),
    };
    num.trim().parse::<u64>().map(|n| n * mul).map_err(|_| format!("bad duration {v:?}: expected e.g. 90s, 15m, 12h, 7d, 2w"))
}

impl Spec {
    fn to_text(&self) -> String {
        let mut s = format!("time {}\n", self.time);
        for v in &self.values {
            s += &format!("value {v}\n");
        }
        for g in &self.groups {
            s += &format!("group {g}\n");
        }
        if self.pin {
            s += "pin 1\n";
        }
        for c in &self.bloom {
            s += &format!("bloom {c}\n");
        }
        for c in &self.ngram {
            s += &format!("ngram {c}\n");
        }
        if self.ttl_secs > 0 {
            s += &format!("ttl {}\n", self.ttl_secs);
        }
        if let Some(p) = self.partition {
            s += &format!("partition {}\n", p.name());
        }
        if let Some(k) = &self.dedup {
            s += &format!("dedup {}\n", k.join(",")).replace("dedup \n", "dedup\n");
        }
        if self.unique {
            s += "unique 1\n";
        }
        if let Some(k) = &self.replace_key {
            s += &format!("replace_key {}\n", k.join(","));
        }
        if let Some(v) = &self.version {
            s += &format!("version {v}\n");
        }
        s
    }
    fn parse_text(t: &str) -> Result<Self, String> {
        let mut s = Spec::default();
        for line in t.lines() {
            match line.split_once(' ') {
                Some(("time", c)) => s.time = c.to_string(),
                Some(("value", c)) => s.values.push(c.to_string()),
                Some(("group", c)) => s.groups.push(c.to_string()),
                Some(("pin", c)) => s.pin = c.trim() == "1",
                Some(("bloom", c)) => s.bloom.push(c.to_string()),
                Some(("ngram", c)) => s.ngram.push(c.to_string()),
                Some(("ttl", c)) => s.ttl_secs = c.trim().parse().map_err(|_| format!("table.spec: bad ttl {c:?}"))?,
                Some(("dedup", c)) => s.dedup = Some(c.split(',').map(str::trim).filter(|x| !x.is_empty()).map(str::to_string).collect()),
                None if line.trim() == "dedup" => s.dedup = Some(Vec::new()),
                Some(("partition", c)) => s.partition = Period::parse(c)?,
                Some(("unique", c)) => s.unique = c.trim() == "1",
                Some(("replace_key", c)) => {
                    let ks: Vec<String> = c.split(',').map(str::trim).filter(|x| !x.is_empty()).map(str::to_string).collect();
                    if !ks.is_empty() {
                        s.replace_key = Some(ks);
                    }
                }
                Some(("version", c)) => {
                    let v = c.trim();
                    if !v.is_empty() {
                        s.version = Some(v.to_string());
                    }
                }
                _ if line.trim().is_empty() => {}
                _ => return Err(format!("table.spec: bad line {line:?}")),
            }
        }
        Ok(s)
    }
}

/// Parses `name=DIR;time=ts;value=a,b;group=g,h;schema=ts:ts_ns,g:str,a:f64`; the schema is
/// needed only to create a new table.
pub fn parse_table_arg(arg: &str) -> Result<(String, PathBuf, Spec, Option<SchemaRef>), String> {
    let mut it = arg.split(';');
    let head = it.next().unwrap_or_default();
    let (name, dir) = head.split_once('=').ok_or("expected name=DIR;time=..;value=..;group=..[;schema=..]")?;
    let (mut spec, mut schema) = (Spec::default(), None);
    for kv in it {
        let (k, v) = kv.split_once('=').ok_or_else(|| format!("bad table option {kv:?}"))?;
        let list = || v.split(',').filter(|s| !s.is_empty()).map(str::to_string).collect::<Vec<_>>();
        match k.trim() {
            "time" => spec.time = v.to_string(),
            "value" | "values" => spec.values = list(),
            "group" | "groups" => spec.groups = list(),
            "schema" => schema = Some(parse_schema(v)?),
            "pin" => spec.pin = matches!(v.trim(), "1" | "true"),
            "bloom" => spec.bloom = list(),
            "ngram" => spec.ngram = list(),
            "ttl" => spec.ttl_secs = parse_duration_secs(v)?,
            "dedup" => spec.dedup = Some(parse_dedup(v)),
            "primary_key" => {
                spec.dedup = Some(parse_dedup(v));
                spec.unique = true;
            }
            "partition" => spec.partition = Period::parse(v)?,
            "replace_key" => {
                let ks = list();
                if ks.is_empty() {
                    return Err("replace_key needs at least one column".into());
                }
                spec.replace_key = Some(ks);
            }
            "version" => {
                let ver = v.trim();
                if !ver.is_empty() {
                    spec.version = Some(ver.to_string());
                }
            }
            _ => return Err(format!("unknown table option {k:?}")),
        }
    }
    Ok((name.to_string(), PathBuf::from(dir), spec, schema))
}

/// `col:type,...` with types i8..i64, u8..u64, f32, f64, bool, str, date, ts_s, ts_ms, ts_us, ts_ns.
pub fn parse_schema(s: &str) -> Result<SchemaRef, String> {
    let mut fields = Vec::new();
    for f in s.split(',').filter(|x| !x.trim().is_empty()) {
        let (n, t) = f.split_once(':').ok_or_else(|| format!("bad column {f:?}: expected name:type"))?;
        let dt = match t.trim().to_ascii_lowercase().as_str() {
            "i8" => DataType::Int8,
            "i16" => DataType::Int16,
            "i32" | "int" => DataType::Int32,
            "i64" | "bigint" => DataType::Int64,
            "u8" => DataType::UInt8,
            "u16" => DataType::UInt16,
            "u32" => DataType::UInt32,
            "u64" => DataType::UInt64,
            "f32" | "float" => DataType::Float32,
            "f64" | "double" => DataType::Float64,
            "bool" => DataType::Boolean,
            "str" | "utf8" | "string" | "text" => DataType::Utf8,
            "date" | "date32" => DataType::Date32,
            "ts_s" => DataType::Timestamp(TimeUnit::Second, None),
            "ts_ms" => DataType::Timestamp(TimeUnit::Millisecond, None),
            "ts_us" => DataType::Timestamp(TimeUnit::Microsecond, None),
            "ts_ns" | "timestamp" => DataType::Timestamp(TimeUnit::Nanosecond, None),
            o => return Err(format!("unknown type {o:?}")),
        };
        fields.push(Field::new(n.trim(), dt, true));
    }
    if fields.is_empty() {
        return Err("empty schema".into());
    }
    Ok(Arc::new(Schema::new(fields)))
}

/// One folded part: its Vortex files and its index.
pub struct Part {
    pub seq: u64,
    pub rows: u64,
    pub files: Vec<PathBuf>,
    pub dash_file: PathBuf,
    pub dash: Arc<DashPart>,
    /// The parts this one was merged (or re-sorted) from, if made in this process: the same rows,
    /// so their cached brush histograms add up to this part's.
    pub merged_from: Vec<u64>,
    /// Rows in (group, time) order, as merges write them. Folds write time order (see
    /// `fold_order`), and adopted files may be in any order: merges sort folds' parts into
    /// (group, time) order, and `resort` sorts the rest.
    pub sorted: bool,
    /// When this part was made or loaded (unsorted parts no merge takes are re-sorted after a while).
    pub made: Instant,
    /// Its SPB files, opened at the first query that reads them (kept while the part lives).
    pub spb: PartSpb,
}

#[derive(Default)]
pub struct PartSpb(OnceLock<Vec<Arc<crate::spb::file::PartFile>>>);

impl Part {
    /// The part's SPB files, open, with the columns of the table's `schema` (the part has no
    /// Vortex files when this is not empty).
    pub fn spb_files(&self, schema: &SchemaRef) -> Result<Vec<Arc<crate::spb::file::PartFile>>, String> {
        if let Some(v) = self.spb.0.get() {
            return Ok(v.clone());
        }
        let paths: Vec<PathBuf> = self.files.iter().filter(|f| is_spb(f)).cloned().collect();
        let v = crate::spb::table::files_as(&paths, schema)?;
        Ok(self.spb.0.get_or_init(|| v).clone())
    }
}

/// The table at one moment, for readers.
#[derive(Clone)]
pub struct Snapshot {
    pub parts: Vec<Arc<Part>>,
    pub tail: Vec<RecordBatch>,
    pub tail_idx: Vec<Arc<IndexCols>>,
}

/// Every column table at one moment (REPEATABLE READ), by name.
pub type Moment = HashMap<String, (std::sync::Weak<GTable>, Snapshot, Arc<()>)>;

impl Tables {
    pub fn moment(&self) -> Moment {
        self.map.read().unwrap().iter().map(|(n, t)| {
            let held = Arc::new(());
            let mut m = t.moments.lock().unwrap();
            m.retain(|x| x.1.strong_count() > 0);
            m.push((Instant::now(), Arc::downgrade(&held)));
            (n.clone(), (Arc::downgrade(t), t.snapshot(), held))
        }).collect()
    }
}

impl Snapshot {
    pub fn view(&self) -> View<'_> {
        for p in &self.parts {
            index::queue_sub_zones(&p.dash);
        }
        View { parts: self.parts.iter().map(|p| p.dash.as_ref()).collect(), tail: self.tail_idx.iter().map(|c| c.as_ref()).collect() }
    }
    pub fn rows(&self) -> u64 {
        self.parts.iter().map(|p| p.rows).sum::<u64>() + self.tail_idx.iter().map(|c| c.len() as u64).sum::<u64>()
    }
}

/// A commit written to the WAL and waiting to be applied, in txn order. `ready`: false while it
/// belongs to a multi-table transaction not yet committed (`txn`): it holds back the commits
/// after it, so the tail stays in txn order.
struct Pending {
    b: RecordBatch,
    idx: IndexCols,
    ready: bool,
}

/// Rows of a multi-table transaction, prepared in one table (`GTable::prepare`).
pub struct Prepared {
    /// The table's txn, or (memory tables) the rows held until the transaction commits.
    txn: u64,
    held: Option<(RecordBatch, IndexCols)>,
    rows: usize,
}

struct State {
    parts: Vec<Arc<Part>>,
    /// (txn, batch), in commit order.
    tail: Vec<(u64, RecordBatch)>,
    tail_rows: usize,
    /// Index columns of the tail in chunks of at most `GRANULE` rows.
    tail_idx: Vec<Arc<IndexCols>>,
    hwm: u64,
    next_seq: u64,
    /// The first batches and rows of the tail, claimed by folds in flight.
    claimed_batches: usize,
    claimed_rows: usize,
    /// Folds claimed so far (each fold's ticket orders its publish).
    fold_tickets: u64,
}

#[derive(Default)]
struct FoldState {
    /// After the last WAL rotation: segments before `.0` hold only txns below `.1`.
    wal_mark: Option<(u64, u64)>,
    /// Files of merged-away parts, deleted after a grace period (readers may still scan them).
    trash: Vec<(Instant, Vec<PathBuf>)>,
    /// `key_ranks` of the first group column's dictionary, for its first `.0` keys.
    ranks: (usize, Vec<u32>),
    /// Folds published (or aborted) so far: the ticket whose turn it is.
    published: u64,
    /// A fold in flight failed: those claimed after it abort.
    failed: bool,
    /// Parts whose re-sort failed (not tried again until the table is reopened).
    resort_failed: std::collections::HashSet<u64>,
    /// Unsorted parts whose merge failed (their sorts together ran out of memory): each is
    /// re-sorted on its own, with more memory, and merged after that.
    merge_failed: std::collections::HashSet<u64>,
    /// No merge before this moment, and the wait it was set with (doubled by each failure).
    merge_wait: Option<(Instant, Duration)>,
    /// Save points: when the last one was (None: not yet), and whether folds published since
    /// have not been written to the MANIFEST.
    saved_at: Option<Instant>,
    unsaved: bool,
}

pub struct GTable {
    /// Transactions that read this table as it was at a moment (`Tables::moment`), while they last.
    pub moments: Mutex<Vec<(Instant, std::sync::Weak<()>)>>,
    pub name: String,
    pub dir: PathBuf,
    pub schema: SchemaRef,
    /// Schema IPC message (without EOS) and its 64-bit content id, for batch-only WAL records.
    schema_msg: Vec<u8>,
    schema_id: u64,
    pub spec: Spec,
    pub time_col: usize,
    pub value_cols: Vec<usize>,
    pub group_cols: Vec<usize>,
    wal: Option<WalWriter>,
    mem_txn: AtomicU64,
    pending: Mutex<BTreeMap<u64, Pending>>,
    /// Signalled when pending commits are applied (a commit waits while a prepared transaction
    /// before it is held back, see `txn`).
    applied: std::sync::Condvar,
    state: RwLock<State>,
    dicts: RwLock<Vec<Dict>>,
    fold: Mutex<FoldState>,
    /// Lengths of the dictionaries as last written (`persist_dicts`).
    dicts_saved: Mutex<Vec<usize>>,
    /// This copy's claim on its directory (`owner_of`).
    generation: u64,
    /// Commits and new MANIFESTs since it was opened (`version`).
    changes: AtomicU64,
    fold_turn: std::sync::Condvar,
    /// One merge at a time (merges publish under `fold`).
    merging: Mutex<()>,
    /// Materialized views fed by this table's commits (matview.rs), and the gate commits hold
    /// (read) while they run, so a view is attached between commits (write).
    pub views: RwLock<Vec<Arc<matview::MatView>>>,
    pub view_gate: RwLock<()>,
    pub fold_rows: usize,
    /// Vortex files a large fold is written as, at once (see `fold_split`).
    pub fold_files: usize,
    /// The order folds write (`fold_order`): Time leaves the (group, time) sort to merges.
    pub fold_order: SortParts,
    /// Dedup keys as positions in `group_cols` (`Spec::dedup`), and the newest time of any row
    /// accepted so far: rows after it cannot be duplicates, so only late rows are looked up.
    dedup: Option<Vec<usize>>,
    dedup_max_t: std::sync::atomic::AtomicI64,
    pub max_tail_rows: usize,
    pub merge_small_rows: u64,
    pub merge_max_rows: u64,
    pub stats: Stats,
    /// Brush histograms of whole parts, by (part seq, filter and bin layout). Parts never change
    /// once written (new content gets a new seq), so entries never go stale; only parts new since
    /// the last brush and the tail are scanned (like the `.spdb` brush tile cache).
    pub brush_cache: Mutex<HashMap<(u64, [u64; 6]), Arc<Vec<(u64, f64)>>>>,
    /// The same for full tail chunks (they never change either), sparse: (cell, count, sum).
    /// Keyed by the chunk's address; holds the chunk, so the address is not reused, and keeps
    /// only the chunks of the last brush's tail. One filter and layout at a time.
    pub brush_tail: Mutex<BrushTail>,
    /// Sort permutations of the grid (`/viewport` past the first 100,000 rows), see `grid.rs`.
    pub grid: Mutex<grid::GridCache>,
    /// Declared skip indexes (column, kind), and those built, by (file name, column, kind).
    skip_cols: Vec<(usize, skip::Kind)>,
    skips: RwLock<HashMap<(String, usize, skip::Kind), Arc<skip::SkipCol>>>,
}

#[derive(Default)]
pub struct BrushTail {
    pub key: [u64; 6],
    pub chunks: HashMap<usize, (Arc<index::IndexCols>, Arc<Vec<(u32, u64, f64)>>)>,
}

#[derive(Default)]
pub struct Stats {
    pub folds: AtomicU64,
    pub merges: AtomicU64,
    pub rows_ingested: AtomicU64,
    pub busy_rejections: AtomicU64,
    /// Commits slowed down by backpressure, and the total delay (ms) they were given.
    pub delayed_commits: AtomicU64,
    pub delay_ms: AtomicU64,
    /// Recent fold throughput (rows/s, smoothed): estimates how long a full tail takes to drain.
    pub fold_rows_per_s: AtomicU64,
    /// Commits that queued for room in a full tail (instead of a 503), and their total wait (ms).
    pub queued_commits: AtomicU64,
    pub queue_ms: AtomicU64,
    /// Rows of commits queued for room now.
    pub queued_rows: AtomicU64,
    /// Commits slowed down because merges fell behind (unsorted rows over the limit).
    pub debt_delays: AtomicU64,
    /// Rows dropped by TTL or DELETE ... WHERE time < x.
    pub rows_dropped: AtomicU64,
    /// Rows a commit dropped as duplicates (`Spec::dedup`).
    pub duplicates_dropped: AtomicU64,
}

/// Read queries running now (SQL queries and table reads, not writes): background merges yield
/// to them (see `start_background`).
pub static QUERIES_RUNNING: std::sync::atomic::AtomicUsize = std::sync::atomic::AtomicUsize::new(0);

/// Counts one running read query in `QUERIES_RUNNING` while it lives.
pub struct QueryGuard(());
impl QueryGuard {
    pub fn new() -> Self {
        QUERIES_RUNNING.fetch_add(1, Ordering::Relaxed);
        QueryGuard(())
    }
}
impl Drop for QueryGuard {
    fn drop(&mut self) {
        QUERIES_RUNNING.fetch_sub(1, Ordering::Relaxed);
    }
}

/// The runtime and session used to write and read part files (fold, merge, adopt).
fn io() -> &'static (tokio::runtime::Runtime, SessionContext) {
    static IO: OnceLock<(tokio::runtime::Runtime, SessionContext)> = OnceLock::new();
    IO.get_or_init(|| {
        let rt = tokio::runtime::Builder::new_multi_thread()
            .worker_threads(4)
            .enable_all()
            .thread_name("speedydb-gtable-io")
            // only background work runs here (fold and merge writes, adopting files)
            .on_thread_start(background_priority)
            .build()
            .expect("gtable io runtime");
        let config = SessionConfig::new()
            .set_usize("datafusion.execution.soft_max_bytes_per_output_file", 1 << 40)
            .set_usize("datafusion.execution.minimum_parallel_output_files", 1)
            // Part files keep the order they are written in (sorted at fold and merge): no
            // round-robin shuffling of the input batches on the way to the writer.
            .with_round_robin_repartition(false)
            // Merge sorts reserve this much per partition for spilling (DataFusion's 10 MB
            // default would need 40 MB before the first spill).
            .set_usize("datafusion.execution.sort_spill_reservation_bytes", 2 << 20)
            .with_target_partitions(4);
        // Merges sort up to `merge_max_rows` rows: bounded memory, shared fairly between the
        // sorting partitions, spilling to disk past it.
        let mb = env_usize("SPEEDYDB_MERGE_MEMORY_MB", 1024);
        let env = datafusion::execution::runtime_env::RuntimeEnvBuilder::new()
            .with_memory_pool(budget::BudgetPool::new(mb << 20))
            .build_arc().expect("gtable io runtime env");
        let ctx = SessionContext::new_with_state(crate::sql::files::session_state(config, env));
        (rt, ctx)
    })
}

/// Session for re-sorting adopted parts (see `write_vortex_sorted`): one partition, a pool of up
/// to 4 GB (half the memory budget at most) drawn from the budget, room to merge spill files.
fn resort_ctx() -> &'static SessionContext {
    static C: OnceLock<SessionContext> = OnceLock::new();
    C.get_or_init(|| {
        let config = SessionConfig::new()
            .set_usize("datafusion.execution.soft_max_bytes_per_output_file", 1 << 40)
            .set_usize("datafusion.execution.minimum_parallel_output_files", 1)
            .with_round_robin_repartition(false)
            .set_usize("datafusion.execution.sort_spill_reservation_bytes", 256 << 20)
            .with_target_partitions(1);
        let pool = (budget::budget().cap() / 2).min(env_usize("SPEEDYDB_RESORT_MEMORY_MB", 4096) << 20);
        let env = datafusion::execution::runtime_env::RuntimeEnvBuilder::new().with_memory_pool(budget::BudgetPool::new(pool)).build_arc().expect("resort runtime env");
        SessionContext::new_with_state(crate::sql::files::session_state(config, env))
    })
}

fn env_usize(k: &str, d: usize) -> usize {
    std::env::var(k).ok().and_then(|v| v.parse().ok()).unwrap_or(d)
}

fn file_url(p: &Path) -> Result<ListingTableUrl, String> {
    let abs = std::path::absolute(p).map_err(|e| format!("{}: {e}", p.display()))?;
    ListingTableUrl::parse(abs.to_string_lossy().replace('\\', "/")).map_err(|e| e.to_string())
}

/// Parts folds, merges and rewrites write: SPB, or Vortex for a schema SPB does not store and
/// with SPEEDYDB_PART_FORMAT=vortex. Tables may hold both; reads take either, and a merge of old
/// Vortex parts writes SPB.
fn part_spb() -> bool {
    static ON: OnceLock<bool> = OnceLock::new();
    *ON.get_or_init(|| std::env::var("SPEEDYDB_PART_FORMAT").map_or(true, |v| !v.eq_ignore_ascii_case("vortex")))
}

pub(crate) fn is_spb(p: &Path) -> bool {
    p.extension().is_some_and(|x| x == crate::spb::file::EXT)
}

/// Parts of both formats: each read by its own provider, the scans unioned (filters are
/// applied again above: they are only used here to skip data).
#[derive(Debug)]
struct PartsUnion {
    schema: SchemaRef,
    parts: Vec<Arc<dyn datafusion::catalog::TableProvider>>,
}

#[async_trait::async_trait]
impl datafusion::catalog::TableProvider for PartsUnion {
    fn schema(&self) -> SchemaRef {
        self.schema.clone()
    }
    fn table_type(&self) -> datafusion::datasource::TableType {
        datafusion::datasource::TableType::Base
    }
    fn supports_filters_pushdown(&self, filters: &[&datafusion::prelude::Expr]) -> datafusion::common::Result<Vec<datafusion::logical_expr::TableProviderFilterPushDown>> {
        Ok(vec![datafusion::logical_expr::TableProviderFilterPushDown::Inexact; filters.len()])
    }
    async fn scan(&self, state: &dyn datafusion::catalog::Session, projection: Option<&[usize]>, filters: &[datafusion::prelude::Expr], limit: Option<usize>) -> datafusion::common::Result<Arc<dyn datafusion::physical_plan::ExecutionPlan>> {
        let mut plans = Vec::new();
        for p in &self.parts {
            plans.push(p.scan(state, projection, filters, limit).await?);
        }
        datafusion::physical_plan::union::UnionExec::try_new(plans)
    }
}

/// The SPB files of `files` as a table with `schema` (each file sorted by `order`, if given).
fn spb_table(files: &[PathBuf], schema: &SchemaRef, order: Option<Vec<datafusion::logical_expr::SortExpr>>) -> Result<Arc<dyn datafusion::catalog::TableProvider>, String> {
    let t = crate::spb::table::SpbTable::open_as(files, schema)?;
    Ok(match order {
        Some(order) => Arc::new(crate::spb::table::SpbSorted { table: t, order }),
        None => Arc::new(t),
    })
}

/// `files` (Vortex, SPB or both) as one table read with the table schema.
pub fn listing_table(ctx_state: &dyn datafusion::catalog::Session, files: &[PathBuf], schema: SchemaRef) -> Result<Arc<dyn datafusion::catalog::TableProvider>, String> {
    let (spb, vx): (Vec<PathBuf>, Vec<PathBuf>) = files.iter().cloned().partition(|f| is_spb(f));
    if spb.is_empty() {
        return Ok(Arc::new(vortex_listing(ctx_state, &vx, schema)?));
    }
    let s = spb_table(&spb, &schema, None)?;
    if vx.is_empty() {
        return Ok(s);
    }
    Ok(Arc::new(PartsUnion { parts: vec![Arc::new(vortex_listing(ctx_state, &vx, schema.clone())?), s], schema }))
}

/// A ListingTable over exactly these Vortex files, read with the table schema.
fn vortex_listing(ctx_state: &dyn datafusion::catalog::Session, files: &[PathBuf], schema: SchemaRef) -> Result<ListingTable, String> {
    let state = ctx_state.as_any().downcast_ref::<datafusion::execution::context::SessionState>().ok_or("unexpected session type")?;
    let format = crate::sql::files::vortex_reader().create(state, &HashMap::new()).map_err(|e| e.to_string())?;
    let urls = files.iter().map(|f| file_url(f)).collect::<Result<Vec<_>, _>>()?;
    let options = ListingOptions::new(format).with_file_extension(".vortex");
    let config = ListingTableConfig::new_with_multi_paths(urls).with_listing_options(options).with_schema(schema);
    // parts never change once written, so their statistics are cached across queries
    Ok(ListingTable::try_new(config).map_err(|e| e.to_string())?.with_cache(state.runtime_env().cache_manager.get_file_statistic_cache()))
}

/// The physical plan of the last merge's Vortex write (for tests and SPEEDYDB_MERGE_EXPLAIN).
pub(crate) static LAST_MERGE_PLAN: std::sync::Mutex<Option<HashMap<PathBuf, String>>> = std::sync::Mutex::new(None);

/// `listing_table` over files each sorted by `order`: every file its own ordered scan.
pub fn sorted_listing_table(ctx_state: &dyn datafusion::catalog::Session, files: &[PathBuf], schema: SchemaRef, order: Vec<datafusion::logical_expr::SortExpr>) -> Result<Arc<dyn datafusion::catalog::TableProvider>, String> {
    let (spb, vx): (Vec<PathBuf>, Vec<PathBuf>) = files.iter().cloned().partition(|f| is_spb(f));
    if spb.is_empty() {
        return Ok(Arc::new(sorted_vortex_listing(ctx_state, &vx, schema, order)?));
    }
    let s = spb_table(&spb, &schema, Some(order.clone()))?;
    if vx.is_empty() {
        return Ok(s);
    }
    Ok(Arc::new(PartsUnion { parts: vec![Arc::new(sorted_vortex_listing(ctx_state, &vx, schema.clone(), order)?), s], schema }))
}

fn sorted_vortex_listing(ctx_state: &dyn datafusion::catalog::Session, files: &[PathBuf], schema: SchemaRef, order: Vec<datafusion::logical_expr::SortExpr>) -> Result<ListingTable, String> {
    let state = ctx_state.as_any().downcast_ref::<datafusion::execution::context::SessionState>().ok_or("unexpected session type")?;
    let format = crate::sql::files::vortex_reader().create(state, &HashMap::new()).map_err(|e| e.to_string())?;
    let urls = files.iter().map(|f| file_url(f)).collect::<Result<Vec<_>, _>>()?;
    let options = ListingOptions::new(format).with_file_extension(".vortex").with_file_sort_order(vec![order]);
    let config = ListingTableConfig::new_with_multi_paths(urls).with_listing_options(options).with_schema(schema);
    Ok(ListingTable::try_new(config).map_err(|e| e.to_string())?.with_cache(state.runtime_env().cache_manager.get_file_statistic_cache()))
}

/// Files a fold of `rows` rows is written as (`SPEEDYDB_FOLD_FILES`, default 1: four measured no faster at 500M rows; at least 1M rows
/// per file).
fn fold_split(rows: usize, files: usize) -> usize {
    files.max(1).min(rows / 1_000_000).max(1)
}

/// `batches` cut into `k` runs of consecutive rows of about equal size (zero-copy slices).
fn split_batches(batches: &[RecordBatch], k: usize) -> Vec<Vec<RecordBatch>> {
    let rows: usize = batches.iter().map(|b| b.num_rows()).sum();
    let per = rows.div_ceil(k);
    let mut out: Vec<Vec<RecordBatch>> = vec![Vec::new()];
    let mut room = per;
    for b in batches {
        let mut at = 0;
        while at < b.num_rows() {
            if room == 0 {
                out.push(Vec::new());
                room = per;
            }
            let n = room.min(b.num_rows() - at);
            out.last_mut().unwrap().push(b.slice(at, n));
            at += n;
            room -= n;
        }
    }
    out
}

/// Marks a table directory whose unsorted parts hold their rows in the order of their index
/// (parts made before 30 December 2026 may not: see `reindex_unsorted`).
const IN_ORDER: &str = "ROWS_IN_ORDER";

/// A session like `ctx` with one partition: only then do rows leave a plan in the order they
/// were given (batches or a file). Several partitions are read side by side and shuffled.
fn in_order(ctx: &SessionContext) -> SessionContext {
    SessionContext::new_with_state(crate::sql::files::session_state(ctx.copied_config().with_target_partitions(1), ctx.runtime_env()))
}

/// Writes `df` as part file(s) into the directory `dir`: SPB when `part_spb` (and SPB stores
/// `schema`), else Vortex.
/// Removes a directory when dropped.
struct Scratch(PathBuf);

impl Drop for Scratch {
    fn drop(&mut self) {
        let _ = crate::storage::disk::remove_dir_all(&self.0);
    }
}

/// Rows `at` of `b`, holding no buffers of `b`: a scan's batches share the text buffers of a whole
/// block, and memory pools count every buffer a batch holds.
fn take_own(b: &RecordBatch, at: &datafusion::arrow::array::UInt32Array) -> Result<RecordBatch, String> {
    use datafusion::arrow::array::{Array, ArrayRef, AsArray};
    use datafusion::arrow::datatypes::DataType;
    let cols = b
        .columns()
        .iter()
        .map(|c| {
            let c = datafusion::arrow::compute::take(c.as_ref(), at, None).map_err(|e| e.to_string())?;
            Ok(match c.data_type() {
                DataType::Utf8View => Arc::new(c.as_string_view().gc()) as ArrayRef,
                DataType::BinaryView => Arc::new(c.as_binary_view().gc()),
                _ => c,
            })
        })
        .collect::<Result<Vec<_>, String>>()?;
    RecordBatch::try_new(b.schema(), cols).map_err(|e| e.to_string())
}

/// A sorted run in memory, read as the one ordered stream it is (a MemTable is split between
/// partitions, which loses its order).
#[derive(Debug)]
struct MemRun(SchemaRef, Vec<RecordBatch>);

impl datafusion::physical_plan::streaming::PartitionStream for MemRun {
    fn schema(&self) -> &SchemaRef {
        &self.0
    }

    fn execute(&self, _: Arc<datafusion::execution::TaskContext>) -> datafusion::execution::SendableRecordBatchStream {
        let batches = self.1.clone();
        Box::pin(datafusion::physical_plan::stream::RecordBatchStreamAdapter::new(self.0.clone(), futures::stream::iter(batches.into_iter().map(Ok))))
    }
}

/// Sorted runs of a file's rows.
struct Runs {
    /// kept in memory, with their share of the memory budget
    mem: Vec<Vec<RecordBatch>>,
    _held: Vec<budget::Reservation>,
    files: Vec<PathBuf>,
}

/// Reads `file` in order and sorts it `cap` bytes at a time. Runs stay in memory while they take at
/// most `keep` bytes and the budget has room; others are written as part files under `dir`.
///
/// DataFusion's own sort needs one batch of every 8,192-row run in memory at once to write or merge
/// them. For wide rows that is about its whole input a second time, so it ran out of memory however
/// the memory was divided (4M ClickBench rows of 22 columns, 1 GB). Here a sort needs its `cap`
/// bytes twice, and the merge after it one batch per run.
async fn sorted_runs(ctx: &SessionContext, file: &Path, schema: &SchemaRef, time: &str, keys: &[String], cap: usize, keep: &mut usize, dir: &Path) -> Result<Runs, String> {
    use datafusion::arrow::array::UInt32Array;
    use datafusion::arrow::compute::{concat_batches, lexsort_to_indices, SortColumn, SortOptions};
    use futures::StreamExt;
    let ctx = in_order(ctx);
    // (an order must be declared for a file to be read as it lies)
    let lt = sorted_listing_table(&ctx.state(), &[file.to_path_buf()], schema.clone(), vec![datafusion::prelude::ident(time).sort(true, true)])?;
    let mut stream = ctx.read_table(lt).map_err(|e| e.to_string())?.execute_stream().await.map_err(|e| e.to_string())?;
    let mut runs = Runs { mem: Vec::new(), _held: Vec::new(), files: Vec::new() };
    let (mut chunk, mut bytes, mut end) = (Vec::new(), 0usize, false);
    // (a batch can be a whole block: it is taken in pieces)
    let mut ahead: std::collections::VecDeque<RecordBatch> = Default::default();
    while !end {
        if let Some(b) = ahead.pop_front() {
            let b = take_own(&b, &UInt32Array::from_iter_values(0..b.num_rows() as u32))?;
            bytes += b.get_array_memory_size();
            chunk.push(b);
        } else {
            match stream.next().await {
            Some(b) => {
                let b = b.map_err(|e| e.to_string())?;
                let b = if b.schema().fields() == schema.fields() { b } else { RecordBatch::try_new(schema.clone(), b.columns().to_vec()).map_err(|e| e.to_string())? };
                ahead.extend((0..b.num_rows()).step_by(8192).map(|i| b.slice(i, 8192.min(b.num_rows() - i))));
                continue;
            }
            None => end = true,
            }
        }
        if chunk.is_empty() || (!end && bytes < cap) {
            continue;
        }
        let sorted = tokio::task::block_in_place(|| -> Result<Vec<RecordBatch>, String> {
            let one = concat_batches(schema, &chunk).map_err(|e| e.to_string())?;
            chunk.clear();
            let by = keys
                .iter()
                .map(|k| Ok(SortColumn { values: one.column(schema.index_of(k).map_err(|e| e.to_string())?).clone(), options: Some(SortOptions { descending: false, nulls_first: true }) }))
                .collect::<Result<Vec<_>, String>>()?;
            let at = lexsort_to_indices(&by, None).map_err(|e| e.to_string())?;
            (0..at.len()).step_by(8192).map(|i| take_own(&one, &at.slice(i, 8192.min(at.len() - i)))).collect()
        })?;
        let size: usize = sorted.iter().map(|b| b.get_array_memory_size()).sum();
        match budget::budget().try_reserve(size).filter(|_| size <= *keep) {
            Some(r) => {
                *keep -= size;
                runs._held.push(r);
                runs.mem.push(sorted);
            }
            None => {
                let to = dir.join(format!("{}-{:05}", file.file_stem().unwrap_or_default().to_string_lossy(), runs.files.len()));
                std::fs::create_dir_all(&to).map_err(|e| e.to_string())?;
                let df = ctx.read_batches(sorted).map_err(|e| e.to_string())?;
                copy_to_parts(&ctx, df, &to, schema, true).await?;
                let mut f: Vec<PathBuf> = std::fs::read_dir(&to).map_err(|e| e.to_string())?.flatten().map(|e| e.path()).filter(|p| is_part_file(p)).collect();
                f.sort();
                runs.files.extend(f);
            }
        }
        bytes = 0;
    }
    Ok(runs)
}

async fn copy_to_parts(ctx: &SessionContext, df: datafusion::dataframe::DataFrame, dir: &Path, schema: &SchemaRef, paced: bool) -> Result<(), String> {
    if !part_spb() || crate::spb::file::supports(schema).is_err() {
        return copy_to_vortex(ctx, df, dir).await;
    }
    let phys = ctx.state().create_physical_plan(df.logical_plan()).await.map_err(|e| e.to_string())?;
    write_spb_plan(ctx, phys, dir, schema, paced).await
}

/// Runs `phys` (one stream, in its order) into SPB files `part_<n>.spb` in `dir`, with the table
/// schema; a file is closed past SPEEDYDB_PART_SPB_MB (default 512) of encoded blocks, as a
/// writer holds a file's blocks until it ends. `paced`: at the merges' write limit. Files are not synced here (`publish_files` is).
async fn write_spb_plan(ctx: &SessionContext, phys: Arc<dyn datafusion::physical_plan::ExecutionPlan>, dir: &Path, schema: &SchemaRef, paced: bool) -> Result<(), String> {
    use futures::StreamExt;
    static CAP: OnceLock<u64> = OnceLock::new();
    let cap = *CAP.get_or_init(|| (env_usize("SPEEDYDB_PART_SPB_MB", 512) as u64).max(1) << 20);
    let mut stream = datafusion::physical_plan::execute_stream(phys, ctx.task_ctx()).map_err(|e| e.to_string())?;
    let mut w: Option<crate::spb::file::Writer> = None;
    let mut n = 0usize;
    while let Some(b) = stream.next().await {
        let b = b.map_err(|e| e.to_string())?;
        if b.num_rows() == 0 {
            continue;
        }
        // the table schema (plans may differ in nullability or metadata)
        let b = if b.schema().fields() == schema.fields() { b } else { RecordBatch::try_new(schema.clone(), b.columns().to_vec()).map_err(|e| e.to_string())? };
        if w.is_none() {
            w = Some(crate::spb::file::Writer::create(&dir.join(format!("part_{n:05}.{}", crate::spb::file::EXT)), schema.clone())?);
            n += 1;
            if paced {
                w.as_mut().unwrap().set_paced();
            }
        }
        let cur = w.as_mut().unwrap();
        tokio::task::block_in_place(|| cur.write(&b))?;
        if cur.bytes() >= cap {
            let done = w.take().unwrap();
            tokio::task::block_in_place(|| done.finish_with(false))?;
        }
    }
    if let Some(done) = w {
        tokio::task::block_in_place(|| done.finish_with(false))?;
    }
    Ok(())
}

/// Writes `df` as Vortex file(s) into the directory `dir`.
async fn copy_to_vortex(ctx: &SessionContext, df: datafusion::dataframe::DataFrame, dir: &Path) -> Result<(), String> {
    let mut url = std::path::absolute(dir).map_err(|e| e.to_string())?.to_string_lossy().replace('\\', "/");
    url.push('/');
    let plan = LogicalPlanBuilder::copy_to(df.logical_plan().clone(), url, format_as_file_type(Arc::new(VortexFormatFactory::new())), HashMap::new(), vec![])
        .and_then(|b| b.build())
        .map_err(|e| e.to_string())?;
    let phys = ctx.state().create_physical_plan(&plan).await.map_err(|e| e.to_string())?;
    datafusion::physical_plan::collect(phys, ctx.task_ctx()).await.map_err(|e| e.to_string())?;
    Ok(())
}

fn is_part_file(p: &Path) -> bool {
    p.extension().is_some_and(|x| x == "vortex") || is_spb(p)
}

pub(crate) fn file_name(p: &Path) -> String {
    p.file_name().map(|s| s.to_string_lossy().to_string()).unwrap_or_default()
}

/// Which open copy of each table directory owns it: a table opened again (a DROP and CREATE, a
/// reopen) while the old copy's background fold or merge still runs must not have its MANIFEST
/// overwritten by that old copy. `open` takes a new generation; `write_manifest` writes only for
/// the current one, under the same lock.
fn owner_of(dir: &Path) -> Arc<Mutex<u64>> {
    static OWNERS: OnceLock<Mutex<HashMap<PathBuf, Arc<Mutex<u64>>>>> = OnceLock::new();
    let key = std::path::absolute(dir).unwrap_or_else(|_| dir.to_path_buf());
    OWNERS.get_or_init(Default::default).lock().unwrap().entry(key).or_default().clone()
}

static GENERATIONS: AtomicU64 = AtomicU64::new(1);

pub fn write_atomic_pub(path: &Path, bytes: &[u8]) -> Result<(), String> {
    write_atomic(path, bytes)
}

pub(crate) fn write_atomic(path: &Path, bytes: &[u8]) -> Result<(), String> {
    let tmp = path.with_extension("tmp");
    {
        let mut f = std::fs::File::create(&tmp).map_err(|e| format!("{}: {e}", tmp.display()))?;
        std::io::Write::write_all(&mut f, bytes).map_err(|e| e.to_string())?;
        crate::storage::disk::written(&tmp);
        f.sync_all().map_err(|e| e.to_string())?;
        crate::storage::disk::synced(&tmp);
    }
    crate::storage::disk::rename(&tmp, path).map_err(|e| format!("{}: {e}", path.display()))?;
    if let Some(d) = path.parent() {
        crate::format::fsync_dir(d).map_err(|e| e.to_string())?;
    }
    Ok(())
}

/// WAL record compression (SPEEDYDB_WAL_COMPRESSION: lz4, the default; zstd; off). Arrow IPC
/// buffer compression: readers decompress whatever a record says, so WALs written either way
/// replay. Uncompressed, the WAL wrote and fsynced about raw Arrow size (~100 MB/s at 3M rows/s).
fn wal_compression() -> Option<datafusion::arrow::ipc::CompressionType> {
    use datafusion::arrow::ipc::CompressionType;
    static C: OnceLock<Option<CompressionType>> = OnceLock::new();
    *C.get_or_init(|| match std::env::var("SPEEDYDB_WAL_COMPRESSION").as_deref() {
        Ok("off") | Ok("none") | Ok("0") => None,
        Ok("zstd") => Some(CompressionType::ZSTD),
        _ => Some(CompressionType::LZ4_FRAME),
    })
}

/// A batch as an Arrow IPC stream for the WAL (compressed, see `wal_compression`).
pub fn ipc_encode(b: &RecordBatch) -> Result<Vec<u8>, String> {
    let mut out = Vec::new();
    {
        let opts = datafusion::arrow::ipc::writer::IpcWriteOptions::default().try_with_compression(wal_compression()).map_err(|e| e.to_string())?;
        let mut w = StreamWriter::try_new_with_options(&mut out, b.schema_ref(), opts).map_err(|e| e.to_string())?;
        w.write(b).map_err(|e| e.to_string())?;
        w.finish().map_err(|e| e.to_string())?;
    }
    Ok(out)
}

pub fn ipc_decode(bytes: &[u8]) -> Result<(SchemaRef, Vec<RecordBatch>), String> {
    let r = StreamReader::try_new(std::io::Cursor::new(bytes), None).map_err(|e| format!("Arrow IPC: {e}"))?;
    let schema = r.schema();
    let batches = r.collect::<Result<Vec<_>, _>>().map_err(|e| format!("Arrow IPC: {e}"))?;
    Ok((schema, batches))
}

const WAL_BATCH_MAGIC: &[u8; 8] = b"SPDBWB01";
const IPC_EOS: [u8; 8] = [0xFF, 0xFF, 0xFF, 0xFF, 0, 0, 0, 0];

fn strip_ipc_eos(mut bytes: Vec<u8>) -> Vec<u8> {
    if bytes.ends_with(&IPC_EOS) {
        bytes.truncate(bytes.len() - IPC_EOS.len());
    }
    bytes
}

fn schema_id(schema_msg: &[u8]) -> u64 {
    let d = ring::digest::digest(&ring::digest::SHA256, schema_msg);
    u64::from_le_bytes(d.as_ref()[..8].try_into().unwrap())
}

fn schema_bytes(s: &SchemaRef) -> Result<Vec<u8>, String> {
    let mut out = Vec::new();
    let mut w = StreamWriter::try_new(&mut out, s).map_err(|e| e.to_string())?;
    w.finish().map_err(|e| e.to_string())?;
    drop(w);
    Ok(out)
}

/// Encodes one batch into a single WAL record buffer with the `RAW_HEADER_LEN` framing slot
/// (and optional `txn::MAGIC` header) reserved up front, omitting the repeated schema message.
fn wal_encode_record(schema_id: u64, b: &RecordBatch, txn_g: Option<u64>) -> Result<Vec<u8>, String> {
    use datafusion::arrow::ipc::writer::{DictionaryTracker, IpcDataGenerator, IpcWriteContext, IpcWriteOptions, write_message};
    let opts = IpcWriteOptions::default().try_with_compression(wal_compression()).map_err(|e| e.to_string())?;
    let data_gen = IpcDataGenerator::default();
    let mut dt = DictionaryTracker::new(false);
    let mut ctx = IpcWriteContext::default();
    let (dicts, batch_msg) = data_gen.encode(b, &mut dt, &opts, &mut ctx).map_err(|e| e.to_string())?;
    let est = crate::storage::wal::RAW_HEADER_LEN + txn_g.map_or(0, |_| 16) + 16 + batch_msg.ipc_message.len() + batch_msg.arrow_data.len() + 16;
    let mut out = Vec::with_capacity(est);
    out.resize(crate::storage::wal::RAW_HEADER_LEN, 0);
    if let Some(g) = txn_g {
        txn::write_header(&mut out, g);
    }
    out.extend_from_slice(WAL_BATCH_MAGIC);
    out.extend_from_slice(&schema_id.to_le_bytes());
    for d in dicts {
        write_message(&mut out, d, &opts).map_err(|e| e.to_string())?;
    }
    write_message(&mut out, batch_msg, &opts).map_err(|e| e.to_string())?;
    Ok(out)
}

/// Decodes a WAL record: batch-only `SPDBWB01` records are joined with their schema message
/// (current or saved `schema-<id>.arrow` from before `ALTER TABLE ADD COLUMN`); legacy full
/// Arrow IPC streams fall back to `ipc_decode`.
fn wal_decode_record(bytes: &[u8], dir: &Path, cur_id: u64, cur_msg: &[u8], old_schemas: &mut HashMap<u64, Vec<u8>>) -> Result<(SchemaRef, Vec<RecordBatch>), String> {
    use std::io::Read;
    if bytes.len() >= 16 && &bytes[..8] == WAL_BATCH_MAGIC {
        let id = u64::from_le_bytes(bytes[8..16].try_into().unwrap());
        let msg: &[u8] = if id == cur_id {
            cur_msg
        } else {
            if !old_schemas.contains_key(&id) {
                let p = dir.join(format!("schema-{id:016x}.arrow"));
                let raw = std::fs::read(&p).map_err(|e| format!("{}: {e}", p.display()))?;
                old_schemas.insert(id, strip_ipc_eos(raw));
            }
            old_schemas.get(&id).unwrap()
        };
        let chained = std::io::Cursor::new(msg).chain(std::io::Cursor::new(&bytes[16..])).chain(std::io::Cursor::new(&IPC_EOS[..]));
        let r = StreamReader::try_new(chained, None).map_err(|e| format!("Arrow IPC: {e}"))?;
        let schema = r.schema();
        let batches = r.collect::<Result<Vec<_>, _>>().map_err(|e| format!("Arrow IPC: {e}"))?;
        return Ok((schema, batches));
    }
    ipc_decode(bytes)
}

/// i64 view of a time column (Timestamp: its raw unit; Date32: days; integers as they are).
pub(crate) fn time_values(a: &ArrayRef) -> Result<Vec<i64>, String> {
    let a64: ArrayRef = match a.data_type() {
        DataType::Date32 => cast(&cast(a, &DataType::Int32).map_err(|e| e.to_string())?, &DataType::Int64).map_err(|e| e.to_string())?,
        DataType::Int64 => a.clone(),
        DataType::Timestamp(..) | DataType::Date64 | DataType::Int8 | DataType::Int16 | DataType::Int32 | DataType::UInt8 | DataType::UInt16 | DataType::UInt32 | DataType::UInt64 => {
            cast(a, &DataType::Int64).map_err(|e| e.to_string())?
        }
        t => return Err(format!("time column must be an integer, date or timestamp, not {t}")),
    };
    if a64.null_count() > 0 {
        return Err("time column must not be NULL".into());
    }
    Ok(a64.as_primitive::<datafusion::arrow::datatypes::Int64Type>().values().to_vec())
}

fn value_values(a: &ArrayRef) -> Result<Vec<f64>, String> {
    if !a.data_type().is_numeric() {
        return Err(format!("value column must be numeric, not {}", a.data_type()));
    }
    let f = cast(a, &DataType::Float64).map_err(|e| e.to_string())?;
    let p = f.as_primitive::<datafusion::arrow::datatypes::Float64Type>();
    Ok((0..p.len()).map(|i| if p.is_null(i) { f64::NAN } else { p.value(i) }).collect())
}

fn memchr_count(b: &[u8]) -> usize {
    b.iter().filter(|&&c| c == b'\n').count()
}

/// Group keys of one batch as local ids (into the returned distinct keys), with no shared state:
/// the table dictionary is then consulted once per distinct key, not once per row.
fn local_group_keys(a: &ArrayRef) -> Result<(Vec<u32>, Vec<Key>), String> {
    use sql::FxMap;
    let n = a.len();
    let dt = a.data_type();
    let mut keys: Vec<Key> = Vec::new();
    let mut null_id: Option<u32> = None;
    let mut null = |keys: &mut Vec<Key>| -> u32 {
        *null_id.get_or_insert_with(|| {
            keys.push(Key::Null);
            (keys.len() - 1) as u32
        })
    };
    if dt.is_integer() || matches!(dt, DataType::Boolean | DataType::Date32 | DataType::Date64 | DataType::Timestamp(..)) {
        let x = if matches!(dt, DataType::Date32) { cast(&cast(a, &DataType::Int32).map_err(|e| e.to_string())?, &DataType::Int64) } else { cast(a, &DataType::Int64) }
            .map_err(|e| e.to_string())?;
        let p = x.as_primitive::<datafusion::arrow::datatypes::Int64Type>();
        let mut m: FxMap<i64, u32> = FxMap::default();
        let mut last: Option<(i64, u32)> = None;
        let mut out = Vec::with_capacity(n);
        for i in 0..n {
            if p.is_null(i) {
                out.push(null(&mut keys));
                continue;
            }
            let v = p.value(i);
            let id = match last {
                Some((k, id)) if k == v => id,
                _ => {
                    let id = *m.entry(v).or_insert_with(|| {
                        keys.push(Key::I(v));
                        (keys.len() - 1) as u32
                    });
                    last = Some((v, id));
                    id
                }
            };
            out.push(id);
        }
        return Ok((out, keys));
    }
    let s = cast(a, &DataType::Utf8).map_err(|e| format!("group column of type {dt}: {e}"))?;
    let s = s.as_string::<i32>();
    let mut m: FxMap<&str, u32> = FxMap::default();
    let mut out = Vec::with_capacity(n);
    for i in 0..n {
        if s.is_null(i) {
            out.push(null(&mut keys));
            continue;
        }
        let v = s.value(i);
        let id = *m.entry(v).or_insert_with(|| {
            keys.push(Key::S(v.to_string()));
            (keys.len() - 1) as u32
        });
        out.push(id);
    }
    Ok((out, keys))
}

fn rechunk(cols: IndexCols, nv: usize, ng: usize) -> Vec<Arc<IndexCols>> {
    let n = cols.len();
    if n <= index::GRANULE {
        return if n == 0 { Vec::new() } else { vec![Arc::new(cols)] };
    }
    let mut out = Vec::new();
    let mut a = 0;
    while a < n {
        let b = (a + index::GRANULE).min(n);
        out.push(Arc::new(cols.slice(a, b)));
        a = b;
    }
    let _ = (nv, ng);
    out
}

/// How parts are ordered when they are written (`SPEEDYDB_SORT_PARTS`): `group` (default) by
/// the first group column, then time; `time`; `off` (arrival order). Rows of one key and
/// close times sit together: the index blocks compress far better, granules hold one or a few
/// groups (so per-group totals answer them), and Vortex compresses the other columns better.
#[derive(Clone, Copy, PartialEq, Debug)]
pub enum SortParts {
    Off,
    Time,
    Group,
}

/// Names of the indexes made for imported files (see `reindex_adopted`).
const ADOPTED: &str = "adopted-";

pub fn sort_parts_mode() -> SortParts {
    static M: OnceLock<SortParts> = OnceLock::new();
    *M.get_or_init(|| match std::env::var("SPEEDYDB_SORT_PARTS").as_deref() {
        Ok("off") | Ok("0") => SortParts::Off,
        Ok("time") => SortParts::Time,
        _ => SortParts::Group,
    })
}

/// The order folds write parts in when parts are kept in (group, time) order
/// (SPEEDYDB_FOLD_ORDER): `time` (the default) keeps the rows' arrival order, sorting only when
/// they arrived out of time order, and leaves the (group, time) sort to background merges, like
/// QuestDB's appends; `group` sorts at fold (before R3). Sorting at fold was most of a fold
/// (8.5M rows: 0.7 s ordering + 1.1 s copying through the permutation, 1.5 s writing).
pub fn fold_order() -> SortParts {
    static M: OnceLock<SortParts> = OnceLock::new();
    *M.get_or_init(|| match (sort_parts_mode(), std::env::var("SPEEDYDB_FOLD_ORDER").as_deref()) {
        (SortParts::Group, Ok("group")) => SortParts::Group,
        (SortParts::Group, _) => SortParts::Time,
        (m, _) => m,
    })
}

/// Whether rows in arrival order are close enough to time order for a fresh part: the time ranges
/// of its 4096-row blocks add up to at most SPEEDYDB_FOLD_TIME_SPREAD (default 4) times the
/// part's whole range, so a time slice still reads few granules and sub-zones (256 rows).
fn time_spread_ok(t: &[i64]) -> bool {
    static K: OnceLock<f64> = OnceLock::new();
    let k = *K.get_or_init(|| std::env::var("SPEEDYDB_FOLD_TIME_SPREAD").ok().and_then(|v| v.parse().ok()).unwrap_or(4.0));
    if t.windows(2).all(|w| w[0] <= w[1]) {
        return true;
    }
    let (lo, hi) = t.iter().fold((i64::MAX, i64::MIN), |(a, b), &x| (a.min(x), b.max(x)));
    let whole = (hi as i128 - lo as i128).max(1) as f64;
    let sum: f64 = t.chunks(4096).map(|c| {
        let (a, b) = c.iter().fold((i64::MAX, i64::MIN), |(a, b), &x| (a.min(x), b.max(x)));
        (b as i128 - a as i128) as f64
    }).sum();
    sum <= k * whole
}

/// How long a time-ordered fold's part waits for neighbours before a merge sorts it
/// (SPEEDYDB_MERGE_SETTLE_MS, default 3000): under steady ingest several folds' parts are
/// sorted together, written once; a lone one is sorted after this wait.
fn merge_settle() -> Duration {
    static D: OnceLock<Duration> = OnceLock::new();
    *D.get_or_init(|| Duration::from_millis(env_usize("SPEEDYDB_MERGE_SETTLE_MS", 3000) as u64))
}

/// Threads for sorting parts at fold and merge: a pool of their own (a third of the cores,
/// 2 to 8), so queries on the global pool do not queue behind a fold's tasks.
fn sort_pool() -> &'static rayon::ThreadPool {
    static P: OnceLock<rayon::ThreadPool> = OnceLock::new();
    P.get_or_init(|| {
        let n = (std::thread::available_parallelism().map_or(8, |n| n.get()) / 3).clamp(2, 8);
        rayon::ThreadPoolBuilder::new().num_threads(n).thread_name(|i| format!("speedydb-sort-{i}")).start_handler(|_| background_priority()).build().expect("sort pool")
    })
}

/// Threads for sorting at fold, apart from merges: a fold makes room in the tail that commits
/// wait for, so it must not queue behind a long merge's tasks on `sort_pool` (seen on a
/// 16-thread PC: a 25,000-row fold waited over 2 s behind other tables' merges and the
/// queued commit was refused). A quarter of the cores, 2 to 4.
fn fold_pool() -> &'static rayon::ThreadPool {
    static P: OnceLock<rayon::ThreadPool> = OnceLock::new();
    P.get_or_init(|| {
        let n = (std::thread::available_parallelism().map_or(8, |n| n.get()) / 4).clamp(2, 4);
        rayon::ThreadPoolBuilder::new().num_threads(n).thread_name(|i| format!("speedydb-fold-{i}")).start_handler(|_| background_priority()).build().expect("fold pool")
    })
}

/// Fold workers: a quarter of the cores, 1 to 4 (see `start_background`).
fn fold_workers() -> usize {
    std::env::var("SPEEDYDB_FOLD_WORKERS")
        .ok()
        .and_then(|v| v.parse::<usize>().ok())
        .unwrap_or_else(|| (std::thread::available_parallelism().map_or(4, |n| n.get()) / 4).clamp(1, 4))
        .max(1)
}

/// Lowers the calling thread's CPU priority (SPEEDYDB_BG_NICE, default 10, 0 = off): nice on
/// Linux, below-normal thread priority on Windows. Folds, merges and their writers yield to
/// queries when cores are busy.
pub(crate) fn background_priority() {
    #[cfg(windows)]
    {
        #[link(name = "kernel32")]
        unsafe extern "system" {
            fn GetCurrentThread() -> *mut std::ffi::c_void;
            fn SetThreadPriority(thread: *mut std::ffi::c_void, priority: i32) -> i32;
        }
        const THREAD_PRIORITY_BELOW_NORMAL: i32 = -1;
        if env_usize("SPEEDYDB_BG_NICE", 10) > 0 {
            // SAFETY: the pseudo-handle of the current thread, always valid for it.
            unsafe {
                SetThreadPriority(GetCurrentThread(), THREAD_PRIORITY_BELOW_NORMAL);
            }
        }
    }
    #[cfg(target_os = "linux")]
    {
        let nice = env_usize("SPEEDYDB_BG_NICE", 10) as i32;
        if nice > 0 {
            // SAFETY: plain syscalls on the current thread's id.
            unsafe {
                let tid = libc::syscall(libc::SYS_gettid) as libc::id_t;
                libc::setpriority(libc::PRIO_PROCESS, tid, nice);
            }
        }
    }
}

/// The permutation that orders `idx` by (group rank, time) in Group mode (rank: the position of
/// the group's key in sorted key order, `rank[gid]`, so parts are ordered the way the Vortex
/// columns sort: NULL first, numbers by value, strings by bytes), by time in Time mode. None
/// when already in order.
fn sort_perm(idx: &IndexCols, mode: SortParts, rank: &[u32]) -> Option<Vec<u32>> {
    use rayon::prelude::*;
    let n = idx.len();
    let g: Option<Vec<u32>> = match mode {
        SortParts::Off => return None,
        SortParts::Group => idx.g.first().map(|g| g.par_iter().map(|&x| rank.get(x as usize).copied().unwrap_or(x)).collect()),
        SortParts::Time => None,
    };
    let g = g.as_deref();
    let t = &idx.t;
    let sorted = match g {
        Some(g) => (1..n).all(|i| (g[i - 1], t[i - 1]) <= (g[i], t[i])),
        None => t.windows(2).all(|w| w[0] <= w[1]),
    };
    if sorted {
        return None;
    }
    let Some(g) = g else {
        let mut perm: Vec<u32> = (0..n as u32).collect();
        perm.par_sort_by_key(|&i| (t[i as usize], i));
        return Some(perm);
    };
    let ng = g.iter().copied().max().map_or(0, |m| m as usize + 1);
    let mut start = vec![0usize; ng + 1];
    for &x in g {
        start[x as usize + 1] += 1;
    }
    for k in 0..ng {
        start[k + 1] += start[k];
    }
    // (time, row) pairs scattered into their group's run, then each run sorted on its own:
    // contiguous, no random lookups of the time column while sorting.
    let mut at = start.clone();
    let mut pairs = vec![(0i64, 0u32); n];
    for (i, &x) in g.iter().enumerate() {
        pairs[at[x as usize]] = (t[i], i as u32);
        at[x as usize] += 1;
    }
    let mut runs: Vec<&mut [(i64, u32)]> = Vec::with_capacity(ng);
    let mut rest: &mut [(i64, u32)] = &mut pairs;
    for k in 0..ng {
        let (a, b) = std::mem::take(&mut rest).split_at_mut(start[k + 1] - start[k]);
        runs.push(a);
        rest = b;
    }
    runs.into_par_iter().for_each(|r| {
        if r.windows(2).any(|w| w[0] > w[1]) {
            r.sort_unstable();
        }
    });
    let perm: Vec<u32> = pairs.par_iter().map(|p| p.1).collect();
    Some(perm)
}

/// `rank[gid]`: each key's position in sorted key order (see `sort_perm`).
pub(super) fn key_ranks(keys: &[Key]) -> Vec<u32> {
    use rayon::prelude::*;
    let mut order: Vec<u32> = (0..keys.len() as u32).collect();
    let cmp = |a: &Key, b: &Key| match (a, b) {
        (Key::Null, Key::Null) => std::cmp::Ordering::Equal,
        (Key::Null, _) => std::cmp::Ordering::Less,
        (_, Key::Null) => std::cmp::Ordering::Greater,
        (Key::I(x), Key::I(y)) => x.cmp(y),
        (Key::S(x), Key::S(y)) => x.as_bytes().cmp(y.as_bytes()),
        (Key::I(_), Key::S(_)) => std::cmp::Ordering::Less,
        (Key::S(_), Key::I(_)) => std::cmp::Ordering::Greater,
    };
    order.par_sort_unstable_by(|&a, &b| cmp(&keys[a as usize], &keys[b as usize]));
    let mut rank = vec![0u32; keys.len()];
    for (r, &g) in order.iter().enumerate() {
        rank[g as usize] = r as u32;
    }
    rank
}

fn permute_idx(idx: &IndexCols, perm: &[u32]) -> IndexCols {
    use rayon::prelude::*;
    fn take<T: Copy + Send + Sync>(c: &[T], perm: &[u32]) -> Vec<T> {
        perm.par_iter().map(|&i| c[i as usize]).collect()
    }
    IndexCols {
        t: take(&idx.t, perm),
        v: idx.v.iter().map(|c| take(c, perm)).collect(),
        g: idx.g.iter().map(|c| take(c, perm)).collect(),
        totals: Default::default(),
        t_bounds: Default::default(),
    }
}

/// The rows of `batches` (in order, as one sequence) in the order `perm`, in batches of at most
/// 1M rows. One column at a time: concatenated into one array, then gathered with `take` in
/// parallel chunks (sequential reads of one array instead of random reads across hundreds of
/// small batches), so only one extra column copy exists at a time. A column too large for one
/// array (string offsets past 2 GB) is gathered across the batches instead.
fn permute_batches(batches: &[RecordBatch], perm: &[u32]) -> Result<Vec<RecordBatch>, String> {
    use datafusion::arrow::array::UInt32Array;
    use datafusion::arrow::compute::{concat, interleave, take};
    use rayon::prelude::*;
    let Some(first) = batches.first() else { return Ok(Vec::new()) };
    let schema = first.schema();
    let chunks: Vec<&[u32]> = perm.chunks(1 << 20).collect();
    let mut out: Vec<Vec<ArrayRef>> = vec![Vec::with_capacity(schema.fields().len()); chunks.len()];
    for c in 0..schema.fields().len() {
        let arrs: Vec<&dyn Array> = batches.iter().map(|b| b.column(c).as_ref()).collect();
        let cols: Vec<ArrayRef> = match concat(&arrs) {
            Ok(whole) => chunks
                .par_iter()
                .map(|ch| take(whole.as_ref(), &UInt32Array::from(ch.to_vec()), None).map_err(|e| e.to_string()))
                .collect::<Result<_, _>>()?,
            Err(_) => {
                let mut starts = Vec::with_capacity(batches.len());
                let mut acc = 0usize;
                for b in batches {
                    starts.push(acc);
                    acc += b.num_rows();
                }
                chunks
                    .par_iter()
                    .map(|ch| {
                        let ix: Vec<(usize, usize)> = ch
                            .iter()
                            .map(|&r| {
                                let r = r as usize;
                                let bi = starts.partition_point(|&s| s <= r) - 1;
                                (bi, r - starts[bi])
                            })
                            .collect();
                        interleave(&arrs, &ix).map_err(|e| e.to_string())
                    })
                    .collect::<Result<_, _>>()?
            }
        };
        for (k, col) in cols.into_iter().enumerate() {
            out[k].push(col);
        }
    }
    out.into_iter().map(|cols| RecordBatch::try_new(schema.clone(), cols).map_err(|e| e.to_string())).collect()
}

/// The tail's index chunks from row `skip` on (a chunk cut at `skip` is sliced).
fn idx_rows_from(chunks: &[Arc<IndexCols>], mut skip: usize) -> Vec<Arc<IndexCols>> {
    let mut out = Vec::with_capacity(chunks.len());
    for c in chunks {
        if skip >= c.len() {
            skip -= c.len();
        } else if skip > 0 {
            out.push(Arc::new(c.slice(skip, c.len())));
            skip = 0;
        } else {
            out.push(c.clone());
        }
    }
    out
}

fn concat_idx(chunks: &[Arc<IndexCols>], nv: usize, ng: usize) -> IndexCols {
    let mut all = IndexCols::new(nv, ng);
    for c in chunks {
        all.extend(c);
    }
    all
}

/// Adds `fields` (NULL in the rows there are) to the table at `dir`, which nothing has open. The
/// one file replaced is the commit point: parts and logged rows without the columns read as NULL.
pub fn add_columns(dir: &Path, fields: &[datafusion::arrow::datatypes::Field]) -> Result<(), String> {
    let old_bytes = std::fs::read(dir.join("schema.arrow")).map_err(|e| e.to_string())?;
    let (s, _) = ipc_decode(&old_bytes)?;
    let old_msg = strip_ipc_eos(old_bytes.clone());
    let old_id = schema_id(&old_msg);
    let mut all: Vec<Arc<datafusion::arrow::datatypes::Field>> = s.fields().iter().cloned().collect();
    all.extend(fields.iter().cloned().map(Arc::new));
    let new: SchemaRef = Arc::new(Schema::new_with_metadata(all, s.metadata().clone()));
    crate::fault::crash("alter_before_schema");
    // Save the previous schema under its content id before swapping schema.arrow, so any
    // unflushed batch-only WAL records written before this ALTER still decode cleanly.
    let hist = dir.join(format!("schema-{old_id:016x}.arrow"));
    if !hist.exists() {
        write_atomic(&hist, &old_bytes)?;
    }
    write_atomic(&dir.join("schema.arrow"), &schema_bytes(&new)?)?;
    crate::fault::crash("alter_schema_written");
    Ok(())
}

impl GTable {
    /// Opens the table at `dir`; creates it when `schema` is given and `dir` holds none; adopts
    /// the `.vortex` files already in `dir` (building their index) when there is no table yet
    /// and no schema. `durable`: false keeps new rows in memory only (tests).
    pub fn open(name: &str, dir: &Path, spec: Option<Spec>, schema: Option<SchemaRef>, durable: bool) -> Result<Arc<Self>, String> {
        std::fs::create_dir_all(dir.join("parts")).map_err(|e| format!("{}: {e}", dir.display()))?;
        let spec_path = dir.join("table.spec");
        let fresh = !spec_path.exists();
        let (spec, schema) = if !fresh {
            let mut stored = Spec::parse_text(&std::fs::read_to_string(&spec_path).map_err(|e| e.to_string())?)?;
            let (s, _) = ipc_decode(&std::fs::read(dir.join("schema.arrow")).map_err(|e| e.to_string())?)?;
            // Skip indexes are derived data: ones given now are added to an existing table.
            if let Some(given) = &spec {
                let before = stored.to_text();
                for c in &given.bloom {
                    if !stored.bloom.contains(c) {
                        stored.bloom.push(c.clone());
                    }
                }
                for c in &given.ngram {
                    if !stored.ngram.contains(c) {
                        stored.ngram.push(c.clone());
                    }
                }
                if given.ttl_secs > 0 {
                    stored.ttl_secs = given.ttl_secs;
                }
                if stored.to_text() != before {
                    write_atomic(&spec_path, stored.to_text().as_bytes())?;
                }
            }
            (stored, s)
        } else {
            let spec = spec.filter(|s| !s.time.is_empty()).ok_or_else(|| format!("{}: no table here; give time/value/group roles", dir.display()))?;
            let schema = match schema {
                Some(s) => s,
                None => Self::infer_adopt_schema(dir)?,
            };
            (spec, schema)
        };
        let col = |n: &str| schema.index_of(n).map_err(|_| format!("column {n:?} is not in the schema"));
        let time_col = col(&spec.time)?;
        let dedup_keys: Option<Vec<usize>> = match &spec.dedup {
            None => None,
            Some(names) => {
                let tname = &spec.time;
                let ks = names
                    .iter()
                    .filter(|n| *n != tname)
                    .map(|n| spec.groups.iter().position(|g| g == n).ok_or_else(|| format!("dedup key {n} must be a group column (or the time column)")))
                    .collect::<Result<Vec<_>, _>>()?;
                if ks.len() > 2 {
                    return Err("dedup takes the time column and at most two group columns".into());
                }
                Some(ks)
            }
        };
        if spec.partition.is_some() && !matches!(schema.field(time_col).data_type(), DataType::Timestamp(..) | DataType::Date32 | DataType::Date64) {
            return Err(format!("partition needs a date or timestamp time column, {} is {}", spec.time, schema.field(time_col).data_type()));
        }
        if spec.ttl_secs > 0 && !matches!(schema.field(time_col).data_type(), DataType::Timestamp(..) | DataType::Date32 | DataType::Date64) {
            return Err(format!("ttl needs a date or timestamp time column, {} is {}", spec.time, schema.field(time_col).data_type()));
        }
        let value_cols = spec.values.iter().map(|c| col(c)).collect::<Result<Vec<_>, _>>()?;
        let group_cols = spec.groups.iter().map(|c| col(c)).collect::<Result<Vec<_>, _>>()?;
        if value_cols.is_empty() {
            return Err("a table needs at least one value column".into());
        }
        let mut skip_cols = Vec::new();
        for (names, kind) in [(&spec.bloom, skip::Kind::Bloom), (&spec.ngram, skip::Kind::Ngram)] {
            for n in names {
                let c = col(n)?;
                if !skip::supported(kind, schema.field(c).data_type()) {
                    return Err(format!("column {n:?} ({}) cannot have a {kind:?} index", schema.field(c).data_type()));
                }
                skip_cols.push((c, kind));
            }
        }
        let (nv, ng) = (value_cols.len(), group_cols.len());
        let schema_msg = if fresh {
            strip_ipc_eos(schema_bytes(&schema)?)
        } else {
            strip_ipc_eos(std::fs::read(dir.join("schema.arrow")).map_err(|e| e.to_string())?)
        };
        let cur_schema_id = schema_id(&schema_msg);
        let mut t = GTable {
            name: name.to_string(),
            dir: dir.to_path_buf(),
            schema: schema.clone(),
            schema_msg,
            schema_id: cur_schema_id,
            spec: spec.clone(),
            time_col,
            value_cols,
            group_cols,
            wal: None,
            mem_txn: AtomicU64::new(0),
            pending: Mutex::new(BTreeMap::new()),
            applied: std::sync::Condvar::new(),
            state: RwLock::new(State { parts: Vec::new(), tail: Vec::new(), tail_rows: 0, tail_idx: Vec::new(), hwm: 0, next_seq: 1, claimed_batches: 0, claimed_rows: 0, fold_tickets: 0 }),
            dicts: RwLock::new(vec![Dict::default(); ng]),
            fold: Mutex::new(FoldState::default()),
            dicts_saved: Mutex::new(Vec::new()),
            generation: GENERATIONS.fetch_add(1, Ordering::Relaxed),
            changes: Default::default(),
            fold_turn: std::sync::Condvar::new(),
            merging: Mutex::new(()),
            views: RwLock::new(Vec::new()),
            view_gate: RwLock::new(()), moments: Default::default(),
            fold_rows: env_usize("SPEEDYDB_FOLD_ROWS", 2_000_000),
            fold_files: env_usize("SPEEDYDB_FOLD_FILES", 1),
            fold_order: fold_order(),
            dedup: dedup_keys,
            dedup_max_t: std::sync::atomic::AtomicI64::new(i64::MIN),
            max_tail_rows: env_usize("SPEEDYDB_MAX_TAIL_ROWS", 16_000_000),
            merge_small_rows: env_usize("SPEEDYDB_MERGE_SMALL_ROWS", 8_000_000) as u64,
            merge_max_rows: env_usize("SPEEDYDB_MERGE_MAX_ROWS", 64_000_000) as u64,
            brush_cache: Mutex::new(HashMap::new()),
            brush_tail: Mutex::new(BrushTail::default()),
            grid: Mutex::new(grid::GridCache::default()),
            skip_cols,
            skips: RwLock::new(HashMap::new()),
            stats: Stats::default(),
        };
        // this copy owns the directory from now on: an older copy's MANIFEST writes stop (one in
        // progress finishes first, so the MANIFEST loaded below is the last it wrote)
        *owner_of(dir).lock().unwrap() = t.generation;
        if fresh {
            t.adopt_existing()?;
            write_atomic(&dir.join("schema.arrow"), &schema_bytes(&schema)?)?;
            crate::fault::crash("create_schema_written");
            write_atomic(&dir.join(IN_ORDER), b"")?;
            write_atomic(&spec_path, spec.to_text().as_bytes())?;
            crate::fault::crash("create_spec_written");
        } else {
            t.load_manifest()?;
            t.reindex_adopted()?;
            t.reindex_unsorted()?;
        }
        // Recover the WAL: rows after the manifest's high-water mark go back into the tail.
        let st_hwm = t.state.read().unwrap().hwm;
        let wal_dir = dir.join("wal");
        let (recs, max_txn, next_seq) = replay_raw_dir(&wal_dir, st_hwm)?;
        let mut max_txn = max_txn.max(st_hwm);
        let mut old_schemas = HashMap::new();
        for (txn, bytes) in recs {
            // rows of a multi-table transaction count only if it committed (`txn`)
            let bytes = match txn::unwrap(&bytes) {
                Some((g, inner)) if txn::committed(dir, g)? => inner.to_vec(),
                Some(_) => {
                    max_txn = max_txn.max(txn);
                    continue;
                }
                None => bytes,
            };
            let (_, batches) = wal_decode_record(&bytes, dir, t.schema_id, &t.schema_msg, &mut old_schemas)?;
            for b in batches {
                let b = t.conform(b)?;
                let idx = t.encode_index(&b)?;
                t.apply_one(txn, b, idx);
            }
            max_txn = max_txn.max(txn);
        }
        t.mem_txn.store(max_txn, Ordering::SeqCst);
        if t.dedup.is_some() {
            let st = t.state.read().unwrap();
            let parts = st.parts.iter().flat_map(|p| p.dash.granules.iter().map(|g| g.t_hi));
            let tail = st.tail_idx.iter().flat_map(|c| c.t.iter().copied());
            let newest = parts.chain(tail).max().unwrap_or(i64::MIN);
            t.dedup_max_t.store(newest, Ordering::Relaxed);
        }
        if durable {
            let w = WalWriter::open(wal_dir, next_seq, max_txn, Duration::from_millis(5), 4 * 1024 * 1024)?;
            t.fold.lock().unwrap().wal_mark = Some((next_seq, max_txn + 1));
            t.wal = Some(w);
        }
        let _ = (nv, ng);
        Ok(Arc::new(t))
    }

    fn infer_adopt_schema(dir: &Path) -> Result<SchemaRef, String> {
        let files = Self::loose_part_files(dir)?;
        if files.is_empty() {
            return Err(format!("{}: no table here; give a schema to create one", dir.display()));
        }
        if is_spb(&files[0]) {
            let f = crate::spb::file::PartFile::open(&files[0])?;
            return Ok(crate::sql::codes::visible(&f.schema));
        }
        let (rt, ctx) = io();
        let state = ctx.state();
        rt.block_on(async {
            let format = crate::sql::files::vortex_reader().create(&state, &HashMap::new()).map_err(|e| e.to_string())?;
            let options = ListingOptions::new(format).with_file_extension(".vortex");
            options.infer_schema(&state, &file_url(&files[0])?).await.map(|s| crate::sql::codes::visible(&s)).map_err(|e| e.to_string())
        })
    }

    /// Part files directly in the table directory (an import's: adopted on first open).
    fn loose_part_files(dir: &Path) -> Result<Vec<PathBuf>, String> {
        let mut files: Vec<PathBuf> = std::fs::read_dir(dir)
            .map_err(|e| e.to_string())?
            .filter_map(|e| e.ok().map(|e| e.path()))
            .filter(|p| p.is_file() && is_part_file(p))
            .collect();
        files.sort();
        Ok(files)
    }

    /// Indexes of imported files made before 30 December 2026 (`adopt-*.dash`) could hold the rows
    /// in another order than the file, and filters then left out rows: made again, once.
    fn reindex_adopted(&mut self) -> Result<(), String> {
        let old = |p: &Part| p.dash_file.file_name().is_some_and(|n| n.to_string_lossy().starts_with("adopt-"));
        let (mut parts, hwm, next) = {
            let st = self.state.read().unwrap();
            (st.parts.clone(), st.hwm, st.next_seq)
        };
        if !parts.iter().any(|p| old(p)) {
            return Ok(());
        }
        for p in parts.iter_mut().filter(|p| old(p)) {
            let idx = self.index_of_files(&p.files)?;
            if idx.len() as u64 != p.rows {
                return Err(format!("{}: {} rows in the files, MANIFEST says {}", p.dash_file.display(), idx.len(), p.rows));
            }
            let dash_file = self.dir.join("parts").join(format!("{ADOPTED}{:06}.dash", p.seq));
            index::write_dash(&dash_file, &idx, &index::build_granules(&idx))?;
            let dash = Arc::new(self.open_dash(&dash_file)?);
            *p = Arc::new(Part { seq: p.seq, rows: p.rows, files: p.files.clone(), dash_file, dash, merged_from: vec![], sorted: p.sorted, made: p.made, spb: Default::default() });
        }
        self.persist_dicts()?;
        self.write_manifest(&parts, hwm, next)?;
        self.state.write().unwrap().parts = parts;
        Ok(())
    }

    /// Folds of builds before 30 December 2026 could write an unsorted part's rows in another order
    /// than its index has, and filters then left out rows: such parts' indexes are made again,
    /// once (`IN_ORDER`). Merged and re-sorted parts were sorted on both sides and are right.
    fn reindex_unsorted(&mut self) -> Result<(), String> {
        let mark = self.dir.join(IN_ORDER);
        if mark.exists() {
            return Ok(());
        }
        let (mut parts, hwm, next) = {
            let st = self.state.read().unwrap();
            (st.parts.clone(), st.hwm, st.next_seq)
        };
        let mut changed = false;
        for p in parts.iter_mut().filter(|p| !p.sorted && !p.files.is_empty()) {
            let idx = self.index_of_files(&p.files)?;
            if idx.len() as u64 != p.rows {
                return Err(format!("{}: {} rows in the files, MANIFEST says {}", p.dash_file.display(), idx.len(), p.rows));
            }
            // under a new name: a crash before the MANIFEST leaves the old one in place
            let dash_file = p.dash_file.with_file_name(format!("reindexed-{:06}.dash", p.seq));
            index::write_dash(&dash_file, &idx, &index::build_granules(&idx))?;
            let dash = Arc::new(self.open_dash(&dash_file)?);
            *p = Arc::new(Part { seq: p.seq, rows: p.rows, files: p.files.clone(), dash_file, dash, merged_from: vec![], sorted: false, made: p.made, spb: Default::default() });
            changed = true;
        }
        if changed {
            self.write_manifest(&parts, hwm, next)?;
            self.state.write().unwrap().parts = parts;
        }
        write_atomic(&mark, b"")
    }

    /// First open of a directory that already holds part files: each becomes a part, its
    /// index built by reading only the index columns.
    fn adopt_existing(&mut self) -> Result<(), String> {
        let files = Self::loose_part_files(&self.dir)?;
        if files.is_empty() {
            return self.write_manifest(&[], 0, 1);
        }
        let mut parts = Vec::new();
        for (k, f) in files.iter().enumerate() {
            let seq = k as u64 + 1;
            let idx = self.index_of_files(std::slice::from_ref(f))?;
            let dash_file = self.dir.join("parts").join(format!("{ADOPTED}{seq:06}.dash"));
            let granules = index::build_granules(&idx);
            index::write_dash(&dash_file, &idx, &granules)?;
            let dash = Arc::new(self.open_dash(&dash_file)?);
            let rank = key_ranks(&self.dicts.read().unwrap().first().map(|d| d.keys.clone()).unwrap_or_default());
            let sorted = sort_perm(&idx, sort_parts_mode(), &rank).is_none();
            parts.push(Arc::new(Part { seq, rows: idx.len() as u64, files: vec![f.clone()], dash_file, dash, merged_from: vec![], sorted, made: Instant::now(), spb: Default::default() }));
        }
        self.persist_dicts()?;
        let next = parts.len() as u64 + 1;
        self.write_manifest(&parts, 0, next)?;
        let mut st = self.state.write().unwrap();
        st.parts = parts;
        st.next_seq = next;
        Ok(())
    }

    fn rel(&self, p: &Path) -> String {
        p.strip_prefix(&self.dir).unwrap_or(p).to_string_lossy().replace('\\', "/")
    }

    fn write_manifest(&self, parts: &[Arc<Part>], hwm: u64, next: u64) -> Result<(), String> {
        self.write_manifest_at(parts, hwm, next, None)
    }

    /// `write_manifest`; `point`: a crash point between the dictionaries and the MANIFEST (a
    /// fold's or a save point's).
    fn write_manifest_at(&self, parts: &[Arc<Part>], hwm: u64, next: u64, point: Option<&str>) -> Result<(), String> {
        if crate::fault::fail("manifest_write") {
            return Err("injected failure writing MANIFEST".into());
        }
        // what the MANIFEST names must be durable first (save points defer it)
        crate::format::sync_pending().map_err(|e| format!("fsync of part files: {e}"))?;
        let owner = owner_of(&self.dir);
        let owner = owner.lock().unwrap();
        if *owner != self.generation {
            return Err(format!("table {}: opened again; this copy no longer writes it", self.name));
        }
        self.persist_dicts()?;
        if let Some(p) = point {
            crate::fault::crash(p);
        }
        let mut s = format!("format {}\nhwm {hwm}\nnext {next}\n", backup::FORMAT);
        let _owner = owner;
        for p in parts {
            s += &format!("part {} {} {}", p.seq, p.rows, self.rel(&p.dash_file));
            for f in &p.files {
                s += &format!(" {}", self.rel(f));
            }
            s.push('\n');
            if !p.sorted {
                s += &format!("unsorted {}\n", p.seq);
            }
        }
        write_atomic(&self.dir.join("MANIFEST"), s.as_bytes())?;
        self.changed();
        Ok(())
    }

    fn load_manifest(&mut self) -> Result<(), String> {
        let text = std::fs::read_to_string(self.dir.join("MANIFEST")).map_err(|e| format!("MANIFEST: {e}"))?;
        let mut st = self.state.write().unwrap();
        let mut keep = std::collections::HashSet::new();
        for line in text.lines() {
            let w: Vec<&str> = line.split(' ').collect();
            match w.as_slice() {
                ["format", f] => {
                    let f: u32 = f.parse().map_err(|_| "MANIFEST: bad format")?;
                    if f > backup::FORMAT {
                        return Err(format!("{}: table format {f} was written by a newer SpeedyDB; this one reads formats up to {}", self.dir.display(), backup::FORMAT));
                    }
                }
                ["hwm", h] => st.hwm = h.parse().map_err(|_| "MANIFEST: bad hwm")?,
                ["next", n] => st.next_seq = n.parse().map_err(|_| "MANIFEST: bad next")?,
                ["part", seq, rows, dash, files @ ..] => {
                    let dash_file = self.dir.join(dash);
                    let d = self.open_dash(&dash_file)?;
                    let rows: u64 = rows.parse().map_err(|_| "MANIFEST: bad rows")?;
                    if d.rows != rows {
                        return Err(format!("{}: {} rows, MANIFEST says {rows}", dash_file.display(), d.rows));
                    }
                    keep.insert(dash_file.clone());
                    keep.insert(index::proj_path(&dash_file));
                    let files: Vec<PathBuf> = files.iter().map(|f| self.dir.join(f)).collect();
                    keep.extend(files.iter().cloned());
                    st.parts.push(Arc::new(Part { seq: seq.parse().map_err(|_| "MANIFEST: bad seq")?, rows, files, dash_file, dash: Arc::new(d), merged_from: vec![], sorted: true, made: Instant::now(), spb: Default::default() }));
                }
                ["unsorted", seq] => {
                    let seq: u64 = seq.parse().map_err(|_| "MANIFEST: bad seq")?;
                    let p = st.parts.iter_mut().find(|p| p.seq == seq).ok_or("MANIFEST: unsorted names no part")?;
                    Arc::get_mut(p).ok_or("MANIFEST: part shared")?.sorted = false;
                }
                [""] => {}
                _ => return Err(format!("MANIFEST: bad line {line:?}")),
            }
        }
        drop(st);
        // Files a crashed fold or merge left behind, and merged-away parts: not in the manifest.
        for e in std::fs::read_dir(self.dir.join("parts")).map_err(|e| e.to_string())?.flatten() {
            let p = e.path();
            // a kept file's skip indexes (`<file>.c<col>.bloom|ngram`) stay with it
            let name = e.file_name().to_string_lossy().to_string();
            let of_kept = (name.ends_with(".bloom") || name.ends_with(".ngram"))
                && name.rsplitn(3, '.').nth(2).is_some_and(|base| keep.contains(&p.with_file_name(base)));
            if !keep.contains(&p) && !of_kept {
                if p.is_dir() {
                    let _ = crate::storage::disk::remove_dir_all(&p);
                } else {
                    let _ = crate::storage::disk::remove_file(&p);
                }
            }
        }
        let mut dicts = Vec::new();
        for j in 0..self.group_cols.len() {
            let p = self.dir.join(format!("dict-{j}.bin"));
            dicts.push(if p.exists() { Dict::decode(&std::fs::read(&p).map_err(|e| e.to_string())?)? } else { Dict::default() });
        }
        *self.dicts_saved.lock().unwrap() = dicts.iter().map(|d| d.keys.len()).collect();
        *self.dicts.write().unwrap() = dicts;
        Ok(())
    }

    /// Writes the dictionaries that grew since they were last written (append-only: their
    /// length says whether they changed).
    fn persist_dicts(&self) -> Result<(), String> {
        let mut saved = self.dicts_saved.lock().unwrap();
        let enc: Vec<Option<(usize, Vec<u8>)>> = self.dicts.read().unwrap().iter().enumerate().map(|(j, d)| (saved.get(j).copied() != Some(d.keys.len())).then(|| (d.keys.len(), d.encode()))).collect();
        saved.resize(enc.len(), usize::MAX);
        for (j, e) in enc.into_iter().enumerate() {
            if let Some((n, b)) = e {
                write_atomic(&self.dir.join(format!("dict-{j}.bin")), &b)?;
                saved[j] = n;
            }
        }
        Ok(())
    }

    /// The batch with the table's columns and types (matched by name; missing columns NULL).
    pub fn conform(&self, b: RecordBatch) -> Result<RecordBatch, String> {
        if b.schema().fields() == self.schema.fields() {
            return Ok(b);
        }
        let n = b.num_rows();
        let mut cols = Vec::with_capacity(self.schema.fields().len());
        for f in self.schema.fields() {
            let c = match b.schema().index_of(f.name()) {
                Ok(i) => {
                    let c = b.column(i);
                    if c.data_type() == f.data_type() { c.clone() } else { cast(c, f.data_type()).map_err(|e| format!("column {}: {e}", f.name()))? }
                }
                Err(_) => datafusion::arrow::array::new_null_array(f.data_type(), n),
            };
            cols.push(c);
        }
        for f in b.schema().fields() {
            if self.schema.index_of(f.name()).is_err() {
                return Err(format!("column {:?} is not in table {}", f.name(), self.name));
            }
        }
        RecordBatch::try_new(self.schema.clone(), cols).map_err(|e| e.to_string())
    }

    fn encode_index(&self, b: &RecordBatch) -> Result<IndexCols, String> {
        let proj: Vec<usize> = std::iter::once(self.time_col).chain(self.value_cols.iter().copied()).chain(self.group_cols.iter().copied()).collect();
        let pb = b.project(&proj).map_err(|e| e.to_string())?;
        self.encode_index_cols(&pb, 0, 1, 1 + self.value_cols.len())
    }

    /// Index columns from a batch whose columns are time, values..., groups... (in that order).
    fn encode_index_cols(&self, b: &RecordBatch, t: usize, v0: usize, g0: usize) -> Result<IndexCols, String> {
        let nv = self.value_cols.len();
        let ng = self.group_cols.len();
        let mut out = IndexCols::new(nv, ng);
        out.t = time_values(b.column(t))?;
        for j in 0..nv {
            out.v[j] = value_values(b.column(v0 + j))?;
        }
        for j in 0..ng {
            let (local, keys) = local_group_keys(b.column(g0 + j))?;
            let mut map: Vec<u32> = {
                let d = self.dicts.read().unwrap();
                keys.iter().map(|k| d[j].ids.get(k).copied().unwrap_or(u32::MAX)).collect()
            };
            if map.contains(&u32::MAX) {
                let mut d = self.dicts.write().unwrap();
                for (m, k) in map.iter_mut().zip(&keys) {
                    if *m == u32::MAX {
                        *m = d[j].id(k.clone());
                    }
                }
            }
            out.g[j] = local.into_iter().map(|l| map[l as usize]).collect();
        }
        Ok(out)
    }

    fn apply_one(&self, txn: u64, b: RecordBatch, idx: IndexCols) {
        let mut st = self.state.write().unwrap();
        Self::apply_locked(&mut st, txn, b, idx, self.value_cols.len(), self.group_cols.len());
    }

    fn apply_locked(st: &mut State, txn: u64, b: RecordBatch, idx: IndexCols, nv: usize, ng: usize) {
        st.tail_rows += b.num_rows();
        st.tail.push((txn, b));
        let mut idx = idx;
        while idx.len() > 0 {
            let room = match st.tail_idx.last() {
                Some(c) if c.len() < index::GRANULE => index::GRANULE - c.len(),
                _ => {
                    st.tail_idx.push(Arc::new(IndexCols::new(nv, ng)));
                    index::GRANULE
                }
            };
            let take = room.min(idx.len());
            let last = Arc::make_mut(st.tail_idx.last_mut().unwrap());
            if take == idx.len() {
                last.extend(&idx);
                break;
            }
            last.extend(&idx.slice(0, take));
            idx.drain_front(take);
        }
    }

    /// Commits a batch: durable (fsynced WAL) and visible when this returns. Returns its rows.
    pub fn commit(&self, b: RecordBatch) -> Result<usize, String> {
        // Checked under the view gate: a view attached meanwhile waits for this commit, so its
        // snapshot holds these rows. With views: this batch and its partial rows in one
        // transaction (txn::commit, which takes the gate itself).
        let gate = self.view_gate.read().unwrap();
        let me = self.views.read().unwrap().first().and_then(|v| v.source.upgrade());
        match me {
            None => {
                txn::may_write()?;
                let n = self.commit_plain(b)?;
                drop(gate);
                txn::confirmed()?;
                Ok(n)
            }
            Some(me) => {
                drop(gate);
                txn::commit(vec![(me, b)])
            }
        }
    }

    /// `commit` without the materialized views.
    pub(crate) fn commit_plain(&self, b: RecordBatch) -> Result<usize, String> {
        let b = self.conform(b)?;
        let n = b.num_rows();
        if n == 0 {
            return Ok(0);
        }
        let idx = self.encode_index(&b)?;
        let (nv, ng) = (self.value_cols.len(), self.group_cols.len());
        self.backpressure();
        self.wait_for_room(n)?;
        let kept;
        match &self.wal {
            None => {
                let mut p = self.pending.lock().unwrap();
                self.check_room(&p, n)?;
                let (b, idx) = self.dedup_filter(&p, b, idx)?;
                if b.num_rows() == 0 {
                    return Ok(0);
                }
                kept = b.num_rows();
                let txn = self.mem_txn.fetch_add(1, Ordering::SeqCst) + 1;
                let mut st = self.state.write().unwrap();
                Self::apply_locked(&mut st, txn, b, idx, nv, ng);
                drop(p.len());
            }
            Some(w) => {
                // Fast reject before spending CPU encoding when the tail is already full.
                if self.state.read().unwrap().tail_rows + n > self.max_tail_rows {
                    let p = self.pending.lock().unwrap();
                    self.check_room(&p, n)?;
                }
                let ticket = if self.dedup.is_none() {
                    let rec = wal_encode_record(self.schema_id, &b, None)?;
                    let mut p = self.pending.lock().unwrap();
                    self.check_room(&p, n)?;
                    kept = b.num_rows();
                    let ticket = w.append_raw_vec(rec)?;
                    p.insert(ticket.txn_id(), Pending { b, idx, ready: true });
                    ticket
                } else {
                    let mut p = self.pending.lock().unwrap();
                    self.check_room(&p, n)?;
                    // under the pending lock: no other commit's rows can arrive in between
                    let (b, idx) = self.dedup_filter(&p, b, idx)?;
                    if b.num_rows() == 0 {
                        return Ok(0);
                    }
                    kept = b.num_rows();
                    let rec = wal_encode_record(self.schema_id, &b, None)?;
                    let ticket = w.append_raw_vec(rec)?;
                    p.insert(ticket.txn_id(), Pending { b, idx, ready: true });
                    ticket
                };
                let txn = ticket.txn_id();
                if let Err(e) = ticket.wait() {
                    self.pending.lock().unwrap().remove(&txn);
                    self.applied.notify_all();
                    return Err(e);
                }
                // Every txn up to ours is fsynced: apply them in order (waiting while a prepared
                // transaction before ours is held back).
                let mut p = self.pending.lock().unwrap();
                loop {
                    self.apply_ready(&mut p, txn);
                    if !p.contains_key(&txn) {
                        break;
                    }
                    p = self.applied.wait(p).unwrap();
                }
                drop(p);
                self.applied.notify_all();
            }
        }
        let n = kept;
        self.changed();
        self.stats.rows_ingested.fetch_add(n as u64, Ordering::Relaxed);
        Ok(n)
    }

    /// Applies pending commits in txn order, up to `bound` (fsynced), stopping at one held back.
    fn apply_ready(&self, p: &mut BTreeMap<u64, Pending>, bound: u64) {
        let (nv, ng) = (self.value_cols.len(), self.group_cols.len());
        let mut st = self.state.write().unwrap();
        while let Some(e) = p.first_entry() {
            if *e.key() > bound || !e.get().ready {
                break;
            }
            let (k, x) = e.remove_entry();
            Self::apply_locked(&mut st, k, x.b, x.idx, nv, ng);
        }
    }

    /// Step 1 of a multi-table transaction (`txn::commit`): the rows are written to the WAL as
    /// part of transaction `g` and fsynced, but stay invisible (and hold back later commits)
    /// until `resolve`.
    pub(crate) fn prepare(&self, g: u64, b: RecordBatch) -> Result<Prepared, String> {
        let b = self.conform(b)?;
        let n = b.num_rows();
        let idx = self.encode_index(&b)?;
        self.backpressure();
        self.wait_for_room(n)?;
        let Some(w) = &self.wal else {
            let p = self.pending.lock().unwrap();
            self.check_room(&p, n)?;
            let (b, idx) = self.dedup_filter(&p, b, idx)?;
            let rows = b.num_rows();
            return Ok(Prepared { txn: 0, held: Some((b, idx)), rows });
        };
        // Fast reject before spending CPU encoding when the tail is already full.
        if self.state.read().unwrap().tail_rows + n > self.max_tail_rows {
            let p = self.pending.lock().unwrap();
            self.check_room(&p, n)?;
        }
        let ticket = if self.dedup.is_none() {
            let rec = wal_encode_record(self.schema_id, &b, Some(g))?;
            let mut p = self.pending.lock().unwrap();
            self.check_room(&p, n)?;
            let ticket = w.append_raw_vec(rec)?;
            p.insert(ticket.txn_id(), Pending { b, idx, ready: false });
            ticket
        } else {
            let mut p = self.pending.lock().unwrap();
            self.check_room(&p, n)?;
            let (b, idx) = self.dedup_filter(&p, b, idx)?;
            let rec = wal_encode_record(self.schema_id, &b, Some(g))?;
            let ticket = w.append_raw_vec(rec)?;
            p.insert(ticket.txn_id(), Pending { b, idx, ready: false });
            ticket
        };
        let txn = ticket.txn_id();
        if let Err(e) = ticket.wait() {
            let mut p = self.pending.lock().unwrap();
            p.remove(&txn);
            self.apply_ready(&mut p, txn);
            drop(p);
            self.applied.notify_all();
            return Err(e);
        }
        let rows = self.pending.lock().unwrap().get(&txn).map_or(0, |x| x.b.num_rows());
        Ok(Prepared { txn, held: None, rows })
    }

    /// Whether prepared rows can be made visible now: no commit before them is held back.
    pub(crate) fn can_apply(&self, pr: &Prepared) -> bool {
        pr.held.is_some() || self.pending.lock().unwrap().range(..pr.txn).all(|(_, x)| x.ready)
    }

    /// Step 3 of a multi-table transaction: makes prepared rows visible (`commit`), or drops
    /// them (the transaction failed; its WAL record is ignored at recovery). Returns the rows.
    pub(crate) fn resolve(&self, pr: Prepared, commit: bool) -> usize {
        let n = self.resolve_here(pr, commit);
        self.changed();
        n
    }

    /// Its opening and its changes since: the same as before if nothing was written.
    pub(crate) fn version(&self) -> (u64, u64) {
        (self.generation, self.changes.load(Ordering::SeqCst))
    }

    pub(crate) fn changed(&self) {
        self.changes.fetch_add(1, Ordering::SeqCst);
        txn::changed();
    }

    fn resolve_here(&self, pr: Prepared, commit: bool) -> usize {
        if let Some((b, idx)) = pr.held {
            if commit {
                let txn = self.mem_txn.fetch_add(1, Ordering::SeqCst) + 1;
                let mut st = self.state.write().unwrap();
                Self::apply_locked(&mut st, txn, b, idx, self.value_cols.len(), self.group_cols.len());
                self.stats.rows_ingested.fetch_add(pr.rows as u64, Ordering::Relaxed);
                return pr.rows;
            }
            return 0;
        }
        let mut p = self.pending.lock().unwrap();
        if commit {
            if let Some(x) = p.get_mut(&pr.txn) {
                x.ready = true;
            }
        } else {
            p.remove(&pr.txn);
        }
        self.apply_ready(&mut p, pr.txn);
        drop(p);
        self.applied.notify_all();
        if commit {
            self.stats.rows_ingested.fetch_add(pr.rows as u64, Ordering::Relaxed);
            pr.rows
        } else {
            0
        }
    }

    /// The dedup key of row `i`: its time and up to two group ids.
    fn dedup_key(keys: &[usize], idx: &IndexCols, i: usize) -> (i64, u64) {
        let mut k = 0u64;
        for &j in keys {
            k = (k << 32) | idx.g[j][i] as u64;
        }
        (idx.t[i], k)
    }

    /// `b` without the rows that duplicate one already in the table (parts, tail, commits in
    /// flight) or an earlier row of `b` (`Spec::dedup`; `b` as is when off). Only rows at or
    /// before the newest time accepted so far are looked up, in the sources that overlap their
    /// time range: in-order ingest costs a hash of the batch's keys. Call under `pending`.
    fn dedup_filter(&self, pending: &BTreeMap<u64, Pending>, b: RecordBatch, idx: IndexCols) -> Result<(RecordBatch, IndexCols), String> {
        let Some(keys) = &self.dedup else { return Ok((b, idx)) };
        let n = idx.len();
        let newest = self.dedup_max_t.load(Ordering::Relaxed);
        let late: Vec<usize> = (0..n).filter(|&i| idx.t[i] <= newest).collect();
        let mut existing: std::collections::HashSet<(i64, u64)> = std::collections::HashSet::new();
        if !late.is_empty() {
            let lo = late.iter().map(|&i| idx.t[i]).min().unwrap();
            let hi = late.iter().map(|&i| idx.t[i]).max().unwrap();
            let mut add = |c: &IndexCols| {
                for i in 0..c.len() {
                    if c.t[i] >= lo && c.t[i] <= hi {
                        existing.insert(Self::dedup_key(keys, c, i));
                    }
                }
            };
            let st = self.state.read().unwrap();
            for p in &st.parts {
                for g in &p.dash.granules {
                    if g.t_hi < lo || g.t_lo > hi {
                        continue;
                    }
                    let len = g.len as usize;
                    let mut c = IndexCols::new(0, p.dash.ng);
                    c.t = p.dash.read_t(g.start, len)?;
                    for &j in keys {
                        c.g[j] = p.dash.read_g(j, g.start, len)?;
                    }
                    add(&c);
                }
            }
            for c in &st.tail_idx {
                let (a, z) = c.full_t_bounds().unwrap_or_else(|| (c.t.iter().copied().min().unwrap_or(0), c.t.iter().copied().max().unwrap_or(-1)));
                if z >= lo && a <= hi {
                    add(c);
                }
            }
            for x in pending.values() {
                add(&x.idx);
            }
        }
        // late rows against what exists, every row against the batch's earlier rows
        let mut seen: std::collections::HashSet<(i64, u64)> = std::collections::HashSet::with_capacity(n);
        let keep: Vec<bool> = (0..n)
            .map(|i| {
                let k = Self::dedup_key(keys, &idx, i);
                !(idx.t[i] <= newest && existing.contains(&k)) && seen.insert(k)
            })
            .collect();
        if let Some(m) = idx.t.iter().copied().max() {
            self.dedup_max_t.fetch_max(m, Ordering::Relaxed);
        }
        if keep.iter().all(|&k| k) {
            return Ok((b, idx));
        }
        if self.spec.unique {
            let i = keep.iter().position(|&k| !k).unwrap();
            return Err(format!("duplicate key in {}: {} of the rows (the first at time {}) are already in the table or repeated; nothing was committed", self.name, keep.iter().filter(|&&k| !k).count(), idx.t[i]));
        }
        self.stats.duplicates_dropped.fetch_add(keep.iter().filter(|&&k| !k).count() as u64, Ordering::Relaxed);
        let mask = datafusion::arrow::array::BooleanArray::from(keep.clone());
        let b = datafusion::arrow::compute::filter_record_batch(&b, &mask).map_err(|e| e.to_string())?;
        let pick = |c: &[u32]| c.iter().zip(&keep).filter(|x| *x.1).map(|x| *x.0).collect::<Vec<_>>();
        let idx = IndexCols {
            t: idx.t.iter().zip(&keep).filter(|x| *x.1).map(|x| *x.0).collect(),
            v: idx.v.iter().map(|c| c.iter().zip(&keep).filter(|x| *x.1).map(|x| *x.0).collect()).collect(),
            g: idx.g.iter().map(|c| pick(c)).collect(),
            totals: Default::default(),
            t_bounds: Default::default(),
        };
        Ok((b, idx))
    }

    /// Queues a commit while the tail has no room for it (token-bucket style: room comes back at
    /// the fold rate), up to SPEEDYDB_ADMIT_WAIT_MS (default 2000), instead of answering 503 at
    /// once: clients no longer retry in a loop, and inserts wait about as long as a fold takes.
    /// A 503 still comes when the wait runs out, or at once when the rows already queued would
    /// fill another whole tail (memory stays bounded by two tails).
    fn wait_for_room(&self, n: usize) -> Result<(), String> {
        static WAIT: OnceLock<u64> = OnceLock::new();
        let max_wait = Duration::from_millis(*WAIT.get_or_init(|| env_usize("SPEEDYDB_ADMIT_WAIT_MS", 2000) as u64));
        let room = |t: &Self| {
            let queued: usize = t.pending.lock().unwrap().values().map(|x| x.b.num_rows()).sum();
            t.state.read().unwrap().tail_rows + queued + n <= t.max_tail_rows
        };
        if room(self) || max_wait.is_zero() {
            return Ok(());
        }
        if self.stats.queued_rows.load(Ordering::Relaxed) as usize + n > self.max_tail_rows {
            return Ok(()); // check_room answers busy
        }
        self.stats.queued_rows.fetch_add(n as u64, Ordering::Relaxed);
        self.stats.queued_commits.fetch_add(1, Ordering::Relaxed);
        let t0 = Instant::now();
        while !room(self) && t0.elapsed() < max_wait {
            std::thread::sleep(Duration::from_millis(5));
        }
        self.stats.queued_rows.fetch_sub(n as u64, Ordering::Relaxed);
        self.stats.queue_ms.fetch_add(t0.elapsed().as_millis() as u64, Ordering::Relaxed);
        Ok(())
    }

    /// Merge debt past which commits slow down and merges stop yielding to queries.
    fn debt_limit(&self) -> u64 {
        static DEBT: OnceLock<usize> = OnceLock::new();
        let d = *DEBT.get_or_init(|| env_usize("SPEEDYDB_MERGE_DEBT_ROWS", 0));
        if d == 0 { 4 * self.max_tail_rows as u64 } else { d as u64 }
    }

    /// Rows in time-ordered fold parts that merges have not yet sorted (the merge debt).
    pub fn unsorted_rows(&self) -> u64 {
        self.state.read().unwrap().parts.iter().filter(|p| !p.sorted && self.own_part(p)).map(|p| p.rows).sum()
    }

    fn check_room(&self, pending: &BTreeMap<u64, Pending>, n: usize) -> Result<(), String> {
        let queued: usize = pending.values().map(|x| x.b.num_rows()).sum();
        let held = self.state.read().unwrap().tail_rows + queued + n;
        if held > self.max_tail_rows {
            self.stats.busy_rejections.fetch_add(1, Ordering::Relaxed);
            // How long until a fold makes room for this batch, at the recent fold rate.
            let rate = self.stats.fold_rows_per_s.load(Ordering::Relaxed).max(100_000);
            let wait = ((held - self.max_tail_rows).max(self.fold_rows) as u64 * 1000 / rate).clamp(10, 5000);
            return Err(format!("busy: {} rows wait to be folded to disk; retry_after_ms={wait}", self.max_tail_rows));
        }
        Ok(())
    }

    /// Slows a commit down as the tail fills, before it is full (ClickHouse's
    /// `parts_to_delay_insert` idea): no delay up to half the tail limit, then up to 200 ms as it
    /// reaches the limit, so clients pace themselves to the fold rate instead of meeting 503s.
    fn backpressure(&self) {
        // SPEEDYDB_DELAY_FROM: the tail fill where delays start (default 0.5; 1 turns them off).
        static FROM: OnceLock<f64> = OnceLock::new();
        let from = *FROM.get_or_init(|| std::env::var("SPEEDYDB_DELAY_FROM").ok().and_then(|v| v.parse().ok()).unwrap_or(0.5f64).clamp(0.0, 1.0));
        // Merge debt: once unsorted rows pass SPEEDYDB_MERGE_DEBT_ROWS (default 4 tails), each
        // commit waits up to 100 ms more as the debt doubles, so sustained ingest cannot outrun
        // the merges that sort fresh parts (group queries on unsorted parts read more).
        let debt_limit = self.debt_limit();
        let debt = self.unsorted_rows();
        if debt > debt_limit {
            let ms = (100.0 * ((debt - debt_limit) as f64 / debt_limit as f64).min(1.0)) as u64;
            if ms > 0 {
                self.stats.debt_delays.fetch_add(1, Ordering::Relaxed);
                self.stats.delay_ms.fetch_add(ms, Ordering::Relaxed);
                std::thread::sleep(Duration::from_millis(ms));
            }
        }
        let fill = self.state.read().unwrap().tail_rows as f64 / self.max_tail_rows.max(1) as f64;
        if fill <= from || from >= 1.0 {
            return;
        }
        let ms = (200.0 * ((fill - from) / (1.0 - from)).min(1.0)) as u64;
        if ms > 0 {
            self.stats.delayed_commits.fetch_add(1, Ordering::Relaxed);
            self.stats.delay_ms.fetch_add(ms, Ordering::Relaxed);
            std::thread::sleep(Duration::from_millis(ms));
        }
    }

    /// Rows visible now (parts + tail), without taking a snapshot.
    pub fn rows(&self) -> usize {
        let st = self.state.read().unwrap();
        st.parts.iter().map(|p| p.rows as usize).sum::<usize>() + st.tail_rows
    }

    pub fn snapshot(&self) -> Snapshot {
        let st = self.state.read().unwrap();
        Snapshot { parts: st.parts.clone(), tail: st.tail.iter().map(|x| x.1.clone()).collect(), tail_idx: st.tail_idx.clone() }
    }

    /// What a statement reads: a REPEATABLE READ transaction the moment it began at. (A table made
    /// or altered since is read as it is; a standby opens its tables anew all the time.)
    pub fn read(&self) -> Snapshot {
        let kept = crate::sql::apptables::VIEW.try_with(|v| v.columns.as_ref().and_then(|m| {
            let (t, s, _) = m.get(&self.name)?;
            let same = std::ptr::eq(t.as_ptr(), self) || t.upgrade().is_none_or(|t| t.schema == self.schema) && self.dir.ancestors().any(|d| d.ends_with(".repl/live"));
            same.then(|| s.clone())
        }));
        kept.ok().flatten().unwrap_or_else(|| self.snapshot())
    }

    /// Dictionary ids of `keys` in group column `j` (keys never seen have none).
    pub fn dict_ids(&self, j: usize, keys: &[index::Key]) -> Vec<u32> {
        let d = self.dicts.read().unwrap();
        keys.iter().filter_map(|k| d[j].ids.get(k).copied()).collect()
    }

    /// JSON of the keys with group ids `gids` in group column `j` (no copy of the dictionary).
    pub fn keys_json(&self, j: usize, gids: impl Iterator<Item = u32>) -> Vec<String> {
        let d = self.dicts.read().unwrap();
        gids.map(|g| d.get(j).and_then(|d| d.keys.get(g as usize)).map_or("null".into(), |k| k.to_json())).collect()
    }

    pub fn dict(&self, j: usize) -> Dict {
        self.dicts.read().unwrap()[j].clone()
    }

    /// Group id of a key given as text (an integer for integer columns), if present.
    pub fn lookup_key(&self, j: usize, text: &str) -> Option<u32> {
        let d = self.dicts.read().unwrap();
        let d = d.get(j)?;
        if text == "null" {
            return d.ids.get(&Key::Null).copied();
        }
        if let Ok(i) = text.parse::<i64>() {
            if let Some(&id) = d.ids.get(&Key::I(i)) {
                return Some(id);
            }
        }
        d.ids.get(&Key::S(text.to_string())).copied()
    }

    pub fn group_count(&self, j: usize) -> usize {
        self.dicts.read().unwrap().get(j).map_or(0, |d| d.keys.len())
    }

    pub fn tail_rows(&self) -> usize {
        self.state.read().unwrap().tail_rows
    }

    pub fn part_count(&self) -> usize {
        self.state.read().unwrap().parts.len()
    }

    /// Writes `batches` as Vortex file(s) `parts/part-<seq>-<k>.vortex` (fsynced).
    fn write_vortex(&self, seq: u64, plan_batches: Option<Vec<RecordBatch>>, from_files: Option<&[PathBuf]>) -> Result<Vec<PathBuf>, String> {
        if crate::fault::fail("part_write") {
            return Err("injected failure writing a part".into());
        }
        self.write_vortex_sorted(seq, plan_batches, from_files, true, &[])
    }

    /// `write_vortex`; `inputs_sorted`: the input files are each already in sort order (a
    /// streaming merge), else they are sorted in full (bounded memory, spilling).
    /// `unsorted`: input files that are not in sort order (a merge of time-ordered folds' parts):
    /// each is sorted on its own (bounded memory, spilling) before the streaming merge.
    fn write_vortex_sorted(&self, seq: u64, plan_batches: Option<Vec<RecordBatch>>, from_files: Option<&[PathBuf]>, inputs_sorted: bool, unsorted: &[PathBuf]) -> Result<Vec<PathBuf>, String> {
        // (parts piling up slow every query: then the limit gives way, as it does to queries)
        let paced = from_files.is_some() && self.part_count() <= 32 && self.unsorted_rows() < self.debt_limit();
        let sort: Vec<datafusion::logical_expr::SortExpr> = if from_files.is_some() {
            let name = |c: usize| datafusion::prelude::ident(self.schema.field(c).name().as_str());
            let mut keys = Vec::new();
            match sort_parts_mode() {
                SortParts::Off => {}
                SortParts::Time => keys.push(name(self.time_col)),
                SortParts::Group => {
                    keys.extend(self.group_cols.first().map(|&g| name(g)));
                    keys.push(name(self.time_col));
                }
            }
            keys.into_iter().map(|e| e.sort(true, true)).collect()
        } else {
            Vec::new()
        };
        let (rt, io_ctx) = io();
        // A full sort of whole rows (re-sorting an adopted part) gets its own session: one
        // sort stream with a larger pool, so wide rows (ClickBench's 105 columns) fit.
        // A fold's rows are written in the order given: the index describes that order.
        let ctx = match from_files {
            None => in_order(io_ctx),
            Some(_) if !inputs_sorted => resort_ctx().clone(),
            Some(_) => io_ctx.clone(),
        };
        let ctx = &ctx;
        let parts_dir = self.dir.join("parts");
        let tmp = parts_dir.join(format!("tmp-{seq:06}"));
        let _ = crate::storage::disk::remove_dir_all(&tmp);
        std::fs::create_dir_all(&tmp).map_err(|e| e.to_string())?;
        let schema = self.schema.clone();
        // A fold's rows are written as several files at once: one Vortex writer is one stream
        // and was the largest part of a fold (about half of it at 500M rows); contiguous slices
        // of the sorted rows keep the part's order (file k before file k+1), each file sorted.
        if let Some(b) = plan_batches.as_ref().filter(|_| from_files.is_none()) {
            let rows: usize = b.iter().map(|x| x.num_rows()).sum();
            let k = fold_split(rows, self.fold_files);
            if k > 1 {
                let slices = split_batches(b, k);
                rt.block_on(async {
                    let jobs: Vec<_> = slices
                        .into_iter()
                        .enumerate()
                        .map(|(i, part)| {
                            let dir = tmp.join(format!("{i:03}"));
                            let ctx = ctx.clone();
                            let schema = schema.clone();
                            tokio::spawn(async move {
                                std::fs::create_dir_all(&dir).map_err(|e| e.to_string())?;
                                let df = ctx.read_batches(part).map_err(|e| e.to_string())?;
                                copy_to_parts(&ctx, df, &dir, &schema, false).await
                            })
                        })
                        .collect();
                    for j in jobs {
                        j.await.map_err(|e| e.to_string())??;
                    }
                    Ok::<(), String>(())
                })?;
                return Self::publish_files(&tmp, &parts_dir, seq);
            }
        }
        // Unsorted inputs are sorted in runs of `cap` bytes; `keep` bytes of runs stay in memory.
        let limit = if inputs_sorted { env_usize("SPEEDYDB_MERGE_MEMORY_MB", 1024) } else { env_usize("SPEEDYDB_RESORT_MEMORY_MB", 4096).min(budget::budget().cap() >> 21) } << 20;
        let (cap, mut keep) = ((limit / 4).max(1 << 20), limit / 2);
        let keys: Vec<String> = sort.iter().map(|s| match &s.expr { datafusion::prelude::Expr::Column(c) => c.name.clone(), e => e.to_string() }).collect();
        let scratch = Scratch(parts_dir.join(format!("tmp-{seq:06}-runs")));
        let mut held = Vec::new();
        rt.block_on(async {
            let df = match (plan_batches, from_files) {
                (Some(b), _) => ctx.read_batches(b).map_err(|e| e.to_string())?,
                (None, Some(f)) if sort.is_empty() => ctx.read_table(listing_table(&ctx.state(), f, schema.clone())?).map_err(|e| e.to_string())?,
                (None, Some(f)) => {
                    // Parts are written sorted: one ordered scan per file, unioned, so the sort
                    // below plans as a streaming k-way merge (SortPreservingMergeExec), memory
                    // bounded by a few batches per file. A part from before ordered folds (sorted
                    // by dictionary id) only makes the merged file less ordered, never wrong.
                    let mut df: Option<datafusion::dataframe::DataFrame> = None;
                    for file in f {
                        let mut from: Vec<Arc<dyn datafusion::catalog::TableProvider>> = Vec::new();
                        if inputs_sorted && !unsorted.contains(file) {
                            from.push(sorted_listing_table(&ctx.state(), std::slice::from_ref(file), schema.clone(), sort.clone())?);
                        } else {
                            // sorted here first, in pieces that fit in memory
                            let runs = sorted_runs(ctx, file, &schema, self.schema.field(self.time_col).name(), &keys, cap, &mut keep, &scratch.0).await?;
                            held.extend(runs._held);
                            for r in runs.mem {
                                let m = datafusion::catalog::streaming::StreamingTable::try_new(schema.clone(), vec![Arc::new(MemRun(schema.clone(), r))]).map_err(|e| e.to_string())?;
                                from.push(Arc::new(m.with_sort_order(sort.clone())));
                            }
                            for r in runs.files {
                                from.push(sorted_listing_table(&ctx.state(), &[r], schema.clone(), sort.clone())?);
                            }
                        }
                        for lt in from {
                            let d = ctx.read_table(lt).map_err(|e| e.to_string())?;
                        df = Some(match df {
                            None => d,
                            Some(a) => a.union(d).map_err(|e| e.to_string())?,
                        });
                        }
                    }
                    df.ok_or("merge of no files")?
                }
                _ => unreachable!(),
            };
            let df = if sort.is_empty() { df } else { df.sort(sort).map_err(|e| e.to_string())? };

            let spb = part_spb() && crate::spb::file::supports(&schema).is_ok();
            let mut url = std::path::absolute(&tmp).map_err(|e| e.to_string())?.to_string_lossy().replace('\\', "/");
            url.push('/');
            let plan = if spb { Ok(df.logical_plan().clone()) } else { LogicalPlanBuilder::copy_to(df.logical_plan().clone(), url, format_as_file_type(Arc::new(VortexFormatFactory::new())), HashMap::new(), vec![])
                .and_then(|b| b.build()) }
                .map_err(|e| e.to_string())?;
            let phys = ctx.state().create_physical_plan(&plan).await.map_err(|e| e.to_string())?;
            if from_files.is_some() {
                let text = datafusion::physical_plan::displayable(phys.as_ref()).indent(false).to_string();
                if std::env::var_os("SPEEDYDB_MERGE_EXPLAIN").is_some() {
                    eprintln!("merge plan:\n{text}");
                }
                LAST_MERGE_PLAN.lock().unwrap().get_or_insert_with(HashMap::new).insert(self.dir.clone(), text);
            }
            if spb {
                return write_spb_plan(ctx, phys, &tmp, &schema, paced).await;
            }
            datafusion::physical_plan::collect(phys, ctx.task_ctx()).await.map(|_| ()).map_err(|e| e.to_string())
        })?;
        Self::publish_files(&tmp, &parts_dir, seq)
    }

    /// Moves the Vortex files written under `tmp` (in name order, subdirectories in name order
    /// first) to `parts/part-<seq>-<k>.vortex`, fsynced.
    fn publish_files(tmp: &Path, parts_dir: &Path, seq: u64) -> Result<Vec<PathBuf>, String> {
        let mut written = Vec::new();
        let mut entries: Vec<PathBuf> = std::fs::read_dir(tmp).map_err(|e| e.to_string())?.flatten().map(|e| e.path()).collect();
        entries.sort();
        for e in entries {
            if e.is_dir() {
                let mut inner: Vec<PathBuf> = std::fs::read_dir(&e).map_err(|e| e.to_string())?.flatten().map(|e| e.path()).filter(|p| is_part_file(p)).collect();
                inner.sort();
                written.extend(inner);
            } else if is_part_file(&e) {
                written.push(e);
            }
        }
        let mut out = Vec::new();
        for (k, f) in written.iter().enumerate() {
            // (write access: Windows flushes a file only through a handle that can write it)
            let ext = if is_spb(f) { crate::spb::file::EXT } else { "vortex" };
            let dst = parts_dir.join(format!("part-{seq:06}-{k}.{ext}"));
            std::fs::OpenOptions::new().write(true).open(f).and_then(|h| crate::format::sync_or_defer(&h, &dst)).map_err(|e| e.to_string())?;
            crate::storage::disk::rename(f, &dst).map_err(|e| e.to_string())?;
            out.push(dst);
        }
        let _ = crate::storage::disk::remove_dir_all(tmp);
        if crate::format::save_point_ms() == 0 {
            crate::format::fsync_dir(parts_dir).map_err(|e| e.to_string())?;
        }
        Ok(out)
    }

    /// Brings every row committed before the call into published parts, for statements that
    /// rewrite parts (DELETE, UPDATE, `drop_before`). `fold(1)` alone is not enough: when a
    /// background fold has claimed the tail and not yet published it, `fold(1)` returns at once
    /// and the statement missed those rows (the randomized transaction checker caught a DELETE
    /// and an UPDATE counting fewer rows than matched). So: fold what is unclaimed, then wait
    /// until no batch at or before the last transaction seen is left in the tail. A fold that
    /// failed leaves its rows claimable again, and the next round folds them here.
    fn fold_through(&self) -> Result<(), String> {
        let Some(hi) = self.state.read().unwrap().tail.last().map(|x| x.0) else {
            return Ok(());
        };
        loop {
            self.fold(1)?;
            let target = self.state.read().unwrap().fold_tickets;
            {
                let mut fs = self.fold.lock().unwrap();
                while fs.published < target {
                    fs = self.fold_turn.wait(fs).unwrap();
                }
            }
            if self.state.read().unwrap().tail.first().is_none_or(|x| x.0 > hi) {
                return Ok(());
            }
        }
    }

    /// Folds the unclaimed tail into a part when it holds at least `min_rows` rows. Returns rows
    /// folded. Folds pipeline: each claims the tail rows after those earlier folds claimed, does
    /// its sorting and writing without locks, then publishes in claim order (a later fold waits
    /// for the earlier ones), so two folds can run at once and parts stay in commit order. If a
    /// fold fails, the folds claimed after it abort too and the tail is claimable again.
    pub fn fold(&self, min_rows: usize) -> Result<usize, String> {
        let (nv, ng) = (self.value_cols.len(), self.group_cols.len());
        let started = Instant::now();
        // Under the lock only Arc clones: the copies happen after it is released.
        let (batches, rows, txn_hi, chunks, seq, ticket) = {
            let mut st = self.state.write().unwrap();
            let free = st.tail_rows - st.claimed_rows;
            if free == 0 || free < min_rows {
                return Ok(0);
            }
            let seq = st.next_seq;
            st.next_seq += 1;
            let (cb, cr) = (st.claimed_batches, st.claimed_rows);
            let batches: Vec<RecordBatch> = st.tail[cb..].iter().map(|x| x.1.clone()).collect();
            let txn_hi = st.tail.last().unwrap().0;
            let chunks = idx_rows_from(&st.tail_idx, cr);
            st.claimed_batches = st.tail.len();
            st.claimed_rows = st.tail_rows;
            let ticket = st.fold_tickets;
            st.fold_tickets += 1;
            (batches, free, txn_hi, chunks, seq, ticket)
        };
        let nb = batches.len();
        let r = self.fold_claimed(seq, batches, rows, chunks, nv, ng);
        // Publish (or abort) in claim order.
        let mut fs = self.fold.lock().unwrap();
        while fs.published != ticket {
            fs = self.fold_turn.wait(fs).unwrap();
        }
        let files_of = |ps: &[Arc<Part>]| -> Vec<PathBuf> { ps.iter().flat_map(|p| p.files.iter().cloned().chain([p.dash_file.clone(), index::proj_path(&p.dash_file)])).collect() };
        let out = match r {
            Ok(new) if !fs.failed => {
                let files = files_of(&new);
                let first_dash = new[0].dash_file.clone();
                let r = self.publish_fold(&mut fs, new, nb, rows, txn_hi);
                if r.is_err() && !self.state.read().unwrap().parts.iter().any(|p| p.dash_file == first_dash) {
                    // not published: its files go (the rows are folded again)
                    fs.trash.push((Instant::now(), files));
                }
                r
            }
            Ok(new) => {
                fs.trash.push((Instant::now(), files_of(&new)));
                Err("an earlier fold failed".into())
            }
            Err(e) => Err(e),
        };
        if out.is_err() {
            fs.failed = true;
        }
        fs.published += 1;
        {
            let mut st = self.state.write().unwrap();
            if fs.failed && st.fold_tickets == fs.published {
                // every fold in flight has aborted: their rows are claimable again
                st.claimed_batches = 0;
                st.claimed_rows = 0;
                fs.failed = false;
            }
        }
        self.fold_turn.notify_all();
        let rows = out?;
        self.empty_trash(&mut fs, false);
        self.stats.folds.fetch_add(1, Ordering::Relaxed);
        let secs = started.elapsed().as_secs_f64().max(1e-3);
        let now = (rows as f64 / secs) as u64;
        let old = self.stats.fold_rows_per_s.load(Ordering::Relaxed);
        self.stats.fold_rows_per_s.store(if old == 0 { now } else { (old * 3 + now) / 4 }, Ordering::Relaxed);
        Ok(rows)
    }

    /// The work of one fold, without locks: sort, write the Vortex file and the index.
    /// The work of one fold, without locks: a part per partition its rows fall in (one part
    /// when parts are not time-ranged), in partition order.
    fn fold_claimed(&self, seq: u64, batches: Vec<RecordBatch>, rows: usize, chunks: Vec<Arc<IndexCols>>, nv: usize, ng: usize) -> Result<Vec<Arc<Part>>, String> {
        let idx = concat_idx(&chunks, nv, ng);
        drop(chunks);
        debug_assert_eq!(idx.len(), rows);
        let keys: Option<Vec<i64>> = self.spec.partition.map(|_| idx.t.iter().map(|&t| self.partition_of(t).unwrap_or(0)).collect());
        let split = keys.as_ref().is_some_and(|k| k.iter().any(|&x| x != k[0]));
        if !split {
            return Ok(vec![self.fold_part(seq, batches, rows, idx, nv, ng)?]);
        }
        let keys = keys.unwrap();
        // rows by partition, each in arrival order
        let mut by: BTreeMap<i64, Vec<u32>> = BTreeMap::new();
        for (i, &k) in keys.iter().enumerate() {
            by.entry(k).or_default().push(i as u32);
        }
        let schema = self.schema.clone();
        let all = datafusion::arrow::compute::concat_batches(&schema, &batches).map_err(|e| e.to_string())?;
        drop(batches);
        let mut out = Vec::with_capacity(by.len());
        for (n, (_, rows_of)) in by.into_iter().enumerate() {
            let s = if n == 0 {
                seq
            } else {
                let mut st = self.state.write().unwrap();
                st.next_seq += 1;
                st.next_seq - 1
            };
            let take = datafusion::arrow::array::UInt32Array::from(rows_of.clone());
            let b = datafusion::arrow::compute::take_record_batch(&all, &take).map_err(|e| e.to_string())?;
            let sub = permute_idx(&idx, &rows_of);
            match self.fold_part(s, vec![b], rows_of.len(), sub, nv, ng) {
                Ok(p) => out.push(p),
                Err(e) => {
                    // the parts written so far are not published: their files go
                    for p in out {
                        for f in p.files.iter().chain([&p.dash_file]) {
                            let _ = crate::storage::disk::remove_file(f);
                        }
                    }
                    return Err(e);
                }
            }
        }
        Ok(out)
    }

    /// Writes one part from a fold's rows: ordered (see `fold_order`), Vortex and `.dash`.
    fn fold_part(&self, seq: u64, mut batches: Vec<RecordBatch>, rows: usize, mut idx: IndexCols, nv: usize, ng: usize) -> Result<Arc<Part>, String> {
        let trace = std::env::var_os("SPEEDYDB_FOLD_TRACE").is_some();
        let t0 = std::time::Instant::now();
        // The sort holds a second copy of the rows and the index: reserve it from the budget
        // (waits while compactions or queries hold the memory).
        let copy: usize = batches.iter().map(|b| b.get_array_memory_size()).sum::<usize>() + rows * (8 + 8 * nv + 4 * ng);
        // Batches and index chunks are appended together under the state lock, so row i of
        // the batches is row i of the index: one permutation orders both.
        let mut t_perm = t0.elapsed();
        let rank = {
            let mut fs = self.fold.lock().unwrap();
            self.ranks(&mut fs)
        };
        let order = self.fold_order;
        let mut _mem = None;
        // Time order: rows from several clients arrive nearly in time order; a strict sort would
        // copy every column on almost every fold, so arrival order is kept while granules' time
        // ranges stay tight (`time_spread_ok`) and merges sort the part anyway.
        let keep = self.is_replacing() || (order == SortParts::Time && sort_parts_mode() == SortParts::Group && time_spread_ok(&idx.t));
        if let Some(perm) = if keep { None } else { fold_pool().install(|| sort_perm(&idx, order, &rank)) } {
            // only when the rows need reordering (time order: when they arrived out of order)
            _mem = Some(budget::budget().reserve(copy));
            t_perm = t0.elapsed();
            batches = fold_pool().install(|| permute_batches(&batches, &perm))?;
            idx = fold_pool().install(|| permute_idx(&idx, &perm));
        }
        let t_sort = t0.elapsed();
        // The index is written while the Vortex file is.
        let dash_file = self.dir.join("parts").join(format!("part-{seq:06}.dash"));
        let (files, dash) = std::thread::scope(|s| {
            let d = s.spawn(|| index::write_dash(&dash_file, &idx, &index::build_granules(&idx)));
            let f = self.write_vortex(seq, Some(batches), None);
            (f, d.join().unwrap_or_else(|_| Err("index writer panicked".into())))
        });
        let (files, ()) = (files?, dash?);
        drop(idx);
        let t_write = t0.elapsed();
        let dash = Arc::new(self.open_dash(&dash_file)?);
        if trace {
            eprintln!("fold {seq}: {rows} rows, order {:?}, copy {:?}, vortex+dash {:?}, total {:?}", t_perm, t_sort - t_perm, t_write - t_sort, t0.elapsed());
        }
        Ok(Arc::new(Part { seq, rows: rows as u64, files, dash_file, dash, merged_from: vec![], sorted: !self.is_replacing() && order == sort_parts_mode() && order != SortParts::Off, made: Instant::now(), spb: Default::default() }))
    }

    /// Makes a fold's part visible and drops its rows from the tail (the oldest claimed ones).
    fn publish_fold(&self, fs: &mut FoldState, new: Vec<Arc<Part>>, nb: usize, rows: usize, txn_hi: u64) -> Result<usize, String> {
        crate::fault::crash("fold_files_written");
        // With save points the MANIFEST (and the dictionaries, and the files' fsyncs) wait for
        // the next one; the WAL keeps these rows until then.
        let save = match crate::format::save_point_ms() {
            0 => true,
            ms => fs.saved_at.is_none_or(|t| t.elapsed() >= Duration::from_millis(ms)),
        };
        if save {
            // Dictionaries first (the part's ids must resolve), one writer at a time (under `fs`).
            let (mut parts, next) = {
                let st = self.state.read().unwrap();
                (st.parts.clone(), st.next_seq)
            };
            parts.extend(new.iter().cloned());
            self.write_manifest_at(&parts, txn_hi, next, Some("fold_dicts_written"))?;
            crate::fault::crash("fold_manifest_written");
            fs.saved_at = Some(Instant::now());
            fs.unsaved = false;
        } else {
            fs.unsaved = true;
        }
        {
            let mut st = self.state.write().unwrap();
            st.parts.extend(new);
            st.tail.drain(..nb);
            st.tail_rows -= rows;
            st.claimed_batches -= nb;
            st.claimed_rows -= rows;
            st.tail_idx = idx_rows_from(&st.tail_idx, rows);
            st.hwm = txn_hi;
        }
        if save {
            self.prune_wal(fs, txn_hi)?;
        }
        Ok(rows)
    }

    /// Deletes the WAL segments whose every record is in a part the MANIFEST names (`hwm`: its
    /// high-water mark), then marks a new boundary.
    fn prune_wal(&self, fs: &mut FoldState, hwm: u64) -> Result<(), String> {
        if let Some(w) = &self.wal {
            if let Some((seq_mark, txn_bound)) = fs.wal_mark {
                if hwm + 1 >= txn_bound {
                    w.prune_before(seq_mark)?;
                    crate::fault::crash("fold_wal_pruned");
                    fs.wal_mark = None;
                }
            }
            if fs.wal_mark.is_none() {
                fs.wal_mark = Some(w.rotate_marked()?);
            }
        }
        Ok(())
    }

    /// A save point when folds published since the last one are not in the MANIFEST and (unless
    /// `now`) the interval has passed: their files fsynced, the MANIFEST written, the WAL pruned.
    /// True when one was made.
    pub fn save_point(&self, now: bool) -> Result<bool, String> {
        let mut fs = self.fold.lock().unwrap();
        let due = fs.saved_at.is_none_or(|t| t.elapsed() >= Duration::from_millis(crate::format::save_point_ms()));
        if !fs.unsaved || !(now || due) {
            return Ok(false);
        }
        let (parts, hwm, next) = {
            let st = self.state.read().unwrap();
            (st.parts.clone(), st.hwm, st.next_seq)
        };
        // the crash points of a fold's MANIFEST write: a save point is where it happens now
        self.write_manifest_at(&parts, hwm, next, Some("fold_dicts_written"))?;
        crate::fault::crash("fold_manifest_written");
        fs.saved_at = Some(Instant::now());
        fs.unsaved = false;
        self.prune_wal(&mut fs, hwm)?;
        Ok(true)
    }

    fn empty_trash(&self, fs: &mut FoldState, all: bool) {
        let grace = Duration::from_secs(60);
        // (files that a transaction reading an earlier moment may still open stay)
        let first = self.moments.lock().unwrap().iter().filter(|x| x.1.strong_count() > 0).map(|x| x.0).min();
        fs.trash.retain(|(t, files)| {
            if all || (t.elapsed() >= grace && first.is_none_or(|f| f > *t)) {
                for f in files {
                    let _ = crate::storage::disk::remove_file(f);
                    skip::remove_for(f);
                }
                false
            } else {
                true
            }
        });
    }

    /// Group ranks for sorting (cached; recomputed when the dictionary has grown).
    fn ranks(&self, fs: &mut FoldState) -> Arc<Vec<u32>> {
        if self.group_cols.is_empty() {
            return Arc::new(Vec::new());
        }
        let d = self.dicts.read().unwrap();
        let keys = &d[0].keys;
        if fs.ranks.0 != keys.len() {
            fs.ranks = (keys.len(), fold_pool().install(|| key_ranks(keys)));
        }
        Arc::new(fs.ranks.1.clone())
    }

    /// Re-sorts one unsorted part (an adopted file) into (group, time) order: the Vortex file
    /// by a full (spilling) sort, the index by `sort_perm`. Time slices then prune granules
    /// instead of reading them all, and the part can be merged. Returns whether one was sorted.
    /// (Rows tied on group and time may sit in a different order in the file than in the index;
    /// nothing reads file rows by index position.)
    pub fn resort(&self) -> Result<bool, String> {
        self.resort_with(2 * merge_settle())
    }

    fn resort_with(&self, wait: Duration) -> Result<bool, String> {
        if self.is_replacing() {
            // Latest-version tables must keep commit order inside every part for tie-breaking.
            return Ok(false);
        }
        let _one = self.merging.lock().unwrap();
        let (failed, now) = {
            let fs = self.fold.lock().unwrap();
            (fs.resort_failed.clone(), fs.merge_failed.clone())
        };
        // A time-ordered fold's part goes to a merge (sorted with its neighbours); one no merge
        // takes (too big for one) is sorted here once it has waited `2 * settle`.
        let Some(old) = self.state.read().unwrap().parts.iter().find(|p| !p.sorted && !failed.contains(&p.seq) && (now.contains(&p.seq) || !(self.own_part(p) && p.made.elapsed() < wait))).cloned() else { return Ok(false) };
        let (nv, ng) = (self.value_cols.len(), self.group_cols.len());
        let _mem = budget::budget().reserve(2 * old.rows as usize * (8 + 8 * nv + 4 * ng));
        let rank = self.ranks(&mut self.fold.lock().unwrap());
        let mut idx = old.dash.read_all()?;
        let mode = sort_parts_mode();
        let seq = {
            let mut st = self.state.write().unwrap();
            st.next_seq += 1;
            st.next_seq - 1
        };
        let new = match sort_perm(&idx, mode, &rank) {
            None => Arc::new(Part { seq: old.seq, rows: old.rows, files: old.files.clone(), dash_file: old.dash_file.clone(), dash: old.dash.clone(), merged_from: old.merged_from.clone(), sorted: true, made: Instant::now(), spb: Default::default() }),
            Some(perm) => {
                idx = sort_pool().install(|| permute_idx(&idx, &perm));
                let dash_file = self.dir.join("parts").join(format!("part-{seq:06}.dash"));
                let (files, built) = std::thread::scope(|s| {
                    let d = s.spawn(|| index::write_dash(&dash_file, &idx, &index::build_granules(&idx)));
                    let f = self.write_vortex_sorted(seq, None, Some(&old.files), false, &[]);
                    (f, d.join().unwrap_or_else(|_| Err("index writer panicked".into())))
                });
                let r = files.and_then(|f| built.map(|()| f));
                let files = match r {
                    Ok(f) => f,
                    Err(e) => {
                        // Not retried for this part (it stays unsorted and readable).
                        let _ = crate::storage::disk::remove_file(&dash_file);
                        let _ = crate::storage::disk::remove_dir_all(self.dir.join("parts").join(format!("tmp-{seq:06}")));
                        self.fold.lock().unwrap().resort_failed.insert(old.seq);
                        return Err(format!("part {}: {e} (left unsorted)", old.seq));
                    }
                };
                let dash = Arc::new(self.open_dash(&dash_file)?);
                Arc::new(Part { seq, rows: old.rows, files, dash_file, dash, merged_from: vec![old.seq], sorted: true, made: Instant::now(), spb: Default::default() })
            }
        };
        let mut fs = self.fold.lock().unwrap();
        let (mut cur, hwm, next) = {
            let st = self.state.read().unwrap();
            (st.parts.clone(), st.hwm, st.next_seq)
        };
        let at = cur.iter().position(|p| Arc::ptr_eq(p, &old)).ok_or("resorted part vanished")?;
        let replaced = !Arc::ptr_eq(&new.dash, &old.dash);
        cur[at] = new;
        self.write_manifest(&cur, hwm, next)?;
        self.state.write().unwrap().parts = cur;
        if replaced {
            // Adopted files are the user's: only our own part files are deleted.
            let ours: Vec<PathBuf> = old.files.iter().filter(|f| f.starts_with(self.dir.join("parts"))).cloned().chain([old.dash_file.clone(), index::proj_path(&old.dash_file)]).collect();
            fs.trash.push((Instant::now(), ours));
        }
        Ok(true)
    }

    /// Sorts every time-ordered fold's part into (group, time) order now, by merges (and by
    /// `resort` for parts too big to merge), without waiting for `merge_settle`. Returns the parts
    /// sorted.
    pub fn sort_fresh(&self) -> Result<usize, String> {
        let mut n = 0;
        loop {
            let left = self.state.read().unwrap().parts.iter().filter(|p| !p.sorted && self.own_part(p)).count();
            if left == 0 {
                return Ok(n);
            }
            if self.merge_with(Duration::ZERO)? == 0 && !self.resort_with(Duration::ZERO)? {
                return Err(format!("{left} unsorted parts left"));
            }
            n += left - self.state.read().unwrap().parts.iter().filter(|p| !p.sorted && self.own_part(p)).count();
        }
    }

    /// The partition of a time in index units (`Spec::partition`), or None when parts are not
    /// time-ranged.
    pub fn partition_of(&self, t: i64) -> Option<i64> {
        let p = self.spec.partition?;
        let secs = match self.schema.field(self.time_col).data_type() {
            DataType::Timestamp(TimeUnit::Second, _) => t,
            DataType::Timestamp(TimeUnit::Millisecond, _) | DataType::Date64 => t.div_euclid(1000),
            DataType::Timestamp(TimeUnit::Microsecond, _) => t.div_euclid(1_000_000),
            DataType::Timestamp(TimeUnit::Nanosecond, _) => t.div_euclid(1_000_000_000),
            DataType::Date32 => t.saturating_mul(86_400),
            _ => return None,
        };
        Some(p.of_secs(secs))
    }

    /// The partition all of a part's rows are in, if one (parts from before partitioning, or
    /// adopted files, may span several: None).
    fn part_partition(&self, p: &Part) -> Option<i64> {
        let (lo, hi) = p.dash.granules.iter().fold((i64::MAX, i64::MIN), |(a, b), g| (a.min(g.t_lo), b.max(g.t_hi)));
        if lo > hi {
            return None;
        }
        let a = self.partition_of(lo)?;
        (self.partition_of(hi)? == a).then_some(a)
    }

    /// The time column's value `secs` seconds before now, in index units (`time_values`), for
    /// a date or timestamp time column.
    pub fn time_units_ago(&self, secs: u64) -> Option<i64> {
        use datafusion::arrow::datatypes::TimeUnit;
        let now = std::time::SystemTime::now().duration_since(std::time::UNIX_EPOCH).ok()?;
        let at = now.checked_sub(Duration::from_secs(secs))?;
        Some(match self.schema.field(self.time_col).data_type() {
            DataType::Timestamp(TimeUnit::Second, _) => at.as_secs() as i64,
            DataType::Timestamp(TimeUnit::Millisecond, _) | DataType::Date64 => at.as_millis() as i64,
            DataType::Timestamp(TimeUnit::Microsecond, _) => at.as_micros() as i64,
            DataType::Timestamp(TimeUnit::Nanosecond, _) => at.as_nanos() as i64,
            DataType::Date32 => (at.as_secs() / 86_400) as i64,
            _ => return None,
        })
    }

    /// Drops every row whose time (in index units, `time_values`) is before `cut`: parts wholly
    /// before it go, parts it splits are rewritten without those rows (one at a time, in the
    /// same order, so a sorted part stays sorted), rows still in the tail are folded first. Rows
    /// committed while it runs are kept. Returns rows dropped. (TTL, and SQL `DELETE FROM t
    /// WHERE time < x`; like ClickHouse's TTL and DROP PARTITION, without partition keys.)
    pub fn drop_before(&self, cut: i64) -> Result<u64, String> {
        self.fold_through()?;
        let _one = self.merging.lock().unwrap();
        let parts = self.state.read().unwrap().parts.clone();
        let bounds = |p: &Part| p.dash.granules.iter().fold((i64::MAX, i64::MIN), |(a, b), g| (a.min(g.t_lo), b.max(g.t_hi)));
        let mut gone: Vec<u64> = Vec::new();
        let mut rewritten: Vec<(u64, Arc<Part>)> = Vec::new();
        let mut dropped = 0u64;
        let tname = datafusion::prelude::ident(self.schema.field(self.time_col).name().as_str());
        // the cut as a value of the time column's type, for the Vortex filter
        let cut_val = {
            let a: ArrayRef = Arc::new(datafusion::arrow::array::Int64Array::from(vec![cut]));
            let t = self.schema.field(self.time_col).data_type();
            let a = if *t == DataType::Date32 { cast(&cast(&a, &DataType::Int32).map_err(|e| e.to_string())?, t) } else { cast(&a, t) }.map_err(|e| e.to_string())?;
            datafusion::scalar::ScalarValue::try_from_array(&a, 0).map_err(|e| e.to_string())?
        };
        for p in &parts {
            let (lo, hi) = bounds(p);
            if p.rows == 0 || lo >= cut {
                continue;
            }
            if hi < cut {
                gone.push(p.seq);
                dropped += p.rows;
                continue;
            }
            // split: keep rows at or after the cut, in the same order
            let idx = p.dash.read_all()?;
            let keep: Vec<usize> = (0..idx.len()).filter(|&i| idx.t[i] >= cut).collect();
            let kept = IndexCols {
                t: keep.iter().map(|&i| idx.t[i]).collect(),
                v: idx.v.iter().map(|c| keep.iter().map(|&i| c[i]).collect()).collect(),
                g: idx.g.iter().map(|c| keep.iter().map(|&i| c[i]).collect()).collect(),
                totals: Default::default(),
                t_bounds: Default::default(),
            };
            drop(idx);
            let seq = {
                let mut st = self.state.write().unwrap();
                st.next_seq += 1;
                st.next_seq - 1
            };
            let dash_file = self.dir.join("parts").join(format!("part-{seq:06}.dash"));
            let filter = tname.clone().gt_eq(datafusion::prelude::lit(cut_val.clone()));
            let (files, built) = std::thread::scope(|s| {
                let d = s.spawn(|| index::write_dash(&dash_file, &kept, &index::build_granules(&kept)));
                (self.write_filtered(seq, &p.files, p.sorted, filter), d.join().unwrap_or_else(|_| Err("index writer panicked".into())))
            });
            let (files, ()) = (files?, built?);
            let dash = Arc::new(self.open_dash(&dash_file)?);
            if dash.rows != kept.len() as u64 {
                return Err(format!("drop_before: part {} index has {} rows, kept {}", p.seq, dash.rows, kept.len()));
            }
            dropped += p.rows - kept.len() as u64;
            rewritten.push((p.seq, Arc::new(Part { seq, rows: kept.len() as u64, files, dash_file, dash, merged_from: vec![], sorted: p.sorted, made: p.made, spb: Default::default() })));
        }
        if gone.is_empty() && rewritten.is_empty() {
            return Ok(0);
        }
        let mut fs = self.fold.lock().unwrap();
        let (cur, hwm, next) = {
            let st = self.state.read().unwrap();
            (st.parts.clone(), st.hwm, st.next_seq)
        };
        let mut old_files = Vec::new();
        let mut out = Vec::with_capacity(cur.len());
        for p in cur {
            let replaced = rewritten.iter().find(|r| r.0 == p.seq).map(|r| r.1.clone());
            if gone.contains(&p.seq) || replaced.is_some() {
                if self.own_part(&p) {
                    old_files.extend(p.files.iter().cloned().chain([p.dash_file.clone(), index::proj_path(&p.dash_file)]));
                } else {
                    old_files.extend([p.dash_file.clone(), index::proj_path(&p.dash_file)]);
                }
            }
            if let Some(r) = replaced {
                if r.rows > 0 {
                    out.push(r);
                }
            } else if !gone.contains(&p.seq) {
                out.push(p);
            }
        }
        self.write_manifest(&out, hwm, next)?;
        self.state.write().unwrap().parts = out;
        fs.trash.push((Instant::now(), old_files));
        self.stats.rows_dropped.fetch_add(dropped, Ordering::Relaxed);
        Ok(dropped)
    }

    /// `DELETE FROM t WHERE pred`: rows for which `pred` is true go (NULL keeps a row). Returns
    /// the rows deleted. See `rewrite`.
    pub fn delete_where(&self, pred: datafusion::prelude::Expr) -> Result<u64, String> {
        txn::may_write()?;
        let n = self.rewrite(pred, None)?;
        txn::confirmed()?;
        Ok(n)
    }

    /// `UPDATE t SET c = e, .. WHERE pred`: rows for which `pred` is true get the new values
    /// (`set`: column position and expression over the old row). Returns the rows updated. The
    /// time column and dedup keys cannot be set (the SQL layer refuses them).
    pub fn update_where(&self, pred: datafusion::prelude::Expr, set: Vec<(usize, datafusion::prelude::Expr)>) -> Result<u64, String> {
        if set.iter().any(|(c, _)| *c == self.time_col) {
            return Err(format!("UPDATE {}: the time column cannot be set", self.name));
        }
        txn::may_write()?;
        let n = self.rewrite(pred, Some(set))?;
        txn::confirmed()?;
        Ok(n)
    }

    /// DELETE and UPDATE, copy-on-write: each part holding matching rows is rewritten as a new
    /// part (without them, or with them changed), parts whose rows all match are dropped, and
    /// all of it is published with one MANIFEST write: the statement is atomic and durable, and
    /// readers see the table before it or after it. Untouched parts are not read twice or
    /// written. Rows still in the tail are folded first; rows committed while it runs are kept.
    /// (Deletion vectors, which avoid the rewrite, are a later step.)
    fn rewrite(&self, pred: datafusion::prelude::Expr, set: Option<Vec<(usize, datafusion::prelude::Expr)>>) -> Result<u64, String> {
        use datafusion::prelude::lit;
        self.fold_through()?;
        let _one = self.merging.lock().unwrap();
        let parts = self.state.read().unwrap().parts.clone();
        let hit = datafusion::functions::expr_fn::coalesce(vec![pred, lit(false)]);
        let (rt, ctx) = io();
        let mut gone: Vec<u64> = Vec::new();
        let mut rewritten: Vec<(u64, Arc<Part>)> = Vec::new();
        let mut changed = 0u64;
        for p in &parts {
            if p.rows == 0 || p.files.is_empty() {
                continue;
            }
            let n = rt.block_on(async {
                let lt = listing_table(&ctx.state(), &p.files, self.schema.clone())?;
                ctx.read_table(lt).and_then(|d| d.filter(hit.clone())).map_err(|e| e.to_string())?.count().await.map_err(|e| e.to_string())
            })? as u64;
            if n == 0 {
                continue;
            }
            changed += n;
            if n == p.rows && set.is_none() {
                gone.push(p.seq);
                continue;
            }
            let seq = {
                let mut st = self.state.write().unwrap();
                st.next_seq += 1;
                st.next_seq - 1
            };
            let (files, sorted) = match &set {
                None => (self.write_filtered(seq, &p.files, p.sorted, !hit.clone())?, p.sorted),
                Some(set) => {
                    let parts_dir = self.dir.join("parts");
                    let tmp = parts_dir.join(format!("tmp-{seq:06}"));
                    let _ = crate::storage::disk::remove_dir_all(&tmp);
                    std::fs::create_dir_all(&tmp).map_err(|e| e.to_string())?;
                    rt.block_on(async {
                        let lt = listing_table(&ctx.state(), &p.files, self.schema.clone())?;
                        let base = ctx.read_table(lt).map_err(|e| e.to_string())?;
                        let kept = base.clone().filter(!hit.clone()).map_err(|e| e.to_string())?;
                        let cols: Vec<datafusion::prelude::Expr> = self
                            .schema
                            .fields()
                            .iter()
                            .enumerate()
                            .map(|(i, f)| match set.iter().find(|(c, _)| *c == i) {
                                Some((_, e)) => datafusion::prelude::cast(e.clone(), f.data_type().clone()).alias(f.name()),
                                None => datafusion::prelude::ident(f.name().as_str()),
                            })
                            .collect();
                        let upd = base.filter(hit.clone()).and_then(|d| d.select(cols)).map_err(|e| e.to_string())?;
                        copy_to_parts(ctx, kept.union(upd).map_err(|e| e.to_string())?, &tmp, &self.schema, false).await
                    })?;
                    // changed rows go where they fall: the part is re-sorted later
                    (Self::publish_files(&tmp, &parts_dir, seq)?, false)
                }
            };
            let idx = self.index_of_files(&files)?;
            let dash_file = self.dir.join("parts").join(format!("part-{seq:06}.dash"));
            index::write_dash(&dash_file, &idx, &index::build_granules(&idx))?;
            let dash = Arc::new(self.open_dash(&dash_file)?);
            let rows = idx.len() as u64;
            let expect = if set.is_some() { p.rows } else { p.rows - n };
            if dash.rows != rows || rows != expect {
                return Err(format!("rewrite of part {}: {} rows written, {expect} expected", p.seq, dash.rows));
            }
            rewritten.push((p.seq, Arc::new(Part { seq, rows, files, dash_file, dash, merged_from: vec![], sorted, made: p.made, spb: Default::default() })));
        }
        if gone.is_empty() && rewritten.is_empty() {
            return Ok(changed);
        }
        if set.is_some() {
            self.persist_dicts()?;
        }
        let mut fs = self.fold.lock().unwrap();
        let (cur, hwm, next) = {
            let st = self.state.read().unwrap();
            (st.parts.clone(), st.hwm, st.next_seq)
        };
        let mut old_files = Vec::new();
        let mut out = Vec::with_capacity(cur.len());
        for p in cur {
            let replaced = rewritten.iter().find(|r| r.0 == p.seq).map(|r| r.1.clone());
            if gone.contains(&p.seq) || replaced.is_some() {
                if self.own_part(&p) {
                    old_files.extend(p.files.iter().cloned().chain([p.dash_file.clone(), index::proj_path(&p.dash_file)]));
                } else {
                    old_files.extend([p.dash_file.clone(), index::proj_path(&p.dash_file)]);
                }
            }
            match replaced {
                Some(r) if r.rows > 0 => out.push(r),
                Some(_) => {}
                None if !gone.contains(&p.seq) => out.push(p),
                None => {}
            }
        }
        self.write_manifest(&out, hwm, next)?;
        self.state.write().unwrap().parts = out;
        fs.trash.push((Instant::now(), old_files));
        if set.is_none() {
            self.stats.rows_dropped.fetch_add(changed, Ordering::Relaxed);
        }
        Ok(changed)
    }

    /// The index columns of a part's files, read in the files' row order.
    fn index_of_files(&self, files: &[PathBuf]) -> Result<IndexCols, String> {
        use futures::StreamExt;
        static ONE: OnceLock<SessionContext> = OnceLock::new();
        // one partition, and each file declared sorted (nothing here relies on that): only then
        // do scans return a file's rows in its order
        let ctx = ONE.get_or_init(|| SessionContext::new_with_config(datafusion::prelude::SessionConfig::new().with_target_partitions(1)));
        let order = vec![datafusion::prelude::ident(self.schema.field(self.time_col).name().as_str()).sort(true, true)];
        let (rt, _) = io();
        let proj: Vec<String> = std::iter::once(self.time_col).chain(self.value_cols.iter().copied()).chain(self.group_cols.iter().copied()).map(|c| self.schema.field(c).name().clone()).collect();
        let (nv, ng) = (self.value_cols.len(), self.group_cols.len());
        rt.block_on(async {
            let mut out = IndexCols::new(nv, ng);
            for f in files {
                let lt = sorted_listing_table(&ctx.state(), std::slice::from_ref(f), self.schema.clone(), order.clone())?;
                let df = ctx.read_table(lt).and_then(|d| d.select_columns(&proj.iter().map(String::as_str).collect::<Vec<_>>())).map_err(|e| e.to_string())?;
                let mut s = df.execute_stream().await.map_err(|e| e.to_string())?;
                while let Some(b) = s.next().await {
                    let b = b.map_err(|e| e.to_string())?;
                    out.extend(&self.encode_index_cols(&b, 0, 1, 1 + nv)?);
                }
            }
            Ok(out)
        })
    }

    /// The rows of `files` that pass `keep`, written as part `seq` in the same order: a sorted
    /// part through one ordered scan per file and a streaming merge, an unsorted one as read.
    fn write_filtered(&self, seq: u64, files: &[PathBuf], sorted: bool, keep: datafusion::prelude::Expr) -> Result<Vec<PathBuf>, String> {
        let (rt, ctx) = io();
        let parts_dir = self.dir.join("parts");
        let tmp = parts_dir.join(format!("tmp-{seq:06}"));
        let _ = crate::storage::disk::remove_dir_all(&tmp);
        std::fs::create_dir_all(&tmp).map_err(|e| e.to_string())?;
        let name = |c: usize| datafusion::prelude::ident(self.schema.field(c).name().as_str());
        let order: Vec<datafusion::logical_expr::SortExpr> = match (sorted, sort_parts_mode()) {
            (true, SortParts::Group) => self.group_cols.first().map(|&g| name(g)).into_iter().chain([name(self.time_col)]).map(|e| e.sort(true, true)).collect(),
            (true, SortParts::Time) => vec![name(self.time_col).sort(true, true)],
            _ => vec![],
        };
        rt.block_on(async {
            if order.is_empty() {
                // rows as they lie in the files, one after the other (`drop_before` keeps the
                // index's rows in that order); an order must be declared for a file to be read so
                let ctx = in_order(ctx);
                let by_time = vec![name(self.time_col).sort(true, true)];
                for (i, f) in files.iter().enumerate() {
                    let to = tmp.join(format!("{i:03}"));
                    std::fs::create_dir_all(&to).map_err(|e| e.to_string())?;
                    let lt = sorted_listing_table(&ctx.state(), std::slice::from_ref(f), self.schema.clone(), by_time.clone())?;
                    let df = ctx.read_table(lt).and_then(|d| d.filter(keep.clone())).map_err(|e| e.to_string())?;
                    copy_to_parts(&ctx, df, &to, &self.schema, false).await?;
                }
                return Ok(());
            }
            let df = {
                let mut df: Option<datafusion::dataframe::DataFrame> = None;
                for f in files {
                    let lt = sorted_listing_table(&ctx.state(), std::slice::from_ref(f), self.schema.clone(), order.clone())?;
                    let d = ctx.read_table(lt).and_then(|d| d.filter(keep.clone())).map_err(|e| e.to_string())?;
                    df = Some(match df {
                        None => d,
                        Some(a) => a.union(d).map_err(|e| e.to_string())?,
                    });
                }
                df.ok_or("no files")?.sort(order.clone()).map_err(|e| e.to_string())?
            };
            copy_to_parts(ctx, df, &tmp, &self.schema, false).await
        })?;
        Self::publish_files(&tmp, &parts_dir, seq)
    }

    /// Whether the part's files are ours (written by a fold or merge), not adopted files.
    fn own_part(&self, p: &Part) -> bool {
        let dir = self.dir.join("parts");
        !p.files.is_empty() && p.files.iter().all(|f| f.starts_with(&dir))
    }

    /// Merges one run of adjacent small parts (at least 4, each under `merge_small_rows`, at most
    /// `merge_max_rows` together) into one part. Returns how many parts were merged (0: none).
    /// True when this table keeps the latest row per `replace_key` (`ReplacingMergeTree`).
    pub fn is_replacing(&self) -> bool {
        self.spec.replace_key.as_ref().is_some_and(|k| !k.is_empty())
    }

    /// `(key_col_indices, optional_version_col_index)` for replacing tables.
    pub fn replacing_cols(&self) -> Option<(Vec<usize>, Option<usize>)> {
        let keys = self.spec.replace_key.as_ref().filter(|k| !k.is_empty())?;
        let key_idx: Vec<usize> = keys.iter().filter_map(|k| self.schema.index_of(k).ok()).collect();
        if key_idx.len() != keys.len() {
            return None;
        }
        let ver_idx = self.spec.version.as_ref().and_then(|v| self.schema.index_of(v).ok());
        Some((key_idx, ver_idx))
    }

    pub fn merge(&self) -> Result<usize, String> {
        self.merge_with(merge_settle())
    }

    fn merge_with(&self, settle: Duration) -> Result<usize, String> {
        let _one = self.merging.lock().unwrap();
        let failed = {
            let fs = self.fold.lock().unwrap();
            if fs.merge_wait.is_some_and(|(t, _)| Instant::now() < t) {
                return Ok(0);
            }
            fs.merge_failed.clone()
        };
        let all = self.state.read().unwrap().parts.clone();
        // Parts merge only with parts of their own partition (time-ranged parts; one group of
        // all parts otherwise), in list order within it.
        let mut groups: BTreeMap<Option<i64>, Vec<usize>> = BTreeMap::new();
        for (i, p) in all.iter().enumerate() {
            groups.entry(self.part_partition(p)).or_default().push(i);
        }
        let mut chosen: Option<Vec<usize>> = None;
        for pos in groups.values() {
            let parts: Vec<Arc<Part>> = pos.iter().map(|&i| all[i].clone()).collect();
            if let Some((a, b)) = self.pick_merge_run(&parts, settle, &failed) {
                chosen = Some(pos[a..b].to_vec());
                break;
            }
        }
        let Some(chosen) = chosen else { return Ok(0) };
        let run: Vec<Arc<Part>> = chosen.iter().map(|&i| all[i].clone()).collect();
        let r = self.merge_run(run.clone());
        let mut fs = self.fold.lock().unwrap();
        match &r {
            Ok(_) => fs.merge_wait = None,
            // the same merge would fail again: its unsorted parts are sorted one by one first
            // (`resort`), and the next try waits, longer each time
            Err(_) => {
                fs.merge_failed.extend(run.iter().filter(|p| !p.sorted).map(|p| p.seq));
                let wait = fs.merge_wait.map_or(Duration::from_secs(1), |w| (w.1 * 2).min(Duration::from_secs(300)));
                fs.merge_wait = Some((Instant::now() + wait, wait));
            }
        }
        r
    }

    /// The run of parts to merge next among `parts` (one partition's, in list order), as a range.
    fn pick_merge_run(&self, parts: &[Arc<Part>], settle: Duration, failed: &std::collections::HashSet<u64>) -> Option<(usize, usize)> {
        let mut best: Option<(usize, usize)> = None;
        let mut i = 0;
        // Merged parts are also capped by file bytes (SPEEDYDB_MERGE_MAX_MB, default 2048): wide
        // rows (105 ClickBench columns) reach gigabytes long before `merge_max_rows`, and a merge's
        // memory grows with its output.
        let max_bytes = (env_usize("SPEEDYDB_MERGE_MAX_MB", 2048) as u64) << 20;
        let file_bytes = |p: &Part| p.files.iter().map(|f| std::fs::metadata(f).map_or(0, |m| m.len())).sum::<u64>();
        // A run is merged once it holds 4 parts, or holds a time-ordered fold's part (not yet in
        // (group, time) order) that has waited `merge_settle` for neighbours: those are sorted
        // into order here, so group queries on fresh rows prune like on older ones.
        while i < parts.len() {
            let mut j = i;
            let (mut rows, mut bytes) = (0u64, 0u64);
            let mut fresh = false;
            while j < parts.len() && (parts[j].sorted || (self.own_part(&parts[j]) && !failed.contains(&parts[j].seq))) && parts[j].rows < self.merge_small_rows && rows + parts[j].rows <= self.merge_max_rows && j - i < 32 {
                let b = file_bytes(&parts[j]);
                if j > i && bytes + b > max_bytes {
                    break;
                }
                fresh |= !parts[j].sorted && parts[j].made.elapsed() >= settle;
                rows += parts[j].rows;
                bytes += b;
                j += 1;
            }
            if j - i >= 4 || (j > i && fresh) {
                best = Some((i, j));
                break;
            }
            i = j.max(i + 1);
        }
        // Larger parts merge by tiers (like ClickHouse's levels): 4 adjacent sorted parts of the
        // same size tier (a tier is 4x the one below, from `merge_small_rows`) make one part of
        // the next, up to SPEEDYDB_MERGE_TIER_MAX_ROWS (default 4x `merge_max_rows`). Index and
        // Vortex merges both stream, so memory does not grow with the parts; each row is rewritten
        // once per tier, and a long run ends with a few large parts instead of many 8M-row ones.
        if best.is_none() {
            let tier_max = env_usize("SPEEDYDB_MERGE_TIER_MAX_ROWS", 0) as u64;
            let tier_max = if tier_max == 0 { 4 * self.merge_max_rows } else { tier_max };
            let small = self.merge_small_rows.max(1);
            let tier = |r: u64| if r < small { 0 } else { 1 + ((r / small).ilog2() / 2) };
            let allow_unsorted = self.is_replacing();
            let mut i = 0;
            while i < parts.len() {
                let lv = tier(parts[i].rows);
                let mut j = i;
                let (mut rows, mut bytes) = (0u64, 0u64);
                while j < parts.len() && j - i < 4 && (parts[j].sorted || allow_unsorted) && tier(parts[j].rows) == lv && rows + parts[j].rows <= tier_max {
                    let b = file_bytes(&parts[j]);
                    if j > i && bytes + b > 2 * max_bytes {
                        break;
                    }
                    rows += parts[j].rows;
                    bytes += b;
                    j += 1;
                }
                if lv > 0 && j - i == 4 {
                    best = Some((i, j));
                    break;
                }
                i += 1;
            }
        }
        best
    }

    /// Compacts a contiguous commit-order run of parts for a latest-version table, dropping
    /// superseded versions on disk while keeping tie-break commit order intact.
    fn merge_replacing_run(&self, run: Vec<Arc<Part>>, key_cols: Vec<usize>, ver_col: Option<usize>) -> Result<usize, String> {
        use datafusion::datasource::TableProvider;
        use futures::StreamExt;
        let run = &run[..];
        let seq = {
            let mut st = self.state.write().unwrap();
            st.next_seq += 1;
            st.next_seq - 1
        };
        let (nv, ng) = (self.value_cols.len(), self.group_cols.len());
        let dash_file = self.dir.join("parts").join(format!("part-{seq:06}.dash"));
        let parts_dir = self.dir.join("parts");
        let tmp = parts_dir.join(format!("tmp-{seq:06}"));
        let _ = crate::storage::disk::remove_dir_all(&tmp);
        std::fs::create_dir_all(&tmp).map_err(|e| e.to_string())?;

        let (rt, ctx) = io();
        let schema = self.schema.clone();
        let built: Result<(Vec<PathBuf>, u64), String> = (|| {
            if crate::fault::fail("part_write") {
                return Err("injected failure writing a part".into());
            }
            let cap = (env_usize("SPEEDYDB_PART_SPB_MB", 512) as u64).max(1) << 20;
            rt.block_on(async {
                let mut ordered: Vec<Arc<dyn datafusion::physical_plan::ExecutionPlan>> = Vec::with_capacity(run.len());
                for p in run {
                    if p.files.iter().all(|f| is_spb(f)) {
                        let opened = p.spb_files(&schema)?;
                        let t = crate::spb::table::SpbTable::of_files(opened).and_then(|t| t.with_schema(schema.clone()))?;
                        ordered.push(t.scan(&ctx.state(), None, &[], None).await.map_err(|e| e.to_string())?);
                    } else {
                        let lt = listing_table(&ctx.state(), &p.files, schema.clone())?;
                        ordered.push(lt.scan(&ctx.state(), None, &[], None).await.map_err(|e| e.to_string())?);
                    }
                }
                let exec = Arc::new(replacing::LatestVersionExec::new(ordered, schema.clone(), key_cols, ver_col, None).map_err(|e| e.to_string())?);
                let mut stream = datafusion::physical_plan::execute_stream(exec, ctx.task_ctx()).map_err(|e| e.to_string())?;
                let mut w_dash = index::DashWriter::create(&dash_file, nv, ng)?;
                let mut w_spb: Option<crate::spb::file::Writer> = None;
                let mut n_files = 0usize;
                let mut compacted_rows = 0u64;
                while let Some(b) = stream.next().await {
                    let b = b.map_err(|e| e.to_string())?;
                    if b.num_rows() == 0 {
                        continue;
                    }
                    let b = if b.schema().fields() == schema.fields() { b } else { RecordBatch::try_new(schema.clone(), b.columns().to_vec()).map_err(|e| e.to_string())? };
                    let idx_chunk = self.encode_index(&b)?;
                    w_dash.push(&idx_chunk)?;
                    if w_spb.is_none() {
                        let mut wr = crate::spb::file::Writer::create(&tmp.join(format!("part_{n_files:05}.{}", crate::spb::file::EXT)), schema.clone())?;
                        wr.set_paced();
                        w_spb = Some(wr);
                        n_files += 1;
                    }
                    let cur = w_spb.as_mut().unwrap();
                    tokio::task::block_in_place(|| cur.write(&b))?;
                    compacted_rows += b.num_rows() as u64;
                    if cur.bytes() >= cap {
                        let done = w_spb.take().unwrap();
                        tokio::task::block_in_place(|| done.finish_with(false))?;
                    }
                }
                if let Some(done) = w_spb {
                    tokio::task::block_in_place(|| done.finish_with(false))?;
                }
                w_dash.finish()?;
                let new_files = Self::publish_files(&tmp, &parts_dir, seq)?;
                Ok((new_files, compacted_rows))
            })
        })();

        let (new_files, compacted_rows) = match built {
            Ok(v) => v,
            Err(e) => {
                let _ = crate::storage::disk::remove_dir_all(&tmp);
                let _ = crate::storage::disk::remove_file(&dash_file);
                let _ = crate::storage::disk::remove_file(&dash_file.with_extension("dash.blocks"));
                let _ = crate::storage::disk::remove_file(&index::proj_path(&dash_file));
                return Err(e);
            }
        };
        let dash = Arc::new(self.open_dash(&dash_file)?);
        if dash.rows != compacted_rows {
            return Err(format!("replacing merge {seq}: index has {} rows, compacted {compacted_rows}", dash.rows));
        }
        let merged = Arc::new(Part { seq, rows: compacted_rows, files: new_files, dash_file, dash, merged_from: run.iter().map(|p| p.seq).collect(), sorted: false, made: Instant::now(), spb: Default::default() });
        let mut fs = self.fold.lock().unwrap();
        let (mut cur, hwm, next) = {
            let st = self.state.read().unwrap();
            (st.parts.clone(), st.hwm, st.next_seq)
        };
        let at = cur.iter().position(|p| Arc::ptr_eq(p, &run[0])).ok_or("merged part vanished")?;
        cur.retain(|p| !run.iter().any(|r| Arc::ptr_eq(p, r)));
        if cur.len() + run.len() != self.state.read().unwrap().parts.len() {
            return Err("merge: parts changed under the merge".into());
        }
        cur.insert(at.min(cur.len()), merged);
        crate::fault::crash("merge_files_written");
        self.write_manifest(&cur, hwm, next)?;
        crate::fault::crash("merge_manifest_written");
        self.state.write().unwrap().parts = cur;
        let old: Vec<PathBuf> = run.iter().flat_map(|p| p.files.iter().cloned().chain([p.dash_file.clone(), index::proj_path(&p.dash_file)])).collect();
        fs.trash.push((Instant::now(), old));
        self.stats.merges.fetch_add(1, Ordering::Relaxed);
        Ok(run.len())
    }

    /// Merges `run` (parts of the table, not necessarily adjacent) into one part, published in
    /// place of the first. Returns how many were merged.
    fn merge_run(&self, run: Vec<Arc<Part>>) -> Result<usize, String> {
        if let Some((key_cols, ver_col)) = self.replacing_cols() {
            return self.merge_replacing_run(run, key_cols, ver_col);
        }
        let run = &run[..];
        let seq = {
            let mut st = self.state.write().unwrap();
            st.next_seq += 1;
            st.next_seq - 1
        };
        let files: Vec<PathBuf> = run.iter().flat_map(|p| p.files.iter().cloned()).collect();
        let unsorted_files: Vec<PathBuf> = run.iter().filter(|p| !p.sorted).flat_map(|p| p.files.iter().cloned()).collect();
        let unsorted_rows: u64 = run.iter().filter(|p| !p.sorted).map(|p| p.rows).sum();
        let (nv, ng) = (self.value_cols.len(), self.group_cols.len());
        let rows: u64 = run.iter().map(|p| p.rows).sum();
        let row_bytes = 8 + 8 * nv + 4 * ng;
        let rank = self.ranks(&mut self.fold.lock().unwrap());
        let dash_file = self.dir.join("parts").join(format!("part-{seq:06}.dash"));
        // The merged Vortex file holds the same rows in the same order, (group, time) by its own
        // columns, from a streaming merge of the sorted parts (see `write_vortex`); the index is
        // merged the same way, a granule per input at a time (`index::merge_sorted`), unless
        // SPEEDYDB_MERGE_STREAM=0 (the whole merged index in memory, sorted at once).
        let stream = std::env::var("SPEEDYDB_MERGE_STREAM").map_or(true, |v| v != "0");
        let mode = sort_parts_mode();
        // (an unsorted input's index is sorted in memory: twice its rows while permuting)
        let _mem = budget::budget().reserve(if stream { (run.len() + 10) * index::GRANULE * row_bytes + 2 * unsorted_rows as usize * row_bytes } else { 2 * rows as usize * row_bytes });
        let index_job = || -> Result<(), String> {
            if stream {
                let mut w = index::DashWriter::create(&dash_file, nv, ng)?;
                if mode == SortParts::Off {
                    for p in run {
                        w.push(&p.dash.read_all()?)?;
                    }
                } else {
                    let mut inputs = Vec::with_capacity(run.len());
                    for p in run {
                        inputs.push(if p.sorted {
                            index::MergeInput::Dash(p.dash.as_ref())
                        } else {
                            let idx = p.dash.read_all()?;
                            index::MergeInput::Mem(match sort_pool().install(|| sort_perm(&idx, mode, &rank)) {
                                Some(perm) => sort_pool().install(|| permute_idx(&idx, &perm)),
                                None => idx,
                            })
                        });
                    }
                    index::merge_inputs(&inputs, &rank, mode == SortParts::Group, &mut w)?;
                }
                w.finish()
            } else {
                let mut idx = IndexCols::new(nv, ng);
                for p in run {
                    idx.extend(&p.dash.read_all()?);
                }
                if let Some(perm) = sort_pool().install(|| sort_perm(&idx, mode, &rank)) {
                    idx = sort_pool().install(|| permute_idx(&idx, &perm));
                }
                index::write_dash(&dash_file, &idx, &index::build_granules(&idx))
            }
        };
        // The index is merged while the Vortex files are.
        let (new_files, built) = std::thread::scope(|s| {
            let d = s.spawn(index_job);
            let f = if crate::fault::fail("part_write") { Err("injected failure writing a part".into()) } else { self.write_vortex_sorted(seq, None, Some(&files), true, &unsorted_files) };
            (f, d.join().unwrap_or_else(|_| Err("index merge panicked".into())))
        });
        let (new_files, ()) = match (new_files, built) {
            (Ok(f), Ok(())) => (f, ()),
            (f, b) => {
                // what a failed merge wrote goes
                let parts = self.dir.join("parts");
                let _ = crate::storage::disk::remove_dir_all(parts.join(format!("tmp-{seq:06}")));
                let mut left = vec![dash_file.clone(), dash_file.with_extension("dash.blocks"), index::proj_path(&dash_file)];
                left.extend(f.iter().flatten().cloned());
                left.iter().for_each(|p| drop(crate::storage::disk::remove_file(p)));
                return Err(f.err().or(b.err()).unwrap_or_default());
            }
        };
        let dash = Arc::new(self.open_dash(&dash_file)?);
        if dash.rows != rows {
            return Err(format!("merge {seq}: index has {} rows, parts {rows}", dash.rows));
        }
        let merged = Arc::new(Part { seq, rows, files: new_files, dash_file, dash, merged_from: run.iter().map(|p| p.seq).collect(), sorted: sort_parts_mode() != SortParts::Off, made: Instant::now(), spb: Default::default() });
        // Publish under the fold lock (fold publishes take it too).
        let mut fs = self.fold.lock().unwrap();
        let (mut cur, hwm, next) = {
            let st = self.state.read().unwrap();
            (st.parts.clone(), st.hwm, st.next_seq)
        };
        // Folds only append, and merges (and drops) run one at a time: the run's parts are all
        // still there. The merged part takes the first one's place.
        let at = cur.iter().position(|p| Arc::ptr_eq(p, &run[0])).ok_or("merged part vanished")?;
        cur.retain(|p| !run.iter().any(|r| Arc::ptr_eq(p, r)));
        if cur.len() + run.len() != {
            let st = self.state.read().unwrap();
            st.parts.len()
        } {
            return Err("merge: parts changed under the merge".into());
        }
        cur.insert(at.min(cur.len()), merged);
        crate::fault::crash("merge_files_written");
        self.write_manifest(&cur, hwm, next)?;
        crate::fault::crash("merge_manifest_written");
        self.state.write().unwrap().parts = cur;
        let old: Vec<PathBuf> = run.iter().flat_map(|p| p.files.iter().cloned().chain([p.dash_file.clone(), index::proj_path(&p.dash_file)])).collect();
        fs.trash.push((Instant::now(), old));
        self.stats.merges.fetch_add(1, Ordering::Relaxed);
        Ok(run.len())
    }

    /// Background maintenance: folds when the tail is big enough, merges small parts.
    pub fn start_background(self: &Arc<Self>) {
        // Fold workers sized from the backlog, pipelined (see `fold`): worker 0 folds every
        // `fold_rows`; worker w of N (N = cores / 4, 1 to 4) folds only when at least w/N of the
        // tail limit waits unclaimed, so extra folds start as the backlog grows and their parts
        // are large (no small parts to merge). Each fold reserves its copy from the memory budget,
        // so rows in flight stay bounded. (Extra workers that folded every 2M rows measured
        // slower: 1.43M vs 3.43M rows/s at 500M rows.) SPEEDYDB_FOLD_WORKERS overrides N, for
        // measurements only.
        let n = fold_workers();
        for w in 0..n {
            let t = Arc::downgrade(self);
            std::thread::Builder::new()
                .name(format!("speedydb-gtable-fold-{w}"))
                .spawn(move || {
                    background_priority();
                    let mut last_fold = Instant::now();
                    loop {
                        std::thread::sleep(Duration::from_millis(50));
                        let Some(t) = t.upgrade() else { return };
                        // Fold full tails at once; fold a small tail after 2 s of quiet too, so a
                        // trickle of rows reaches disk (and the WAL stays short).
                        let idle = w == 0 && last_fold.elapsed() > Duration::from_secs(2);
                        let min = if w > 0 {
                            (t.max_tail_rows * w / n).max(t.fold_rows)
                        } else if idle {
                            1
                        } else {
                            t.fold_rows
                        };
                        if w == 0
                            && let Err(e) = t.save_point(idle)
                        {
                            eprintln!("table {}: save point failed: {e}", t.name);
                        }
                        match t.fold(min) {
                            Ok(n) if n > 0 => last_fold = Instant::now(),
                            Ok(_) => {
                                if idle {
                                    last_fold = Instant::now();
                                }
                            }
                            Err(e) => eprintln!("table {}: fold failed: {e}", t.name),
                        }
                    }
                })
                .expect("spawn fold thread");
        }
        // Merges on their own thread: a long merge never holds up folds.
        let t = Arc::downgrade(self);
        std::thread::Builder::new()
            .name("speedydb-gtable-merge".into())
            .spawn(move || {
                background_priority();
                // Merges and re-sorts are deferrable: they wait while read queries run
                // (dashboards during ingest compete with them for cores), for up to
                // SPEEDYDB_MERGE_YIELD_MS (default 1000) at a time, and not at all while the table
                // has over 32 parts or its merge debt is over the limit (parts pile up otherwise:
                // under a steady query load a 5 s yield let ~1000 small parts build up).
                let max_yield = Duration::from_millis(env_usize("SPEEDYDB_MERGE_YIELD_MS", 1000) as u64);
                let mut yielding: Option<Instant> = None;
                let mut last_ttl: Option<Instant> = None;
                loop {
                std::thread::sleep(Duration::from_millis(200));
                let Some(t) = t.upgrade() else { return };
                if QUERIES_RUNNING.load(Ordering::Relaxed) > 0 && t.part_count() <= 32 && t.unsorted_rows() < t.debt_limit() {
                    let since = *yielding.get_or_insert_with(Instant::now);
                    if since.elapsed() < max_yield {
                        continue;
                    }
                }
                yielding = None;
                t.warm_pinned();
                // TTL: at most once a minute
                if t.spec.ttl_secs > 0 && last_ttl.is_none_or(|x: Instant| x.elapsed() > Duration::from_secs(60)) {
                    last_ttl = Some(Instant::now());
                    if let Some(cut) = t.time_units_ago(t.spec.ttl_secs) {
                        if let Err(e) = t.drop_before(cut) {
                            eprintln!("table {}: dropping rows past the ttl failed: {e}", t.name);
                        }
                    }
                }
                match t.resort() {
                    Ok(true) => continue,
                    Ok(false) => {}
                    Err(e) => eprintln!("table {}: re-sorting a part failed: {e}", t.name),
                }
                if let Err(e) = t.merge() {
                    eprintln!("table {}: merge failed: {e}", t.name);
                }
                match t.build_skip() {
                    Ok(_) => {}
                    Err(e) => eprintln!("table {}: building a skip index failed: {e}", t.name),
                }
                }
            })
            .expect("spawn merge thread");
    }

    /// Whether column `c` is declared with a skip index of this kind.
    pub fn has_skip(&self, c: usize, kind: skip::Kind) -> bool {
        self.skip_cols.contains(&(c, kind))
    }

    /// Skip indexes of the current parts' files, by (file name, column, kind).
    pub fn skips(&self) -> HashMap<(String, usize, skip::Kind), Arc<skip::SkipCol>> {
        self.skips.read().unwrap().clone()
    }

    /// Loads or builds one missing skip index (one part file, one column) and forgets those of
    /// files gone; Ok(true) when it did one. On the merge thread.
    pub fn build_skip(&self) -> Result<bool, String> {
        if self.skip_cols.is_empty() {
            return Ok(false);
        }
        let parts = self.state.read().unwrap().parts.clone();
        let live: std::collections::HashSet<String> = parts.iter().flat_map(|p| p.files.iter()).map(|f| file_name(f)).collect();
        self.skips.write().unwrap().retain(|k, _| live.contains(&k.0));
        for p in parts.iter().filter(|p| p.files.len() == 1) {
            let f = &p.files[0];
            for &(c, kind) in &self.skip_cols {
                let key = (file_name(f), c, kind);
                if self.skips.read().unwrap().contains_key(&key) {
                    continue;
                }
                let side = skip::side_path(f, c, kind);
                let sc = match skip::load(&side, kind, p.rows) {
                    Some(sc) => sc,
                    None => {
                        let sc = self.build_skip_col(f, c, kind, p.rows)?;
                        skip::save(&side, &sc, p.rows)?;
                        sc
                    }
                };
                // only while the part is still current (a merge may have replaced it)
                if self.state.read().unwrap().parts.iter().any(|q| q.seq == p.seq) {
                    self.skips.write().unwrap().insert(key, Arc::new(sc));
                }
                return Ok(true);
            }
        }
        Ok(false)
    }

    /// Reads column `c` of one part file in file order (an ordered scan: one partition, the
    /// file declared sorted so Vortex reads its chunks in sequence) into a skip index.
    fn build_skip_col(&self, f: &Path, c: usize, kind: skip::Kind, rows: u64) -> Result<skip::SkipCol, String> {
        use futures::StreamExt;
        let (rt, _) = io();
        let ctx = resort_ctx();
        let name = self.schema.field(c).name().clone();
        let order = vec![datafusion::prelude::ident(self.schema.field(self.time_col).name().as_str()).sort(true, true)];
        rt.block_on(async {
            let lt = sorted_listing_table(&ctx.state(), &[f.to_path_buf()], self.schema.clone(), order)?;
            let df = ctx.read_table(lt).map_err(|e| e.to_string())?.select_columns(&[&name]).map_err(|e| e.to_string())?;
            let mut stream = df.execute_stream().await.map_err(|e| e.to_string())?;
            let mut b = skip::Builder::new(kind);
            while let Some(batch) = stream.next().await {
                let batch = batch.map_err(|e| e.to_string())?;
                b.push(batch.column(0))?;
            }
            let (sc, n) = b.finish();
            if n != rows {
                return Err(format!("{}: read {n} rows, the part has {rows}", f.display()));
            }
            Ok(sc)
        })
    }

    /// A part's index, pinned if the table is (`Spec::pin`).
    fn open_dash(&self, path: &Path) -> Result<DashPart, String> {
        let d = DashPart::open(path)?;
        Ok(if self.spec.pin { d.pinned() } else { d })
    }

    /// Decodes the blocks of pinned parts not yet resident (on the merge thread).
    fn warm_pinned(&self) {
        if !self.spec.pin {
            return;
        }
        let parts = self.state.read().unwrap().parts.clone();
        for p in parts {
            p.dash.warm();
        }
    }

    /// `{"name":..,"rows":..,...}` for /health and /t/<name>/info.
    pub fn info_json(&self) -> String {
        // Lock order: `fold` before `state` (a fold holds `fold` while it waits to write `state`).
        let (resort_failed, fold_published) = {
            let fs = self.fold.lock().unwrap();
            (fs.resort_failed.len(), fs.published)
        };
        let st = self.state.read().unwrap();
        let part_rows: u64 = st.parts.iter().map(|p| p.rows).sum();
        let fields: Vec<String> = self.schema.fields().iter().map(|f| format!("{{\"name\":\"{}\",\"type\":\"{}\"}}", crate::server::json_escape(f.name()), f.data_type())).collect();
        let names = |v: &[String]| v.iter().map(|x| format!("\"{}\"", crate::server::json_escape(x))).collect::<Vec<_>>().join(",");
        format!(
            "{{\"name\":\"{}\",\"rows\":{},\"part_rows\":{part_rows},\"tail_rows\":{},\"parts\":{},\"unsorted_parts\":{},\"resort_failed\":{},\"folds_in_flight\":{},\"fold_workers\":{},\"granules\":{},\"durable\":{},\"time\":\"{}\",\"values\":[{}],\"groups\":[{}],\"group_counts\":[{}],\"folds\":{},\"merges\":{},\"busy_rejections\":{},\"delayed_commits\":{},\"delay_ms\":{},\"fold_rows_per_s\":{},\"queued_commits\":{},\"queue_ms\":{},\"queued_rows\":{},\"unsorted_rows\":{},\"debt_delays\":{},\"duplicates_dropped\":{},\"rows_dropped\":{},\"wal\":{},\"memory_used_mb\":{},\"memory_cap_mb\":{},\"memory_waits\":{},\"pinned\":{},\"pinned_mb\":{},\"workload\":{{\"time_projections\":{},\"parts_wanting_projection\":{},\"queries_wanting_projection\":{},\"queries_from_projection\":{}}},\"columns\":[{}]}}",
            crate::server::json_escape(&self.name),
            part_rows + st.tail_rows as u64,
            st.tail_rows,
            st.parts.len(),
            st.parts.iter().filter(|p| !p.sorted).count(),
            resort_failed,
            st.fold_tickets.saturating_sub(fold_published),
            fold_workers(),
            st.parts.iter().map(|p| p.dash.granules.len()).sum::<usize>(),
            self.wal.is_some(),
            crate::server::json_escape(&self.spec.time),
            names(&self.spec.values),
            names(&self.spec.groups),
            self.dicts.read().unwrap().iter().map(|d| d.keys.len().to_string()).collect::<Vec<_>>().join(","),
            self.stats.folds.load(Ordering::Relaxed),
            self.stats.merges.load(Ordering::Relaxed),
            self.stats.busy_rejections.load(Ordering::Relaxed),
            self.stats.delayed_commits.load(Ordering::Relaxed),
            self.stats.delay_ms.load(Ordering::Relaxed),
            self.stats.fold_rows_per_s.load(Ordering::Relaxed),
            self.stats.queued_commits.load(Ordering::Relaxed),
            self.stats.queue_ms.load(Ordering::Relaxed),
            self.stats.queued_rows.load(Ordering::Relaxed),
            st.parts.iter().filter(|p| !p.sorted && self.own_part(p)).map(|p| p.rows).sum::<u64>(),
            self.stats.debt_delays.load(Ordering::Relaxed),
            self.stats.duplicates_dropped.load(Ordering::Relaxed),
            self.stats.rows_dropped.load(Ordering::Relaxed),
            self.wal.as_ref().map_or("null".to_string(), |w| {
                let s = &w.stats;
                let l = |a: &AtomicU64| a.load(Ordering::Relaxed);
                format!(
                    "{{\"mb\":{:.1},\"records\":{},\"syncs\":{},\"write_ms\":{},\"sync_ms\":{}}}",
                    l(&s.bytes) as f64 / 1048576.0,
                    l(&s.records),
                    l(&s.syncs),
                    l(&s.write_us) / 1000,
                    l(&s.sync_us) / 1000
                )
            }),
            budget::budget().used() >> 20,
            budget::budget().cap() >> 20,
            budget::budget().waits.load(Ordering::Relaxed),
            self.spec.pin,
            st.parts.iter().map(|p| p.dash.pinned_bytes()).sum::<usize>() >> 20,
            st.parts.iter().filter(|p| p.dash.time_projection().is_some()).count(),
            st.parts.iter().filter(|p| p.dash.time_projection().is_none() && p.dash.proj_demand.load(Ordering::Relaxed) > 0).count(),
            st.parts.iter().map(|p| p.dash.proj_demand.load(Ordering::Relaxed)).sum::<u64>(),
            st.parts.iter().map(|p| p.dash.proj_used.load(Ordering::Relaxed)).sum::<u64>(),
            fields.join(",")
        )
    }

    /// Converts a 4-column `.spdb` dashboard file into a general table at `dir` (which must not
    /// hold one): columns `ts u32, series_id u32, region_id u32, val f32`, roles
    /// `time=ts; value=val; group=series_id,region_id`, rows folded into sorted parts with their
    /// `.dash` index. The same dashboard then runs on the general engine. Returns rows.
    pub fn import_spdb(spdb: &Path, dir: &Path) -> Result<usize, String> {
        Self::import_spdb_with_live(spdb, None, dir)
    }

    /// `import_spdb`, then the rows of the old server's live store (`<file>.spdb.live`: parts
    /// and WAL), after the base rows in commit order.
    pub fn import_spdb_with_live(spdb: &Path, live: Option<&Path>, dir: &Path) -> Result<usize, String> {
        use datafusion::arrow::array::{Float32Array, UInt32Array};
        if dir.join("table.spec").exists() {
            return Err(format!("{}: a table is already there", dir.display()));
        }
        let ct = crate::encoding::v2::load_any(spdb).map_err(|e| format!("{}: {e}", spdb.display()))?;
        let schema = parse_schema("ts:u32,series_id:u32,region_id:u32,val:f32")?;
        let spec = Spec { time: "ts".into(), values: vec!["val".into()], groups: vec!["series_id".into(), "region_id".into()], pin: false, bloom: vec![], ngram: vec![], ttl_secs: 0, dedup: None, unique: false, partition: None, replace_key: None, version: None };
        // Not durable: the rows are folded to parts (and the manifest) as they go; an
        // interrupted import leaves a directory to delete and import again.
        let t = GTable::open("import", dir, Some(spec), Some(schema.clone()), false)?;
        let step = (t.max_tail_rows / 2).clamp(1, 8_000_000);
        let mut total = 0;
        let mut add = |ts: &[u32], series: &[u32], region: &[u32], val: &[f32]| -> Result<(), String> {
            let mut a = 0;
            while a < ts.len() {
                let b = (a + step).min(ts.len());
                let batch = RecordBatch::try_new(
                    schema.clone(),
                    vec![
                        Arc::new(UInt32Array::from(ts[a..b].to_vec())),
                        Arc::new(UInt32Array::from(series[a..b].to_vec())),
                        Arc::new(UInt32Array::from(region[a..b].to_vec())),
                        Arc::new(Float32Array::from(val[a..b].to_vec())),
                    ],
                )
                .map_err(|e| e.to_string())?;
                t.commit(batch)?;
                t.fold(1)?;
                total += b - a;
                a = b;
            }
            Ok(())
        };
        add(&ct.timestamp, &ct.series_id, &ct.region_id, &ct.value)?;
        drop(ct);
        if let Some(live) = live.filter(|d| d.join("parts").exists() || d.join("wal").exists()) {
            let (parts, batches) = crate::storage::read_live_store(live)?;
            for p in parts {
                add(&p.timestamp, &p.series_id, &p.region_id, &p.value)?;
            }
            for b in batches {
                add(&b.timestamp, &b.series_id, &b.region_id, &b.value)?;
            }
        }
        while t.merge()? > 0 {}
        Ok(total)
    }

    /// The general table that stands for a `.spdb` file: `<file>.table/`, imported on first use
    /// (with the rows of `<file>.live/`, the old server's live store, which is then renamed
    /// `<file>.live.imported`). The import goes to a temporary directory first, so an
    /// interrupted one is started again.
    pub fn table_dir_for_spdb(spdb: &Path) -> Result<PathBuf, String> {
        let s = spdb.display().to_string();
        let dir = PathBuf::from(format!("{s}.table"));
        if dir.join("table.spec").exists() {
            return Ok(dir);
        }
        let tmp = PathBuf::from(format!("{s}.table.importing"));
        let _ = crate::storage::disk::remove_dir_all(&tmp);
        let live = PathBuf::from(format!("{s}.live"));
        let t0 = Instant::now();
        let rows = Self::import_spdb_with_live(spdb, Some(&live), &tmp)?;
        crate::format::rename_retry(&tmp, &dir).map_err(|e| format!("{} -> {}: {e}", tmp.display(), dir.display()))?;
        if live.exists() {
            crate::format::rename_retry(&live, Path::new(&format!("{s}.live.imported"))).map_err(|e| format!("{}: {e}", live.display()))?;
        }
        eprintln!("Imported {s} ({rows} rows) as a general table in {} in {} ms", dir.display(), t0.elapsed().as_millis());
        Ok(dir)
    }

    /// Parses a CSV body in the table's column order (or with a header line naming columns).
    pub fn parse_csv(&self, body: &[u8], header: bool) -> Result<RecordBatch, String> {
        use datafusion::arrow::csv::ReaderBuilder;
        let schema = if header {
            let first = body.split(|&c| c == b'\n').next().unwrap_or_default();
            let names: Vec<&str> = std::str::from_utf8(first).map_err(|e| e.to_string())?.trim_end_matches('\r').split(',').map(str::trim).collect();
            let fields = names
                .iter()
                .map(|n| self.schema.field_with_name(n).cloned().map_err(|_| format!("column {n:?} is not in table {}", self.name)))
                .collect::<Result<Vec<_>, _>>()?;
            Arc::new(Schema::new(fields))
        } else {
            self.schema.clone()
        };
        // Timestamps may come as integers (raw units) or as text: read them as text first.
        let read_schema = Arc::new(Schema::new(
            schema
                .fields()
                .iter()
                .map(|f| if matches!(f.data_type(), DataType::Timestamp(..)) { Field::new(f.name(), DataType::Utf8, true) } else { f.as_ref().clone() })
                .collect::<Vec<_>>(),
        ));
        // The reader preallocates for a whole batch: size it to the body, not to a fixed maximum.
        let lines = memchr_count(body) + 1;
        let r = ReaderBuilder::new(read_schema.clone())
            .with_header(header)
            .with_batch_size(lines.clamp(1, 1 << 20))
            .build(std::io::Cursor::new(body))
            .map_err(|e| format!("CSV: {e}"))?;
        let batches = r.collect::<Result<Vec<_>, _>>().map_err(|e| format!("CSV: {e}"))?;
        let b = datafusion::arrow::compute::concat_batches(&read_schema, &batches).map_err(|e| e.to_string())?;
        let mut cols = b.columns().to_vec();
        for (i, f) in schema.fields().iter().enumerate() {
            if let DataType::Timestamp(..) = f.data_type() {
                let ints = cast(&cols[i], &DataType::Int64).map_err(|e| e.to_string())?;
                cols[i] = if ints.null_count() == cols[i].null_count() {
                    cast(&ints, f.data_type())
                } else {
                    cast(&cols[i], f.data_type())
                }
                .map_err(|e| format!("column {}: {e}", f.name()))?;
            }
        }
        let b = RecordBatch::try_new(schema.clone(), cols).map_err(|e| e.to_string())?;
        self.conform(b)
    }

    /// Parses InfluxDB line protocol (as QuestDB and Telegraf send it) into one batch:
    /// `measurement,tag=v,... field=1.5,n=3i,s="text",b=t [timestamp]`, one row per line. Tags
    /// and fields fill the table's columns of those names (any missing: NULL; an unknown one is
    /// an error), the measurement is ignored (the URL names the table), and the timestamp, in
    /// `precision` units (n, u, ms or s; default n), fills the time column (now if absent).
    pub fn parse_ilp(&self, body: &[u8], precision: &str) -> Result<RecordBatch, String> {
        let text = std::str::from_utf8(body).map_err(|e| format!("line protocol: {e}"))?;
        let ns_per: i64 = match precision {
            "" | "n" | "ns" => 1,
            "u" | "us" => 1_000,
            "ms" => 1_000_000,
            "s" => 1_000_000_000,
            p => return Err(format!("precision={p}: expected n, u, ms or s")),
        };
        let nf = self.schema.fields().len();
        let mut cols: Vec<Vec<Option<String>>> = vec![Vec::new(); nf];
        let mut times: Vec<i64> = Vec::new();
        let now_ns = std::time::SystemTime::now().duration_since(std::time::UNIX_EPOCH).map_or(0, |d| d.as_nanos() as i64);
        // splits on `sep` outside double quotes, honouring backslash escapes
        fn split_unescaped(s: &str, sep: char) -> Vec<&str> {
            let (mut out, mut start, mut quoted, mut esc) = (Vec::new(), 0, false, false);
            for (i, c) in s.char_indices() {
                if esc {
                    esc = false;
                } else if c == '\\' {
                    esc = true;
                } else if c == '"' {
                    quoted = !quoted;
                } else if c == sep && !quoted {
                    out.push(&s[start..i]);
                    start = i + c.len_utf8();
                }
            }
            out.push(&s[start..]);
            out
        }
        fn unescape(s: &str) -> String {
            let mut out = String::with_capacity(s.len());
            let mut it = s.chars();
            while let Some(c) = it.next() {
                if c == '\\' {
                    if let Some(n) = it.next() {
                        out.push(n);
                    }
                } else {
                    out.push(c);
                }
            }
            out
        }
        for (ln, line) in text.lines().enumerate() {
            let line = line.trim_end_matches('\r');
            if line.trim().is_empty() || line.starts_with('#') {
                continue;
            }
            let bad = |what: &str| format!("line protocol, line {}: {what}", ln + 1);
            let parts = split_unescaped(line, ' ');
            let parts: Vec<&str> = parts.into_iter().filter(|p| !p.is_empty()).collect();
            if parts.len() < 2 || parts.len() > 3 {
                return Err(bad("expected `measurement[,tags] fields [timestamp]`"));
            }
            let row = times.len();
            for c in cols.iter_mut() {
                c.push(None);
            }
            let mut set = |k: &str, v: String| -> Result<(), String> {
                let k = unescape(k);
                let i = self.schema.index_of(&k).map_err(|_| bad(&format!("column {k:?} is not in table {}", self.name)))?;
                if i == self.time_col {
                    return Err(bad(&format!("{k} is the time column: give it as the line's timestamp")));
                }
                cols[i][row] = Some(v);
                Ok(())
            };
            let mut series = split_unescaped(parts[0], ',').into_iter();
            series.next(); // the measurement
            for tag in series {
                let (k, v) = tag.split_once('=').ok_or_else(|| bad("tag without ="))?;
                set(k, unescape(v))?;
            }
            for field in split_unescaped(parts[1], ',') {
                let (k, v) = field.split_once('=').ok_or_else(|| bad("field without ="))?;
                let v = if let Some(q) = v.strip_prefix('"').and_then(|x| x.strip_suffix('"')) {
                    unescape(q)
                } else if let Some(i) = v.strip_suffix('i').or_else(|| v.strip_suffix('u')) {
                    i.to_string()
                } else {
                    match v {
                        "t" | "T" | "true" | "True" | "TRUE" => "true".into(),
                        "f" | "F" | "false" | "False" | "FALSE" => "false".into(),
                        x => x.to_string(),
                    }
                };
                set(k, v)?;
            }
            let ns = match parts.get(2) {
                Some(ts) => ts.trim().parse::<i64>().map_err(|_| bad("timestamp is not an integer"))?.checked_mul(ns_per).ok_or_else(|| bad("timestamp out of range"))?,
                None => now_ns,
            };
            times.push(ns);
        }
        // the time column in its own units
        let tf = self.schema.field(self.time_col);
        let tvals: Vec<i64> = match tf.data_type() {
            DataType::Timestamp(TimeUnit::Second, _) => times.iter().map(|x| x.div_euclid(1_000_000_000)).collect(),
            DataType::Timestamp(TimeUnit::Millisecond, _) | DataType::Date64 => times.iter().map(|x| x.div_euclid(1_000_000)).collect(),
            DataType::Timestamp(TimeUnit::Microsecond, _) => times.iter().map(|x| x.div_euclid(1_000)).collect(),
            DataType::Timestamp(TimeUnit::Nanosecond, _) => times,
            DataType::Date32 => times.iter().map(|x| x.div_euclid(86_400_000_000_000)).collect(),
            // integer time columns take the timestamp as given, in `precision` units
            _ => times.iter().map(|x| x / ns_per).collect(),
        };
        let t: ArrayRef = Arc::new(datafusion::arrow::array::Int64Array::from(tvals));
        let t = if *tf.data_type() == DataType::Date32 { cast(&cast(&t, &DataType::Int32).map_err(|e| e.to_string())?, tf.data_type()) } else { cast(&t, tf.data_type()) }.map_err(|e| format!("column {}: {e}", tf.name()))?;
        let mut fields = Vec::with_capacity(nf);
        let mut arrays: Vec<ArrayRef> = Vec::with_capacity(nf);
        for (i, f) in self.schema.fields().iter().enumerate() {
            if i == self.time_col {
                fields.push(f.as_ref().clone());
                arrays.push(t.clone());
            } else if cols[i].iter().any(|x| x.is_some()) {
                fields.push(Field::new(f.name(), DataType::Utf8, true));
                arrays.push(Arc::new(datafusion::arrow::array::StringArray::from(std::mem::take(&mut cols[i]))));
            }
        }
        let b = RecordBatch::try_new(Arc::new(Schema::new(fields)), arrays).map_err(|e| e.to_string())?;
        self.conform(b)
    }

    /// Parses an Arrow IPC stream body into one batch of the table schema.
    pub fn parse_arrow(&self, body: &[u8]) -> Result<RecordBatch, String> {
        let (schema, batches) = ipc_decode(body)?;
        let b = datafusion::arrow::compute::concat_batches(&schema, &batches).map_err(|e| e.to_string())?;
        self.conform(b)
    }
}

/// Registry of the server's general tables.
#[derive(Default)]
pub struct Tables {
    pub map: RwLock<HashMap<String, Arc<GTable>>>,
    /// Where `POST /t/<name>/create` makes new tables (None: creating is off).
    pub data_dir: Option<PathBuf>,
    pub durable: bool,
    /// The table being closed and opened again (`ALTER TABLE`): whoever asks for it waits.
    pub changing: RwLock<Option<String>>,
    /// starts and ends of such changes, counted (odd: one is under way)
    pub changes: AtomicU64,
    /// one such change at a time
    pub altering: Mutex<()>,
}

impl Tables {
    pub fn get(&self, name: &str) -> Option<Arc<GTable>> {
        loop {
            // (asked first: a table is back in the map before it stops changing)
            let changing = self.changing.read().unwrap().as_deref() == Some(name);
            match self.map.read().unwrap().get(name) {
                Some(t) => return Some(t.clone()),
                None if !changing => return None,
                None => {}
            }
            std::thread::sleep(Duration::from_millis(5));
        }
    }
}

#[allow(dead_code)]
fn _assert_send_sync() {
    fn f<T: Send + Sync>() {}
    f::<GTable>();
}

/// Synthetic ingest for demos (`serve --simulate-ingest`): CSV rows in the table's column order
/// with group keys already in the table, values within the range of its first granule, and
/// times advancing one unit every 10 batches past the table's last time. Every column must be
/// an index column (time, value or group).
pub struct Simulator {
    rng: u64,
    next_t: i64,
    batches: u64,
    range: Vec<(f64, f64)>,
    keys: Vec<Vec<String>>,
}

impl Simulator {
    pub fn new(t: &GTable) -> Result<Simulator, String> {
        if t.schema.fields().len() != 1 + t.value_cols.len() + t.group_cols.len() {
            return Err(format!("--simulate-ingest needs a table whose columns are all indexed; {} is not", t.name));
        }
        let snap = t.snapshot();
        let mut hi = i64::MIN;
        let mut range = vec![(0.0, 1.0); t.value_cols.len()];
        for p in &snap.parts {
            for g in &p.dash.granules {
                hi = hi.max(g.t_hi);
            }
        }
        for c in &snap.tail_idx {
            hi = c.t.iter().copied().fold(hi, i64::max);
        }
        if let Some(g) = snap.parts.first().and_then(|p| p.dash.granules.first()) {
            for (j, v) in g.v.iter().enumerate() {
                if v.min.is_finite() && v.max.is_finite() {
                    range[j] = (v.min, v.max);
                }
            }
        }
        let keys: Vec<Vec<String>> = (0..t.group_cols.len())
            .map(|j| {
                let d = t.dict(j);
                let k: Vec<String> = d
                    .keys
                    .iter()
                    .filter_map(|k| match k {
                        Key::I(i) => Some(i.to_string()),
                        Key::S(s) if !s.contains([',', '"', '\n', '\r']) => Some(s.clone()),
                        _ => None,
                    })
                    .take(100_000)
                    .collect();
                if k.is_empty() { vec!["0".to_string()] } else { k }
            })
            .collect();
        Ok(Simulator { rng: 0x2545_F491_4F6C_DD1D, next_t: if hi == i64::MIN { 0 } else { hi + 1 }, batches: 0, range, keys })
    }

    pub fn next_time(&self) -> i64 {
        self.next_t
    }

    fn next(&mut self) -> u64 {
        self.rng ^= self.rng << 13;
        self.rng ^= self.rng >> 7;
        self.rng ^= self.rng << 17;
        self.rng
    }

    /// The next batch of `rows` rows.
    pub fn csv(&mut self, t: &GTable, rows: usize) -> String {
        let mut out = String::with_capacity(rows * 32);
        for _ in 0..rows {
            for i in 0..t.schema.fields().len() {
                if i > 0 {
                    out.push(',');
                }
                if i == t.time_col {
                    out.push_str(&self.next_t.to_string());
                } else if let Some(j) = t.value_cols.iter().position(|&c| c == i) {
                    let (lo, hi) = self.range[j];
                    let x = lo + (self.next() >> 11) as f64 / (1u64 << 53) as f64 * (hi - lo);
                    let integer = t.schema.field(i).data_type().is_integer();
                    out.push_str(&if integer { (x.round() as i64).to_string() } else { format!("{x}") });
                } else if let Some(j) = t.group_cols.iter().position(|&c| c == i) {
                    let k = (self.next() % self.keys[j].len() as u64) as usize;
                    out.push_str(&self.keys[j][k]);
                }
            }
            out.push('\n');
        }
        self.batches += 1;
        if self.batches % 10 == 0 {
            self.next_t += 1;
        }
        out
    }
}

#[cfg(test)]
mod tests;

// SpeedyDB: tables filter each other before they are joined (predicate transfer).
//
// A hash join already hands its build side's keys to the scan of its probe side. What stays out:
// the other direction (a filtered big table cutting down the tables hashed before it), and tables
// that meet only through others. Following Robust Predicate Transfer (Yang et al., CIDR 2024;
// Zhao et al., SIGMOD 2025) and RPT+ (Qiao, Boncz, Zhang, PVLDB 19(6), 2026):
//
//   - the joined tables form a graph (equal keys are the edges); its spanning tree is grown from
//     the largest table, always taking the largest one next;
//   - towards the largest table, then back from it, each table that has a filter of its own (or was
//     cut down by another) passes the keys it has left: their min and max and a Bloom filter;
//   - a GROUP BY on the join key is no obstacle: a key nobody wants takes its whole group along;
//   - a scan waits for the filters meant for it, skips blocks by min and max, and drops rows whose
//     key is not in the Bloom filter before it decodes its other columns.
//
// To get a table's keys, its key columns are read with its filters before the query's own scan of
// it, which waits for that and reads only the rows marked then: filters are tested once (column
// storage makes the second read cheap; RPT keeps the rows instead). Left out where it
// cannot pay: small targets, sources much larger than their target, and filters the join passes
// itself. A Bloom filter that lets most rows through stops being asked (RPT+'s dynamic pipelines).
//
// Answers cannot change: only rows without a partner in a join above are dropped, the joins still
// run in full, and a Bloom filter never misses a key. Which side of which join may lose rows so is
// in `edges` and `trace`. Works on SPB scans, imported and live.
//
// SPEEDYDB_JOIN_FILTER=off turns it off, for comparisons.

use crate::spb::table::{Marks, SpbScanExec};
use datafusion::arrow::array::{Array, ArrayRef, BooleanArray};
use datafusion::arrow::datatypes::{DataType, Schema};
use datafusion::arrow::record_batch::RecordBatch;
use datafusion::common::{JoinType, NullEquality, Result as DFResult, ScalarValue};
use datafusion::execution::TaskContext;
use datafusion::logical_expr::{ColumnarValue, Operator};
use datafusion::physical_expr::PhysicalExpr;
use datafusion::physical_expr::expressions::{BinaryExpr, Column, Literal};
use datafusion::physical_plan::aggregates::AggregateExec;
use datafusion::physical_plan::filter::FilterExec;
use datafusion::physical_plan::joins::HashJoinExec;
use datafusion::physical_plan::projection::ProjectionExec;
use datafusion::physical_plan::union::UnionExec;
use datafusion::physical_plan::{ExecutionPlan, ExecutionPlanProperties};
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering::Relaxed};

/// Tables smaller than this are not worth cutting down for their own sake; by a source as small
/// they are (it costs next to nothing), so that they in turn can filter the large ones.
const MIN_TARGET: usize = 100_000;
/// A source may have this many times its target's rows: reading a key costs about a nanosecond,
/// a row in a join's hash table tens of them.
const MAX_RATIO: usize = 20;
/// More keys than this are given up (128 MB while they are gathered), and more than a quarter of
/// the target's rows (from a million on): such a filter lets much through, and reading on costs.
const MAX_KEYS: usize = 16 << 20;
const FEW_KEYS: usize = 1 << 20;
/// Rows after which a Bloom filter that lets over 3/4 through is no longer asked.
const JUDGE: u64 = 100_000;

pub fn enabled() -> bool {
    static ON: std::sync::OnceLock<bool> = std::sync::OnceLock::new();
    *ON.get_or_init(|| super::switched_on("SPEEDYDB_JOIN_FILTER"))
}

// ---- the keys a table has left ------------------------------------------------------------------

/// Min and max of each key column, and a Bloom filter over the keys (64-bit blocks, 4 bits a key),
/// or, for a single whole number whose values lie close together, one bit per possible value.
#[derive(Debug)]
pub struct Keys {
    n: usize,
    bounds: Vec<Option<(ScalarValue, ScalarValue)>>,
    bits: Vec<u64>,
    /// one bit per value: the first value, and how many there are
    exact: Option<(i64, u64)>,
}

/// A key that is one whole number: gathered and tested by its value, not through Arrow's hashes.
fn whole(ty: &DataType) -> bool {
    use DataType::*;
    super::joins2('d') && matches!(ty, Int8 | Int16 | Int32 | Int64 | UInt8 | UInt16 | UInt32 | UInt64 | Date32 | Date64 | Timestamp(..))
}

/// `$f(values, to i64)` for the values of a `whole` column (NULLs: any value), compiled for each type.
macro_rules! with_whole {
    ($c:expr, $f:expr) => {{
        use datafusion::arrow::array::AsArray;
        use datafusion::arrow::datatypes::*;
        let c: &ArrayRef = $c;
        match c.data_type() {
            DataType::Int8 => $f(c.as_primitive::<Int8Type>().values(), |v| v as i64),
            DataType::Int16 => $f(c.as_primitive::<Int16Type>().values(), |v| v as i64),
            DataType::Int32 => $f(c.as_primitive::<Int32Type>().values(), |v| v as i64),
            DataType::Int64 => $f(c.as_primitive::<Int64Type>().values(), |v| v),
            DataType::UInt8 => $f(c.as_primitive::<UInt8Type>().values(), |v| v as i64),
            DataType::UInt16 => $f(c.as_primitive::<UInt16Type>().values(), |v| v as i64),
            DataType::UInt32 => $f(c.as_primitive::<UInt32Type>().values(), |v| v as i64),
            DataType::UInt64 => $f(c.as_primitive::<UInt64Type>().values(), |v| v as i64),
            DataType::Date32 => $f(c.as_primitive::<Date32Type>().values(), |v| v as i64),
            DataType::Date64 => $f(c.as_primitive::<Date64Type>().values(), |v| v),
            DataType::Timestamp(TimeUnit::Second, _) => $f(c.as_primitive::<TimestampSecondType>().values(), |v| v),
            DataType::Timestamp(TimeUnit::Millisecond, _) => $f(c.as_primitive::<TimestampMillisecondType>().values(), |v| v),
            DataType::Timestamp(TimeUnit::Microsecond, _) => $f(c.as_primitive::<TimestampMicrosecondType>().values(), |v| v),
            DataType::Timestamp(TimeUnit::Nanosecond, _) => $f(c.as_primitive::<TimestampNanosecondType>().values(), |v| v),
            t => unreachable!("not a whole number: {t}"),
        }
    }};
}

/// The values of a `whole` column, as i64 bits.
fn values_of(c: &ArrayRef) -> Vec<u64> {
    fn go<T: Copy>(v: &[T], to: impl Fn(T) -> i64) -> Vec<u64> {
        v.iter().map(|&v| to(v) as u64).collect()
    }
    with_whole!(c, go)
}

/// Spreads a whole number over 64 bits (MurmurHash3's last step).
#[inline]
fn mix(v: i64) -> u64 {
    let mut h = v as u64;
    h = (h ^ h >> 33).wrapping_mul(0xFF51_AFD7_ED55_8CCD);
    h = (h ^ h >> 33).wrapping_mul(0xC4CE_B9FE_1A85_EC53);
    h ^ h >> 33
}

const SEED: u64 = 0x5DB_1015;

/// A hash per row; None for rows with a NULL key (they join nothing).
fn hashes(cols: &[ArrayRef], rows: usize) -> DFResult<(Vec<u64>, Option<datafusion::arrow::buffer::NullBuffer>)> {
    let mut h = vec![0u64; rows];
    datafusion::common::hash_utils::create_hashes(cols, &datafusion::common::hash_utils::RandomState::with_seed(SEED), &mut h)?;
    let nulls = cols.iter().fold(None, |n, c| datafusion::arrow::buffer::NullBuffer::union(n.as_ref(), c.logical_nulls().as_ref()));
    Ok((h, nulls))
}

#[inline]
fn mask(h: u64) -> u64 {
    1 << (h & 63) | 1 << (h >> 6 & 63) | 1 << (h >> 12 & 63) | 1 << (h >> 18 & 63)
}

impl Keys {
    fn new(hashes: &[Vec<u64>], bounds: Vec<Option<(ScalarValue, ScalarValue)>>) -> Keys {
        let n: usize = hashes.iter().map(|h| h.len()).sum();
        // 16 to 32 bits a key: about 1 in 200 others passes
        let mut bits = vec![0u64; (n / 4).next_power_of_two().max(16)];
        let shift = 64 - bits.len().trailing_zeros();
        for &h in hashes.iter().flatten() {
            bits[(h >> shift) as usize] |= mask(h);
        }
        Keys { n, bounds, bits, exact: None }
    }

    /// Of whole numbers: exact where that takes no more room than a Bloom filter (or 128 KB).
    fn of_whole(mut values: Vec<Vec<u64>>, bounds: Vec<Option<(ScalarValue, ScalarValue)>>) -> Keys {
        let n: usize = values.iter().map(|v| v.len()).sum();
        let all = || values.iter().flatten().map(|&v| v as i64);
        let (lo, hi) = (all().min().unwrap_or(0), all().max().unwrap_or(0));
        let span = (hi as i128 - lo as i128 + 1) as u128;
        if span <= (n as u128 * 32).max(1 << 20) {
            let mut bits = vec![0u64; span.div_ceil(64) as usize];
            for v in all() {
                let d = v.wrapping_sub(lo) as u64;
                bits[(d >> 6) as usize] |= 1 << (d & 63);
            }
            return Keys { n, bounds, bits, exact: Some((lo, if n == 0 { 0 } else { span as u64 })) };
        }
        values.iter_mut().flatten().for_each(|v| *v = mix(*v as i64));
        Keys::new(&values, bounds)
    }

    /// Exact, and small enough for the processor's caches: asked about every row, however many pass.
    /// (Where like rows lie together the first blocks say little about the rest: JOB 5a gave up
    /// the filter that leaves no row at all, and read 15 million rows of another table for it.)
    fn cheap(&self) -> bool {
        self.exact.is_some() && self.bits.len() <= 1 << 17
    }

    /// Which values of a `whole` column are among the keys.
    fn hits(&self, c: &ArrayRef) -> datafusion::arrow::buffer::BooleanBuffer {
        let go = Whole(self);
        with_whole!(c, |v, to| go.test(v, to))
    }

    #[inline]
    fn has(&self, h: u64) -> bool {
        let m = mask(h);
        self.bits[(h >> (64 - self.bits.len().trailing_zeros())) as usize] & m == m
    }
}

struct Whole<'a>(&'a Keys);

impl Whole<'_> {
    #[inline]
    fn test<T: Copy>(&self, v: &[T], to: impl Fn(T) -> i64) -> datafusion::arrow::buffer::BooleanBuffer {
        use datafusion::arrow::buffer::BooleanBuffer;
        let bits = &self.0.bits[..];
        match self.0.exact {
            Some((lo, span)) => BooleanBuffer::collect_bool(v.len(), |i| {
                let d = to(v[i]).wrapping_sub(lo) as u64;
                d < span && bits[(d >> 6) as usize] >> (d & 63) & 1 == 1
            }),
            None => BooleanBuffer::collect_bool(v.len(), |i| self.0.has(mix(to(v[i])))),
        }
    }
}

/// "The key of this row is among the source's", as an expression over a scan's columns.
#[derive(Debug, Clone)]
struct InKeys {
    cols: Vec<Arc<dyn PhysicalExpr>>,
    keys: Arc<Keys>,
    /// rows asked about, rows let through
    seen: Arc<(AtomicU64, AtomicU64)>,
}

impl std::fmt::Display for InKeys {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "in_keys({} of {})", self.cols.iter().map(|c| c.to_string()).collect::<Vec<_>>().join(", "), self.keys.n)
    }
}

impl PartialEq for InKeys {
    fn eq(&self, o: &Self) -> bool {
        Arc::ptr_eq(&self.keys, &o.keys) && self.cols == o.cols
    }
}

impl Eq for InKeys {}

impl std::hash::Hash for InKeys {
    fn hash<H: std::hash::Hasher>(&self, s: &mut H) {
        (Arc::as_ptr(&self.keys) as usize).hash(s);
        self.cols.hash(s);
    }
}

impl PhysicalExpr for InKeys {
    fn data_type(&self, _: &Schema) -> DFResult<DataType> {
        Ok(DataType::Boolean)
    }
    fn nullable(&self, _: &Schema) -> DFResult<bool> {
        Ok(false)
    }
    fn evaluate(&self, b: &RecordBatch) -> DFResult<ColumnarValue> {
        let rows = b.num_rows();
        let (seen, passed) = (self.seen.0.load(Relaxed), self.seen.1.load(Relaxed));
        if seen > JUDGE && passed * 4 > seen * 3 && !self.keys.cheap() {
            return Ok(ColumnarValue::Scalar(ScalarValue::Boolean(Some(true))));
        }
        let cols = self.cols.iter().map(|c| c.evaluate(b)?.into_array(rows)).collect::<DFResult<Vec<_>>>()?;
        let hit = match &cols[..] {
            [c] if whole(c.data_type()) => match (self.keys.hits(c), c.nulls()) {
                (h, Some(n)) => &h & n.inner(),
                (h, None) => h,
            },
            _ => {
                let (h, nulls) = hashes(&cols, rows)?;
                datafusion::arrow::buffer::BooleanBuffer::collect_bool(rows, |i| self.keys.has(h[i]) && nulls.as_ref().is_none_or(|n| n.is_valid(i)))
            }
        };
        self.seen.0.fetch_add(rows as u64, Relaxed);
        self.seen.1.fetch_add(hit.count_set_bits() as u64, Relaxed);
        Ok(ColumnarValue::Array(Arc::new(BooleanArray::new(hit, None))))
    }
    fn children(&self) -> Vec<&Arc<dyn PhysicalExpr>> {
        self.cols.iter().collect()
    }
    fn with_new_children(self: Arc<Self>, cols: Vec<Arc<dyn PhysicalExpr>>) -> DFResult<Arc<dyn PhysicalExpr>> {
        Ok(Arc::new(InKeys { cols, keys: self.keys.clone(), seen: self.seen.clone() }))
    }
    fn fmt_sql(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "{self}")
    }
}

/// One table's keys for others, gathered when a scan first asks.
#[derive(Debug)]
pub struct Transfer {
    /// gives the key columns first
    plan: Arc<dyn ExecutionPlan>,
    n: usize,
    /// keys, repeated ones included, at which it is given up
    most: usize,
    keys: std::sync::OnceLock<Option<Arc<Keys>>>,
    /// the read under way, held by those waiting for it: one that stops waiting does not make the
    /// others start again, and with the last one the read stops
    running: std::sync::Mutex<Option<futures::future::WeakShared<Gathering>>>,
}

type Gathering = futures::future::BoxFuture<'static, Result<Option<Arc<Keys>>, Arc<datafusion::error::DataFusionError>>>;

type Bounds = Vec<Option<(ScalarValue, ScalarValue)>>;

impl Transfer {
    fn new(plan: Arc<dyn ExecutionPlan>, n: usize, most: usize) -> Arc<Transfer> {
        Arc::new(Transfer { plan, n, most, keys: Default::default(), running: Default::default() })
    }

    /// The keys; None: too many to be of use.
    pub async fn ready(self: &Arc<Self>, ctx: &Arc<TaskContext>) -> DFResult<Option<Arc<Keys>>> {
        use futures::FutureExt;
        if let Some(k) = self.keys.get() {
            return Ok(k.clone());
        }
        let run = {
            let mut running = self.running.lock().unwrap();
            match running.as_ref().and_then(|w| w.upgrade()) {
                Some(r) => r,
                None => {
                    let (me, ctx) = (self.clone(), ctx.clone());
                    let r = async move {
                        if let Some(k) = me.keys.get() {
                            return Ok(k.clone());
                        }
                        let k = me.gather(ctx).await.map_err(Arc::new)?;
                        Ok(me.keys.get_or_init(|| k).clone())
                    }
                    .boxed()
                    .shared();
                    *running = r.downgrade();
                    r
                }
            }
        };
        run.await.map_err(datafusion::error::DataFusionError::Shared)
    }

    pub fn over(&self) -> bool {
        self.keys.get().is_some()
    }

    async fn gather(&self, ctx: Arc<TaskContext>) -> DFResult<Option<Arc<Keys>>> {
        // (a first try may have been dropped half-way with the query's stream that ran it)
        let plan = datafusion::physical_plan::execution_plan::reset_plan_states(self.plan.clone())?;
        let one = self.n == 1 && whole(plan.schema().field(0).data_type());
        let total = Arc::new(AtomicU64::new(0));
        let mut jobs = tokio::task::JoinSet::new();
        for p in 0..plan.output_partitioning().partition_count() {
            let (mut s, n, most, total) = (plan.execute(p, ctx.clone())?, self.n, self.most, total.clone());
            jobs.spawn(async move {
                use futures::StreamExt;
                let (mut out, mut bounds): (Vec<u64>, Bounds) = (Vec::new(), vec![None; n]);
                while let Some(b) = s.next().await {
                    let b = b?;
                    if total.fetch_add(b.num_rows() as u64, Relaxed) as usize > most {
                        break;
                    }
                    let cols = &b.columns()[..n];
                    let (h, nulls) = if one {
                        (values_of(&cols[0]), cols[0].nulls().cloned())
                    } else {
                        hashes(cols, b.num_rows())?
                    };
                    match &nulls {
                        Some(v) => out.extend(h.iter().zip(v.iter()).filter(|x| x.1).map(|x| *x.0)),
                        None => out.extend_from_slice(&h),
                    }
                    for (c, at) in cols.iter().zip(&mut bounds) {
                        widen(at, c)?;
                    }
                }
                Ok::<_, datafusion::error::DataFusionError>((out, bounds))
            });
        }
        let (mut hashes, mut bounds): (Vec<Vec<u64>>, Bounds) = (Vec::new(), vec![None; self.n]);
        while let Some(r) = jobs.join_next().await {
            let (h, b) = r.map_err(|e| datafusion::error::DataFusionError::Execution(format!("join filter: {e}")))??;
            hashes.push(h);
            for (at, x) in bounds.iter_mut().zip(b) {
                if let Some((lo, hi)) = x {
                    widen_by(at, lo, hi);
                }
            }
        }
        if total.load(Relaxed) as usize > self.most {
            return Ok(None);
        }
        Ok(Some(Arc::new(tokio::task::spawn_blocking(move || if one { Keys::of_whole(hashes, bounds) } else { Keys::new(&hashes, bounds) }).await.map_err(|e| datafusion::error::DataFusionError::Execution(format!("join filter: {e}")))?)))
    }
}

fn widen_by(at: &mut Option<(ScalarValue, ScalarValue)>, lo: ScalarValue, hi: ScalarValue) {
    match at {
        Some((a, b)) => {
            if lo < *a {
                *a = lo;
            }
            if hi > *b {
                *b = hi;
            }
        }
        None => *at = Some((lo, hi)),
    }
}

fn widen(at: &mut Option<(ScalarValue, ScalarValue)>, c: &ArrayRef) -> DFResult<()> {
    use datafusion::functions_aggregate::min_max::{MaxAccumulator, MinAccumulator};
    use datafusion::logical_expr::Accumulator;
    // (texts: a scan skips no blocks by them)
    if c.null_count() < c.len() && !matches!(c.data_type(), DataType::Utf8 | DataType::Utf8View | DataType::LargeUtf8) {
        let (mut lo, mut hi) = (MinAccumulator::try_new(c.data_type())?, MaxAccumulator::try_new(c.data_type())?);
        lo.update_batch(std::slice::from_ref(c))?;
        hi.update_batch(std::slice::from_ref(c))?;
        widen_by(at, lo.evaluate()?, hi.evaluate()?);
    }
    Ok(())
}

/// The part of a scan's filter that is tested on rows: for exact keys from another table without their
/// min and max, which are there to skip blocks (the keys themselves say more, and are always asked).
pub fn for_rows(e: &Arc<dyn PhysicalExpr>) -> Arc<dyn PhysicalExpr> {
    match e.downcast_ref::<BinaryExpr>() {
        Some(b) if *b.op() == Operator::And && b.right().downcast_ref::<InKeys>().is_some_and(|k| k.keys.cheap()) => b.right().clone(),
        _ => e.clone(),
    }
}

/// A transfer's use by one scan: its columns there, and the filter it becomes.
#[derive(Debug, Clone)]
pub struct Use {
    pub from: Arc<Transfer>,
    /// output columns of the scan
    pub cols: Vec<usize>,
}

impl Use {
    /// Whether the keys are known and there are none: no row of the scan is wanted.
    pub fn none(&self) -> bool {
        matches!(self.from.keys.get(), Some(Some(k)) if k.n == 0)
    }

    /// The filter over the scan's output columns, once the keys are known.
    pub async fn filter(&self, schema: &Schema, ctx: &Arc<TaskContext>) -> DFResult<Option<Arc<dyn PhysicalExpr>>> {
        let Some(keys) = self.from.ready(ctx).await? else { return Ok(None) };
        let cols: Vec<Arc<dyn PhysicalExpr>> = self.cols.iter().map(|&c| Arc::new(Column::new(schema.field(c).name(), c)) as _).collect();
        let and = |a: Arc<dyn PhysicalExpr>, b: Arc<dyn PhysicalExpr>| Arc::new(BinaryExpr::new(a, Operator::And, b)) as Arc<dyn PhysicalExpr>;
        let mut e: Option<Arc<dyn PhysicalExpr>> = None;
        for (c, b) in cols.iter().zip(&keys.bounds) {
            if let Some((lo, hi)) = b {
                for (op, v) in [(Operator::GtEq, lo), (Operator::LtEq, hi)] {
                    let t = Arc::new(BinaryExpr::new(c.clone(), op, Arc::new(Literal::new(v.clone())))) as Arc<dyn PhysicalExpr>;
                    e = Some(match e {
                        Some(e) => and(e, t),
                        None => t,
                    });
                }
            }
        }
        let t = Arc::new(InKeys { cols, keys, seen: Default::default() }) as Arc<dyn PhysicalExpr>;
        Ok(Some(match e {
            Some(e) => and(e, t),
            None => t,
        }))
    }
}

// ---- which tables pass keys to which ------------------------------------------------------------

/// Nodes that pass rows on as they are, one input each.
fn passes(p: &Arc<dyn ExecutionPlan>) -> bool {
    p.fetch().is_none() && matches!(p.name(), "RepartitionExec" | "CoalescePartitionsExec" | "CoalesceBatchesExec" | "CooperativeExec" | "SortPreservingMergeExec" | "SortExec")
}

/// Column `c` of a projection's input, if output `c` is a plain column.
fn through(p: &ProjectionExec, c: usize) -> Option<usize> {
    Some(p.expr().get(c)?.expr.downcast_ref::<Column>()?.index())
}

/// A table with its own filters and nothing else: scans (SPB, and a live table's rows in memory).
/// Returns (rows, whether a filter cuts them, whether an SPB scan is there).
fn table(p: &Arc<dyn ExecutionPlan>) -> Option<(usize, bool, bool)> {
    if let Some(s) = p.downcast_ref::<SpbScanExec>() {
        return s.whole().then(|| (s.rows(), s.filtered(), true));
    }
    if let Some(f) = p.downcast_ref::<FilterExec>() {
        let (n, _, spb) = table(f.input()).filter(|_| f.fetch().is_none() && !datafusion::physical_expr_common::physical_expr::is_volatile(f.predicate()))?;
        return Some((n, true, spb));
    }
    if let Some(u) = p.downcast_ref::<UnionExec>() {
        return u.children().into_iter().map(table).try_fold((0, false, false), |a, t| t.map(|t| (a.0 + t.0, a.1 || t.1, a.2 || t.2)));
    }
    if let Some(p) = p.downcast_ref::<ProjectionExec>() {
        return p.expr().iter().all(|e| !datafusion::physical_expr_common::physical_expr::is_volatile(&e.expr)).then(|| table(p.input()))?;
    }
    if p.name() == "DataSourceExec" && p.fetch().is_none() {
        // rows in memory only: a file scan may carry filters that change as the query runs
        let s = p.downcast_ref::<datafusion::datasource::source::DataSourceExec>()?;
        (s.data_source().as_ref() as &dyn std::any::Any).downcast_ref::<datafusion::datasource::memory::MemorySourceConfig>()?;
        return Some((p.partition_statistics(None).ok()?.num_rows.get_value().copied().unwrap_or(0), false, false));
    }
    passes(p).then(|| table(p.children()[0]))?
}

/// The input side and its column behind output column `c` of a join.
fn side(j: &HashJoinExec, c: usize) -> Option<(usize, usize)> {
    let raw = match &j.projection {
        Some(p) => *p.get(c)?,
        None => c,
    };
    let left = j.left.schema().fields().len();
    Some(match j.join_type {
        JoinType::Inner | JoinType::Left | JoinType::Right | JoinType::Full if raw < left => (0, raw),
        JoinType::Inner | JoinType::Left | JoinType::Right | JoinType::Full => (1, raw - left),
        JoinType::LeftSemi | JoinType::LeftAnti => (0, raw),
        JoinType::RightSemi | JoinType::RightAnti => (1, raw),
        _ => return None,
    })
}

/// The table column `c` of `p` comes from: the path to it, its column there, and whether rows of
/// the table may be left out when no row of `p` they lead to is wanted; last, whether there is a
/// GROUP BY in between.
fn trace(p: &Arc<dyn ExecutionPlan>, c: usize, path: &mut Vec<usize>) -> Option<(usize, bool, bool)> {
    if table(p).is_some() {
        return Some((c, true, false));
    }
    if let Some(a) = p.downcast_ref::<AggregateExec>() {
        let g = a.group_expr();
        if !g.is_single() || g.has_grouping_set() || a.limit_options().is_some() {
            return None;
        }
        let c = g.expr().get(c)?.0.downcast_ref::<Column>()?.index();
        path.push(0);
        let (c, free, _) = trace(a.input(), c, path)?;
        return Some((c, free, true));
    }
    if let Some(j) = p.downcast_ref::<HashJoinExec>() {
        let (s, c) = side(j, c)?;
        // a side that is filled up with NULLs must keep its rows: without them, NULLs come
        let free = match j.join_type {
            JoinType::Inner => true,
            JoinType::Left => s == 0,
            JoinType::Right => s == 1,
            JoinType::Full => false,
            _ => true,
        } && p.fetch().is_none();
        path.push(s);
        let (c, below, grouped) = trace(p.children()[s], c, path)?;
        return Some((c, free && below, grouped));
    }
    let c = if let Some(x) = p.downcast_ref::<ProjectionExec>() {
        through(x, c)?
    } else if let Some(f) = p.downcast_ref::<FilterExec>().filter(|f| f.fetch().is_none()) {
        match f.projection() {
            Some(m) => *m.get(c)?,
            None => c,
        }
    } else if passes(p) {
        c
    } else {
        return None;
    };
    path.push(0);
    trace(p.children()[0], c, path)
}

struct Table {
    path: Vec<usize>,
    plan: Arc<dyn ExecutionPlan>,
    rows: usize,
    filtered: bool,
}

/// Equal keys between two tables: `a.0 == b.0 AND ..`.
struct Edge {
    a: usize,
    b: usize,
    on: Vec<(usize, usize)>,
    /// a's keys may filter b, b's may filter a
    ab: bool,
    ba: bool,
    /// the join hands a's keys to b's scan itself
    done: bool,
}

fn joins(ty: &DataType) -> bool {
    ty.is_integer() || matches!(ty, DataType::Utf8 | DataType::Utf8View | DataType::Date32 | DataType::Date64 | DataType::Timestamp(..) | DataType::Decimal128(..))
}

fn edges(p: &Arc<dyn ExecutionPlan>, at: &mut Vec<usize>, tables: &mut Vec<Table>, out: &mut Vec<Edge>) {
    if let Some(j) = p.downcast_ref::<HashJoinExec>()
        && j.null_equality == NullEquality::NullEqualsNothing
    {
        // whose rows may go when they have no partner here
        let (left, right) = match j.join_type {
            JoinType::Inner | JoinType::LeftSemi | JoinType::RightSemi => (true, true),
            JoinType::Left => (false, true),
            JoinType::Right => (true, false),
            JoinType::LeftAnti if !j.null_aware => (false, true),
            JoinType::RightAnti if !j.null_aware => (true, false),
            _ => (false, false),
        };
        let mut find = |s: usize, e: &Arc<dyn PhysicalExpr>| -> Option<(usize, usize, bool, DataType, bool)> {
            let c = e.downcast_ref::<Column>()?.index();
            let mut path = at.clone();
            path.push(s);
            let input = p.children()[s];
            let (c, free, grouped) = trace(input, c, &mut path)?;
            let t = match tables.iter().position(|t| t.path == path) {
                Some(t) => t,
                None => {
                    let plan = path[at.len()..].iter().try_fold(p.clone(), |p, &i| p.children().get(i).map(|c| (*c).clone()))?;
                    let (rows, filtered, _) = table(&plan)?;
                    tables.push(Table { path, plan, rows, filtered });
                    tables.len() - 1
                }
            };
            let ty = tables[t].plan.schema().field(c).data_type().clone();
            joins(&ty).then_some((t, c, free, ty, grouped))
        };
        for (l, r) in &j.on {
            let (Some(l), Some(r)) = (find(0, l), find(1, r)) else { continue };
            if l.3 != r.3 || l.0 == r.0 {
                continue;
            }
            let done = j.dynamic_filter_expr().is_some() && !r.4;
            match out.iter_mut().find(|e| (e.a, e.b, e.ab, e.ba) == (l.0, r.0, right && r.2, left && l.2)) {
                Some(e) => e.on.push((l.1, r.1)),
                None => out.push(Edge { a: l.0, b: r.0, on: vec![(l.1, r.1)], ab: right && r.2, ba: left && l.2, done }),
            }
        }
    }
    // (below a table there is nothing to join)
    if table(p).is_none() {
        for (i, c) in p.children().into_iter().enumerate() {
            at.push(i);
            edges(c, at, tables, out);
            at.pop();
        }
    }
}

/// `p` (a table) with `uses` on its SPB scans; the columns are `p`'s. Every node is new, also
/// without `uses`: a plan node runs once, and a source runs beside the table it is made from.
/// Its scans read after `after` and leave marks in `marks`, each its own, in the plan's order.
fn attach(p: &Arc<dyn ExecutionPlan>, uses: &[Use], after: Option<&Read>, marks: &mut std::slice::Iter<Marks>, at: &mut usize) -> Option<Arc<dyn ExecutionPlan>> {
    if let Some(s) = p.downcast_ref::<SpbScanExec>() {
        *at += 1;
        return Some(Arc::new(s.with_uses(uses, after.map(|(t, m)| (t.clone(), m[*at - 1].clone())), marks.next().cloned())));
    }
    if p.children().is_empty() {
        return Some(p.clone());
    }
    let map = |f: &dyn Fn(usize) -> Option<usize>| -> Vec<Use> { uses.iter().filter_map(|u| Some(Use { from: u.from.clone(), cols: u.cols.iter().map(|&c| f(c)).collect::<Option<_>>()? })).collect() };
    let below = if let Some(x) = p.downcast_ref::<ProjectionExec>() {
        map(&|c| through(x, c))
    } else if let Some(m) = p.downcast_ref::<FilterExec>().and_then(|f| f.projection().as_ref().map(|m| m.to_vec())) {
        map(&|c| m.get(c).copied())
    } else {
        uses.to_vec()
    };
    let children = p.children().into_iter().map(|c| attach(c, &below, after, marks, at)).collect::<Option<Vec<_>>>()?;
    #[allow(deprecated)]
    p.clone().with_new_children(children).ok()
}

/// A read of a table's keys, and the marks each of its scans leaves.
type Read = (Arc<Transfer>, Vec<Marks>);

/// SPB scans in a table.
fn scans(p: &Arc<dyn ExecutionPlan>) -> usize {
    p.downcast_ref::<SpbScanExec>().is_some() as usize + p.children().into_iter().map(scans).sum::<usize>()
}

/// A plan giving columns `keys` of table `p` first, its rows cut down by `uses`.
fn source(p: &Arc<dyn ExecutionPlan>, keys: &[usize], uses: &[Use], after: Option<&Read>, marks: &[Marks]) -> Option<Arc<dyn ExecutionPlan>> {
    let mut one = p;
    while passes(one) {
        one = one.children()[0];
    }
    if let Some(s) = one.downcast_ref::<SpbScanExec>() {
        return Some(Arc::new(s.keys_only(keys, uses).with_uses(&[], after.map(|(t, m)| (t.clone(), m[0].clone())), marks.first().cloned())));
    }
    let schema = p.schema();
    let expr: Vec<(Arc<dyn PhysicalExpr>, String)> = keys.iter().enumerate().map(|(i, &c)| (Arc::new(Column::new(schema.field(c).name(), c)) as _, format!("k{i}"))).collect();
    Some(Arc::new(ProjectionExec::try_new(expr, attach(p, uses, after, &mut marks.iter(), &mut 0)?).ok()?))
}

fn replace(p: &Arc<dyn ExecutionPlan>, path: &[usize], new: Arc<dyn ExecutionPlan>) -> DFResult<Arc<dyn ExecutionPlan>> {
    let Some((&i, rest)) = path.split_first() else { return Ok(new) };
    let mut children: Vec<Arc<dyn ExecutionPlan>> = p.children().into_iter().cloned().collect();
    children[i] = replace(&children[i], rest, new)?;
    #[allow(deprecated)]
    p.clone().with_new_children(children)
}

/// Adds the filters to a plan's scans. Runs last, on the finished plan.
#[derive(Debug, Default)]
pub struct JoinFilters {
    /// on whatever the switch says (tests)
    pub always: bool,
    /// for tests: tables of any size
    pub small: bool,
}

impl JoinFilters {
    fn add(&self, plan: &Arc<dyn ExecutionPlan>) -> DFResult<Option<Arc<dyn ExecutionPlan>>> {
        let (mut tables, mut es) = (Vec::new(), Vec::new());
        edges(plan, &mut Vec::new(), &mut tables, &mut es);
        if es.is_empty() {
            return Ok(None);
        }
        // the spanning trees, each from its largest table: (table, edge to its parent)
        let mut order: Vec<(usize, Option<usize>)> = Vec::new();
        let mut seen = vec![false; tables.len()];
        while let Some(root) = (0..tables.len()).filter(|&t| !seen[t]).max_by_key(|&t| tables[t].rows) {
            seen[root] = true;
            order.push((root, None));
            loop {
                let next = es.iter().enumerate().filter_map(|(i, e)| match (seen[e.a], seen[e.b]) {
                    (true, false) => Some((e.b, i)),
                    (false, true) => Some((e.a, i)),
                    _ => None,
                }).max_by_key(|&(t, _)| tables[t].rows);
                let Some((t, e)) = next else { break };
                seen[t] = true;
                order.push((t, Some(e)));
            }
        }
        // uses[t]: every filter for table t. `extra`: those the join does not pass itself.
        let mut uses: Vec<Vec<(Use, bool)>> = vec![Vec::new(); tables.len()];
        let mut cut: Vec<bool> = tables.iter().map(|t| t.filtered).collect();
        let mut read: Vec<Option<Read>> = vec![None; tables.len()];
        let towards = order.iter().rev().filter_map(|&(t, e)| Some((e?, t)));
        let back = order.iter().filter_map(|&(t, e)| {
            let e = e?;
            Some((e, if es[e].a == t { es[e].b } else { es[e].a }))
        });
        for (e, from) in towards.chain(back) {
            let e = &es[e];
            let (to, ok, done) = if e.a == from { (e.b, e.ab, e.done) } else { (e.a, e.ba, false) };
            if !ok || !cut[from] || (!self.small && (tables[to].rows < MIN_TARGET && (tables[from].rows >= MIN_TARGET || !super::joins2('b')) || tables[from].rows > tables[to].rows.saturating_mul(MAX_RATIO))) {
                continue;
            }
            let (keys, cols): (Vec<usize>, Vec<usize>) = e.on.iter().map(|&(a, b)| if e.a == from { (a, b) } else { (b, a) }).unzip();
            let got: Vec<Use> = uses[from].iter().map(|u| u.0.clone()).collect();
            let marks: Vec<Marks> = (0..scans(&tables[from].plan)).map(|_| Default::default()).collect();
            let Some(plan) = source(&tables[from].plan, &keys, &got, read[from].as_ref(), &marks) else { continue };
            let t = Transfer::new(plan, keys.len(), MAX_KEYS.min((tables[to].rows / 4).max(FEW_KEYS)));
            read[from] = Some((t.clone(), marks));
            uses[to].push((Use { from: t, cols }, !done));
            cut[to] = true;
        }
        let mut new = plan.clone();
        let mut any = false;
        for ((t, u), read) in tables.iter().zip(&uses).zip(&read) {
            let extra: Vec<Use> = u.iter().filter(|u| u.1).map(|u| u.0.clone()).collect();
            if (!extra.is_empty() || read.is_some())
                && let Some(p) = attach(&t.plan, &extra, read.as_ref(), &mut [].iter(), &mut 0)
            {
                new = replace(&new, &t.path, p)?;
                any = true;
            }
        }
        Ok(any.then_some(new))
    }
}

impl datafusion::physical_optimizer::PhysicalOptimizerRule for JoinFilters {
    fn optimize(&self, plan: Arc<dyn ExecutionPlan>, _: &datafusion::config::ConfigOptions) -> DFResult<Arc<dyn ExecutionPlan>> {
        if !self.always && !enabled() {
            return Ok(plan);
        }
        Ok(self.add(&plan)?.unwrap_or(plan))
    }
    fn name(&self) -> &str {
        "join_filters"
    }
    fn schema_check(&self) -> bool {
        true
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use datafusion::arrow::array::*;
    use datafusion::arrow::datatypes::Field;
    use datafusion::prelude::{SessionConfig, SessionContext};

    fn batch(fields: Vec<(&str, ArrayRef)>) -> RecordBatch {
        let schema = Schema::new(fields.iter().map(|(n, a)| Field::new(*n, a.data_type().clone(), true)).collect::<Vec<_>>());
        RecordBatch::try_new(Arc::new(schema), fields.into_iter().map(|f| f.1).collect()).unwrap()
    }

    /// Every kind of join over a chain and a star of tables, on SPB files with the filters against
    /// plain rows in memory; keys with NULLs, texts, two columns, and values one side lacks.
    #[test]
    fn joins_with_filters_between_tables_give_the_same_rows() {
        let dir = std::env::temp_dir().join(format!("transfer_{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&dir);
        std::fs::create_dir_all(&dir).unwrap();
        let int = |n: i64, f: &dyn Fn(i64) -> Option<i64>| Arc::new(Int64Array::from_iter((0..n).map(f))) as ArrayRef;
        let text = |n: i64, f: &dyn Fn(i64) -> Option<String>| Arc::new(StringViewArray::from_iter((0..n).map(f))) as ArrayRef;
        let tables = [
            ("fact", batch(vec![
                ("f_id", int(150_000, &|i| Some(i))),
                ("f_c", int(150_000, &|i| (i % 31 != 0).then_some(i * 7919 % 3_500))),
                ("f_p", int(150_000, &|i| Some(i * 104_729 % 2_000))),
                ("f_s", int(150_000, &|i| Some(i % 5))),
                ("f_t", text(150_000, &|i| (i % 37 != 0).then(|| format!("tag{}", i * 31 % 900)))),
                ("v", int(150_000, &|i| Some(i % 1000))),
            ])),
            ("cust", batch(vec![("c_id", int(3_000, &|i| (i % 101 != 0).then_some(i))), ("c_n", int(3_000, &|i| Some(i % 25))), ("c_x", int(3_000, &|i| Some(i % 700)))])),
            ("nation", batch(vec![("n_id", int(25, &Some)), ("n_name", text(25, &|i| Some(format!("nation{i}"))))])),
            ("part", batch(vec![("p_id", int(4_000, &|i| Some(i / 2))), ("p_s", int(4_000, &|i| Some(i % 5))), ("p_x", int(4_000, &|i| Some(i % 90)))])),
            ("tag", batch(vec![("t_name", text(1_000, &|i| Some(format!("tag{i}")))), ("t_x", int(1_000, &|i| Some(i % 50)))])),
        ];
        let rt = tokio::runtime::Builder::new_multi_thread().worker_threads(4).enable_all().build().unwrap();
        let config = SessionConfig::new().with_target_partitions(3);
        let plain = SessionContext::new_with_config(config.clone());
        // the filters off, to see that they are what is left out of the scans
        let state = datafusion::execution::SessionStateBuilder::new().with_config(config).with_default_features().with_physical_optimizer_rule(Arc::new(JoinFilters { always: true, small: true })).build();
        let ours = SessionContext::new_with_state(state);
        for (n, b) in &tables {
            let f = dir.join(format!("{n}.spb"));
            let mut w = crate::spb::file::Writer::create(&f, b.schema()).unwrap();
            w.write(b).unwrap();
            w.finish().unwrap();
            ours.register_table(*n, Arc::new(crate::spb::table::SpbTable::open(&[f]).unwrap())).unwrap();
            plain.register_batch(*n, b.clone()).unwrap();
        }
        let rows = |ctx: &SessionContext, sql: &str| -> Vec<String> {
            let b = rt.block_on(async { ctx.sql(sql).await.unwrap().collect().await.unwrap() });
            let mut out = Vec::new();
            for b in &b {
                let f: Vec<_> = b.columns().iter().map(|c| datafusion::arrow::util::display::ArrayFormatter::try_new(c.as_ref(), &Default::default()).unwrap()).collect();
                out.extend((0..b.num_rows()).map(|i| f.iter().map(|x| x.value(i).to_string()).collect::<Vec<_>>().join("|")));
            }
            out.sort();
            out
        };
        let mut used = 0;
        for sql in [
            // no key is left on one side: nothing is read of the others
            "SELECT COUNT(*), SUM(v) FROM fact JOIN cust ON f_c = c_id JOIN part ON f_p = p_id WHERE c_n + 0 = 77 AND p_x < 50",
            "SELECT c_id, COUNT(f_id) FROM cust LEFT JOIN fact ON f_c = c_id AND v + 0 = 5000 WHERE c_x < 20 GROUP BY c_id",
            "SELECT COUNT(*) FROM fact WHERE f_s < 3 AND f_c NOT IN (SELECT c_id FROM cust WHERE c_id IS NOT NULL AND c_n + 0 = 77)",
            "SELECT n_name, COUNT(*), SUM(v) FROM fact JOIN cust ON f_c = c_id JOIN nation ON c_n = n_id WHERE n_name = 'nation3' GROUP BY n_name",
            "SELECT COUNT(*), SUM(v), SUM(c_x) FROM fact JOIN cust ON f_c = c_id WHERE v = 7",
            "SELECT c_n, p_x, COUNT(*) FROM fact JOIN cust ON f_c = c_id JOIN part ON f_p = p_id AND f_s = p_s WHERE p_x < 3 AND v < 40 GROUP BY c_n, p_x",
            "SELECT t_x, SUM(v) FROM fact JOIN tag ON f_t = t_name WHERE t_x IN (4, 9) GROUP BY t_x",
            "SELECT c_id, f_id FROM cust LEFT JOIN fact ON f_c = c_id AND v < 9 WHERE c_x = 5",
            "SELECT f_id, c_x FROM fact LEFT JOIN cust ON f_c = c_id WHERE v = 3",
            "SELECT f_id, c_x, n_name FROM fact LEFT JOIN (SELECT * FROM cust JOIN nation ON c_n = n_id WHERE n_id < 3) x ON f_c = c_id WHERE v = 11",
            "SELECT c_id, f_id FROM cust FULL JOIN (SELECT * FROM fact WHERE v = 1) f ON f_c = c_id WHERE COALESCE(c_x, 1) = 1",
            "SELECT c_id FROM cust WHERE c_x < 90 AND EXISTS (SELECT 1 FROM fact WHERE f_c = c_id AND v = 5)",
            "SELECT c_id FROM cust WHERE c_x < 90 AND NOT EXISTS (SELECT 1 FROM fact WHERE f_c = c_id AND v < 30)",
            "SELECT COUNT(*) FROM cust WHERE c_id NOT IN (SELECT f_c FROM fact WHERE v = 5 AND f_c IS NOT NULL)",
            "SELECT COUNT(*) FROM cust WHERE c_id NOT IN (SELECT f_c FROM fact WHERE v = 5)",
            "SELECT COUNT(*) FROM fact f JOIN (SELECT c_n, MAX(c_id) m FROM cust WHERE c_x > 5 GROUP BY c_n) g ON f_c = m",
            "SELECT f.f_id, a FROM fact f JOIN (SELECT f_c c, AVG(v) a, COUNT(*) n FROM fact GROUP BY f_c) g ON f.f_c = c WHERE f.v = 77 AND n > 3",
            "SELECT c_id, n FROM cust JOIN (SELECT f_c, f_s, SUM(v) n FROM fact JOIN part ON f_p = p_id GROUP BY f_c, f_s) g ON f_c = c_id WHERE c_x = 9",
            "SELECT c_id, n FROM cust LEFT JOIN (SELECT f_c, COUNT(*) n FROM fact WHERE v < 500 GROUP BY f_c) g ON f_c = c_id WHERE c_x < 4",
            "SELECT COUNT(*) FROM (SELECT * FROM cust WHERE c_x < 300 UNION ALL SELECT * FROM cust WHERE c_x > 600) c JOIN nation ON c_n = n_id JOIN fact ON f_c = c_id WHERE n_id = 7",
            "SELECT COUNT(*) FROM fact f JOIN (SELECT * FROM cust WHERE c_x < 300 ORDER BY c_id LIMIT 10) g ON f_c = c_id WHERE v < 100",
            "SELECT a.f_id, b.f_id FROM fact a JOIN fact b ON a.f_id = b.f_c WHERE a.v = 1 AND b.v = 2",
            "SELECT COUNT(*) FROM fact JOIN cust ON f_c = c_id JOIN nation ON c_n = n_id JOIN part ON f_p = p_id JOIN tag ON f_t = t_name WHERE n_id = 2 AND p_x = 1 AND t_x < 10",
            "SELECT COUNT(*), MIN(f_id) FROM fact JOIN cust ON f_c = c_id WHERE c_x = -1",
            // texts tested after the keys, on many rows and on few
            "SELECT COUNT(*), SUM(v) FROM fact JOIN cust ON f_c = c_id WHERE c_x < 400 AND f_t IN ('tag31', 'tag62', 'tag7')",
            "SELECT f_id, f_t FROM fact JOIN cust ON f_c = c_id WHERE c_x = 5 AND (f_t LIKE 'tag1%' OR f_t LIKE '%2%4' OR f_t = 'tag9')",
            "SELECT COUNT(*) FROM fact JOIN cust ON f_c = c_id WHERE c_x < 9 AND f_t NOT IN ('tag31', 'tag62') AND NOT (f_t LIKE '%1' AND f_t LIKE 'tag2%')",
            "SELECT COUNT(*) FROM fact JOIN cust ON f_c = c_id WHERE c_x < 3 AND upper(f_t) LIKE 'TAG%5' AND f_t || 'x' <> 'tag5x'",
            "SELECT f_id FROM fact WHERE f_t IN ('tag31', 'tag62') OR f_t LIKE '%99' ORDER BY f_id DESC LIMIT 30",
        ] {
            let plan = rt.block_on(async { ours.sql(sql).await.unwrap().create_physical_plan().await.unwrap() });
            let text = datafusion::physical_plan::displayable(plan.as_ref()).indent(false).to_string();
            used += text.contains("in_keys_of") as usize;
            assert_eq!(rows(&ours, sql), rows(&plain, sql), "{sql}\n{text}");
        }
        assert!(used >= 9, "filters in {used} plans only");
        // the big table's filter reaches the table hashed before it: few of its rows are left
        let sql = "SELECT COUNT(*) FROM fact JOIN cust ON f_c = c_id WHERE f_id < 50";
        let plan = rt.block_on(async { ours.sql(sql).await.unwrap().create_physical_plan().await.unwrap() });
        rt.block_on(datafusion::physical_plan::collect(plan.clone(), ours.task_ctx())).unwrap();
        let text = datafusion::physical_plan::displayable(plan.as_ref()).indent(false).to_string();
        assert!(text.lines().any(|l| l.contains("columns=[c_id]") && l.contains("in_keys_of=[c_id]")), "{text}");
        let _ = std::fs::remove_dir_all(&dir);
    }

    /// A filter that let the first rows through still drops the later ones.
    #[test]
    fn an_exact_filter_is_asked_to_the_end() {
        let keys = Arc::new(Keys::of_whole(vec![vec![1]], vec![None]));
        let f = InKeys { cols: vec![Arc::new(Column::new("k", 0))], keys, seen: Default::default() };
        let left = |v: i64| {
            let b = batch(vec![("k", Arc::new(Int64Array::from(vec![v; 150_000])) as ArrayRef)]);
            f.evaluate(&b).unwrap().into_array(150_000).unwrap().as_boolean().true_count()
        };
        assert_eq!((left(1), left(2)), (150_000, 0));
    }

    #[test]
    fn keys_of_whole_numbers_are_exact_when_close_together() {
        let col = |v: &[i64]| Arc::new(Int64Array::from(v.to_vec())) as ArrayRef;
        let asked = [i64::MIN, -8, -7, -6, 0, 1, 63, 64, 65, 1_000_000, 1_000_001, i64::MAX];
        for (keys, exact) in [(vec![-7i64, 0, 64, 1_000_000], true), (vec![], true), (vec![i64::MAX], true), (vec![i64::MIN, 0, i64::MAX], false), ((0..50_000).map(|i| i * 1_000_003).collect(), false)] {
            let k = Keys::of_whole(keys.chunks(2).map(|c| c.iter().map(|&v| v as u64).collect()).collect(), vec![None]);
            assert_eq!(k.exact.is_some(), exact);
            let hit = k.hits(&col(&asked));
            for (i, v) in asked.iter().enumerate() {
                assert!(hit.value(i) || !keys.contains(v), "{v} is a key");
                assert!(!exact || hit.value(i) == keys.contains(v), "{v}: exact");
            }
            assert_eq!(k.hits(&col(&keys)).count_set_bits(), keys.len());
        }
        let small = Arc::new(UInt8Array::from(vec![Some(255), None, Some(3)])) as ArrayRef;
        assert_eq!(Keys::of_whole(vec![vec![255]], vec![None]).hits(&small).value(0), true);
    }

    #[test]
    fn a_bloom_filter_finds_every_key_and_few_others() {
        let h: Vec<u64> = (0..100_000u64).map(|i| i.wrapping_mul(0x9E37_79B9_7F4A_7C15).rotate_left(31).wrapping_mul(0xBF58_476D_1CE4_E5B9)).collect();
        let k = Keys::new(&[h[..50_000].to_vec()], vec![]);
        assert!(h[..50_000].iter().all(|&h| k.has(h)));
        let others = h[50_000..].iter().filter(|&&h| k.has(h)).count();
        assert!(others < 1_500, "{others} of 50,000 others pass");
        assert!(!Keys::new(&[], vec![]).has(h[1]));
    }
}

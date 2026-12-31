// Exact COUNT(DISTINCT x), with or without GROUP BY, in parallel radix partitions.
//
// DataFusion turns `COUNT(DISTINCT x) GROUP BY g` into two hash aggregations (by (g, x), then by
// g) with a repartition between them, so each row is hashed and moved twice. Here each input
// thread packs the group columns into one u64 g, drops a pair equal to the one before it
// (sorted data repeats them), and writes (g, x) into one of 512 partitions chosen by the hash of
// g (of x without GROUP BY). The partitions are then merged in parallel: each thread takes one
// at a time, splits a big one into pieces whose set fits its own cache, removes duplicates in
// an open-addressing set and counts the pairs per g. A group's pairs are all in one partition
// and one piece, so no counts are merged. (Phase 3 step 1; the earlier version put every row
// into one of 64 growing hash sets.)
//
// Keys are exact: up to four integer group columns packed in 64 bits, x an integer; a hash only
// picks the partition and the slot.
//
// Strings stay with DataFusion: a version keeping g and x in Arrow's row format (bytes in an
// arena per set) gave the same answers but was 1.5-2.4x slower on ClickBench Q6, Q11, Q12 and
// Q14 than DataFusion's string-specialised group keys. Text with codes (codes.rs) arrives here
// as integers.
//
// Handles an Aggregate whose only aggregate is `count(DISTINCT x)` (no FILTER, no ORDER BY), any
// group expressions (no GROUPING SETS) and any input. Gives the query back (None) for other
// shapes, non-integer keys, group columns wider than 64 bits together, `.spdb`/general tables
// (their index answers COUNT(DISTINCT group)), or past the memory cap. NULL x is not counted;
// NULL group keys go back to DataFusion.

use datafusion::execution::memory_pool::MemoryConsumer;
use datafusion::arrow::array::{Array, ArrayRef, Int64Array, RecordBatch};
use datafusion::arrow::compute::cast;
use datafusion::arrow::datatypes::{DataType, Field, Schema};
use datafusion::common::tree_node::{Transformed, TreeNode, TreeNodeRecursion};
use datafusion::datasource::{MemTable, provider_as_source, source_as_provider};
use datafusion::logical_expr::expr::AggregateFunction;
use datafusion::logical_expr::{Aggregate, Expr, LogicalPlan, LogicalPlanBuilder};
use datafusion::physical_plan::ExecutionPlanProperties;
use datafusion::prelude::{DataFrame, SessionContext};
use futures::StreamExt;
use rayon::prelude::*;
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};


/// Queries answered here (tests and EXPLAIN-style checks).
pub static ANSWERED: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(0);

/// Bytes the sets may hold before the query goes back to DataFusion (which can spill).
fn mem_cap() -> usize {
    static CAP: std::sync::OnceLock<usize> = std::sync::OnceLock::new();
    *CAP.get_or_init(|| std::env::var("SPEEDYDB_DISTINCT_MEMORY_MB").ok().and_then(|v| v.parse::<usize>().ok()).map_or_else(crate::gtable::budget::group_memory, |mb| mb << 20))
}

/// Partitions chosen by the hash of the (group, value) pair, not of the group alone, and the
/// counts per group added up after. One big group (ClickBench's RegionID: a few regions hold
/// most rows) then spreads over every partition and thread instead of loading one. Adding the
/// counts up is a second aggregation as big as the number of groups times partitions, so this
/// is chosen only when the groups are few: from the first batch, at most one group per 8 rows.
/// SPEEDYDB_DISTINCT_BY_PAIR=off: always by the group; on: always by the pair.
fn by_pair(sample: &[u64]) -> bool {
    match std::env::var("SPEEDYDB_DISTINCT_BY_PAIR").as_deref() {
        Ok("off") | Ok("0") => false,
        Ok("on") | Ok("1") => true,
        _ => {
            let s = &sample[..sample.len().min(8192)];
            let distinct: hashbrown::HashSet<u64> = s.iter().copied().collect();
            s.len() >= 1024 && distinct.len() * 8 <= s.len()
        }
    }
}

/// The hash that picks a pair's partition and piece.
#[inline]
fn pair_hash(pair: (u64, u64), ng: usize, pair_mode: bool) -> u64 {
    if ng == 0 {
        mix(pair.1)
    } else if pair_mode {
        mix(pair.1 ^ mix(pair.0))
    } else {
        mix(pair.0)
    }
}

pub fn enabled() -> bool {
    static ON: std::sync::OnceLock<bool> = std::sync::OnceLock::new();
    *ON.get_or_init(|| !matches!(std::env::var("SPEEDYDB_DISTINCT").as_deref(), Ok("off") | Ok("0")))
}

/// The aggregate this handles, if the plan has one.
fn matching(plan: &LogicalPlan) -> Option<Aggregate> {
    let mut found = None;
    plan.apply(|n| {
        if let LogicalPlan::Aggregate(a) = n {
            if shape(a).is_some() && !over_general_table(&a.input) {
                found = Some(a.clone());
                return Ok(TreeNodeRecursion::Stop);
            }
        }
        Ok(TreeNodeRecursion::Continue)
    })
    .ok()?;
    found
}

/// The distinct argument when `a` is `count(DISTINCT x)` alone over plain group expressions.
fn shape(a: &Aggregate) -> Option<Expr> {
    if a.aggr_expr.len() != 1 || a.group_expr.iter().any(|g| matches!(g, Expr::GroupingSet(_))) {
        return None;
    }
    let mut e = &a.aggr_expr[0];
    if let Expr::Alias(al) = e {
        e = al.expr.as_ref();
    }
    let Expr::AggregateFunction(AggregateFunction { func, params }) = e else { return None };
    if func.name() != "count" || !params.distinct || params.filter.is_some() || !params.order_by.is_empty() || params.args.len() != 1 {
        return None;
    }
    Some(params.args[0].clone())
}

/// Whether `e` is `count(DISTINCT x)` (no FILTER, no ORDER BY).
fn distinct_count(e: &Expr) -> bool {
    let e = if let Expr::Alias(al) = e { al.expr.as_ref() } else { e };
    matches!(e, Expr::AggregateFunction(AggregateFunction { func, params }) if func.name() == "count" && params.distinct && params.filter.is_none() && params.order_by.is_empty() && params.args.len() == 1)
}

/// A GROUP BY with one `count(DISTINCT x)` among other aggregates (`SUM(a), COUNT(*),
/// COUNT(DISTINCT u) .. GROUP BY g`), split in two over the same input: the other aggregates,
/// and the distinct count alone, joined on the group keys (NULL equal to NULL). Each half is
/// then one this file or intgroup.rs answers, instead of DataFusion's whole aggregate. None:
/// no such aggregate.
fn split_mixed(plan: &LogicalPlan) -> Option<LogicalPlan> {
    use datafusion::common::{Column, NullEquality};
    use datafusion::logical_expr::JoinType;
    let mut found = None;
    plan.apply(|n| {
        if let LogicalPlan::Aggregate(a) = n
            && !a.group_expr.is_empty()
            && !a.group_expr.iter().any(|g| matches!(g, Expr::GroupingSet(_)))
            && a.aggr_expr.len() >= 2
            && a.aggr_expr.iter().filter(|e| distinct_count(e)).count() == 1
            && !a.aggr_expr.iter().any(|e| {
                let e = if let Expr::Alias(al) = e { al.expr.as_ref() } else { e };
                matches!(e, Expr::AggregateFunction(f) if f.params.distinct) && !distinct_count(e)
            })
            && !over_general_table(&a.input)
        {
            found = Some(a.clone());
            return Ok(TreeNodeRecursion::Stop);
        }
        Ok(TreeNodeRecursion::Continue)
    })
    .ok()?;
    let agg = found?;
    let ng = agg.group_expr.len();
    let di = agg.aggr_expr.iter().position(distinct_count)?;
    let unalias = |e: &Expr| if let Expr::Alias(al) = e { al.expr.as_ref().clone() } else { e.clone() };
    let left_g: Vec<Expr> = agg.group_expr.iter().enumerate().map(|(i, g)| g.clone().alias(format!("__g{i}"))).collect();
    let right_g: Vec<Expr> = agg.group_expr.iter().enumerate().map(|(i, g)| g.clone().alias(format!("__h{i}"))).collect();
    let others: Vec<Expr> = agg.aggr_expr.iter().enumerate().filter(|(j, _)| *j != di).map(|(j, e)| unalias(e).alias(format!("__a{j}"))).collect();
    let left = LogicalPlanBuilder::from(agg.input.as_ref().clone()).aggregate(left_g, others).ok()?.build().ok()?;
    let right = LogicalPlanBuilder::from(agg.input.as_ref().clone()).aggregate(right_g, vec![unalias(&agg.aggr_expr[di]).alias("__d")]).ok()?.build().ok()?;
    let lk: Vec<Column> = (0..ng).map(|i| Column::from_name(format!("__g{i}"))).collect();
    let rk: Vec<Column> = (0..ng).map(|i| Column::from_name(format!("__h{i}"))).collect();
    let joined = LogicalPlanBuilder::from(left).join_detailed(right, JoinType::Inner, (lk, rk), None, NullEquality::NullEqualsNull).ok()?.build().ok()?;
    let exprs: Vec<Expr> = agg
        .schema
        .iter()
        .enumerate()
        .map(|(i, (q, f))| {
            let src = if i < ng {
                format!("__g{i}")
            } else if i - ng == di {
                "__d".to_string()
            } else {
                format!("__a{}", i - ng)
            };
            Expr::Column(Column::from_name(src)).alias_qualified(q.cloned(), f.name())
        })
        .collect();
    let replacement = LogicalPlanBuilder::from(joined).project(exprs).ok()?.build().ok()?;
    let target = LogicalPlan::Aggregate(agg);
    let mut done = false;
    let out = plan
        .clone()
        .transform_down(|n| {
            if !done && n == target {
                done = true;
                return Ok(Transformed::new(replacement.clone(), true, TreeNodeRecursion::Jump));
            }
            Ok(Transformed::no(n))
        })
        .ok()?;
    done.then_some(out.data)
}

fn over_general_table(p: &LogicalPlan) -> bool {
    p.exists(|n| {
        Ok(match n {
            LogicalPlan::TableScan(s) => source_as_provider(&s.source).is_ok_and(|p| p.downcast_ref::<crate::gtable::sql::GTableProvider>().is_some()),
            _ => false,
        })
    })
    .unwrap_or(true)
}

/// Replaces the first matching COUNT(DISTINCT) aggregate in `plan` by its result. None: not
/// handled here (the caller runs the plan as it is).
pub async fn rewrite(ctx: &SessionContext, plan: &LogicalPlan) -> datafusion::error::Result<Option<LogicalPlan>> {
    if !enabled() {
        return Ok(None);
    }
    // an aggregate mixing one COUNT(DISTINCT) with others: split in two first
    let split = if matching(plan).is_none() { split_mixed(plan) } else { None };
    let plan = split.as_ref().unwrap_or(plan);
    let Some(agg) = matching(plan) else { return Ok(None) };
    let Some(x) = shape(&agg) else { return Ok(None) };
    let ng = agg.group_expr.len();
    // input: the group expressions then x
    let mut exprs: Vec<Expr> = agg.group_expr.iter().enumerate().map(|(i, g)| g.clone().alias(format!("__g{i}"))).collect();
    exprs.push(x.alias("__x"));
    let input = LogicalPlanBuilder::from(agg.input.as_ref().clone()).project(exprs)?.build()?;
    let df = DataFrame::new(ctx.state(), input);
    let in_schema = Arc::new(df.schema().as_arrow().clone());
    let physical = df.create_physical_plan().await?;
    let parts = physical.output_partitioning().partition_count();
    let types: Vec<DataType> = in_schema.fields().iter().map(|f| f.data_type().clone()).collect();
    // group columns packed in 64 bits (one of 64 bits alone, or narrower ones together)
    let gbits: u32 = types[..ng].iter().map(|t| width(t).0).sum();
    if !(types.iter().all(is_int) && (ng <= 1 || gbits <= 64) && ng <= 4) {
        return Ok(None);
    }
    // one column of at most 32 bits: a bit per value, shared by all threads
    if ng == 0 && !matches!(types[0], DataType::Int64)
        && let Some(n) = count_bits(ctx, &physical, parts).await?
    {
        ANSWERED.fetch_add(1, Ordering::Relaxed);
        return Ok(Some(substitute(plan, &agg, vec![Arc::new(Int64Array::from(vec![n]))])?));
    }
    let used = Arc::new(AtomicUsize::new(0));
    let pool = ctx.runtime_env().memory_pool.clone();
    let mut tasks = tokio::task::JoinSet::new();
    let mode = Arc::new(std::sync::OnceLock::new());
    for i in 0..parts {
        let stream = physical.execute(i, ctx.task_ctx())?;
        let used = used.clone();
        let mode = mode.clone();
        // the sets' memory, from the query pool (and so the process budget); held until merged
        let res = MemoryConsumer::new(format!("count_distinct_sets[{i}]")).register(&pool);
        tasks.spawn(async move {
            let mut stream = stream;
            let mut sets = Sets::new(mode);
            let mut before = 0usize;
            while let Some(b) = stream.next().await {
                let b = b?;
                if !crate::sql::intgroup::pieces(&b).all_ok(|b| sets.add(&b, ng))? {
                    return Ok(None); // a NULL group: DataFusion handles it
                }
                let now = sets.bytes();
                let grown = now.saturating_sub(before);
                if used.fetch_add(grown, Ordering::Relaxed) + grown > mem_cap() || res.try_grow(grown).is_err() {
                    return Ok(None); // over the cap: DataFusion's operator spills instead
                }
                before = now;
            }
            Ok::<_, datafusion::error::DataFusionError>(Some((sets, res)))
        });
    }
    let mut all = Vec::with_capacity(parts);
    let mut held = Vec::with_capacity(parts);
    while let Some(r) = tasks.join_next().await {
        match r.map_err(|e| datafusion::error::DataFusionError::External(Box::new(e)))?? {
            Some((s, r)) => {
                all.push(s);
                held.push(r);
            }
            None => {
                tasks.abort_all();
                return Ok(None);
            }
        }
    }
    let out_cols = merge(all, ng, &types)?;
    drop(held);
    ANSWERED.fetch_add(1, Ordering::Relaxed);
    Ok(Some(substitute(plan, &agg, out_cols)?))
}

/// Values of one page of `count_bits` (8 KB of bits).
const PAGE: usize = 1 << 16;
/// Pages it may use (64 MB): values spread wider go to the sets.
const PAGES: usize = 8192;

/// The different values of the plan's one column, by setting a bit for each in pages made when
/// first touched. None: the values are spread over too many pages.
async fn count_bits(ctx: &SessionContext, physical: &Arc<dyn datafusion::physical_plan::ExecutionPlan>, parts: usize) -> datafusion::error::Result<Option<i64>> {
    use std::sync::atomic::AtomicU64;
    type Page = std::sync::OnceLock<Box<[AtomicU64]>>;
    let pages: Arc<Vec<Page>> = Arc::new((0..1 << 16).map(|_| Page::new()).collect());
    let made = Arc::new(AtomicUsize::new(0));
    let mut tasks = tokio::task::JoinSet::new();
    for i in 0..parts {
        let mut stream = physical.execute(i, ctx.task_ctx())?;
        let (pages, made) = (pages.clone(), made.clone());
        tasks.spawn(async move {
            while let Some(b) = stream.next().await {
                let x = cast(b?.column(0), &DataType::Int64)?;
                let x = x.as_any().downcast_ref::<Int64Array>().unwrap();
                for (i, &v) in x.values().iter().enumerate() {
                    if x.is_null(i) {
                        continue;
                    }
                    let v = v as u32 as usize; // at most 32 bits: no two values meet
                    let page = pages[v / PAGE].get_or_init(|| {
                        made.fetch_add(1, Ordering::Relaxed);
                        (0..PAGE / 64).map(|_| AtomicU64::new(0)).collect()
                    });
                    let (w, bit) = (&page[v % PAGE / 64], 1u64 << (v % 64));
                    // mostly set already: a read does not take the cache line from other threads
                    if w.load(Ordering::Relaxed) & bit == 0 {
                        w.fetch_or(bit, Ordering::Relaxed);
                    }
                }
                if made.load(Ordering::Relaxed) > PAGES {
                    return Ok(false);
                }
            }
            Ok::<_, datafusion::error::DataFusionError>(true)
        });
    }
    while let Some(r) = tasks.join_next().await {
        if !r.map_err(|e| datafusion::error::DataFusionError::External(Box::new(e)))?? {
            return Ok(None); // dropping the set stops the other tasks
        }
    }
    Ok(Some(pages.iter().filter_map(|p| p.get()).flat_map(|p| p.iter()).map(|w| w.load(Ordering::Relaxed).count_ones() as i64).sum()))
}

fn is_int(t: &DataType) -> bool {
    matches!(t, DataType::Int8 | DataType::Int16 | DataType::Int32 | DataType::Int64 | DataType::UInt8 | DataType::UInt16 | DataType::UInt32 | DataType::Date32)
}

/// Bits of an integer group column's type, and whether it is signed.
fn width(t: &DataType) -> (u32, bool) {
    match t {
        DataType::Int8 => (8, true),
        DataType::Int16 => (16, true),
        DataType::Int32 | DataType::Date32 => (32, true),
        DataType::UInt8 => (8, false),
        DataType::UInt16 => (16, false),
        DataType::UInt32 => (32, false),
        _ => (64, true),
    }
}

/// murmur3's fmix64.
#[inline]
fn mix(k: u64) -> u64 {
    let mut h = k;
    h ^= h >> 33;
    h = h.wrapping_mul(0xff51afd7ed558ccd);
    h ^= h >> 33;
    h = h.wrapping_mul(0xc4ceb9fe1a85ec53);
    h ^ (h >> 33)
}

/// `a`'s values as i64 into `out`.
fn to_i64(a: &dyn Array, out: &mut Vec<i64>) -> datafusion::error::Result<()> {
    use datafusion::arrow::array::AsArray;
    use datafusion::arrow::datatypes::*;
    out.clear();
    macro_rules! take {
        ($t:ty) => {
            out.extend(a.as_primitive::<$t>().values().iter().map(|&x| x as i64))
        };
    }
    match a.data_type() {
        DataType::Int8 => take!(Int8Type),
        DataType::Int16 => take!(Int16Type),
        DataType::Int32 => take!(Int32Type),
        DataType::Date32 => take!(Date32Type),
        DataType::Int64 => out.extend_from_slice(a.as_primitive::<Int64Type>().values()),
        DataType::UInt8 => take!(UInt8Type),
        DataType::UInt16 => take!(UInt16Type),
        DataType::UInt32 => take!(UInt32Type),
        _ => out.extend_from_slice(cast(a, &DataType::Int64)?.as_primitive::<Int64Type>().values()),
    }
    Ok(())
}

/// Radix partitions (a power of two).
const PARTS: usize = 512;

/// A partition's pairs in chunks that never move (written once; memory follows the pairs).
#[derive(Default)]
struct Chunks {
    full: Vec<Vec<(u64, u64)>>,
    cur: Vec<(u64, u64)>,
    len: usize,
}

impl Chunks {
    #[inline]
    fn push(&mut self, x: (u64, u64)) {
        if self.cur.len() == self.cur.capacity() {
            let cap = (self.cur.capacity() * 2).clamp(64, 8192);
            let full = std::mem::replace(&mut self.cur, Vec::with_capacity(cap));
            if !full.is_empty() {
                self.full.push(full);
            }
        }
        self.cur.push(x);
        self.len += 1;
    }
    fn iter(&self) -> impl Iterator<Item = &(u64, u64)> {
        self.full.iter().flatten().chain(self.cur.iter())
    }
}

/// One input thread's pairs (g packed in a u64, x), runs of equal pairs collapsed (sorted data
/// repeats them), scattered by the hash of g (of x without GROUP BY) into `PARTS` partitions: a
/// group's pairs all land in one partition, so no counts are merged across partitions.
struct Sets {
    parts: Vec<Chunks>,
    gbuf: Vec<u64>,
    vbuf: Vec<i64>,
    /// Shared by the query's threads: decided once, from the first batch any of them gets.
    mode: Arc<std::sync::OnceLock<bool>>,
}

impl Sets {
    fn new(mode: Arc<std::sync::OnceLock<bool>>) -> Sets {
        Sets { parts: (0..PARTS).map(|_| Chunks::default()).collect(), gbuf: Vec::new(), vbuf: Vec::new(), mode }
    }
    fn bytes(&self) -> usize {
        self.parts.iter().map(|p| p.len * 16).sum()
    }

    /// Adds a batch of (g.., x); false on a NULL group.
    fn add(&mut self, b: &RecordBatch, ng: usize) -> datafusion::error::Result<bool> {
        let n = b.num_rows();
        self.gbuf.clear();
        self.gbuf.resize(n, 0);
        for i in 0..ng {
            let c = b.column(i);
            if c.null_count() > 0 {
                return Ok(false);
            }
            let bits = width(c.data_type()).0;
            to_i64(c.as_ref(), &mut self.vbuf)?;
            for (g, &v) in self.gbuf.iter_mut().zip(&self.vbuf) {
                *g = if bits == 64 { v as u64 } else { (*g << bits) | (v as u64 & (u64::MAX >> (64 - bits))) };
            }
        }
        let xc = b.column(ng);
        let nulls = xc.logical_nulls().filter(|m| m.null_count() > 0);
        to_i64(xc.as_ref(), &mut self.vbuf)?;
        let shift = 64 - PARTS.trailing_zeros();
        let pair_mode = ng > 0 && *self.mode.get_or_init(|| by_pair(&self.gbuf));
        let mut last: Option<(u64, u64)> = None;
        for i in 0..n {
            if nulls.as_ref().is_some_and(|m| m.is_null(i)) {
                continue;
            }
            let pair = (self.gbuf[i], self.vbuf[i] as u64);
            if last == Some(pair) {
                continue;
            }
            last = Some(pair);
            let h = pair_hash(pair, ng, pair_mode);
            // SAFETY: the top bits index the PARTS partitions
            unsafe { self.parts.get_unchecked_mut((h >> shift) as usize) }.push(pair);
        }
        Ok(true)
    }
}

/// An open-addressing set of pairs and a count per g, reused by one merge thread.
#[derive(Default)]
struct Tab {
    slots: Vec<(u64, u64)>,
    full: Vec<bool>,
    used: Vec<u32>,
    gs: Vec<(u64, i64)>,
    gfull: Vec<bool>,
    gused: Vec<u32>,
}

impl Tab {
    fn reserve(&mut self, n: usize) {
        let cap = (n * 2).next_power_of_two().max(16);
        if self.slots.len() < cap {
            self.slots = vec![(0, 0); cap];
            self.full = vec![false; cap];
        }
    }
    /// The distinct pairs of `src`, counted per g into `out` (one entry per g).
    fn count<'a>(&mut self, src: impl Iterator<Item = &'a (u64, u64)>, n: usize, ng: usize, out: &mut Vec<(u64, i64)>) {
        self.reserve(n);
        let mask = self.slots.len() - 1;
        for &(g, x) in src {
            let mut i = mix(x ^ mix(g)) as usize & mask;
            loop {
                if !self.full[i] {
                    self.full[i] = true;
                    self.slots[i] = (g, x);
                    self.used.push(i as u32);
                    break;
                }
                if self.slots[i] == (g, x) {
                    break;
                }
                i = (i + 1) & mask;
            }
        }
        if ng == 0 {
            out.push((0, self.used.len() as i64));
        } else {
            // groups: few or many, in a second table sized for at most every pair
            let gcap = (self.used.len() * 2).next_power_of_two().max(16);
            if self.gs.len() < gcap {
                self.gs = vec![(0, 0); gcap];
                self.gfull = vec![false; gcap];
            }
            let gmask = self.gs.len() - 1;
            for &s in &self.used {
                let g = self.slots[s as usize].0;
                let mut i = mix(g) as usize & gmask;
                loop {
                    if !self.gfull[i] {
                        self.gfull[i] = true;
                        self.gs[i] = (g, 1);
                        self.gused.push(i as u32);
                        break;
                    }
                    if self.gs[i].0 == g {
                        self.gs[i].1 += 1;
                        break;
                    }
                    i = (i + 1) & gmask;
                }
            }
            for &i in &self.gused {
                out.push(self.gs[i as usize]);
                self.gfull[i as usize] = false;
            }
            self.gused.clear();
        }
        for &i in &self.used {
            self.full[i as usize] = false;
        }
        self.used.clear();
    }
}

/// Pairs a piece's set holds: 16 bytes a slot at half load, so the set fills this core's L2
/// (16K pairs on a 512 KB L2).
fn piece() -> usize {
    (crate::tune::l2_bytes() / 32).max(4096)
}

/// Partitions merged in parallel (one set per thread, reused), counted per group; (group
/// columns.., counts).
fn merge(all: Vec<Sets>, ng: usize, types: &[DataType]) -> datafusion::error::Result<Vec<ArrayRef>> {
    let next = AtomicUsize::new(0);
    let threads = rayon::current_num_threads().clamp(1, PARTS);
    let bits = PARTS.trailing_zeros();
    let pair_mode = ng > 0 && all.first().is_some_and(|s| s.mode.get() == Some(&true));
    let piece = piece();
    let per: Vec<Vec<(u64, i64)>> = (0..threads)
        .into_par_iter()
        .map(|_| {
            let (mut tab, mut out, mut pieces) = (Tab::default(), Vec::new(), Vec::<Vec<(u64, u64)>>::new());
            loop {
                let p = next.fetch_add(1, Ordering::Relaxed);
                if p >= PARTS {
                    break;
                }
                let n: usize = all.iter().map(|s| s.parts[p].len).sum();
                if n == 0 {
                    continue;
                }
                if n <= piece {
                    tab.count(all.iter().flat_map(|s| s.parts[p].iter()), n, ng, &mut out);
                    continue;
                }
                // split by further bits of the same hash (a group stays in one piece)
                let sbits = (n / piece + 1).next_power_of_two().trailing_zeros().min(64 - bits);
                pieces.resize_with(1 << sbits, Vec::new);
                for pc in pieces.iter_mut() {
                    pc.clear();
                }
                for s in &all {
                    for &pair in s.parts[p].iter() {
                        let h = pair_hash(pair, ng, pair_mode);
                        pieces[((h << bits) >> (64 - sbits)) as usize].push(pair);
                    }
                }
                for pc in &pieces[..1 << sbits] {
                    if !pc.is_empty() {
                        tab.count(pc.iter(), pc.len(), ng, &mut out);
                    }
                }
            }
            out
        })
        .collect();
    drop(all);
    if ng == 0 {
        let n: i64 = per.iter().flatten().map(|p| p.1).sum();
        return Ok(vec![Arc::new(Int64Array::from(vec![n]))]);
    }
    // by pair, a group's pairs are spread over partitions: add its counts up (each pair was
    // counted in exactly one partition and one piece, so the sum is exact)
    let per = if pair_mode { add_up(per) } else { per };
    let (g, n): (Vec<u64>, Vec<i64>) = per.into_iter().flatten().unzip();
    // the group columns back from the packed g, each its own type
    let ws: Vec<(u32, bool)> = types[..ng].iter().map(width).collect();
    let mut cols: Vec<ArrayRef> = Vec::with_capacity(ng + 1);
    let mut shift = 0u32;
    let mut parts: Vec<Vec<i64>> = vec![Vec::new(); ng];
    for i in (0..ng).rev() {
        let (b, signed) = ws[i];
        parts[i] = g
            .iter()
            .map(|&k| {
                if b == 64 {
                    return k as i64;
                }
                let up = (k >> shift) << (64 - b);
                if signed { up as i64 >> (64 - b) } else { (up >> (64 - b)) as i64 }
            })
            .collect();
        shift += b;
    }
    for (i, v) in parts.into_iter().enumerate() {
        let mut c: ArrayRef = Arc::new(Int64Array::from(v));
        if types[i] == DataType::Date32 {
            c = cast(&c, &DataType::Int32)?;
        }
        cols.push(cast(&c, &types[i])?);
    }
    cols.push(Arc::new(Int64Array::from(n)));
    Ok(cols)
}

/// Counts per group from every thread, one entry per group: each thread's entries scattered
/// by the hash of the group, then each bucket added up on its own.
fn add_up(per: Vec<Vec<(u64, i64)>>) -> Vec<Vec<(u64, i64)>> {
    const B: usize = 256;
    let scattered: Vec<Vec<Vec<(u64, i64)>>> = per
        .into_par_iter()
        .map(|v| {
            let mut out: Vec<Vec<(u64, i64)>> = (0..B).map(|_| Vec::new()).collect();
            for (g, c) in v {
                out[(mix(g) >> 56) as usize].push((g, c));
            }
            out
        })
        .collect();
    (0..B)
        .into_par_iter()
        .map(|b| {
            let mut m: hashbrown::HashMap<u64, i64> = hashbrown::HashMap::new();
            for t in &scattered {
                for &(g, c) in &t[b] {
                    *m.entry(g).or_insert(0) += c;
                }
            }
            m.into_iter().collect()
        })
        .collect()
}

/// `plan` with `agg` replaced by a scan of its result, under the aggregate's column names.
fn substitute(plan: &LogicalPlan, agg: &Aggregate, cols: Vec<ArrayRef>) -> datafusion::error::Result<LogicalPlan> {
    // the counts keep the aggregate's type (Int64)
    let mem_schema = Arc::new(Schema::new(cols.iter().enumerate().map(|(i, c)| Field::new(format!("c{i}"), c.data_type().clone(), true)).collect::<Vec<_>>()));
    let n = cols.first().map_or(0, |c| c.len());
    let batches = if n == 0 { vec![] } else { vec![RecordBatch::try_new(mem_schema.clone(), cols)?] };
    let mt = MemTable::try_new(mem_schema, vec![batches])?;
    let scan = LogicalPlanBuilder::scan("__speedy_distinct", provider_as_source(Arc::new(mt)), None)?.build()?;
    let exprs: Vec<Expr> = scan.schema().columns().into_iter().zip(agg.schema.iter()).map(|(c, (q, f))| Expr::Column(c).alias_qualified(q.cloned(), f.name())).collect();
    let replacement = LogicalPlanBuilder::from(scan).project(exprs)?.build()?;
    let target = LogicalPlan::Aggregate(agg.clone());
    let mut done = false;
    let out = plan.clone().transform_down(|n| {
        if !done && n == target {
            done = true;
            return Ok(Transformed::new(replacement.clone(), true, TreeNodeRecursion::Jump));
        }
        Ok(Transformed::no(n))
    })?;
    Ok(out.data)
}

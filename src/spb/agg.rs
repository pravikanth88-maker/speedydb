// Aggregates without GROUP BY answered from SPB blocks (Phase 2, S3).
//
// A rule over the physical plan: a partial AggregateExec with no groups, whose input is an
// SpbScanExec (its exact filters included, no limit), and whose aggregates are COUNT(*),
// COUNT(x), SUM(x), MIN(x), MAX(x) and AVG(x) of integer-like columns x (or a cast of one), no
// DISTINCT, FILTER or ORDER BY, becomes an SpbAggExec. Each partition of it goes over its share of
// the scan's blocks and returns the aggregates' partial states, which DataFusion's final
// aggregate merges as before. Per block:
//   - rows passing the filters from block statistics where they decide (all rows pass), else
//     from the decoded filter columns;
//   - COUNT(*) is the number of such rows; COUNT(x) subtracts NULLs;
//   - MIN and MAX of a block whose rows all pass come from its statistics, no reading;
//   - SUM of a block holding one value is that value times its rows, no reading;
//   - anything else decodes the column into a reused buffer and adds up in i128.
// Gives the plan back unchanged for anything else. SPEEDYDB_SPB_AGG=off turns it off.

use super::file::Kind;
use super::table::{block_mask, SpbScanExec};
use datafusion::arrow::array::{ArrayRef, RecordBatch};
use datafusion::arrow::buffer::BooleanBuffer;
use datafusion::arrow::datatypes::{DataType, SchemaRef};
use datafusion::common::config::ConfigOptions;
use datafusion::common::tree_node::{Transformed, TreeNode, TreeNodeRecursion};
use datafusion::common::{Result as DFResult, ScalarValue, Statistics};
use datafusion::error::DataFusionError;
use datafusion::execution::{SendableRecordBatchStream, TaskContext};
use datafusion::physical_expr::expressions::{CastExpr, Column, Literal};
use datafusion::physical_expr::{EquivalenceProperties, PhysicalExpr};
use datafusion::physical_optimizer::PhysicalOptimizerRule;
use datafusion::physical_plan::aggregates::{AggregateExec, AggregateMode};
use datafusion::physical_plan::execution_plan::{Boundedness, EmissionType};
use datafusion::physical_plan::stream::RecordBatchStreamAdapter;
use datafusion::physical_plan::{DisplayAs, DisplayFormatType, ExecutionPlan, Partitioning, PlanProperties};
use std::sync::Arc;

/// Queries answered here (tests).
pub static ANSWERED: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(0);

fn enabled() -> bool {
    static ON: std::sync::OnceLock<bool> = std::sync::OnceLock::new();
    *ON.get_or_init(|| !matches!(std::env::var("SPEEDYDB_SPB_AGG").as_deref(), Ok("off") | Ok("0")))
}

/// Sums of whole blocks from their encoding (`PartFile::int_sum`); SPEEDYDB_SPB_FAST_SUM=off
/// decodes them instead.
fn fast_sums() -> bool {
    static ON: std::sync::OnceLock<bool> = std::sync::OnceLock::new();
    *ON.get_or_init(|| !matches!(std::env::var("SPEEDYDB_SPB_FAST_SUM").as_deref(), Ok("off") | Ok("0")))
}

#[derive(Clone, Copy, Debug, PartialEq)]
enum Fun {
    CountRows,
    Count,
    Sum,
    Min,
    Max,
    Avg,
}

/// One aggregate: what, over which file column (None for COUNT(*)), and the types of its
/// partial state fields.
#[derive(Clone, Debug)]
struct Agg {
    fun: Fun,
    col: Option<usize>,
    /// the column's own type (min/max values are made in it, then cast to the state's)
    dt: Option<DataType>,
    state: Vec<DataType>,
    /// a constant added to each value (`SUM(x + 3)`: SUM(x) + 3 * COUNT(x))
    add: i128,
}

#[derive(Debug)]
pub struct SpbAggregate;

impl PhysicalOptimizerRule for SpbAggregate {
    fn optimize(&self, plan: Arc<dyn ExecutionPlan>, _config: &ConfigOptions) -> DFResult<Arc<dyn ExecutionPlan>> {
        if !enabled() {
            return Ok(plan);
        }
        plan.transform_up(|p| Ok(match answer(&p).or_else(|| super::groups::answer(&p)) {
            Some(n) => Transformed::new(n, true, TreeNodeRecursion::Continue),
            None => Transformed::no(p),
        }))
        .map(|t| t.data)
    }
    fn name(&self) -> &str {
        "spb_aggregate"
    }
    fn schema_check(&self) -> bool {
        true
    }
}

fn answer(p: &Arc<dyn ExecutionPlan>) -> Option<Arc<dyn ExecutionPlan>> {
    let a = p.downcast_ref::<AggregateExec>()?;
    if *a.mode() != AggregateMode::Partial || !a.group_expr().is_empty() || a.filter_expr().iter().any(|f| f.is_some()) {
        return None;
    }
    // through a round-robin spread or batch merging, which change nothing for these
    // and through a projection of columns and casts of them (DataFusion moves a cast that
    // several aggregates share there: `SUM(x + 1), SUM(x + 2)`), substituted into the arguments
    let mut input = a.input();
    let mut below: Option<Vec<Arc<dyn PhysicalExpr>>> = None;
    loop {
        if input.name() == "CoalesceBatchesExec" || input.downcast_ref::<datafusion::physical_plan::repartition::RepartitionExec>().is_some_and(|r| matches!(r.partitioning(), Partitioning::RoundRobinBatch(_))) {
            input = input.children()[0];
        } else if let Some(pr) = input.downcast_ref::<datafusion::physical_plan::projection::ProjectionExec>()
            && below.is_none()
            && pr.expr().iter().all(|e| column_of(&e.expr).is_some())
        {
            below = Some(pr.expr().iter().map(|e| e.expr.clone()).collect());
            input = input.children()[0];
        } else {
            break;
        }
    }
    let through = |e: &Arc<dyn PhysicalExpr>| -> Option<Arc<dyn PhysicalExpr>> {
        let Some(b) = &below else { return Some(e.clone()) };
        let mut ok = true;
        let out = e
            .clone()
            .transform(|x| {
                Ok(match x.downcast_ref::<Column>() {
                    Some(c) => match b.get(c.index()) {
                        Some(y) => Transformed::new(y.clone(), true, TreeNodeRecursion::Jump),
                        None => {
                            ok = false;
                            Transformed::no(x)
                        }
                    },
                    None => Transformed::no(x),
                })
            })
            .ok()?
            .data;
        ok.then_some(out)
    };
    let scan = input.downcast_ref::<SpbScanExec>()?;
    if scan.limit.is_some() || scan.rest.is_some() {
        return None;
    }
    let file = scan.table.files.first()?;
    let mut aggs = Vec::new();
    for e in a.aggr_expr() {
        if e.is_distinct() || !e.order_bys().is_empty() {
            return None;
        }
        let fun = match e.fun().name() {
            "count" => Fun::Count,
            "sum" => Fun::Sum,
            "min" => Fun::Min,
            "max" => Fun::Max,
            "avg" => Fun::Avg,
            _ => return None,
        };
        let state: Vec<DataType> = e.state_fields().ok()?.iter().map(|f| f.data_type().clone()).collect();
        let args = e.expressions();
        // COUNT(*): no argument, or a constant one that is not NULL
        let counts_rows = fun == Fun::Count && (args.is_empty() || args.len() == 1 && through(&args[0]).is_some_and(|a| a.downcast_ref::<Literal>().is_some_and(|l| !l.value().is_null())));
        if counts_rows {
            (state == [DataType::Int64]).then_some(())?;
            aggs.push(Agg { fun: Fun::CountRows, col: None, dt: None, state, add: 0 });
            continue;
        }
        let [arg] = &args[..] else { return None };
        let arg = through(arg)?;
        let (arg, add) = plus_constant(&arg);
        if add != 0 && !matches!(fun, Fun::Sum | Fun::Avg) {
            return None;
        }
        let (c, cast) = column_of(&arg)?;
        let fc = scan.table.cols[scan.proj[c]];
        if fc & super::table::LEN != 0 {
            return None;
        }
        let dt = file.schema.field(fc).data_type().clone();
        if file.kinds[fc] != Kind::Int || dt == DataType::Boolean {
            return None;
        }
        // a decimal's stored whole numbers are its values only in its own scale: no casts
        let dec = super::file::decimal(&dt);
        if dec.is_some() && (cast.is_some() || add != 0) {
            return None;
        }
        // a state that is a decimal of the column's scale, as this adds up
        let same_scale = |t: &DataType| matches!((t, dec), (DataType::Decimal128(_, s) | DataType::Decimal256(_, s), Some((_, d))) if *s == d);
        // the states this computes, as DataFusion lays them out for these functions
        let signed = !matches!(dt, DataType::UInt8 | DataType::UInt16 | DataType::UInt32 | DataType::UInt64);
        let ok = match fun {
            Fun::Count => state == [DataType::Int64],
            Fun::Sum if dec.is_some() => state.len() == 1 && same_scale(&state[0]),
            Fun::Avg if dec.is_some() => state.len() == 2 && state[0] == DataType::UInt64 && same_scale(&state[1]),
            Fun::Sum => matches!(&state[..], [DataType::Int64] if signed) || matches!(&state[..], [DataType::UInt64] if !signed) || state == [DataType::Float64],
            Fun::Min | Fun::Max => state.len() == 1 && (cast.is_none() && state[0] == dt || cast.as_ref().is_some_and(|t| *t == state[0] && matches!(t, DataType::Int64 | DataType::Float64))),
            Fun::Avg => state == [DataType::UInt64, DataType::Float64],
            Fun::CountRows => false,
        };
        if !ok || cast.as_ref().is_some_and(|t| !matches!(t, DataType::Int64 | DataType::UInt64 | DataType::Float64)) {
            return None;
        }
        if add != 0 && (!signed || cast.as_ref().is_some_and(|t| !matches!(t, DataType::Int64 | DataType::Float64))) {
            return None;
        }
        aggs.push(Agg { fun, col: Some(fc), dt: Some(dt), state, add });
    }
    Some(Arc::new(SpbAggExec::new(scan, aggs, a.schema())))
}

/// `x + c`, `c + x` or `x - c` with an integer constant c: (x, c or -c); else (e, 0).
fn plus_constant(e: &Arc<dyn PhysicalExpr>) -> (Arc<dyn PhysicalExpr>, i128) {
    use datafusion::logical_expr::Operator;
    use datafusion::physical_expr::expressions::BinaryExpr;
    let int = |e: &Arc<dyn PhysicalExpr>| -> Option<i128> {
        match e.downcast_ref::<Literal>()?.value() {
            ScalarValue::Int8(Some(v)) => Some(*v as i128),
            ScalarValue::Int16(Some(v)) => Some(*v as i128),
            ScalarValue::Int32(Some(v)) => Some(*v as i128),
            ScalarValue::Int64(Some(v)) => Some(*v as i128),
            ScalarValue::UInt8(Some(v)) => Some(*v as i128),
            ScalarValue::UInt16(Some(v)) => Some(*v as i128),
            ScalarValue::UInt32(Some(v)) => Some(*v as i128),
            _ => None,
        }
    };
    // under a cast to Int64 or Float64 (AVG's argument): the cast moves onto x
    if let Some(c) = e.downcast_ref::<CastExpr>()
        && matches!(c.cast_type(), DataType::Int64 | DataType::Float64)
    {
        let (x, k) = plus_constant(c.expr());
        if k != 0 {
            return (Arc::new(CastExpr::new(x, c.cast_type().clone(), None)), k);
        }
    }
    if let Some(b) = e.downcast_ref::<BinaryExpr>() {
        match b.op() {
            Operator::Plus => {
                if let Some(c) = int(b.right()) {
                    return (b.left().clone(), c);
                }
                if let Some(c) = int(b.left()) {
                    return (b.right().clone(), c);
                }
            }
            Operator::Minus => {
                if let Some(c) = int(b.right()) {
                    return (b.left().clone(), -c);
                }
            }
            _ => {}
        }
    }
    (e.clone(), 0)
}

/// The scan column an argument reads, and the type it is cast to if it is.
/// Casts inside casts count as the outermost one when every inner one is to Int64 (a widening
/// of an integer column, as `CAST(CAST(x AS Int64) AS Float64)`).
fn column_of(e: &Arc<dyn PhysicalExpr>) -> Option<(usize, Option<DataType>)> {
    if let Some(c) = e.downcast_ref::<Column>() {
        return Some((c.index(), None));
    }
    let c = e.downcast_ref::<CastExpr>()?;
    let mut inner = c.expr();
    while let Some(i) = inner.downcast_ref::<CastExpr>() {
        if *i.cast_type() != DataType::Int64 {
            return None;
        }
        inner = i.expr();
    }
    let col = inner.downcast_ref::<Column>()?;
    Some((col.index(), Some(c.cast_type().clone())))
}

#[derive(Debug)]
pub struct SpbAggExec {
    scan: Arc<SpbScanPieces>,
    aggs: Arc<Vec<Agg>>,
    schema: SchemaRef,
    cache: Arc<PlanProperties>,
}

/// What a partition needs of the scan.
#[derive(Debug)]
struct SpbScanPieces {
    files: Arc<Vec<Arc<super::file::PartFile>>>,
    parts: Vec<Vec<(usize, usize)>>,
    preds: Arc<Vec<super::table::Pred>>,
    shares: super::share::Shares,
}

impl SpbAggExec {
    fn new(scan: &SpbScanExec, aggs: Vec<Agg>, schema: SchemaRef) -> SpbAggExec {
        let pieces = SpbScanPieces { files: scan.table.files.clone(), parts: scan.parts.clone(), preds: scan.preds.clone(), shares: Default::default() };
        let cache = Arc::new(PlanProperties::new(EquivalenceProperties::new(schema.clone()), Partitioning::UnknownPartitioning(pieces.parts.len()), EmissionType::Final, Boundedness::Bounded));
        SpbAggExec { scan: Arc::new(pieces), aggs: Arc::new(aggs), schema, cache }
    }
}

impl DisplayAs for SpbAggExec {
    fn fmt_as(&self, _t: DisplayFormatType, f: &mut std::fmt::Formatter) -> std::fmt::Result {
        let blocks: usize = self.scan.parts.iter().map(|p| p.len()).sum();
        let funs: Vec<String> = self.aggs.iter().map(|a| format!("{:?}", a.fun)).collect();
        write!(f, "SpbAggExec: blocks={blocks}, filters={}, aggregates=[{}]", self.scan.preds.len(), funs.join(", "))
    }
}

/// One aggregate's running values over a partition.
#[derive(Clone, Default)]
struct Acc {
    n: u64,
    sum: i128,
    lo: Option<i64>,
    hi: Option<i64>,
}

fn run(p: &SpbScanPieces, mut take: super::share::Take, aggs: &[Agg]) -> Result<Vec<Acc>, String> {
    let mut accs = vec![Acc::default(); aggs.len()];
    let (mut buf, mut fbuf) = (Vec::new(), Vec::new());
    // Columns whose data is read (asked for ahead, a stretch of a part at a time): the filter's,
    // and the aggregates' unless their entries answer them (no filter: counts, MIN and MAX).
    let filtered = !p.preds.is_empty();
    let mut pcols: Vec<usize> = p
        .preds
        .iter()
        .map(|pr| match pr {
            super::table::Pred::Int { col, .. } | super::table::Pred::Float { col, .. } | super::table::Pred::IntIn { col, .. } | super::table::Pred::IntRange { col, .. } => *col,
        })
        .chain(aggs.iter().filter(|a| matches!(a.fun, Fun::Sum | Fun::Avg) || (filtered && matches!(a.fun, Fun::Min | Fun::Max))).filter_map(|a| a.col))
        .collect();
    pcols.sort_unstable();
    pcols.dedup();
    let mut ahead = super::table::Ahead::new(super::table::prefetch_window());
    // COUNT(*) under one integer comparison: counted from the encoding (no mask)
    let count_only = fast_sums() && aggs.iter().all(|a| a.fun == Fun::CountRows);
    let one = match &p.preds[..] {
        [super::table::Pred::Int { col, op, v, unsigned: false }] if count_only && matches!(op, datafusion::logical_expr::Operator::Eq | datafusion::logical_expr::Operator::NotEq | datafusion::logical_expr::Operator::Lt | datafusion::logical_expr::Operator::LtEq | datafusion::logical_expr::Operator::Gt | datafusion::logical_expr::Operator::GtEq) => Some((*col, *op, *v)),
        _ => None,
    };
    let mut from: Option<Arc<Vec<(usize, usize)>>> = None;
    while let Some((units, i)) = take.next() {
        let (fi, b) = units[i];
        let f = &p.files[fi];
        // blocks taken over from another partition: read ahead from there
        if from.as_ref().is_none_or(|x| !Arc::ptr_eq(x, &units)) {
            ahead = super::table::Ahead::new(super::table::prefetch_window());
            from = Some(units.clone());
        }
        if !pcols.is_empty() && super::table::prefetch_window() > 0 {
            ahead.at(i, &units, &p.files, &pcols, usize::MAX);
        }
        let rows = f.block_rows[b] as usize;
        if let Some((col, op, v)) = one
            && f.entry(b, col).nulls == 0
        {
            use datafusion::logical_expr::Operator as O;
            let n = match op {
                O::Eq => f.int_count(b, col, |x| x == v)?,
                O::NotEq => f.int_count(b, col, |x| x != v)?,
                O::Lt => f.int_count(b, col, |x| x < v)?,
                O::LtEq => f.int_count(b, col, |x| x <= v)?,
                O::Gt => f.int_count(b, col, |x| x > v)?,
                O::GtEq => f.int_count(b, col, |x| x >= v)?,
                _ => return Err(format!("SpbAggExec: operator {op}")),
            };
            accs.iter_mut().for_each(|a| a.n += n as u64);
            continue;
        }
        let mask = if p.preds.is_empty() { None } else { block_mask(f, b, &p.preds, &mut fbuf)? };
        let passing = mask.as_ref().map_or(rows, |m| m.count_set_bits());
        if passing == 0 {
            continue;
        }
        // decoded once per block and column, for the aggregates that need it
        let mut decoded: Option<(usize, Option<BooleanBuffer>)> = None;
        for (a, acc) in aggs.iter().zip(accs.iter_mut()) {
            let Some(col) = a.col else {
                acc.n += passing as u64;
                continue;
            };
            let e = *f.entry(b, col);
            let unsigned = a.dt == Some(DataType::UInt64);
            if mask.is_none() {
                // every row passes: counts, bounds and one-value sums from the entry
                acc.n += (rows - e.nulls as usize) as u64;
                acc.sum += a.add * (rows - e.nulls as usize) as i128;
                if e.has_stats() {
                    let pick = |x: Option<i64>, y: i64, less: bool| Some(x.map_or(y, |x| if (if unsigned { (y as u64) < (x as u64) } else { y < x }) == less { y } else { x }));
                    acc.lo = pick(acc.lo, e.min, true);
                    acc.hi = pick(acc.hi, e.max, false);
                }
                let need_sum = matches!(a.fun, Fun::Sum | Fun::Avg);
                if !need_sum || !e.has_stats() {
                    continue;
                }
                if e.min == e.max {
                    let v = if unsigned { e.min as u64 as i128 } else { e.min as i128 };
                    acc.sum += v * (rows - e.nulls as usize) as i128;
                    continue;
                }
                // from the encoding, no buffer (signed: the i64 values are the values)
                if !unsigned && fast_sums() {
                    acc.sum += f.int_sum(b, col)?;
                    continue;
                }
            } else if a.fun == Fun::Count && e.nulls == 0 {
                acc.n += passing as u64;
                continue;
            }
            if decoded.as_ref().is_none_or(|d| d.0 != col) {
                let nulls = f.ints(b, col, &mut buf)?;
                decoded = Some((col, nulls.map(|n| n.inner().clone())));
            }
            let valid = decoded.as_ref().unwrap().1.as_ref();
            let keep: Option<BooleanBuffer> = match (&mask, valid) {
                (Some(m), Some(v)) => Some(m & v),
                (Some(m), None) => Some(m.clone()),
                (None, Some(v)) => Some(v.clone()),
                (None, None) => None,
            };
            let vals = &buf[..rows];
            let mut sum = 0i128;
            let (mut lo, mut hi) = (acc.lo, acc.hi);
            let mut n = 0u64;
            let mut take = |x: i64| {
                let w = if unsigned { x as u64 as i128 } else { x as i128 };
                sum += w;
                n += 1;
                if mask.is_some() {
                    let less = |a: i64, b: i64| if unsigned { (a as u64) < (b as u64) } else { a < b };
                    lo = Some(lo.map_or(x, |l| if less(x, l) { x } else { l }));
                    hi = Some(hi.map_or(x, |h| if less(h, x) { x } else { h }));
                }
            };
            match &keep {
                None => vals.iter().for_each(|&x| take(x)),
                Some(k) => k.set_indices().for_each(|i| take(vals[i])),
            }
            if mask.is_some() {
                acc.n += n;
                acc.lo = lo;
                acc.hi = hi;
                acc.sum += a.add * n as i128;
            }
            acc.sum += sum;
        }
    }
    Ok(accs)
}

/// A decimal column's sum in the type `t` (Decimal128 or Decimal256); NULL without rows.
fn decimal_sum(acc: &Acc, t: &DataType) -> ScalarValue {
    let sum = (acc.n > 0).then_some(acc.sum);
    match t {
        DataType::Decimal256(p, s) => ScalarValue::Decimal256(sum.map(datafusion::arrow::datatypes::i256::from_i128), *p, *s),
        DataType::Decimal128(p, s) => ScalarValue::Decimal128(sum, *p, *s),
        _ => unreachable!("checked when planned"),
    }
}

/// The partial states of `aggs` from their running values, as one row.
fn states(aggs: &[Agg], accs: &[Acc], schema: &SchemaRef) -> Result<RecordBatch, DataFusionError> {
    let mut cols: Vec<ArrayRef> = Vec::new();
    for (a, acc) in aggs.iter().zip(accs) {
        let some = acc.n > 0;
        let unsigned = a.dt == Some(DataType::UInt64);
        let vals: Vec<ScalarValue> = match a.fun {
            Fun::CountRows | Fun::Count => vec![ScalarValue::Int64(Some(acc.n as i64))],
            Fun::Sum => vec![match &a.state[0] {
                // wrapping, as DataFusion's own integer sums
                DataType::Int64 => ScalarValue::Int64(some.then_some(acc.sum as i64)),
                DataType::UInt64 => ScalarValue::UInt64(some.then_some(acc.sum as u64)),
                t if super::file::decimal(t).is_some() => decimal_sum(acc, t),
                _ => ScalarValue::Float64(some.then_some(acc.sum as f64)),
            }],
            Fun::Avg if super::file::decimal(&a.state[1]).is_some() => vec![ScalarValue::UInt64(Some(acc.n)), decimal_sum(acc, &a.state[1])],
            Fun::Avg => vec![ScalarValue::UInt64(Some(acc.n)), ScalarValue::Float64(some.then_some(acc.sum as f64))],
            Fun::Min | Fun::Max => {
                let x = if a.fun == Fun::Min { acc.lo } else { acc.hi };
                let dt = a.dt.as_ref().unwrap();
                let v = match x {
                    Some(x) => super::table::scalar_of(x, dt).ok_or_else(|| DataFusionError::Internal(format!("SpbAggExec: type {dt}")))?,
                    None => ScalarValue::try_from(dt)?,
                };
                let _ = unsigned;
                vec![if v.data_type() == a.state[0] { v } else { v.cast_to(&a.state[0])? }]
            }
        };
        for v in vals {
            cols.push(v.to_array()?);
        }
    }
    Ok(RecordBatch::try_new(schema.clone(), cols)?)
}

impl ExecutionPlan for SpbAggExec {
    fn name(&self) -> &'static str {
        "SpbAggExec"
    }
    fn properties(&self) -> &Arc<PlanProperties> {
        &self.cache
    }
    fn children(&self) -> Vec<&Arc<dyn ExecutionPlan>> {
        vec![]
    }
    fn apply_expressions(&self, _f: &mut dyn FnMut(&Arc<dyn PhysicalExpr>) -> DFResult<TreeNodeRecursion>) -> DFResult<TreeNodeRecursion> {
        Ok(TreeNodeRecursion::Continue)
    }
    fn with_new_children(self: Arc<Self>, _children: Vec<Arc<dyn ExecutionPlan>>) -> DFResult<Arc<dyn ExecutionPlan>> {
        Ok(self)
    }
    fn execute(&self, partition: usize, _ctx: Arc<TaskContext>) -> DFResult<SendableRecordBatchStream> {
        let (scan, aggs, schema) = (self.scan.clone(), self.aggs.clone(), self.schema.clone());
        if partition >= scan.parts.len() {
            return Err(DataFusionError::Internal(format!("SpbAggExec: no partition {partition}")));
        }
        ANSWERED.fetch_add((partition == 0) as u64, std::sync::atomic::Ordering::Relaxed);
        let s = schema.clone();
        let take = scan.shares.start(&scan.parts, partition);
        let fut = async move {
            let accs = tokio::task::spawn_blocking(move || run(&scan, take, &aggs).map(|a| (a, aggs)))
                .await
                .map_err(|e| DataFusionError::Execution(e.to_string()))?
                .map_err(DataFusionError::Execution)?;
            states(&accs.1, &accs.0, &s)
        };
        Ok(Box::pin(RecordBatchStreamAdapter::new(schema, futures::stream::once(fut))))
    }
    fn partition_statistics(&self, _partition: Option<usize>) -> DFResult<Arc<Statistics>> {
        Ok(Arc::new(Statistics::new_unknown(&self.schema)))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use datafusion::arrow::array::*;
    use datafusion::arrow::datatypes::{Field, Schema};
    use datafusion::prelude::{SessionConfig, SessionContext};
    use std::path::Path;

    fn write(dir: &Path, name: &str, start: i64, n: i64) {
        let schema = Arc::new(Schema::new(vec![
            Field::new("k", DataType::Int64, false),
            Field::new("g", DataType::Int16, true),
            Field::new("u", DataType::UInt64, false),
            Field::new("c", DataType::Int32, false),
            Field::new("d", DataType::Date32, false),
        ]));
        let mut w = super::super::file::Writer::create(&dir.join(name), schema.clone()).unwrap();
        let r = start..start + n;
        let b = RecordBatch::try_new(
            schema,
            vec![
                Arc::new(Int64Array::from_iter_values(r.clone().map(|i| i * 1_000_003 - 7_000_000_000))),
                Arc::new(Int16Array::from_iter(r.clone().map(|i| (i % 11 != 0).then_some((i % 500) as i16 - 250)))),
                Arc::new(UInt64Array::from_iter_values(r.clone().map(|i| u64::MAX - (i as u64 % 1000) * 3))),
                // one value per 65,536-row block, then another: blocks of one value
                Arc::new(Int32Array::from_iter_values(r.clone().map(|i| if i < 131_072 { 0 } else { (i % 3) as i32 }))),
                Arc::new(Date32Array::from_iter_values(r.map(|i| 19_000 + (i / 50_000) as i32))),
            ],
        )
        .unwrap();
        w.write(&b).unwrap();
        w.finish().unwrap();
    }

    async fn rows(ctx: &SessionContext, sql: &str) -> Vec<String> {
        let b = ctx.sql(sql).await.unwrap().collect().await.unwrap();
        let mut out = Vec::new();
        for b in &b {
            let f: Vec<_> = b.columns().iter().map(|c| datafusion::arrow::util::display::ArrayFormatter::try_new(c.as_ref(), &Default::default()).unwrap()).collect();
            for i in 0..b.num_rows() {
                out.push(f.iter().map(|x| x.value(i).to_string()).collect::<Vec<_>>().join("|"));
            }
        }
        out
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn aggregates_from_blocks_equal_datafusion_s() {
        let dir = std::env::temp_dir().join(format!("spb_agg_{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&dir);
        std::fs::create_dir_all(&dir).unwrap();
        write(&dir, "p0.spb", 0, 200_000);
        write(&dir, "p1.spb", 200_000, 100_001);
        let t = super::super::table::SpbTable::open_dir(&dir).unwrap();
        let all: Vec<RecordBatch> = t.files.iter().flat_map(|f| (0..f.blocks()).map(|b| f.read_batch(b, &[0, 1, 2, 3, 4], &t.schema).unwrap()).collect::<Vec<_>>()).collect();
        let mem = datafusion::datasource::MemTable::try_new(t.schema.clone(), vec![all]).unwrap();
        let state = datafusion::execution::SessionStateBuilder::new().with_config(SessionConfig::new().with_target_partitions(4)).with_default_features().with_physical_optimizer_rule(Arc::new(SpbAggregate)).build();
        let ours = SessionContext::new_with_state(state);
        let theirs = SessionContext::new();
        ours.register_table("t", Arc::new(t)).unwrap();
        theirs.register_table("t", Arc::new(mem)).unwrap();
        for (sql, here) in [
            ("SELECT COUNT(*), SUM(k), AVG(k), MIN(k), MAX(k) FROM t WHERE k > 0", true),
            ("SELECT SUM(g), COUNT(g), AVG(g), MIN(g), MAX(g), COUNT(*) FROM t", true),
            ("SELECT SUM(c), COUNT(*), AVG(c) FROM t", true),
            ("SELECT COUNT(*) FROM t WHERE c <> 0", true),
            // counted from the encoding: one comparison, no NULLs (k FOR, c CONST/small, d runs)
            ("SELECT COUNT(*) FROM t WHERE k >= 5000000000", true),
            ("SELECT COUNT(*) FROM t WHERE c = 2", true),
            ("SELECT COUNT(*) FROM t WHERE d < DATE '2022-01-20'", true),
            ("SELECT COUNT(*) AS a, COUNT(*) AS b FROM t WHERE d <> DATE '2022-01-20'", true),
            ("SELECT COUNT(*) FROM t WHERE g > 3", true),
            ("SELECT SUM(c), MIN(u), MAX(u), SUM(u) FROM t WHERE c = 2", true),
            ("SELECT MIN(d), MAX(d), COUNT(*) FROM t WHERE d BETWEEN DATE '2022-01-15' AND DATE '2022-02-01'", true),
            ("SELECT COUNT(*), SUM(g) FROM t WHERE g IN (1, -250, 249) AND k < 100000000000", true),
            ("SELECT COUNT(*), SUM(k) FROM t WHERE g IS NULL", false),
            ("SELECT COUNT(*), SUM(k) FROM t WHERE k = 12345", true),
            ("SELECT MIN(k) FROM t WHERE c > 5", true),
            ("SELECT COUNT(DISTINCT c) FROM t", false),
            // a constant added: SUM(x) + c * COUNT(x)
            ("SELECT SUM(k + 1) FROM t", true),
            ("SELECT SUM(k + 1), SUM(g + 3), AVG(g - 2), SUM(5 + c), COUNT(*), SUM(g) FROM t", true),
            ("SELECT SUM(g + 1), AVG(g - 10), SUM(c + 7), SUM(k - 10) FROM t WHERE c = 1", true),
            ("SELECT SUM(g * 2) FROM t", false), // (answered by `groups`),
        ] {
            if std::env::var("SPB_AGG_PLANS").is_ok() {
                let p = ours.sql(sql).await.unwrap().create_physical_plan().await.unwrap();
                eprintln!("{sql}\n{}", datafusion::physical_plan::displayable(p.as_ref()).indent(true));
            }
            assert_eq!(rows(&ours, sql).await, rows(&theirs, sql).await, "{sql}");
            // from the plan, not the process-wide ANSWERED count (other tests' scans add to it)
            let p = ours.sql(sql).await.unwrap().create_physical_plan().await.unwrap();
            let text = datafusion::physical_plan::displayable(p.as_ref()).indent(false).to_string();
            assert_eq!(text.contains("SpbAggExec"), here, "answered from blocks: {sql}\n{text}");
        }
        let _ = std::fs::remove_dir_all(&dir);
    }
}

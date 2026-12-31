// Totals with few groups straight from SPB blocks (decimal sums, docs/PLAN_MIGRATION.md).
//
// A rule over the physical plan, beside `agg` (which answers totals of plain columns without
// GROUP BY): a partial AggregateExec over an SpbScanExec, projections between them included,
// becomes an SpbGroupExec when
//   - the keys are integer-like columns (codes of texts too) and their blocks' entries leave at most
//     MOST_GROUPS possible groups, with ROWS_PER_GROUP rows for each. A group is then a place in an
//     array: the sum over the keys of (value - smallest) * stride. Nothing is hashed or compared;
//   - the aggregates are COUNT, SUM, AVG of integer and decimal expressions `calc` can work out,
//     and MIN and MAX of such columns; no DISTINCT, FILTER or ORDER BY.
// Per block: its rows' places, each argument in 64 bits where the entries prove that nothing
// overflows (else DataFusion's own expression, on the rows that pass the filters), sums in 64 bits,
// moved to 128 before they could overflow. DataFusion's final aggregate merges the
// partitions' states as before. Gives the plan back unchanged for anything else.

use super::calc::{Bounds, Calc, STEP, Vals};
use super::file::{Kind, PartFile};
use super::table::{block_mask, SpbScanExec, SpbTable};
use datafusion::arrow::array::{Array, ArrayRef, AsArray, BooleanArray, RecordBatch, RecordBatchOptions};
use datafusion::arrow::buffer::NullBuffer;
use datafusion::arrow::compute::{cast, filter_record_batch};
use datafusion::arrow::datatypes::{DataType, Decimal128Type, Int64Type, Schema, SchemaRef, UInt64Type, i256};
use datafusion::common::tree_node::{Transformed, TreeNode, TreeNodeRecursion};
use datafusion::common::{Result as DFResult, ScalarValue, Statistics};
use datafusion::error::DataFusionError;
use datafusion::execution::{SendableRecordBatchStream, TaskContext};
use datafusion::physical_expr::expressions::{CastExpr, Column, Literal};
use datafusion::physical_expr::{EquivalenceProperties, PhysicalExpr};
use datafusion::physical_plan::aggregates::{AggregateExec, AggregateMode};
use datafusion::physical_plan::execution_plan::{Boundedness, EmissionType};
use datafusion::physical_plan::projection::ProjectionExec;
use datafusion::physical_plan::stream::RecordBatchStreamAdapter;
use datafusion::physical_plan::{DisplayAs, DisplayFormatType, ExecutionPlan, Partitioning, PlanProperties};
use std::sync::Arc;

const MOST_GROUPS: usize = 65_536;
const ROWS_PER_GROUP: usize = 16;
/// Up to this many places every place has four counters, taken in turn: with few groups the same one
/// is added to again before the last addition is done, and each would wait for the one before.
const LANED: usize = 256;

/// SPEEDYDB_FEW_GROUPS=off: such queries run as before, for comparisons.
fn enabled() -> bool {
    static ON: std::sync::OnceLock<bool> = std::sync::OnceLock::new();
    *ON.get_or_init(|| crate::sql::switched_on("SPEEDYDB_FEW_GROUPS"))
}

#[derive(Clone, Copy, Debug, PartialEq)]
enum Fun {
    Rows,
    Count,
    Sum,
    Avg,
    Min,
    Max,
}

/// A group key: a column and the values it may have.
#[derive(Debug)]
struct Key {
    /// place in `Shape::cols`
    c: usize,
    dt: DataType,
    lo: i64,
    /// its values, and one more for NULL where it has any
    size: usize,
    null: bool,
    stride: usize,
}

/// An argument, worked out once for all the aggregates of it.
#[derive(Debug)]
struct Arg {
    step: usize,
    /// over `Shape::cols`, for blocks where 64 bits are not proven
    expr: Arc<dyn PhysicalExpr>,
    /// the columns it depends on: NULL where one of them is
    deps: Vec<usize>,
    sum: bool,
    ends: bool,
}

#[derive(Debug)]
struct Out {
    fun: Fun,
    arg: usize,
    dt: DataType,
    state: Vec<DataType>,
}

#[derive(Debug)]
struct Shape {
    calc: Calc,
    /// the columns read, as file columns, and their schema
    cols: Vec<usize>,
    schema: SchemaRef,
    keys: Vec<Key>,
    args: Vec<Arg>,
    outs: Vec<Out>,
    /// possible groups
    places: usize,
}

/// Smallest and largest value and whether there are NULLs, over the entries of `units`; None when a
/// column holds no value at all.
fn extent<'a>(units: impl Iterator<Item = (&'a PartFile, usize)>, col: usize) -> Option<(i64, i64, bool)> {
    let (mut lo, mut hi, mut null) = (i64::MAX, i64::MIN, false);
    for (f, b) in units {
        let e = f.entry(b, col);
        null |= e.nulls > 0;
        if e.has_stats() {
            (lo, hi) = (lo.min(e.min), hi.max(e.max));
        }
    }
    (lo <= hi).then_some((lo, hi, null))
}

/// The places keys with these extents need; None: too many for `rows` rows.
fn places(ext: &[(i64, i64, bool)], rows: usize) -> Option<usize> {
    let mut n = 1usize;
    for &(lo, hi, null) in ext {
        let size = usize::try_from(hi as i128 - lo as i128 + 1 + null as i128).ok()?;
        n = n.checked_mul(size).filter(|&n| n <= MOST_GROUPS)?;
    }
    (ext.is_empty() || n.saturating_mul(ROWS_PER_GROUP) <= rows).then_some(n)
}

/// Whether grouping `t` by its columns `keys` is likely answered here (asked before a plan
/// is made, by the GROUP BY code that would otherwise take the query).
pub fn few(t: &SpbTable, keys: &[&str]) -> bool {
    if !enabled() {
        return false;
    }
    let rows = t.files.iter().flat_map(|f| &f.block_rows).map(|&r| r as usize).sum();
    let ext: Option<Vec<_>> = keys
        .iter()
        .map(|k| {
            let c = t.cols[t.schema.index_of(k).ok()?];
            if c & super::table::LEN != 0 || t.files.iter().any(|f| f.kinds.get(c) != Some(&Kind::Int)) || *t.files.first()?.schema.field(c).data_type() == DataType::UInt64 {
                return None;
            }
            extent(t.files.iter().flat_map(|f| (0..f.blocks()).map(move |b| (f.as_ref(), b))), c)
        })
        .collect();
    ext.is_some_and(|e| places(&e, rows).is_some())
}

/// `e` with its columns replaced by what projection `below` puts there.
fn through(e: &Arc<dyn PhysicalExpr>, below: &ProjectionExec) -> Option<Arc<dyn PhysicalExpr>> {
    let mut ok = true;
    let out = e.clone().transform_down(|x| {
        Ok(match x.downcast_ref::<Column>() {
            Some(c) => match below.expr().get(c.index()) {
                Some(y) => Transformed::new(y.expr.clone(), true, TreeNodeRecursion::Jump),
                None => {
                    ok = false;
                    Transformed::no(x)
                }
            },
            None => Transformed::no(x),
        })
    });
    out.ok().filter(|_| ok).map(|t| t.data)
}

pub(super) fn answer(p: &Arc<dyn ExecutionPlan>) -> Option<Arc<dyn ExecutionPlan>> {
    if !enabled() {
        return None;
    }
    let a = p.downcast_ref::<AggregateExec>()?;
    if *a.mode() != AggregateMode::Partial || !a.group_expr().is_single() || a.limit_options().is_some() || a.properties().output_ordering().is_some() || a.filter_expr().iter().any(|f| f.is_some()) {
        return None;
    }
    let mut input = a.input();
    let mut below: Vec<&ProjectionExec> = Vec::new();
    let scan = loop {
        if let Some(s) = input.downcast_ref::<SpbScanExec>() {
            break s;
        } else if input.name() == "CoalesceBatchesExec" || input.downcast_ref::<datafusion::physical_plan::repartition::RepartitionExec>().is_some_and(|r| matches!(r.partitioning(), Partitioning::RoundRobinBatch(_))) {
            input = input.children()[0];
        } else {
            let pr = input.downcast_ref::<ProjectionExec>()?;
            below.push(pr);
            input = pr.input();
        }
    };
    if !scan.whole() || scan.rest.is_some() {
        return None;
    }
    let at_scan = |e: &Arc<dyn PhysicalExpr>| below.iter().try_fold(e.clone(), |e, p| through(&e, p));
    let s = scan.schema();
    let units = || scan.parts.iter().flatten().map(|&(f, b)| (scan.table.files[f].as_ref(), b));
    let rows: usize = units().map(|(f, b)| f.block_rows[b] as usize).sum();
    let mut calc = Calc::default();

    let mut keys = Vec::new();
    let mut ext = Vec::new();
    for (i, (e, _)) in a.group_expr().expr().iter().enumerate() {
        let e = at_scan(e)?;
        let c = e.downcast_ref::<Column>()?.index();
        let dt = s.field(c).data_type().clone();
        let fc = scan.table.cols[scan.proj[c]];
        // (also: a type `scalar_of` can give back)
        if dt == DataType::UInt64 || fc & super::table::LEN != 0 || scan.table.files.iter().any(|f| f.kinds.get(fc) != Some(&Kind::Int)) || super::table::scalar_of(0, &dt)?.data_type() != *a.schema().field(i).data_type() {
            return None;
        }
        ext.push(extent(units(), fc)?);
        keys.push(Key { c: calc.col(c), dt, lo: 0, size: 0, null: false, stride: 0 });
    }
    let places = places(&ext, rows)?;
    let mut stride = 1;
    for (k, (lo, hi, null)) in keys.iter_mut().zip(ext) {
        (k.lo, k.size, k.null, k.stride) = (lo, (hi - lo) as usize + 1 + null as usize, null, stride);
        stride *= k.size;
    }

    let (mut args, mut outs): (Vec<Arg>, Vec<Out>) = Default::default();
    for e in a.aggr_expr() {
        if e.is_distinct() || !e.order_bys().is_empty() {
            return None;
        }
        let state: Vec<DataType> = e.state_fields().ok()?.iter().map(|f| f.data_type().clone()).collect();
        let fun = match e.fun().name() {
            "count" => Fun::Count,
            "sum" => Fun::Sum,
            "avg" => Fun::Avg,
            "min" => Fun::Min,
            "max" => Fun::Max,
            _ => return None,
        };
        let given = e.expressions();
        if fun == Fun::Count && state != [DataType::Int64] {
            return None;
        }
        let mut arg = match &given[..] {
            [] if fun == Fun::Count => None,
            [x] => Some(at_scan(x)?).filter(|x| fun != Fun::Count || x.downcast_ref::<Literal>().is_none_or(|l| l.value().is_null())),
            _ => return None,
        };
        let Some(x) = &mut arg else {
            outs.push(Out { fun: Fun::Rows, arg: 0, dt: DataType::Int64, state });
            continue;
        };
        // AVG of integers: DataFusion casts them to doubles and adds those
        if fun == Fun::Avg
            && let Some(c) = x.downcast_ref::<CastExpr>()
            && *c.cast_type() == DataType::Float64
        {
            *x = c.expr().clone();
        }
        let dt = x.data_type(&s).ok()?;
        let step = calc.add(x, &s)?;
        let scale = |t: &DataType| super::file::decimal(t).map(|d| d.1);
        let whole = scale(&dt).is_none();
        let good = match (fun, &state[..]) {
            (Fun::Count, _) => true,
            (Fun::Sum, [t]) if whole => *t == dt && matches!(t, DataType::Int64 | DataType::UInt64),
            (Fun::Sum, [t]) => scale(t) == scale(&dt) && matches!(t, DataType::Decimal128(..) | DataType::Decimal256(..)),
            (Fun::Avg, [DataType::UInt64, t]) if whole => *t == DataType::Float64,
            (Fun::Avg, [DataType::UInt64, t]) => scale(t) == scale(&dt) && matches!(t, DataType::Decimal128(..) | DataType::Decimal256(..)),
            (Fun::Min | Fun::Max, [t]) => *t == dt && !calc.computes(step) && x.downcast_ref::<Column>().is_some(),
            _ => false,
        };
        if !good {
            return None;
        }
        let i = args.iter().position(|a| a.step == step).unwrap_or_else(|| {
            args.push(Arg { step, expr: x.clone(), deps: calc.deps(step), sum: false, ends: false });
            args.len() - 1
        });
        args[i].sum |= matches!(fun, Fun::Sum | Fun::Avg);
        args[i].ends |= matches!(fun, Fun::Min | Fun::Max);
        outs.push(Out { fun, arg: i, dt, state });
    }

    // the columns read, and the expressions over just those
    let cols: Vec<usize> = calc.cols.iter().map(|&c| scan.table.cols[scan.proj[c]]).collect();
    if cols.iter().any(|&c| c & super::table::LEN != 0 || scan.table.files.iter().any(|f| f.kinds.get(c) != Some(&Kind::Int))) {
        return None;
    }
    let schema = Arc::new(s.project(&calc.cols).ok()?);
    for a in &mut args {
        let e = a.expr.clone().transform(|x| {
            Ok(match x.downcast_ref::<Column>() {
                Some(c) => Transformed::yes(Arc::new(Column::new(c.name(), calc.cols.iter().position(|&i| i == c.index()).expect("added above"))) as _),
                None => Transformed::no(x),
            })
        });
        a.expr = e.ok()?.data;
    }
    let shape = Shape { calc, cols, schema, keys, args, outs, places };
    let out = a.schema();
    let cache = Arc::new(PlanProperties::new(EquivalenceProperties::new(out.clone()), Partitioning::UnknownPartitioning(scan.parts.len()), EmissionType::Final, Boundedness::Bounded));
    let from = From { files: scan.table.files.clone(), parts: scan.parts.clone(), preds: scan.preds.clone(), shares: Default::default() };
    Some(Arc::new(SpbGroupExec { from: Arc::new(from), shape: Arc::new(shape), schema: out, cache }))
}

/// What is needed of the scan.
#[derive(Debug)]
struct From {
    files: Arc<Vec<Arc<PartFile>>>,
    parts: Vec<Vec<(usize, usize)>>,
    preds: Arc<Vec<super::table::Pred>>,
    shares: super::share::Shares,
}

#[derive(Debug)]
pub struct SpbGroupExec {
    from: Arc<From>,
    shape: Arc<Shape>,
    schema: SchemaRef,
    cache: Arc<PlanProperties>,
}

/// One argument's running totals, by place.
#[derive(Default)]
struct Acc {
    /// 64-bit sums (`1 << lanes` for each place) and how large they may have grown
    part: Vec<i64>,
    grown: i128,
    sum: Vec<i128>,
    /// sums of values that may be past 64 bits, which can pass 128 (AVG's state has 256); empty
    /// until there is one
    wide: Vec<i256>,
    /// rows where it is NULL
    absent: Vec<i64>,
    lo: Vec<i64>,
    hi: Vec<i64>,
}

impl Acc {
    fn settle(&mut self, lanes: u32) {
        if self.grown > 0 {
            for (s, p) in self.sum.iter_mut().zip(self.part.chunks_exact_mut(1 << lanes)) {
                *s = s.wrapping_add(p.iter().map(|&x| x as i128).sum());
                p.fill(0);
            }
            self.grown = 0;
        }
    }
}

/// Puts `f(i, old)` at row i's place. The mask keeps any place inside the table (its size is a power
/// of two), whatever a damaged file says.
#[inline(always)]
fn each_at(part: &mut [i64], slots: &[u32], lanes: u32, f: impl Fn(usize, i64) -> i64) {
    assert!(part.len().is_power_of_two());
    let (m, l) = (part.len() - 1, (1usize << lanes) - 1);
    for (i, &s) in slots.iter().enumerate() {
        // SAFETY: masked to below the length, a power of two
        let p = unsafe { part.get_unchecked_mut(((s as usize) << lanes | (i & l)) & m) };
        *p = f(i, *p);
    }
}

#[inline(always)]
fn add_at(part: &mut [i64], slots: &[u32], lanes: u32, v: impl Fn(usize) -> i64) {
    each_at(part, slots, lanes, |i, o| o.wrapping_add(v(i)));
}

struct Totals {
    rows: Vec<i64>,
    accs: Vec<Acc>,
}

fn run(p: &From, mut take: super::share::Take, sh: &Shape) -> Result<Totals, String> {
    // one place more, for rows the filters drop
    let trash = sh.places as u32;
    let cap = (sh.places + 1).next_power_of_two();
    let lanes = if cap <= LANED { 2u32 } else { 0 };
    let mut rows_at = vec![0i64; cap << lanes];
    let mut accs: Vec<Acc> = sh
        .args
        .iter()
        .map(|a| Acc {
            part: vec![0; if a.sum { cap << lanes } else { 0 }],
            sum: vec![0; if a.sum { cap } else { 0 }],
            wide: Vec::new(),
            absent: vec![0; cap],
            lo: vec![i64::MAX; if a.ends { cap << lanes } else { 0 }],
            hi: vec![i64::MIN; if a.ends { cap << lanes } else { 0 }],
            grown: 0,
        })
        .collect();
    let mut pcols: Vec<usize> = sh.cols.clone();
    pcols.extend(p.preds.iter().map(|pr| match pr {
        super::table::Pred::Int { col, .. } | super::table::Pred::Float { col, .. } | super::table::Pred::IntIn { col, .. } | super::table::Pred::IntRange { col, .. } => *col,
    }));
    pcols.sort_unstable();
    pcols.dedup();
    let mut ahead = super::table::Ahead::new(super::table::prefetch_window());
    let mut from: Option<Arc<Vec<(usize, usize)>>> = None;
    // kept between blocks
    let mut bufs: Vec<Vec<i64>> = vec![Vec::new(); sh.cols.len()];
    let (mut fbuf, mut regs, mut bounds) = (Vec::new(), Vec::new(), Vec::new());
    let mut slots = [0u32; STEP];
    while let Some((units, i)) = take.next() {
        let (fi, b) = units[i];
        let f = &p.files[fi];
        if from.as_ref().is_none_or(|x| !Arc::ptr_eq(x, &units)) {
            ahead = super::table::Ahead::new(super::table::prefetch_window());
            from = Some(units.clone());
        }
        if !pcols.is_empty() && super::table::prefetch_window() > 0 {
            ahead.at(i, &units, &p.files, &pcols, usize::MAX);
        }
        let rows = f.block_rows[b] as usize;
        let mask = if p.preds.is_empty() { None } else { block_mask(f, b, &p.preds, &mut fbuf)? };
        let passing = mask.as_ref().map_or(rows, |m| m.count_set_bits());
        if passing == 0 {
            continue;
        }
        let mask = mask.filter(|_| passing < rows);

        let lims: Vec<Bounds> = sh
            .cols
            .iter()
            .map(|&c| {
                let e = f.entry(b, c);
                // (only NULLs: one stored value, never looked at)
                if e.has_stats() { Some((e.min, e.max)) } else { (e.nulls as usize == rows).then_some((0, 0)) }
            })
            .collect();
        sh.calc.bounds(&lims, &mut bounds);
        let known = |a: &Arg| bounds[a.step].is_some();
        let all_known = sh.args.iter().all(known);
        // few rows left, or DataFusion's expression to run (never on rows the filters drop: it
        // could fail there): the rows gathered first
        let sel: Option<Vec<usize>> = mask.as_ref().filter(|_| passing * 2 < rows || !all_known).map(|m| m.set_indices().collect());
        let n = if sel.is_some() { passing } else { rows };

        let wanted = sh.calc.wanted(sh.args.iter().filter(|a| known(a) && (a.sum || a.ends)).map(|a| a.step), &bounds);
        let mut nulls: Vec<Option<NullBuffer>> = vec![None; sh.cols.len()];
        for (c, &fc) in sh.cols.iter().enumerate() {
            let e = f.entry(b, fc);
            let varies = lims[c].is_none_or(|l| l.0 != l.1);
            let read = varies && (sh.keys.iter().any(|k| k.c == c) || sh.calc.reads(c, &wanted, &bounds)) || e.nulls > 0;
            if !read {
                continue;
            }
            nulls[c] = match &sel {
                Some(sel) => f.ints_of(b, fc, sel, &mut bufs[c])?,
                None => f.ints(b, fc, &mut bufs[c])?,
            };
        }
        let absent: Vec<Option<NullBuffer>> = sh.args.iter().map(|a| a.deps.iter().fold(None, |x, &c| NullBuffer::union(x.as_ref(), nulls[c].as_ref()))).collect();

        // arguments not proven to fit: as DataFusion works them out
        let mut wide: Vec<Option<(Vec<i128>, Option<NullBuffer>)>> = sh.args.iter().map(|_| None).collect();
        if !all_known {
            let opts = RecordBatchOptions::new().with_row_count(Some(rows));
            let mut batch = if sh.cols.is_empty() { RecordBatch::try_new_with_options(sh.schema.clone(), vec![], &opts).map_err(|e| e.to_string())? } else { f.read_batch(b, &sh.cols, &sh.schema)? };
            if let Some(m) = &mask {
                batch = filter_record_batch(&batch, &BooleanArray::new(m.clone(), None)).map_err(|e| e.to_string())?;
            }
            for (a, w) in sh.args.iter().zip(&mut wide).filter(|(a, _)| !known(a)) {
                let v = a.expr.evaluate(&batch).and_then(|v| v.into_array(n)).map_err(|e| e.to_string())?;
                *w = Some(wide_values(&v)?);
            }
        }

        let single = if sel.is_none() && mask.is_some() { None } else { sh.keys.iter().try_fold(0usize, |s, k| lims[k.c].filter(|l| l.0 == l.1 && f.entry(b, sh.cols[k.c]).nulls == 0).map(|l| s + (l.0 - k.lo) as usize * k.stride)) };
        // (values so large that one block's sum could leave 64 bits: straight into the 128)
        let mut large = vec![false; sh.args.len()];
        for ((a, acc), large) in sh.args.iter().zip(&mut accs).zip(&mut large) {
            if let (true, Some((lo, hi))) = (a.sum, bounds[a.step]) {
                let most = lo.unsigned_abs().max(hi.unsigned_abs()) as i128 * n as i128;
                *large = most > i64::MAX as i128;
                if *large {
                    continue;
                }
                if acc.grown + most > i64::MAX as i128 {
                    acc.settle(lanes);
                }
                acc.grown += most;
            }
        }
        for at in (0..n).step_by(STEP) {
            let m = STEP.min(n - at);
            let slots = &mut slots[..m];
            match single {
                Some(s) => slots.fill(s as u32),
                None => {
                    slots.fill(0);
                    for k in &sh.keys {
                        let (lo, st) = (k.lo, k.stride as u32);
                        match lims[k.c] {
                            Some((l, h)) if l == h => slots.iter_mut().for_each(|s| *s = s.wrapping_add((l.wrapping_sub(lo) as u32).wrapping_mul(st))),
                            _ => slots.iter_mut().zip(&bufs[k.c][at..at + m]).for_each(|(s, &v)| *s = s.wrapping_add((v.wrapping_sub(lo) as u32).wrapping_mul(st))),
                        }
                        // a NULL is stored as some value of the block: that one off, the last place on
                        if let Some(x) = &nulls[k.c] {
                            let one = lims[k.c].filter(|l| l.0 == l.1).map(|l| l.0);
                            for (i, s) in slots.iter_mut().enumerate().filter(|(i, _)| x.is_null(at + i)) {
                                let v = one.unwrap_or_else(|| bufs[k.c][at + i]);
                                *s = s.wrapping_sub((v.wrapping_sub(lo) as u32).wrapping_mul(st)).wrapping_add((k.size as u32 - 1).wrapping_mul(st));
                            }
                        }
                    }
                    if let (Some(k), None) = (&mask, &sel) {
                        slots.iter_mut().enumerate().for_each(|(i, s)| {
                            let on = 0u32.wrapping_sub(k.value(at + i) as u32);
                            *s = *s & on | trash & !on;
                        });
                    }
                }
            }
            let one = single.map(|s| s & (cap - 1));
            match one {
                Some(s) => rows_at[s << lanes] += m as i64,
                None => add_at(&mut rows_at, slots, lanes, |_| 1),
            }
            sh.calc.run(&wanted, &bounds, &bufs, at, m, &mut regs);
            for (k, a) in sh.args.iter().enumerate() {
                let acc = &mut accs[k];
                let off = if let Some((_, x)) = &wide[k] { x.as_ref() } else { absent[k].as_ref() };
                if let Some(x) = off {
                    slots.iter().enumerate().for_each(|(i, &s)| acc.absent[s as usize & (cap - 1)] += x.is_null(at + i) as i64);
                }
                let there = |i: usize| off.is_none_or(|x| x.is_valid(at + i));
                if let Some((v, _)) = &wide[k] {
                    acc.wide.resize(cap, i256::ZERO);
                    for (i, &s) in slots.iter().enumerate().filter(|(i, _)| there(*i)) {
                        let (s, v) = (s as usize & (cap - 1), v[at + i]);
                        if a.sum {
                            acc.wide[s] = acc.wide[s].wrapping_add(i256::from_i128(v));
                        }
                        if a.ends {
                            return Err("SpbGroupExec: a column without statistics".into());
                        }
                    }
                    continue;
                }
                if !a.sum && !a.ends {
                    continue;
                }
                let vals = sh.calc.vals(a.step, &bounds, &bufs, at, m, &regs);
                if a.sum && large[k] {
                    for (i, &s) in slots.iter().enumerate().filter(|(i, _)| there(*i)) {
                        let v = if let Vals::Each(v) = vals { v[i] } else if let Vals::One(v) = vals { v } else { 0 };
                        let s = s as usize & (cap - 1);
                        acc.sum[s] = acc.sum[s].wrapping_add(v as i128);
                    }
                } else if a.sum {
                    match (vals, off, one) {
                        (Vals::One(v), None, Some(s)) => acc.part[s << lanes] = acc.part[s << lanes].wrapping_add(v.wrapping_mul(m as i64)),
                        (Vals::Each(v), None, Some(s)) => acc.part[s << lanes] = v.iter().fold(acc.part[s << lanes], |x, &v| x.wrapping_add(v)),
                        (Vals::One(v), None, None) => add_at(&mut acc.part, slots, lanes, |_| v),
                        (Vals::Each(v), None, None) => {
                            let v = &v[..slots.len()];
                            add_at(&mut acc.part, slots, lanes, |i| v[i])
                        }
                        (Vals::One(v), Some(_), _) => add_at(&mut acc.part, slots, lanes, |i| if there(i) { v } else { 0 }),
                        (Vals::Each(v), Some(_), _) => add_at(&mut acc.part, slots, lanes, |i| if there(i) { v[i] } else { 0 }),
                    }
                }
                if a.ends {
                    match (vals, off, one) {
                        (Vals::One(v), None, Some(s)) => (acc.lo[s << lanes], acc.hi[s << lanes]) = (acc.lo[s << lanes].min(v), acc.hi[s << lanes].max(v)),
                        (Vals::Each(v), None, Some(s)) => {
                            let (l, h) = v.iter().fold((i64::MAX, i64::MIN), |(l, h), &v| (l.min(v), h.max(v)));
                            (acc.lo[s << lanes], acc.hi[s << lanes]) = (acc.lo[s << lanes].min(l), acc.hi[s << lanes].max(h));
                        }
                        (Vals::Each(v), None, None) => {
                            let v = &v[..slots.len()];
                            each_at(&mut acc.lo, slots, lanes, |i, o| o.min(v[i]));
                            each_at(&mut acc.hi, slots, lanes, |i, o| o.max(v[i]));
                        }
                        _ => {
                            let v = |i: usize| match vals {
                                Vals::One(v) => v,
                                Vals::Each(v) => v[i],
                            };
                            each_at(&mut acc.lo, slots, lanes, |i, o| if there(i) { o.min(v(i)) } else { o });
                            each_at(&mut acc.hi, slots, lanes, |i, o| if there(i) { o.max(v(i)) } else { o });
                        }
                    }
                }
            }
        }
    }
    for a in &mut accs {
        a.settle(lanes);
        if lanes > 0 {
            a.lo = a.lo.chunks_exact(1 << lanes).map(|c| *c.iter().min().unwrap()).collect();
            a.hi = a.hi.chunks_exact(1 << lanes).map(|c| *c.iter().max().unwrap()).collect();
        }
    }
    Ok(Totals { rows: rows_at.chunks_exact(1 << lanes).map(|c| c.iter().sum()).collect(), accs })
}

fn wide_values(a: &ArrayRef) -> Result<(Vec<i128>, Option<NullBuffer>), String> {
    let v = match a.data_type() {
        DataType::Decimal128(..) => a.as_primitive::<Decimal128Type>().values().to_vec(),
        DataType::UInt64 => a.as_primitive::<UInt64Type>().values().iter().map(|&x| x as i128).collect(),
        _ => cast(a, &DataType::Int64).map_err(|e| e.to_string())?.as_primitive::<Int64Type>().values().iter().map(|&x| x as i128).collect(),
    };
    Ok((v, a.nulls().cloned()))
}

/// The groups found and their partial states.
fn states(t: &Totals, sh: &Shape, schema: &SchemaRef) -> DFResult<RecordBatch> {
    // without GROUP BY there is one row, whatever was found
    let found: Vec<usize> = (0..sh.places).filter(|&s| t.rows[s] > 0 || sh.keys.is_empty()).collect();
    if found.is_empty() {
        return Ok(RecordBatch::new_empty(schema.clone()));
    }
    let mut cols: Vec<ArrayRef> = Vec::new();
    let mut put = |of: &dyn Fn(usize) -> DFResult<ScalarValue>| -> DFResult<()> {
        let v = found.iter().map(|&s| of(s)).collect::<DFResult<Vec<_>>>()?;
        cols.push(ScalarValue::iter_to_array(v)?);
        Ok(())
    };
    let typed = |x: Option<i64>, dt: &DataType| match x {
        Some(x) => super::table::scalar_of(x, dt).ok_or_else(|| DataFusionError::Internal(format!("SpbGroupExec: type {dt}"))),
        None => ScalarValue::try_from(dt),
    };
    for k in &sh.keys {
        put(&|s| {
            let v = s / k.stride % k.size;
            typed((!k.null || v + 1 < k.size).then(|| k.lo + v as i64), &k.dt)
        })?;
    }
    for o in &sh.outs {
        if o.fun == Fun::Rows {
            put(&|s| Ok(ScalarValue::Int64(Some(t.rows[s]))))?;
            continue;
        }
        let a = &t.accs[o.arg];
        let n = |s: usize| t.rows[s] - a.absent[s];
        let sum = |s: usize, t: &DataType| {
            let v = (n(s) > 0).then(|| i256::from_i128(a.sum[s]).wrapping_add(a.wide.get(s).copied().unwrap_or(i256::ZERO)));
            match t {
                DataType::Decimal128(p, d) => ScalarValue::Decimal128(v.map(|v| v.as_i128()), *p, *d),
                DataType::Decimal256(p, d) => ScalarValue::Decimal256(v, *p, *d),
                // wrapping, as DataFusion's own integer sums
                DataType::Int64 => ScalarValue::Int64(v.map(|v| v.as_i128() as i64)),
                DataType::UInt64 => ScalarValue::UInt64(v.map(|v| v.as_i128() as u64)),
                _ => ScalarValue::Float64(v.map(|v| v.as_i128() as f64)),
            }
        };
        match o.fun {
            Fun::Count => put(&|s| Ok(ScalarValue::Int64(Some(n(s)))))?,
            Fun::Sum => put(&|s| Ok(sum(s, &o.state[0])))?,
            Fun::Avg => {
                // (with GROUP BY, DataFusion's groups without a value have a NULL count: 0 would give NaN)
                put(&|s| Ok(ScalarValue::UInt64((n(s) > 0 || sh.keys.is_empty()).then(|| n(s) as u64))))?;
                put(&|s| Ok(sum(s, &o.state[1])))?;
            }
            Fun::Min => put(&|s| typed((n(s) > 0).then(|| a.lo[s]), &o.dt))?,
            Fun::Max => put(&|s| typed((n(s) > 0).then(|| a.hi[s]), &o.dt))?,
            Fun::Rows => unreachable!("above"),
        }
    }
    Ok(RecordBatch::try_new(schema.clone(), cols)?)
}

impl DisplayAs for SpbGroupExec {
    fn fmt_as(&self, _: DisplayFormatType, f: &mut std::fmt::Formatter) -> std::fmt::Result {
        let funs: Vec<String> = self.shape.outs.iter().map(|o| format!("{:?}", o.fun)).collect();
        let blocks: usize = self.from.parts.iter().map(|p| p.len()).sum();
        write!(f, "SpbGroupExec: blocks={blocks}, filters={}, possible groups={}, aggregates=[{}]", self.from.preds.len(), self.shape.places, funs.join(", "))
    }
}

impl ExecutionPlan for SpbGroupExec {
    fn name(&self) -> &'static str {
        "SpbGroupExec"
    }
    fn properties(&self) -> &Arc<PlanProperties> {
        &self.cache
    }
    fn children(&self) -> Vec<&Arc<dyn ExecutionPlan>> {
        vec![]
    }
    fn apply_expressions(&self, _: &mut dyn FnMut(&Arc<dyn PhysicalExpr>) -> DFResult<TreeNodeRecursion>) -> DFResult<TreeNodeRecursion> {
        Ok(TreeNodeRecursion::Continue)
    }
    fn with_new_children(self: Arc<Self>, _: Vec<Arc<dyn ExecutionPlan>>) -> DFResult<Arc<dyn ExecutionPlan>> {
        Ok(self)
    }
    fn execute(&self, partition: usize, _: Arc<TaskContext>) -> DFResult<SendableRecordBatchStream> {
        let (from, shape, schema) = (self.from.clone(), self.shape.clone(), self.schema.clone());
        if partition >= from.parts.len() {
            return Err(DataFusionError::Internal(format!("SpbGroupExec: no partition {partition}")));
        }
        let take = from.shares.start(&from.parts, partition);
        let s = schema.clone();
        let fut = async move {
            tokio::task::spawn_blocking(move || run(&from, take, &shape).map_err(DataFusionError::Execution).and_then(|t| states(&t, &shape, &s)))
                .await
                .map_err(|e| DataFusionError::Execution(e.to_string()))?
        };
        Ok(Box::pin(RecordBatchStreamAdapter::new(schema, futures::stream::once(fut))))
    }
    fn partition_statistics(&self, _: Option<usize>) -> DFResult<Arc<Statistics>> {
        Ok(Arc::new(Statistics::new_unknown(&self.schema)))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use datafusion::arrow::array::*;
    use datafusion::arrow::datatypes::Field;
    use datafusion::prelude::{SessionConfig, SessionContext};
    use std::path::Path;

    /// Rows with NULLs, negatives, a key constant in some blocks, and in the second file prices so
    /// large that products leave 64 bits.
    fn write(dir: &Path, name: &str, start: i64, n: i64, big: i128) {
        let dec = |v: Vec<Option<i128>>, p, s| Arc::new(Decimal128Array::from(v).with_precision_and_scale(p, s).unwrap()) as ArrayRef;
        let r = || start..start + n;
        let cols: Vec<(&str, ArrayRef)> = vec![
            ("g", Arc::new(Int16Array::from_iter(r().map(|i| (i % 11 != 0).then_some((i * 31 % 50) as i16 - 25))))),
            ("h", Arc::new(Int32Array::from_iter_values(r().map(|i| if i < 131_072 { 3 } else { (i % 3) as i32 })))),
            ("d", Arc::new(Date32Array::from_iter_values(r().map(|i| 19_000 + (i / 5_000) as i32)))),
            ("w", Arc::new(Int64Array::from_iter_values(r().map(|i| i * 1_000_003)))),
            ("p", dec(r().map(|i| Some((i as i128 * 7919 % 10_000_000 - 1_000_000) * big)).collect(), 18, 2)),
            ("q", dec(r().map(|i| (i % 13 != 0).then_some(i as i128 % 11)).collect(), 15, 2)),
            ("t", dec(r().map(|i| Some(i as i128 % 9)).collect(), 6, 4)),
            ("n", Arc::new(Int32Array::from_iter(r().map(|i| (i >= 70_000 && i % 5 != 0).then_some(i as i32 % 1000 - 500))))),
            ("s", Arc::new(StringViewArray::from_iter_values(r().map(|i| format!("v{}", i % 4))))),
        ];
        let schema = Arc::new(Schema::new(cols.iter().map(|(n, a)| Field::new(*n, a.data_type().clone(), true)).collect::<Vec<_>>()));
        let mut w = super::super::file::Writer::create(&dir.join(name), schema.clone()).unwrap();
        w.write(&RecordBatch::try_new(schema, cols.into_iter().map(|c| c.1).collect()).unwrap()).unwrap();
        w.finish().unwrap();
    }

    async fn rows(ctx: &SessionContext, sql: &str) -> Result<Vec<String>, String> {
        let b = ctx.sql(sql).await.map_err(|e| e.to_string())?.collect().await.map_err(|e| e.to_string())?;
        let mut out = Vec::new();
        for b in &b {
            let f: Vec<_> = b.columns().iter().map(|c| datafusion::arrow::util::display::ArrayFormatter::try_new(c.as_ref(), &Default::default()).unwrap()).collect();
            out.extend((0..b.num_rows()).map(|i| f.iter().map(|x| x.value(i).to_string()).collect::<Vec<_>>().join("|")));
        }
        out.sort();
        Ok(out)
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn few_groups_from_blocks_equal_datafusion_s() {
        let dir = std::env::temp_dir().join(format!("spb_groups_{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&dir);
        std::fs::create_dir_all(&dir).unwrap();
        write(&dir, "p0.spb", 0, 200_000, 1);
        write(&dir, "p1.spb", 200_000, 90_001, 50_000_000_000);
        let t = SpbTable::open_dir(&dir).unwrap();
        let every: Vec<usize> = (0..t.schema.fields().len()).collect();
        let all: Vec<RecordBatch> = t.files.iter().flat_map(|f| (0..f.blocks()).map(|b| f.read_batch(b, &every, &t.schema).unwrap()).collect::<Vec<_>>()).collect();
        let mem = datafusion::datasource::MemTable::try_new(t.schema.clone(), vec![all]).unwrap();
        let state = datafusion::execution::SessionStateBuilder::new()
            .with_config(SessionConfig::new().with_target_partitions(4))
            .with_default_features()
            .with_physical_optimizer_rule(Arc::new(super::super::agg::SpbAggregate))
            .build();
        let (ours, theirs) = (SessionContext::new_with_state(state), SessionContext::new());
        assert!(few(&t, &["g", "h"]) && few(&t, &["d"]) && !few(&t, &["w"]) && !few(&t, &["s"]) && !few(&t, &["g", "w"]));
        ours.register_table("t", Arc::new(t)).unwrap();
        theirs.register_table("t", Arc::new(mem)).unwrap();
        let mut bad: Vec<String> = Vec::new();
        for (sql, here) in [
            ("SELECT g, h, COUNT(*), SUM(p), SUM(p * (1 - q)), SUM(p * (1 - q) * (1 + t)), AVG(p), AVG(q), COUNT(q) FROM t GROUP BY g, h", true),
            ("SELECT h, SUM(p * (1 - q)), AVG(p * q) FROM t WHERE w < 150000000000 GROUP BY h", true),
            // a filter the scan does not do exactly; few rows pass; most pass; no block is left
            ("SELECT g, SUM(p * q), COUNT(n), SUM(n), AVG(n), MIN(n), MAX(n) FROM t WHERE w % 2 = 0 OR w > 5 GROUP BY g", false),
            ("SELECT g, SUM(p * q), COUNT(n), SUM(n), AVG(n), MIN(n), MAX(n) FROM t WHERE w < 9000027 GROUP BY g", true),
            ("SELECT g, SUM(p * q), COUNT(n), SUM(n), AVG(n), MIN(n), MAX(n) FROM t WHERE t <> 0.0003 GROUP BY g", true),
            ("SELECT g, SUM(p * q) FROM t WHERE w < 0 GROUP BY g", false),
            ("SELECT d, MIN(p), MAX(p), MIN(d), MAX(g), COUNT(*) FROM t GROUP BY d", true),
            ("SELECT g, SUM(w * 3), SUM(w * w), SUM(n * 2 - 7), SUM(h + 1) FROM t GROUP BY g", true),
            ("SELECT q, t, SUM(p) FROM t GROUP BY q, t", true),
            // no GROUP BY
            ("SELECT SUM(p * (1 - q)), COUNT(*), AVG(q * t), SUM(n * n) FROM t", true),
            ("SELECT SUM(p * (1 - q)), COUNT(*) FROM t WHERE w < 0", true),
            ("SELECT SUM(p * q) FROM t WHERE q > 0.05 AND d >= DATE '2022-01-20'", true),
            // totals past 128 bits: AVG has 256, SUM wraps
            ("SELECT h, AVG(p * p), SUM(p * p) FROM t GROUP BY h", true),
            // over a projection, and into more plan above
            ("SELECT h, SUM(x) AS s FROM (SELECT h, p * q AS x, g FROM t) u GROUP BY h HAVING SUM(x) <> 0 ORDER BY s LIMIT 2", true),
            // the pairs behind a DISTINCT; not of this kind: too many groups, texts, division, FILTER
            ("SELECT w, SUM(p) FROM t GROUP BY w ORDER BY w LIMIT 5", false),
            ("SELECT s, SUM(p * q) FROM t GROUP BY s", false),
            ("SELECT h, SUM(p / 3) FROM t GROUP BY h", false),
            ("SELECT h, COUNT(DISTINCT g) FROM t GROUP BY h", true),
            ("SELECT h, SUM(p) FILTER (WHERE g > 0) FROM t GROUP BY h", false),
            ("SELECT date_trunc('month', d), SUM(p * q) FROM t GROUP BY 1", false),
        ] {
            let p = ours.sql(sql).await.unwrap().create_physical_plan().await.unwrap();
            let text = datafusion::physical_plan::displayable(p.as_ref()).indent(false).to_string();
            if text.contains("SpbGroupExec") != here {
                bad.push(format!("taken: {}: {sql}\n{text}", !here));
            }
            let (a, b) = (rows(&ours, sql).await, rows(&theirs, sql).await);
            if a != b {
                bad.push(format!("{sql}\n{:.900}\n{:.900}", format!("{a:?}"), format!("{b:?}")));
            }
        }
        // an overflow is an error there and here, unless the filter drops the rows
        for (sql, fails) in [("SELECT h, SUM(p * p * p * p) FROM t GROUP BY h", true), ("SELECT h, SUM(p * p * p * p) FROM t WHERE w < 100000000000 GROUP BY h", false)] {
            let (a, b) = (rows(&ours, sql).await, rows(&theirs, sql).await);
            if (a.is_err(), b.is_err()) != (fails, fails) || !fails && a != b {
                bad.push(format!("{sql}\n{:.900}\n{:.900}", format!("{a:?}"), format!("{b:?}")));
            }
        }
        assert!(bad.is_empty(), "{} wrong\n{}", bad.len(), bad.join("\n\n"));
        let _ = std::fs::remove_dir_all(&dir);
    }
}

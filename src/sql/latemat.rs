// Late materialization for top-k queries over file tables (`SELECT <many columns> ... ORDER BY k
// LIMIT n`, ClickBench Q24).
//
// DataFusion reads every projected column for every row that passes the WHERE clause, then sorts
// and keeps n. When the projection is wide (Q24 is `SELECT *` over 105 columns), almost all of
// that decoding is thrown away. Two phases instead:
//
//   1. `SELECT k FROM t WHERE p ORDER BY k LIMIT skip+n` reads only the filter and sort columns
//      and yields the n-th key value v;
//   2. the original query runs with the extra predicate `k <= v` (`>=` for DESC; plus
//      `OR k IS NULL` when NULLs sort first). That predicate is pushed into the scan, which skips
//      chunks by their statistics and filters before decoding the remaining columns.
//
// Exactness: phase 2 keeps every row whose first sort key is at or before the n-th one, a
// superset of the top skip+n rows under the full ORDER BY, so the original ORDER BY/LIMIT over it
// returns exactly the same rows (ties included). Only plain column sort keys are used; anything
// else falls back to the normal plan. `.spdb` tables are left alone (they have their own path).

use datafusion::common::{Column, ScalarValue};
use datafusion::datasource::source_as_provider;
use datafusion::logical_expr::{Expr, LogicalPlan, LogicalPlanBuilder, SortExpr};
use datafusion::logical_expr::logical_plan::{FetchType, SkipType};
use datafusion::prelude::{DataFrame, SessionContext};
use std::collections::HashSet;

/// Largest skip + fetch handled; beyond it the threshold query is no longer cheap.
const MAX_K: usize = 10_000;

/// The parts of a top-k query this rewrite needs.
pub struct TopK {
    /// A projection above the limit (ORDER BY a column that is not selected).
    outer: Option<LogicalPlan>,
    limit: LogicalPlan,
    /// A projection between the limit and the sort (drops an ORDER BY column that is not selected).
    between: Option<LogicalPlan>,
    sort: LogicalPlan,
    /// Plans between the sort and the scan (projection), outermost first.
    middle: Vec<LogicalPlan>,
    /// The scan, or the filter directly above it.
    base: LogicalPlan,
    key: SortExpr,
    /// The first sort key as a column of `base` (an alias in the projection resolved).
    key_base: Expr,
    k: usize,
}

fn columns_of(e: &Expr, out: &mut HashSet<Column>) {
    for c in e.column_refs() {
        out.insert(c.clone());
    }
}

/// Matches `Limit(Sort(Projection?(Filter?(TableScan))))` over a non-`.spdb` table where the
/// query reads more columns than the filter and the first sort key need.
pub fn match_topk(plan: &LogicalPlan) -> Option<TopK> {
    if let LogicalPlan::Projection(p) = plan {
        if matches!(p.input.as_ref(), LogicalPlan::Limit(_)) {
            let mut tk = match_topk(p.input.as_ref())?;
            tk.outer = Some(plan.clone());
            return Some(tk);
        }
        return None;
    }
    let LogicalPlan::Limit(lim) = plan else { return None };
    let skip = match lim.get_skip_type().ok()? {
        SkipType::Literal(s) => s,
        SkipType::UnsupportedExpr => return None,
    };
    let fetch = match lim.get_fetch_type().ok()? {
        FetchType::Literal(Some(f)) => f,
        _ => return None,
    };
    let k = skip.checked_add(fetch)?;
    if k == 0 || k > MAX_K {
        return None;
    }
    let mut sort_plan = lim.input.as_ref();
    let mut between = None;
    if let LogicalPlan::Projection(p) = sort_plan {
        between = Some(sort_plan.clone());
        sort_plan = p.input.as_ref();
    }
    let LogicalPlan::Sort(sort) = sort_plan else { return None };
    let key = sort.expr.first()?.clone();
    let Expr::Column(_) = &key.expr else { return None };

    let mut middle = Vec::new();
    let mut node = sort.input.as_ref();
    if let LogicalPlan::Projection(p) = node {
        middle.push(node.clone());
        node = p.input.as_ref();
    }
    let (base, scan) = match node {
        LogicalPlan::Filter(f) => match f.input.as_ref() {
            LogicalPlan::TableScan(s) => (node.clone(), s),
            _ => return None,
        },
        LogicalPlan::TableScan(s) => (node.clone(), s),
        _ => return None,
    };
    // The sort key may be an alias defined by the projection: resolve it to a base column.
    let Expr::Column(kc) = &key.expr else { return None };
    let key_base = if base.schema().has_column(kc) {
        key.expr.clone()
    } else {
        let LogicalPlan::Projection(p) = middle.first()? else { return None };
        let i = p.schema.index_of_column(kc).ok()?;
        match p.expr.get(i)?.clone().unalias() {
            e @ Expr::Column(_) => e,
            _ => return None,
        }
    };
    let _provider = source_as_provider(&scan.source).ok()?;
    // Worth it only when the output reads columns the threshold query does not.
    let mut narrow = HashSet::new();
    columns_of(&key_base, &mut narrow);
    if let LogicalPlan::Filter(f) = &base {
        columns_of(&f.predicate, &mut narrow);
    }
    let mut needed = HashSet::new();
    for m in middle.iter().chain(between.iter()) {
        for e in m.expressions() {
            columns_of(&e, &mut needed);
        }
    }
    let wide = if middle.is_empty() {
        scan.projected_schema.fields().len() > narrow.len()
    } else {
        needed.iter().any(|c| !narrow.contains(c))
    };
    if !wide {
        return None;
    }
    Some(TopK { outer: None, limit: plan.clone(), between, sort: sort_plan.clone(), middle, base, key, key_base, k })
}

/// Runs the two phases. `Ok(None)`: no threshold found (fewer than k rows, or a NULL k-th key);
/// the caller runs the original plan.
/// The k-th value of the first sort key over the filtered table (a query DataFusion plans:
/// parallel, with the top-k's dynamic bound pushed into the scan). None: fewer than k rows, or
/// a NULL k-th key.
async fn kth_key(ctx: &SessionContext, t: &TopK) -> datafusion::error::Result<Option<ScalarValue>> {
    let key_expr = t.key_base.clone();
    let phase1 = LogicalPlanBuilder::from(t.base.clone())
        .project(vec![key_expr.clone()])?
        .sort(vec![SortExpr { expr: key_expr.clone(), ..t.key.clone() }])?
        .limit(0, Some(t.k))?
        .build()?;
    let batches = DataFrame::new(ctx.state(), phase1).collect().await?;
    let rows: usize = batches.iter().map(|b| b.num_rows()).sum();
    if rows < t.k {
        return Ok(None);
    }
    let last = batches.iter().rev().find(|b| b.num_rows() > 0).expect("rows >= k > 0");
    let v = ScalarValue::try_from_array(last.column(0), last.num_rows() - 1)?;
    Ok((!v.is_null()).then_some(v))
}

/// `key` at least as good as `v` in the sort order (`<= v` ascending), NULLs kept when they sort first.
fn bound(key_expr: Expr, t: &TopK, v: ScalarValue) -> Expr {
    let cmp = if t.key.asc { key_expr.clone().lt_eq(Expr::Literal(v, None)) } else { key_expr.clone().gt_eq(Expr::Literal(v, None)) };
    if t.key.nulls_first { cmp.or(key_expr.is_null()) } else { cmp }
}

/// Top-k over an SPB table by row places: the sort keys and the place of the best k rows first
/// (one planned query: parallel, with the top-k's dynamic bound in the scan), then the
/// original query over exactly those rows, without its filter, which they passed. Every sort key
/// takes part in the first query, so ties are settled there. None: not an SPB table, or a sort
/// key that is not a plain column.
pub async fn by_places(ctx: &SessionContext, t: &TopK) -> datafusion::error::Result<Option<LogicalPlan>> {
    use crate::spb::table::SpbTable;
    use datafusion::datasource::provider_as_source;
    if !row_ids_enabled() {
        return Ok(None);
    }
    let (scan, pred) = match &t.base {
        LogicalPlan::Filter(f) => (f.input.as_ref(), Some(f.predicate.clone())),
        p => (p, None),
    };
    let LogicalPlan::TableScan(ts) = scan else { return Ok(None) };
    if !ts.filters.is_empty() || ts.fetch.is_some() {
        return Ok(None);
    }
    let provider = source_as_provider(&ts.source)?;
    let provider = match provider.downcast_ref::<super::codes::CodedTable>() {
        Some(c) => c.plain.clone(),
        None => provider,
    };
    let Some(table) = provider.downcast_ref::<SpbTable>() else { return Ok(None) };
    let LogicalPlan::Sort(sort) = &t.sort else { return Ok(None) };
    let mut keys = Vec::with_capacity(sort.expr.len());
    for s in &sort.expr {
        let Expr::Column(c) = &s.expr else { return Ok(None) };
        let e = if t.base.schema().has_column(c) {
            s.expr.clone()
        } else {
            // an alias the projection defines
            let Some(LogicalPlan::Projection(p)) = t.middle.first() else { return Ok(None) };
            match p.schema.index_of_column(c).ok().and_then(|i| p.expr.get(i)).map(|e| e.clone().unalias()) {
                Some(e @ Expr::Column(_)) => e,
                _ => return Ok(None),
            }
        };
        keys.push(SortExpr { expr: e, ..s.clone() });
    }
    let Some((placed, name)) = table.with_places() else { return Ok(None) };
    let place = Expr::Column(Column::new(Some(ts.table_name.clone()), name));
    let mut b = LogicalPlanBuilder::scan(ts.table_name.clone(), provider_as_source(Arc::new(placed)), None)?;
    if let Some(p) = pred {
        b = b.filter(p)?;
    }
    let mut out: Vec<Expr> = Vec::new();
    for e in keys.iter().map(|k| k.expr.clone()).chain(std::iter::once(place)) {
        if !out.contains(&e) {
            out.push(e);
        }
    }
    let at = out.len() - 1;
    let best = b.project(out)?.sort(keys)?.limit(0, Some(t.k))?.build()?;
    let mut places: Vec<i64> = Vec::new();
    for b in DataFrame::new(ctx.state(), best).collect().await? {
        places.extend_from_slice(b.column(at).as_primitive::<datafusion::arrow::datatypes::Int64Type>().values());
    }
    let rows = table.with_rows_at(&places).map_err(datafusion::error::DataFusionError::Execution)?;
    let base = LogicalPlanBuilder::scan(ts.table_name.clone(), provider_as_source(Arc::new(rows)), ts.projection.clone())?.build()?;
    over(t, base).map(Some)
}

/// The query's plan above `base`.
fn over(t: &TopK, mut plan: LogicalPlan) -> datafusion::error::Result<LogicalPlan> {
    for m in t.middle.iter().rev() {
        plan = m.with_new_exprs(m.expressions(), vec![plan])?;
    }
    plan = t.sort.with_new_exprs(t.sort.expressions(), vec![plan])?;
    if let Some(b) = &t.between {
        plan = b.with_new_exprs(b.expressions(), vec![plan])?;
    }
    plan = t.limit.with_new_exprs(t.limit.expressions(), vec![plan])?;
    if let Some(o) = &t.outer {
        plan = o.with_new_exprs(o.expressions(), vec![plan])?;
    }
    Ok(plan)
}

pub async fn rewrite(ctx: &SessionContext, t: &TopK) -> datafusion::error::Result<Option<LogicalPlan>> {
    let key_expr = t.key_base.clone();
    let Some(v) = kth_key(ctx, t).await? else { return Ok(None) };
    let pred = bound(key_expr, t, v);
    over(t, LogicalPlanBuilder::from(t.base.clone()).filter(pred)?.build()?).map(Some)
}

// ---------------------------------------------------------------------------------------------
// Top-k by row ids
//
// The two phases above scan the table twice: once for the k-th key, then again with `k <= v`,
// evaluating the WHERE clause (Q24: `URL LIKE '%google%'`) over every chunk the key bound does
// not prune. Over Vortex files the first phase can instead keep, per file, the positions of its
// best k rows (Vortex's `row_index()` in the scan, the filter, a top-k sort), and the second
// phase read the original query over exactly those rows (a row selection per file), so the
// filter and the wide columns run on at most (files x k) rows.
//
// Exactness: every row of the true top k is among some file's best k by the first key, unless
// the ORDER BY has later keys and a file's k-th row ties the global k-th key (a row it dropped
// could win on a later key): then this path declines and the two-phase rewrite runs. With one
// sort key, rows tied at the k-th key are all right answers, as in any SQL engine. Rows with a NULL first key, or any
// other surprise (not Vortex files, duplicate file names, no projection pushdown), decline too.

use datafusion::arrow::array::{Array, ArrayRef, AsArray, RecordBatch, UInt64Array};
use datafusion::arrow::compute::{SortOptions, concat, sort_to_indices, take};
use datafusion::common::DFSchema;
use datafusion::common::tree_node::{Transformed, TreeNode};
use datafusion::datasource::physical_plan::{FileGroup, FileScanConfig, FileScanConfigBuilder};
use datafusion::datasource::source::DataSourceExec;
use datafusion::physical_expr::projection::{ProjectionExpr, ProjectionExprs};
use datafusion::physical_expr::{LexOrdering, PhysicalSortExpr};
use datafusion::physical_plan::ExecutionPlan;
use datafusion::physical_plan::filter::FilterExec;
use datafusion::physical_plan::sorts::sort::SortExec;
use std::collections::HashMap;
use std::sync::Arc;

/// Queries answered by row ids (tests).
pub static BY_ROW_IDS: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(0);

pub fn row_ids_enabled() -> bool {
    static ON: std::sync::OnceLock<bool> = std::sync::OnceLock::new();
    *ON.get_or_init(|| !matches!(std::env::var("SPEEDYDB_TOPK_ROW_IDS").as_deref(), Ok("off") | Ok("0")))
}

fn unqualify(e: Expr) -> datafusion::error::Result<Expr> {
    e.transform(|x| {
        Ok(match x {
            Expr::Column(c) => Transformed::yes(Expr::Column(Column::new_unqualified(c.name))),
            other => Transformed::no(other),
        })
    })
    .map(|t| t.data)
}

/// The one Vortex file scan in `plan`, if exactly one.
fn single_scan(plan: &Arc<dyn ExecutionPlan>) -> Option<FileScanConfig> {
    let mut found: Vec<FileScanConfig> = Vec::new();
    let _ = plan.apply(|n| {
        if let Some(ds) = n.downcast_ref::<DataSourceExec>() {
            if let Some(cfg) = ds.data_source().downcast_ref::<FileScanConfig>() {
                found.push(cfg.clone());
            }
        }
        Ok(datafusion::common::tree_node::TreeNodeRecursion::Continue)
    });
    (found.len() == 1 && found[0].file_source().file_type() == "vortex").then(|| found.remove(0))
}

/// `plan` over about `pieces` runs of `rows` rows spread evenly over the table's files, and the
/// rows read. One output partition per file, so runs of neighbouring rows stay together. None:
/// `plan` is not filters and projections over one SPB scan, or one Vortex scan with known row
/// counts.
pub fn sample_scan(plan: &Arc<dyn ExecutionPlan>, pieces: usize, rows: usize) -> datafusion::error::Result<Option<(Arc<dyn ExecutionPlan>, usize)>> {
    let mut simple = true;
    let mut spb = Vec::new();
    plan.apply(|n| {
        if n.children().is_empty() {
            spb.push(n.downcast_ref::<crate::spb::table::SpbScanExec>().and_then(|s| s.sample(pieces, rows)));
        }
        simple &= n.children().is_empty() || matches!(n.name(), "FilterExec" | "ProjectionExec" | "RepartitionExec" | "CooperativeExec" | "CoalesceBatchesExec");
        Ok(datafusion::common::tree_node::TreeNodeRecursion::Continue)
    })?;
    if !simple {
        return Ok(None);
    }
    if spb.len() == 1
        && let Some(Some((scan, read))) = spb.pop()
    {
        return Ok(Some((over_sample(plan, Arc::new(scan))?, read)));
    }
    let Some(cfg) = single_scan(plan) else { return Ok(None) };
    let mut files: Vec<(datafusion::datasource::listing::PartitionedFile, usize)> = Vec::new();
    let mut seen = HashSet::new();
    for f in cfg.file_groups.iter().flat_map(|g| g.iter()) {
        if seen.insert(f.object_meta.location.clone()) {
            let Some(n) = f.statistics.as_ref().and_then(|s| s.num_rows.get_value().copied()) else { return Ok(None) };
            let mut whole = f.clone();
            whole.range = None;
            files.push((whole, n));
        }
    }
    let total: usize = files.iter().map(|f| f.1).sum();
    let (mut start, mut read, mut groups) = (0usize, 0usize, Vec::new());
    for (f, n) in files {
        // piece i sits at the middle of the i-th equal share of the table
        let mut pick = roaring::RoaringTreemap::new();
        for i in 0..pieces {
            let at = total * (2 * i + 1) / (2 * pieces);
            if at >= start && at < start + n {
                let a = (at - start).min(n.saturating_sub(rows));
                pick.insert_range(a as u64..(a + rows).min(n) as u64);
            }
        }
        start += n;
        if !pick.is_empty() {
            read += pick.len() as usize;
            groups.push(FileGroup::new(vec![f.with_extension(vortex_datafusion::VortexAccessPlan::default().with_selection(vortex::scan::selection::Selection::IncludeRoaring(pick)))]));
        }
    }
    let scan = FileScanConfigBuilder::from(cfg).with_file_groups(groups).build();
    Ok(Some((over_sample(plan, DataSourceExec::from_data_source(scan))?, read)))
}

/// `plan` with its scan replaced by `scan`, without repartitioning: a piece's rows stay in one
/// stream, in order.
fn over_sample(plan: &Arc<dyn ExecutionPlan>, scan: Arc<dyn ExecutionPlan>) -> datafusion::error::Result<Arc<dyn ExecutionPlan>> {
    Ok(plan
        .clone()
        .transform_up(|node| {
            Ok(if node.children().is_empty() {
                Transformed::yes(scan.clone())
            } else if node.name() == "RepartitionExec" {
                Transformed::yes(node.children()[0].clone())
            } else {
                Transformed::no(node)
            })
        })?
        .data)
}

/// SPEEDYDB_LATEMAT_PUSHDOWN=off: phase 1 without filter pushdown (to compare).
fn pushdown_enabled() -> bool {
    static ON: std::sync::OnceLock<bool> = std::sync::OnceLock::new();
    *ON.get_or_init(|| !matches!(std::env::var("SPEEDYDB_LATEMAT_PUSHDOWN").as_deref(), Ok("off")))
}

fn declined<T>(line: u32) -> datafusion::error::Result<Option<T>> {
    if std::env::var("SPEEDYDB_LATEMAT_DEBUG").is_ok() {
        eprintln!("row ids declined at latemat.rs:{line}");
    }
    Ok(None)
}

/// Runs the top-k query `full` (matched as `t`) by row ids; None: use the two-phase rewrite.
pub async fn by_row_ids(ctx: &SessionContext, t: &TopK, full: &LogicalPlan) -> datafusion::error::Result<Option<Vec<RecordBatch>>> {
    if !row_ids_enabled() {
        return declined(line!());
    }
    let state = ctx.state();
    // the table's files, and its scan source with every column available
    let scan_plan = match &t.base {
        LogicalPlan::Filter(f) => f.input.as_ref().clone(),
        p => p.clone(),
    };
    let LogicalPlan::TableScan(ts) = &scan_plan else { return declined(line!()) };
    let all_cols = LogicalPlanBuilder::scan(ts.table_name.clone(), ts.source.clone(), None)?.build()?;
    let physical = DataFrame::new(state.clone(), all_cols).create_physical_plan().await?;
    let Some(cfg) = single_scan(&physical) else { return declined(line!()) };
    // Each file once and whole (row indexes are per file). DataFusion splits big files into
    // byte ranges over several groups; then one task per whole file would scan without that
    // parallelism or the top-k's dynamic bound (Q24 on the sorted parts: 2.1 s), so the k-th
    // key is found first by a planned query and phase 1 scans only rows at least that good
    // (zone maps skip the rest): see `bounded` below.
    let mut files: Vec<datafusion::datasource::listing::PartitionedFile> = Vec::new();
    let mut seen = HashSet::new();
    let mut split = false;
    for f in cfg.file_groups.iter().flat_map(|g| g.iter()) {
        if seen.insert(f.object_meta.location.clone()) {
            let mut whole = f.clone();
            whole.range = None;
            files.push(whole);
        } else {
            split = true;
        }
    }
    let names: Vec<String> = files.iter().map(|f| f.object_meta.location.filename().unwrap_or_default().to_string()).collect();
    if names.iter().collect::<HashSet<_>>().len() != names.len() {
        // the same file name in two directories: the selection below is keyed by name
        return declined(line!());
    }
    // phase 1 scan: row index, the key and the filter columns
    let table_schema = cfg.file_source().table_schema().table_schema().clone();
    let pred = match &t.base {
        LogicalPlan::Filter(f) => Some(unqualify(f.predicate.clone())?),
        _ => None,
    };
    let key = unqualify(t.key_base.clone())?;
    // With split files, bound phase 1 by the k-th key: every row of the top k (ties included)
    // passes `key <= v`. Fewer than k rows or a NULL k-th key: decline (the rewrite handles it).
    let dbg = std::env::var("SPEEDYDB_LATEMAT_DEBUG").is_ok();
    let t0 = std::time::Instant::now();
    let pred = if split {
        let Some(v) = kth_key(ctx, t).await? else { return declined(line!()) };
        if dbg {
            eprintln!("row ids: k-th key {:.1} ms", t0.elapsed().as_secs_f64() * 1e3);
        }
        let b = bound(key.clone(), t, v);
        Some(match pred {
            Some(p) => b.and(p),
            None => b,
        })
    } else {
        pred
    };
    let mut need: Vec<String> = Vec::new();
    for e in pred.iter().chain(std::iter::once(&key)) {
        for c in e.column_refs() {
            if !need.contains(&c.name) {
                need.push(c.name.clone());
            }
        }
    }
    let mut proj = vec![ProjectionExpr::new(vortex_datafusion::row_index(), "__row")];
    for n in &need {
        let Ok(i) = table_schema.index_of(n) else { return declined(line!()) };
        proj.push(ProjectionExpr::new(Arc::new(datafusion::physical_expr::expressions::Column::new(n, i)), n.clone()));
    }
    let proj: ProjectionExprs = proj.into();
    let Some(source) = cfg.file_source().try_pushdown_projection(&proj)? else { return declined(line!()) };
    let opts = SortOptions { descending: !t.key.asc, nulls_first: t.key.nulls_first };
    let later_keys = match &t.sort {
        LogicalPlan::Sort(s) => s.expr.len() > 1,
        _ => true,
    };
    if std::env::var("SPEEDYDB_LATEMAT_DEBUG").is_ok() {
        eprintln!("row ids: phase 1 over {} files", files.len());
    }
    let mut tasks = tokio::task::JoinSet::new();
    for (fi, f) in files.iter().enumerate() {
        let c = FileScanConfigBuilder::new(cfg.object_store_url.clone(), source.clone()).with_file(f.clone()).build();
        let scan: Arc<dyn ExecutionPlan> = DataSourceExec::from_data_source(c);
        let df_schema = DFSchema::try_from(scan.schema().as_ref().clone())?;
        let mut node = scan;
        if let Some(p) = &pred {
            node = Arc::new(FilterExec::try_new(state.create_physical_expr(p.clone(), &df_schema)?, node)?);
        }
        let kexpr = state.create_physical_expr(key.clone(), &df_schema)?;
        let order = LexOrdering::new(vec![PhysicalSortExpr { expr: kexpr.clone(), options: opts }]).expect("one sort key");
        let node: Arc<dyn ExecutionPlan> = Arc::new(SortExec::new(order, node).with_fetch(Some(t.k)));
        // This plan is built by hand, so DataFusion's optimizer never saw it: push the filter
        // into the Vortex scan (evaluated on encoded data, with zone pruning) and the top-k's
        // dynamic bound on the key (rows that can't make the file's best k are skipped before
        // the filter reads them). ClickBench Q24: the LIKE over every URL was most of its time.
        let node = if pushdown_enabled() {
            use datafusion::physical_optimizer::{PhysicalOptimizerRule, filter_pushdown::FilterPushdown};
            let o = state.config_options();
            let node = FilterPushdown::new().optimize(node, o)?;
            FilterPushdown::new_post_optimization().optimize(node, o)?
        } else {
            node
        };
        if fi == 0 && std::env::var("SPEEDYDB_LATEMAT_DEBUG").is_ok() {
            eprintln!("phase 1 plan:\n{}", datafusion::physical_plan::displayable(node.as_ref()).indent(true));
        }
        let task = ctx.task_ctx();
        tasks.spawn(async move {
            let batches = datafusion::physical_plan::collect(node, task).await?;
            // (keys, rows) of this file's best k, in order
            let mut keys = Vec::new();
            let mut rows = Vec::new();
            for b in &batches {
                keys.push(kexpr.evaluate(b)?.into_array(b.num_rows())?);
                rows.push(b.column(0).clone());
            }
            Ok::<_, datafusion::error::DataFusionError>((fi, keys, rows))
        });
    }
    let mut per_file: Vec<(usize, ArrayRef, UInt64Array)> = Vec::new();
    while let Some(r) = tasks.join_next().await {
        let (fi, keys, rows) = r.map_err(|e| datafusion::error::DataFusionError::External(Box::new(e)))??;
        if keys.is_empty() {
            continue;
        }
        let k = concat(&keys.iter().map(|a| a.as_ref()).collect::<Vec<_>>())?;
        let r = concat(&rows.iter().map(|a| a.as_ref()).collect::<Vec<_>>())?;
        let r = r.as_any().downcast_ref::<UInt64Array>().ok_or_else(|| datafusion::error::DataFusionError::Internal("row index type".into()))?.clone();
        per_file.push((fi, k, r));
    }
    // the global k-th key over all files' candidates
    let total: usize = per_file.iter().map(|p| p.1.len()).sum();
    let mut sel: HashMap<String, roaring::RoaringTreemap> = names.iter().map(|n| (n.clone(), roaring::RoaringTreemap::new())).collect();
    if total >= t.k {
        let all = concat(&per_file.iter().map(|p| p.1.as_ref()).collect::<Vec<_>>())?;
        let idx = sort_to_indices(&all, Some(opts), Some(t.k))?;
        let kth = take(&all, &idx, None)?;
        let v = ScalarValue::try_from_array(&kth, t.k - 1)?;
        if v.is_null() {
            return declined(line!());
        }
        let better_or_equal = |a: &ArrayRef, i: usize| -> datafusion::error::Result<bool> {
            if a.is_null(i) {
                return Ok(t.key.nulls_first);
            }
            let x = ScalarValue::try_from_array(a, i)?;
            Ok(match x.partial_cmp(&v) {
                Some(std::cmp::Ordering::Equal) => true,
                Some(std::cmp::Ordering::Less) => t.key.asc,
                Some(std::cmp::Ordering::Greater) => !t.key.asc,
                None => false,
            })
        };
        for (fi, keys, rows) in &per_file {
            // a file that filled its k may have dropped rows tied with the k-th key; with later
            // sort keys one of those could win (with the first key alone, any tied row is a
            // right answer)
            if later_keys && keys.len() >= t.k && ScalarValue::try_from_array(keys, keys.len() - 1)? == v {
                return declined(line!());
            }
            let s = sel.get_mut(&names[*fi]).expect("named");
            for i in 0..keys.len() {
                if better_or_equal(keys, i)? {
                    s.insert(rows.value(i));
                }
            }
        }
    } else {
        for (fi, _, rows) in &per_file {
            sel.get_mut(&names[*fi]).expect("named").extend(rows.values().iter().copied());
        }
    }
    if dbg {
        eprintln!("row ids: phase 1 done at {:.1} ms, {} rows selected", t0.elapsed().as_secs_f64() * 1e3, sel.values().map(|r| r.len()).sum::<u64>());
    }
    // phase 2: the original query over the selected rows only
    let physical = DataFrame::new(state.clone(), full.clone()).create_physical_plan().await?;
    let mut ok = true;
    let physical = physical
        .transform_up(|node| {
            let Some(ds) = node.downcast_ref::<DataSourceExec>() else { return Ok(Transformed::no(node)) };
            let Some(cfg) = ds.data_source().downcast_ref::<FileScanConfig>() else { return Ok(Transformed::no(node)) };
            let groups: Vec<FileGroup> = cfg
                .file_groups
                .iter()
                .map(|g| {
                    g.iter()
                        .map(|f| match f.object_meta.location.filename().and_then(|n| sel.get(n)) {
                            Some(r) => f.clone().with_extension(vortex_datafusion::VortexAccessPlan::default().with_selection(vortex::scan::selection::Selection::IncludeRoaring(r.clone()))),
                            None => {
                                ok = false;
                                f.clone()
                            }
                        })
                        .collect()
                })
                .collect();
            let cfg = FileScanConfigBuilder::from(cfg.clone()).with_file_groups(groups).build();
            Ok(Transformed::yes(DataSourceExec::from_data_source(cfg) as Arc<dyn ExecutionPlan>))
        })?
        .data;
    if !ok {
        return declined(line!());
    }
    let out = datafusion::physical_plan::collect(physical, ctx.task_ctx()).await?;
    if dbg {
        eprintln!("row ids: phase 2 done at {:.1} ms", t0.elapsed().as_secs_f64() * 1e3);
    }
    BY_ROW_IDS.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
    Ok(Some(out))
}

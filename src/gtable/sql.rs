// SQL over general tables.
//
// * `GTableProvider`: the table at one snapshot = its Vortex parts (a ListingTable over exactly
//   those files, filters pushed into the Vortex scan) UNION its in-memory tail.
// * `rewrite_plan`: an aggregate over a general table that the index can answer (COUNT(*),
//   SUM/MIN/MAX/AVG of one value column, GROUP BY nothing or one group column, WHERE time
//   ranges, `value >= x`, `group = k` / `IN (...)`) is computed from the stored granule totals
//   plus edge scans instead of reading the parts.
// * `asof_join(left, right, time, by)`: for each left row, the last right row with the same `by`
//   key and right.time <= left.time (DataFusion has no ASOF JOIN).

use super::index::{AggReq, Key};
use super::GTable;
use async_trait::async_trait;
use datafusion::arrow::array::{ArrayRef, Float64Array, Int64Array, RecordBatch, StringArray, UInt32Array};
use datafusion::arrow::compute::{cast, take};
use datafusion::arrow::datatypes::{DataType, Field, Schema, SchemaRef};
use datafusion::catalog::{Session, TableFunctionImpl, TableProvider};
use datafusion::common::tree_node::{Transformed, TreeNode};
use datafusion::common::{Result as DFResult, ScalarValue};
use datafusion::datasource::{MemTable, TableType, provider_as_source, source_as_provider};
use datafusion::error::DataFusionError;
use datafusion::logical_expr::expr::AggregateFunction;
use datafusion::logical_expr::{Aggregate, BinaryExpr, Expr, LogicalPlan, Operator, TableProviderFilterPushDown, Values};
use datafusion::physical_plan::ExecutionPlan;
use datafusion::physical_plan::union::UnionExec;
use datafusion::prelude::SessionContext;
use std::collections::HashMap;
use std::sync::Arc;

#[derive(Debug)]
pub struct GTableProvider {
    pub table: Arc<GTable>,
}

impl std::fmt::Debug for GTable {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "GTable({})", self.name)
    }
}

fn df_err(e: String) -> DataFusionError {
    DataFusionError::Execution(e)
}

#[async_trait]
impl TableProvider for GTableProvider {
    fn schema(&self) -> SchemaRef {
        self.table.schema.clone()
    }
    fn table_type(&self) -> TableType {
        TableType::Base
    }
    fn supports_filters_pushdown(&self, filters: &[&Expr]) -> DFResult<Vec<TableProviderFilterPushDown>> {
        if self.table.is_replacing() {
            // Never push filters below LatestVersionExec: a newer version failing WHERE must hide an older matching row.
            return Ok(vec![TableProviderFilterPushDown::Unsupported; filters.len()]);
        }
        Ok(vec![TableProviderFilterPushDown::Inexact; filters.len()])
    }
    async fn scan(&self, state: &dyn Session, projection: Option<&[usize]>, filters: &[Expr], limit: Option<usize>) -> DFResult<Arc<dyn ExecutionPlan>> {
        if crate::sql::apptables::VIEW.try_with(|v| v.reads.is_some()).unwrap_or(false) {
            return datafusion::common::exec_err!("a SERIALIZABLE transaction can read application tables only; use REPEATABLE READ to read column tables");
        }
        let snap = self.table.read();
        let schema = self.table.schema.clone();
        if let Some((key_cols, ver_col)) = self.table.replacing_cols() {
            // Widen projection to include all key/version columns needed for deduplication.
            let (inner_proj, local_keys, local_ver, final_proj) = match projection {
                None => (None, key_cols, ver_col, None),
                Some(orig) => {
                    let mut wide: Vec<usize> = orig.to_vec();
                    for &c in &key_cols {
                        if !wide.contains(&c) {
                            wide.push(c);
                        }
                    }
                    if let Some(vc) = ver_col {
                        if !wide.contains(&vc) {
                            wide.push(vc);
                        }
                    }
                    let lk: Vec<usize> = key_cols.iter().map(|c| wide.iter().position(|x| x == c).unwrap()).collect();
                    let lv = ver_col.map(|vc| wide.iter().position(|x| x == &vc).unwrap());
                    let fp: Vec<usize> = (0..orig.len()).collect();
                    (Some(wide), lk, lv, Some(fp))
                }
            };
            let wide_schema = match &inner_proj {
                Some(p) => Arc::new(schema.project(p)?),
                None => schema.clone(),
            };
            let mut ordered: Vec<Arc<dyn ExecutionPlan>> = Vec::new();
            // Parts in commit order (oldest -> newest), then in-memory tail; no filter pushdown.
            for p in &snap.parts {
                if p.files.iter().all(|f| super::is_spb(f)) {
                    let opened = p.spb_files(&schema).map_err(df_err)?;
                    let t = crate::spb::table::SpbTable::of_files(opened).and_then(|t| t.with_schema(schema.clone())).map_err(df_err)?;
                    ordered.push(t.scan(state, inner_proj.as_ref().map(|v| v.as_slice()), &[], None).await?);
                } else {
                    let lt = super::listing_table(state, &p.files, schema.clone()).map_err(df_err)?;
                    ordered.push(lt.scan(state, inner_proj.as_ref().map(|v| v.as_slice()), &[], None).await?);
                }
            }
            if !snap.tail.is_empty() || ordered.is_empty() {
                let mt = MemTable::try_new(schema, vec![snap.tail])?;
                ordered.push(mt.scan(state, inner_proj.as_ref().map(|v| v.as_slice()), &[], None).await?);
            }
            return Ok(Arc::new(super::replacing::LatestVersionExec::new(ordered, wide_schema, local_keys, local_ver, final_proj)?));
        }
        let mut plans: Vec<Arc<dyn ExecutionPlan>> = Vec::new();
        // Granules whose statistics rule every row out are not read (the filters still apply
        // to the rows that are): whole files dropped, the rest given a row selection.
        // SPEEDYDB_NO_PRUNE=1: read every granule (for comparisons)
        let pruning = if std::env::var("SPEEDYDB_NO_PRUNE").is_ok_and(|v| v == "1") { None } else { Pruning::new(&self.table, filters) };
        let skips = if pruning.as_ref().is_some_and(|p| !p.blooms.is_empty() || !p.ngrams.is_empty()) { self.table.skips() } else { HashMap::new() };
        let mut files = Vec::new();
        // SPB parts: their files as opened by the part (blocks skipped by the scan's own statistics)
        let mut spb = Vec::new();
        let mut spb_rows: Vec<Option<roaring::RoaringTreemap>> = Vec::new();
        let mut selections: HashMap<String, roaring::RoaringTreemap> = HashMap::new();
        let (mut g_total, mut g_read) = (0usize, 0usize);
        for p in &snap.parts {
            let n = p.dash.granules.len();
            g_total += n;
            if p.files.iter().all(|f| super::is_spb(f)) {
                // the granules' rows choose the part's blocks (65,536 rows each)
                let opened = p.spb_files(&schema).map_err(df_err)?;
                match pruning.as_ref().filter(|_| p.files.len() == 1).map(|pr| pr.select(&p.dash, &super::file_name(&p.files[0]), &skips)) {
                    None | Some(Sel::All) => {
                        g_read += n;
                        spb_rows.extend(opened.iter().map(|_| None));
                        spb.extend(opened);
                    }
                    Some(Sel::None) => {}
                    Some(Sel::Rows(r, k)) => {
                        g_read += k;
                        spb_rows.push(Some(r));
                        spb.extend(opened);
                    }
                }
                continue;
            }
            match pruning.as_ref().filter(|_| p.files.len() == 1).map(|pr| pr.select(&p.dash, &super::file_name(&p.files[0]), &skips)) {
                None | Some(Sel::All) => {
                    g_read += n;
                    files.extend(p.files.iter().cloned());
                }
                Some(Sel::None) => {}
                Some(Sel::Rows(r, k)) => {
                    g_read += k;
                    let name = p.files[0].file_name().map(|s| s.to_string_lossy().to_string()).unwrap_or_default();
                    selections.insert(name, r);
                    files.push(p.files[0].clone());
                }
            }
        }
        GRANULES_SKIPPED.fetch_add((g_total - g_read) as u64, std::sync::atomic::Ordering::Relaxed);
        if !files.is_empty() {
            let lt = super::listing_table(state, &files, schema.clone()).map_err(df_err)?;
            let plan = lt.scan(state, projection, filters, limit).await?;
            plans.push(if selections.is_empty() { plan } else { with_selections(plan, &selections)? });
        }
        if !spb.is_empty() {
            let t = crate::spb::table::SpbTable::of_files(spb).and_then(|t| t.with_schema(schema.clone())).map_err(df_err)?;
            let t = if spb_rows.iter().any(|r| r.is_some()) { t.with_kept_rows(&spb_rows.iter().map(|r| r.as_ref()).collect::<Vec<_>>()) } else { t };
            plans.push(t.scan(state, projection, filters, limit).await?);
        }
        if !snap.tail.is_empty() || plans.is_empty() {
            let mt = MemTable::try_new(schema, vec![snap.tail])?;
            plans.push(mt.scan(state, projection, filters, limit).await?);
        }
        UnionExec::try_new(plans)
    }

    /// `INSERT INTO t ...`: every row of the statement is one commit (one WAL record, fsynced
    /// before the statement returns), so an INSERT is all-or-nothing and durable.
    async fn insert_into(&self, _state: &dyn Session, input: Arc<dyn ExecutionPlan>, op: datafusion::logical_expr::dml::InsertOp) -> DFResult<Arc<dyn ExecutionPlan>> {
        if op != datafusion::logical_expr::dml::InsertOp::Append {
            return Err(DataFusionError::NotImplemented(format!("{op} into general table {}: only INSERT INTO (append)", self.table.name)));
        }
        Ok(Arc::new(datafusion::datasource::sink::DataSinkExec::new(input, Arc::new(GTableSink { table: self.table.clone() }), None)))
    }
}

/// Writes an INSERT's rows to a general table as one commit.
#[derive(Debug)]
pub struct GTableSink {
    table: Arc<GTable>,
}

impl datafusion::physical_plan::DisplayAs for GTableSink {
    fn fmt_as(&self, _t: datafusion::physical_plan::DisplayFormatType, f: &mut std::fmt::Formatter) -> std::fmt::Result {
        write!(f, "GTableSink: table={}", self.table.name)
    }
}

#[async_trait]
impl datafusion::datasource::sink::DataSink for GTableSink {
    fn schema(&self) -> &SchemaRef {
        &self.table.schema
    }

    async fn write_all(&self, mut data: datafusion::execution::SendableRecordBatchStream, _ctx: &Arc<datafusion::execution::TaskContext>) -> DFResult<u64> {
        use futures::StreamExt;
        let mut batches = Vec::new();
        let mut rows = 0usize;
        while let Some(b) = data.next().await {
            let b = b?;
            rows += b.num_rows();
            if rows > self.table.max_tail_rows {
                return Err(DataFusionError::Execution(format!(
                    "INSERT of more than {} rows into {}: one statement is one commit and must fit in the table's tail (SPEEDYDB_MAX_TAIL_ROWS); split it into several statements, or use POST /t/{}/ingest",
                    self.table.max_tail_rows, self.table.name, self.table.name
                )));
            }
            if b.num_rows() > 0 {
                batches.push(b);
            }
        }
        if rows == 0 {
            return Ok(0);
        }
        let schema = batches[0].schema();
        let one = datafusion::arrow::compute::concat_batches(&schema, &batches).map_err(|e| DataFusionError::ArrowError(Box::new(e), None))?;
        drop(batches);
        let t = self.table.clone();
        // commit blocks on the WAL fsync (and backpressure): off the async runtime
        let n = tokio::task::spawn_blocking(move || t.commit(one)).await.map_err(|e| DataFusionError::External(Box::new(e)))?.map_err(DataFusionError::Execution)?;
        Ok(n as u64)
    }
}

// ---------------------------------------------------------------------------------------------
// Granule pruning for scans

/// Granules skipped by scans of general tables (process-wide; for EXPLAIN and /metrics).
pub static GRANULES_SKIPPED: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(0);

enum Sel {
    All,
    None,
    /// Rows to read, and how many granules they cover.
    Rows(roaring::RoaringTreemap, usize),
}

/// What scan filters say about granule statistics: a time range, group ids, value ranges.
/// Only conjuncts it understands narrow it; the rest are left to the filters themselves.
struct Pruning {
    t0: i64,
    t1: i64,
    /// (group column, ids allowed)
    keys: Vec<(usize, std::collections::HashSet<u32>)>,
    /// (value column, lo, hi), inclusive: strict bounds are taken as inclusive, since the index
    /// keeps values as f64 (rounding is monotonic: x > c implies f64(x) >= f64(c)).
    vals: Vec<(usize, f64, f64)>,
    /// (schema column, value hashes): a granule may match if its Bloom filter has any of them.
    blooms: Vec<(usize, Vec<u64>)>,
    /// (schema column, trigram hashes): a granule may match only if it has all of them.
    ngrams: Vec<(usize, Vec<u64>)>,
}

type Skips = HashMap<(String, usize, super::skip::Kind), Arc<super::skip::SkipCol>>;

impl Pruning {
    fn new(t: &GTable, filters: &[Expr]) -> Option<Pruning> {
        let mut preds = Vec::new();
        for f in filters {
            conjuncts(f, &mut preds);
        }
        let name_of = |i: usize| t.schema.field(i).name().clone();
        let time_name = name_of(t.time_col);
        let time_type = t.schema.field(t.time_col).data_type().clone();
        let value_idx = |n: &str| t.value_cols.iter().position(|&c| name_of(c) == n);
        let group_idx = |n: &str| t.group_cols.iter().position(|&c| name_of(c) == n);
        let mut p = Pruning { t0: i64::MIN, t1: i64::MAX, keys: Vec::new(), vals: Vec::new(), blooms: Vec::new(), ngrams: Vec::new() };
        use super::skip::Kind;
        let bloom_col = |n: &str| t.schema.index_of(n).ok().filter(|&c| t.has_skip(c, Kind::Bloom));
        let bloom_of = |c: usize, lits: &[&ScalarValue]| -> Option<Vec<u64>> {
            let dt = t.schema.field(c).data_type();
            // a NULL matches nothing; a literal that does not convert exactly: no pruning
            let mut out = Vec::new();
            for l in lits {
                if !l.is_null() {
                    out.push(super::skip::literal_hash(l, dt)?);
                }
            }
            Some(out)
        };
        let mut keys_of = |j: usize, lits: &[&ScalarValue], p: &mut Pruning| {
            // `g = NULL` matches nothing, but a NULL in an IN list is left alone: just don't narrow
            let ks: Option<Vec<Key>> = lits.iter().map(|l| key_of_scalar(l).filter(|k| *k != Key::Null)).collect();
            if let Some(ks) = ks {
                p.keys.push((j, t.dict_ids(j, &ks).into_iter().collect()));
            }
        };
        for e in &preds {
            match e {
                Expr::BinaryExpr(BinaryExpr { left, op, right }) if *op != Operator::Or => {
                    let (col, op, lit) = match (left.as_ref(), right.as_ref()) {
                        (l, Expr::Literal(v, _)) => (column_name(l), *op, v),
                        (Expr::Literal(v, _), r) => match op.swap() {
                            Some(o) => (column_name(r), o, v),
                            None => continue,
                        },
                        _ => continue,
                    };
                    let Some(col) = col else { continue };
                    if col == time_name && matches!(left.as_ref(), Expr::Column(_)) | matches!(right.as_ref(), Expr::Column(_)) {
                        let Some(x) = lit_i64(lit, &time_type) else { continue };
                        match op {
                            Operator::Gt => p.t0 = p.t0.max(x.saturating_add(1)),
                            Operator::GtEq => p.t0 = p.t0.max(x),
                            Operator::Lt => p.t1 = p.t1.min(x.saturating_sub(1)),
                            Operator::LtEq => p.t1 = p.t1.min(x),
                            Operator::Eq => {
                                p.t0 = p.t0.max(x);
                                p.t1 = p.t1.min(x);
                            }
                            _ => {}
                        }
                    } else if let Some(j) = value_idx(col) {
                        let Some(x) = cast_scalar_f64(lit) else { continue };
                        if x.is_nan() {
                            continue;
                        }
                        match op {
                            Operator::Gt | Operator::GtEq => p.vals.push((j, x, f64::INFINITY)),
                            Operator::Lt | Operator::LtEq => p.vals.push((j, f64::NEG_INFINITY, x)),
                            Operator::Eq => p.vals.push((j, x, x)),
                            _ => {}
                        }
                    } else if let (Some(j), Operator::Eq, Expr::Column(_)) = (group_idx(col), op, if matches!(left.as_ref(), Expr::Column(_)) { left.as_ref() } else { right.as_ref() }) {
                        keys_of(j, &[lit], &mut p);
                    } else if let (Some(c), Operator::Eq, true) = (bloom_col(col), op, matches!(left.as_ref(), Expr::Column(_)) || matches!(right.as_ref(), Expr::Column(_))) {
                        if let Some(h) = bloom_of(c, &[lit]) {
                            p.blooms.push((c, h));
                        }
                    }
                }
                Expr::Between(b) if !b.negated => {
                    let (Expr::Column(c), Expr::Literal(lo, _), Expr::Literal(hi, _)) = (b.expr.as_ref(), b.low.as_ref(), b.high.as_ref()) else { continue };
                    if c.name == time_name {
                        if let (Some(lo), Some(hi)) = (lit_i64(lo, &time_type), lit_i64(hi, &time_type)) {
                            p.t0 = p.t0.max(lo);
                            p.t1 = p.t1.min(hi);
                        }
                    }
                }
                // `g = a OR g = b ...` (how short IN lists arrive)
                Expr::BinaryExpr(BinaryExpr { op: Operator::Or, .. }) => {
                    fn ors<'a>(e: &'a Expr, out: &mut Vec<&'a Expr>) {
                        match e {
                            Expr::BinaryExpr(BinaryExpr { left, op: Operator::Or, right }) => {
                                ors(left, out);
                                ors(right, out);
                            }
                            _ => out.push(e),
                        }
                    }
                    let mut alts = Vec::new();
                    ors(e, &mut alts);
                    let mut col: Option<&str> = None;
                    let mut lits = Vec::new();
                    let ok = alts.iter().all(|a| {
                        let Expr::BinaryExpr(BinaryExpr { left, op: Operator::Eq, right }) = a else { return false };
                        let (c, v) = match (left.as_ref(), right.as_ref()) {
                            (Expr::Column(c), Expr::Literal(v, _)) | (Expr::Literal(v, _), Expr::Column(c)) => (c.name.as_str(), v),
                            _ => return false,
                        };
                        let same = col.is_none_or(|x| x == c);
                        col = Some(c);
                        lits.push(v);
                        same
                    });
                    if let (true, Some(j)) = (ok, col.and_then(|c| group_idx(c))) {
                        keys_of(j, &lits, &mut p);
                    } else if let (true, Some(c)) = (ok, col.and_then(|c| bloom_col(c))) {
                        if let Some(h) = bloom_of(c, &lits) {
                            p.blooms.push((c, h));
                        }
                    }
                }
                Expr::InList(l) if !l.negated => {
                    let Expr::Column(c) = l.expr.as_ref() else { continue };
                    let lits: Option<Vec<&ScalarValue>> = l.list.iter().map(|e| if let Expr::Literal(v, _) = e { Some(v) } else { None }).collect();
                    let Some(lits) = lits else { continue };
                    if let Some(j) = group_idx(&c.name) {
                        keys_of(j, &lits, &mut p);
                    } else if let Some(sc) = bloom_col(&c.name) {
                        if let Some(h) = bloom_of(sc, &lits) {
                            p.blooms.push((sc, h));
                        }
                    }
                }
                // `c LIKE '%abc%'` (case-sensitive) on a column with a trigram index
                Expr::Like(l) if !l.negated && !l.case_insensitive => {
                    let (Expr::Column(c), Expr::Literal(v, _)) = (l.expr.as_ref(), l.pattern.as_ref()) else { continue };
                    let Ok(c) = t.schema.index_of(&c.name) else { continue };
                    let pat = match v {
                        ScalarValue::Utf8(Some(s)) | ScalarValue::LargeUtf8(Some(s)) | ScalarValue::Utf8View(Some(s)) => s,
                        _ => continue,
                    };
                    // only the default escape (`\`) is understood
                    if t.has_skip(c, Kind::Ngram) && l.escape_char.is_none_or(|e| e == '\\') {
                        let h = super::skip::like_trigrams(pat);
                        if !h.is_empty() {
                            p.ngrams.push((c, h));
                        }
                    }
                }
                _ => {}
            }
        }
        (p.t0 != i64::MIN || p.t1 != i64::MAX || !p.keys.is_empty() || !p.vals.is_empty() || !p.blooms.is_empty() || !p.ngrams.is_empty()).then_some(p)
    }

    /// The skip indexes of granule `gi` of `file` rule it out.
    fn skipped_by_index(&self, file: &str, gi: usize, ngr: usize, skips: &Skips) -> bool {
        use super::skip::Kind;
        let get = |c: usize, k: Kind| skips.get(&(file.to_string(), c, k)).filter(|s| s.granules.len() == ngr).map(|s| &s.granules[gi]);
        self.blooms.iter().any(|(c, hs)| get(*c, Kind::Bloom).is_some_and(|b| !hs.iter().any(|&h| b.may_contain(h))))
            || self.ngrams.iter().any(|(c, hs)| get(*c, Kind::Ngram).is_some_and(|b| !hs.iter().all(|&h| b.may_contain(h))))
    }

    /// The granules of the part's file that may hold matching rows, by the index. Where rows of one
    /// sort key lie on both sides of a granule border, the index and the file may split them
    /// differently (`DashPart::tied`): if one side matches, the other is kept too.
    fn matching(&self, d: &super::index::DashPart) -> Vec<bool> {
        let n = d.granules.len();
        let own: Vec<bool> = d.granules.iter().map(|g| self.may_match(g)).collect();
        let mut keep = own.clone();
        // rows of one key have the same time (and first group), so only the other filters can
        // tell the two sides apart
        let by_group = super::sort_parts_mode() == super::SortParts::Group;
        if self.vals.is_empty() && !self.keys.iter().any(|(j, _)| !by_group || *j != 0) {
            return keep;
        }
        // a granule of a single key passes the match on to its other neighbour
        let single = |g: &super::index::Granule| g.t_lo == g.t_hi && (!by_group || g.g.first().is_none_or(|x| x.as_ref().is_some_and(|x| x.gids.len() == 1)));
        let mut on = false;
        for k in 1..n {
            on = (own[k - 1] || on && single(&d.granules[k - 1])) && (!keep[k] || single(&d.granules[k])) && d.tied(k - 1, by_group);
            keep[k] |= on;
        }
        on = false;
        for k in (1..n).rev() {
            on = (own[k] || on && single(&d.granules[k])) && (!keep[k - 1] || single(&d.granules[k - 1])) && d.tied(k - 1, by_group);
            keep[k - 1] |= on;
        }
        keep
    }

    fn may_match(&self, g: &super::index::Granule) -> bool {
        if g.t_hi < self.t0 || g.t_lo > self.t1 || self.t0 > self.t1 {
            return false;
        }
        for (j, ids) in &self.keys {
            if ids.is_empty() {
                return false;
            }
            if let Some(Some(gt)) = g.g.get(*j) {
                if !gt.gids.iter().any(|x| ids.contains(x)) {
                    return false;
                }
            }
        }
        for &(j, lo, hi) in &self.vals {
            let s = &g.v[j];
            // NaN sorts above every number in SQL comparisons (Arrow's total order, as in DuckDB
            // and PostgreSQL), so `v > x` / `v >= x` can hold on a NaN row; the index counts NULL
            // and NaN together, so a granule holding either is kept for an open upper bound.
            if hi == f64::INFINITY && s.nan > 0 {
                continue;
            }
            // all NaN/NULL: no bounded comparison holds
            if s.nan == g.len as u64 || s.max < lo || s.min > hi {
                return false;
            }
        }
        true
    }

    fn select(&self, d: &super::index::DashPart, file: &str, skips: &Skips) -> Sel {
        let mut r = roaring::RoaringTreemap::new();
        let mut k = 0;
        let use_skips = !(self.blooms.is_empty() && self.ngrams.is_empty());
        let keep = self.matching(d);
        for (gi, g) in d.granules.iter().enumerate() {
            if keep[gi] && !(use_skips && self.skipped_by_index(file, gi, d.granules.len(), skips)) {
                r.insert_range(g.start..g.start + g.len as u64);
                k += 1;
            }
        }
        match k {
            0 => Sel::None,
            // A selection that keeps most of a file costs Vortex more than it saves (its own
            // zone maps prune broad filters): measured on hits, 11% skipped was 1.5x slower.
            k if k * 2 > d.granules.len() => Sel::All,
            k => Sel::Rows(r, k),
        }
    }
}

/// `plan` with each Vortex file named in `sel` reading only those rows.
fn with_selections(plan: Arc<dyn ExecutionPlan>, sel: &HashMap<String, roaring::RoaringTreemap>) -> DFResult<Arc<dyn ExecutionPlan>> {
    use datafusion::datasource::physical_plan::{FileGroup, FileScanConfig, FileScanConfigBuilder};
    use datafusion::datasource::source::DataSourceExec;
    plan.transform_up(|node| {
        let Some(ds) = node.downcast_ref::<DataSourceExec>() else { return Ok(Transformed::no(node)) };
        let Some(cfg) = ds.data_source().downcast_ref::<FileScanConfig>() else { return Ok(Transformed::no(node)) };
        let groups: Vec<FileGroup> = cfg
            .file_groups
            .iter()
            .map(|g| {
                g.iter()
                    .map(|f| match f.object_meta.location.filename().and_then(|n| sel.get(n)) {
                        Some(r) => f.clone().with_extension(vortex_datafusion::VortexAccessPlan::default().with_selection(vortex::scan::selection::Selection::IncludeRoaring(r.clone()))),
                        None => f.clone(),
                    })
                    .collect()
            })
            .collect();
        let cfg = FileScanConfigBuilder::from(cfg.clone()).with_file_groups(groups).build();
        Ok(Transformed::yes(DataSourceExec::from_data_source(cfg) as Arc<dyn ExecutionPlan>))
    })
    .map(|t| t.data)
}

// ---------------------------------------------------------------------------------------------
// Aggregate fast path

#[derive(Clone, Copy, PartialEq)]
enum Agg {
    Count,
    Sum,
    Min,
    Max,
    Avg,
    /// Sample / population variance and standard deviation (from M2).
    VarSamp,
    VarPop,
    StdSamp,
    StdPop,
    /// COUNT(DISTINCT g) / APPROX_DISTINCT(g) of a group column: exact, from dictionary ids.
    Distinct,
}

fn column_name(e: &Expr) -> Option<&str> {
    match e {
        Expr::Column(c) => Some(c.name.as_str()),
        Expr::Cast(c) if c.field.data_type().is_numeric() => column_name(&c.expr),
        Expr::Alias(a) => column_name(&a.expr),
        _ => None,
    }
}

fn lit_i64(v: &ScalarValue, time_type: &DataType) -> Option<i64> {
    use ScalarValue::*;
    match (v, time_type) {
        (Int8(Some(x)), _) => Some(*x as i64),
        (Int16(Some(x)), _) => Some(*x as i64),
        (Int32(Some(x)), _) => Some(*x as i64),
        (Int64(Some(x)), _) => Some(*x),
        (UInt8(Some(x)), _) => Some(*x as i64),
        (UInt16(Some(x)), _) => Some(*x as i64),
        (UInt32(Some(x)), _) => Some(*x as i64),
        (UInt64(Some(x)), _) => i64::try_from(*x).ok(),
        (Date32(Some(x)), DataType::Date32) => Some(*x as i64),
        (TimestampSecond(Some(x), _), DataType::Timestamp(datafusion::arrow::datatypes::TimeUnit::Second, _)) => Some(*x),
        (TimestampMillisecond(Some(x), _), DataType::Timestamp(datafusion::arrow::datatypes::TimeUnit::Millisecond, _)) => Some(*x),
        (TimestampMicrosecond(Some(x), _), DataType::Timestamp(datafusion::arrow::datatypes::TimeUnit::Microsecond, _)) => Some(*x),
        (TimestampNanosecond(Some(x), _), DataType::Timestamp(datafusion::arrow::datatypes::TimeUnit::Nanosecond, _)) => Some(*x),
        _ => None,
    }
}

fn lit_f64(v: &ScalarValue) -> Option<f64> {
    if v.is_null() {
        return None;
    }
    cast_scalar_f64(v)
}

fn cast_scalar_f64(v: &ScalarValue) -> Option<f64> {
    match v.cast_to(&DataType::Float64).ok()? {
        ScalarValue::Float64(Some(x)) => Some(x),
        _ => None,
    }
}

fn next_up(x: f64) -> f64 {
    if x.is_nan() || x == f64::INFINITY {
        return x;
    }
    if x == 0.0 {
        return f64::from_bits(1);
    }
    let b = x.to_bits();
    f64::from_bits(if x > 0.0 { b + 1 } else { b - 1 })
}

fn conjuncts(e: &Expr, out: &mut Vec<Expr>) {
    match e {
        Expr::BinaryExpr(BinaryExpr { left, op: Operator::And, right }) => {
            conjuncts(left, out);
            conjuncts(right, out);
        }
        _ => out.push(e.clone()),
    }
}

struct Plan {
    table: Arc<GTable>,
    req: AggReq,
    /// Group-key filter given as literal values, resolved to ids at execution.
    key_lits: Option<Vec<ScalarValue>>,
    /// Each aggregate, with its argument as `a * value[j] + b` (None: COUNT(*)).
    aggs: Vec<(Agg, Option<(usize, f64, f64)>)>,
    /// The value columns read (each answered by one pass over the index).
    cols: Vec<usize>,
    /// Position of the group column in GROUP BY, if grouped by it.
    g_pos: Option<usize>,
    /// Time buckets in GROUP BY, in GROUP BY order: (position, bucket).
    bins: Vec<(usize, Bin)>,
}

/// A time bucket in GROUP BY, in the time column's units.
#[derive(Clone, Copy, Debug, PartialEq)]
enum Bin {
    /// `date_bin(w, time, origin)`: the start time of each bucket.
    Date { w: i64, origin: i64 },
    /// Integer bucket numbers `(t - o) / w`, capped by `least(.., m)` when given. `below`:
    /// written as `CASE WHEN t < o THEN 0 ELSE .. END`, rows before `o` are bucket 0; without
    /// it the index answers only when no row in range is before `o` (where integer division
    /// truncates toward zero, which is floor there).
    Int { o: i64, w: i64, m: Option<i64>, below: bool },
}

/// An integer literal (possibly cast) as i64.
fn int_lit(e: &Expr) -> Option<i64> {
    let v = match e {
        Expr::Literal(v, _) => v,
        Expr::Cast(c) => match c.expr.as_ref() {
            Expr::Literal(v, _) => v,
            _ => return None,
        },
        _ => return None,
    };
    use ScalarValue::*;
    match v {
        Int8(Some(x)) => Some(*x as i64),
        Int16(Some(x)) => Some(*x as i64),
        Int32(Some(x)) => Some(*x as i64),
        Int64(Some(x)) => Some(*x),
        UInt8(Some(x)) => Some(*x as i64),
        UInt16(Some(x)) => Some(*x as i64),
        UInt32(Some(x)) => Some(*x as i64),
        UInt64(Some(x)) => i64::try_from(*x).ok(),
        _ => None,
    }
}

/// `int_bucket` of an integer GROUP BY expression over the time column; `is_time` says whether
/// an expression is the time column's value (itself, or an exact cast to Int64).
fn int_bucket(e: &Expr, is_time: &dyn Fn(&Expr) -> bool) -> Option<Bin> {
    let strip = |e: &Expr| -> Expr { if let Expr::Alias(a) = e { a.expr.as_ref().clone() } else { e.clone() } };
    let e = strip(e);
    // (t - o) / w, (t + c) / w, t / w with w > 0
    let div = |e: &Expr| -> Option<(i64, i64)> {
        let Expr::BinaryExpr(BinaryExpr { left, op: Operator::Divide, right }) = e else { return None };
        let w = int_lit(right).filter(|&w| w > 0)?;
        if is_time(left) {
            return Some((0, w));
        }
        match left.as_ref() {
            Expr::BinaryExpr(BinaryExpr { left: l, op: Operator::Minus, right: r }) if is_time(l) => Some((int_lit(r)?, w)),
            Expr::BinaryExpr(BinaryExpr { left: l, op: Operator::Plus, right: r }) if is_time(l) => Some((int_lit(r)?.checked_neg()?, w)),
            _ => None,
        }
    };
    // div, or least(div, m) in either argument order
    let capped = |e: &Expr| -> Option<(i64, i64, Option<i64>)> {
        if let Some((o, w)) = div(e) {
            return Some((o, w, None));
        }
        let Expr::ScalarFunction(f) = e else { return None };
        if f.name() != "least" {
            return None;
        }
        let [a, b] = f.args.as_slice() else { return None };
        let ((o, w), m) = match (div(a), int_lit(b), div(b), int_lit(a)) {
            (Some(d), Some(m), _, _) | (_, _, Some(d), Some(m)) => (d, m),
            _ => return None,
        };
        (m >= 0).then_some((o, w, Some(m)))
    };
    if let Some((o, w, m)) = capped(&e) {
        return Some(Bin::Int { o, w, m, below: false });
    }
    // CASE WHEN t < o THEN 0 ELSE capped END
    let Expr::Case(c) = &e else { return None };
    if c.expr.is_some() || c.when_then_expr.len() != 1 {
        return None;
    }
    let (when, then) = &c.when_then_expr[0];
    let Expr::BinaryExpr(BinaryExpr { left, op: Operator::Lt, right }) = when.as_ref() else { return None };
    if !is_time(left) || int_lit(then)? != 0 {
        return None;
    }
    let o2 = int_lit(right)?;
    let (o, w, m) = capped(c.else_expr.as_deref()?)?;
    (o == o2).then_some(Bin::Int { o, w, m, below: true })
}

/// `date_bin(INTERVAL, time column[, origin])` as (stride, origin) in the time column's units.
fn date_bin_args(args: &[Expr], time_name: &str, time_type: &DataType) -> Option<(i64, i64)> {
    use datafusion::arrow::datatypes::TimeUnit;
    let per_unit: i64 = match time_type {
        DataType::Timestamp(TimeUnit::Second, _) => 1_000_000_000,
        DataType::Timestamp(TimeUnit::Millisecond, _) => 1_000_000,
        DataType::Timestamp(TimeUnit::Microsecond, _) => 1_000,
        DataType::Timestamp(TimeUnit::Nanosecond, _) => 1,
        _ => return None,
    };
    let Expr::Literal(stride, _) = args.first()? else { return None };
    let ns: i64 = match stride {
        ScalarValue::IntervalMonthDayNano(Some(v)) if v.months == 0 => (v.days as i64).checked_mul(86_400_000_000_000)?.checked_add(v.nanoseconds)?,
        ScalarValue::IntervalDayTime(Some(v)) => (v.days as i64).checked_mul(86_400_000_000_000)?.checked_add((v.milliseconds as i64).checked_mul(1_000_000)?)?,
        _ => return None,
    };
    if ns <= 0 || ns % per_unit != 0 {
        return None;
    }
    match args.get(1)? {
        Expr::Column(c) if c.name == time_name => {}
        _ => return None,
    }
    let origin = match args.get(2) {
        None => 0,
        Some(Expr::Literal(v, _)) => lit_i64(v, time_type)?,
        Some(_) => return None,
    };
    Some((ns / per_unit, origin))
}

/// `expr` as `a * column + b` for a numeric column (casts, + - * with numeric literals).
fn affine(e: &Expr) -> Option<(&str, f64, f64)> {
    if let Some(n) = column_name(e) {
        return Some((n, 1.0, 0.0));
    }
    match e {
        // Only widening casts: a narrowing or truncating one changes the values.
        Expr::Cast(c) if matches!(c.field.data_type(), DataType::Int64 | DataType::Float64) => affine(&c.expr),
        Expr::Alias(a) => affine(&a.expr),
        Expr::BinaryExpr(BinaryExpr { left, op, right }) => {
            let num = |e: &Expr| match e {
                Expr::Literal(v, _) => lit_f64(v),
                Expr::Cast(c) => match c.expr.as_ref() {
                    Expr::Literal(v, _) => lit_f64(v),
                    _ => None,
                },
                _ => None,
            };
            match (op, num(left), num(right)) {
                (Operator::Plus, None, Some(r)) => affine(left).map(|(n, a, b)| (n, a, b + r)),
                (Operator::Plus, Some(l), None) => affine(right).map(|(n, a, b)| (n, a, b + l)),
                (Operator::Minus, None, Some(r)) => affine(left).map(|(n, a, b)| (n, a, b - r)),
                (Operator::Minus, Some(l), None) => affine(right).map(|(n, a, b)| (n, -a, l - b)),
                (Operator::Multiply, None, Some(r)) if r.is_finite() => affine(left).map(|(n, a, b)| (n, a * r, b * r)),
                (Operator::Multiply, Some(l), None) if l.is_finite() => affine(right).map(|(n, a, b)| (n, a * l, b * l)),
                _ => None,
            }
        }
        _ => None,
    }
}

/// `CAST(column AS Int64|Float64) AS name` where the cast keeps every value: (name, column).
fn widened_alias(e: &Expr, input: &datafusion::common::DFSchema) -> Option<(String, String)> {
    let Expr::Alias(a) = e else { return None };
    let Expr::Cast(c) = a.expr.as_ref() else { return None };
    let Expr::Column(col) = c.expr.as_ref() else { return None };
    let src = input.field_with_unqualified_name(&col.name).ok()?.data_type().clone();
    use DataType::*;
    let exact = match c.field.data_type() {
        Int64 => matches!(src, Int8 | Int16 | Int32 | Int64 | UInt8 | UInt16 | UInt32),
        Float64 => matches!(src, Int8 | Int16 | Int32 | UInt8 | UInt16 | UInt32 | Float32 | Float64),
        _ => false,
    };
    exact.then(|| (a.name.clone(), col.name.clone()))
}

fn match_aggregate(agg: &Aggregate) -> Option<Plan> {
    let mut node = agg.input.as_ref();
    let mut preds = Vec::new();
    // Names given by projections under the aggregate (`CAST(x AS Int64) AS __common_expr_1`,
    // how DataFusion shares a widened column): name -> table column, exact widenings only.
    let mut alias: HashMap<String, String> = HashMap::new();
    // Other expressions named by those projections (`t.ts < 1000 AS __common_expr_1`, how
    // DataFusion shares a subexpression between GROUP BY terms): substituted back below, so
    // every term is matched as written.
    let mut defs: HashMap<String, Expr> = HashMap::new();
    loop {
        match node {
            LogicalPlan::Filter(f) => {
                conjuncts(&f.predicate, &mut preds);
                node = f.input.as_ref();
            }
            LogicalPlan::Projection(p) if p.expr.iter().all(|e| matches!(e, Expr::Column(_) | Expr::Alias(_))) => {
                for e in &p.expr {
                    if let Some((name, col)) = widened_alias(e, p.input.schema()) {
                        let col = alias.get(&col).cloned().unwrap_or(col);
                        alias.insert(name, col);
                    } else if let Expr::Alias(a) = e {
                        if a.expr.is_volatile() {
                            return None;
                        }
                        defs.insert(a.name.clone(), a.expr.as_ref().clone());
                    }
                }
                node = p.input.as_ref()
            }
            LogicalPlan::TableScan(_) => break,
            _ => return None,
        }
    }
    let LogicalPlan::TableScan(scan) = node else { return None };
    if scan.fetch.is_some() {
        return None;
    }
    for f in &scan.filters {
        conjuncts(f, &mut preds);
    }
    // Inexact pushdown leaves each predicate both in the Filter and in the scan: once is enough.
    let mut uniq: Vec<Expr> = Vec::with_capacity(preds.len());
    for p in preds {
        if !uniq.contains(&p) {
            uniq.push(p);
        }
    }
    // names defined by projections, replaced by their definitions (outer ones refer to inner)
    let subst = |e: &Expr| -> Option<Expr> {
        let mut e = e.clone();
        for _ in 0..8 {
            let r = e
                .transform_up(|x| match &x {
                    Expr::Column(c) if c.relation.is_none() && defs.contains_key(&c.name) => Ok(Transformed::yes(defs[&c.name].clone())),
                    _ => Ok(Transformed::no(x)),
                })
                .ok()?;
            if !r.transformed {
                return Some(r.data);
            }
            e = r.data;
        }
        None
    };
    let mut preds = uniq;
    if !defs.is_empty() {
        preds = preds.iter().map(|p| subst(p)).collect::<Option<Vec<_>>>()?;
    }
    let provider = source_as_provider(&scan.source).ok()?;
    let gp = provider.downcast_ref::<GTableProvider>()?;
    let t = gp.table.clone();
    if t.is_replacing() {
        return None;
    }
    let name_of = |i: usize| t.schema.field(i).name().clone();
    let real = |n: &str| alias.get(n).cloned().unwrap_or_else(|| n.to_string());
    let value_idx = |n: &str| {
        let n = real(n);
        t.value_cols.iter().position(|&c| name_of(c) == n)
    };
    // Group keys are compared as stored: never through a cast.
    let group_idx = |n: &str| if alias.contains_key(n) { None } else { t.group_cols.iter().position(|&c| name_of(c) == n) };
    let time_name = name_of(t.time_col);
    let time_type = t.schema.field(t.time_col).data_type().clone();

    let mut req = AggReq::default();
    // GROUP BY: at most one group column (also `g AS alias1`, how DataFusion plans
    // COUNT(DISTINCT g)) and time buckets (`date_bin` of the time column, or integer bucket
    // numbers of it), in any order.
    let mut g_pos = None;
    let mut bins: Vec<(usize, Bin)> = Vec::new();
    let is_time = |e: &Expr| -> bool {
        match e {
            Expr::Column(c) => real(&c.name) == time_name,
            // exact casts of an integer or timestamp time column to Int64 (its stored value)
            Expr::Cast(c) if *c.field.data_type() == DataType::Int64 => {
                matches!(c.expr.as_ref(), Expr::Column(col) if real(&col.name) == time_name)
                    && matches!(
                        time_type,
                        DataType::Int8 | DataType::Int16 | DataType::Int32 | DataType::Int64 | DataType::UInt8 | DataType::UInt16 | DataType::UInt32 | DataType::Timestamp(_, _)
                    )
            }
            _ => false,
        }
    };
    for (pos, e) in agg.group_expr.iter().enumerate() {
        let e = match e {
            Expr::Alias(a) => a.expr.as_ref(),
            e => e,
        };
        let resolved;
        let e = if defs.is_empty() { e } else {
            resolved = subst(e)?;
            &resolved
        };
        match e {
            Expr::Column(c) if g_pos.is_none() => {
                req.g = Some(group_idx(&c.name)?);
                g_pos = Some(pos);
            }
            Expr::ScalarFunction(f) if f.name() == "date_bin" => {
                let (w, o) = date_bin_args(&f.args, &time_name, &time_type)?;
                bins.push((pos, Bin::Date { w, origin: o }));
            }
            e => bins.push((pos, int_bucket(e, &is_time)?)),
        }
    }
    let mut aggs = Vec::new();
    let mut cols: Vec<usize> = Vec::new();
    for e in &agg.aggr_expr {
        let e = match e {
            Expr::Alias(a) => a.expr.as_ref(),
            e => e,
        };
        let Expr::AggregateFunction(AggregateFunction { func, params }) = e else { return None };
        if params.filter.is_some() || !params.order_by.is_empty() {
            return None;
        }
        let distinct_of = |args: &[Expr]| -> Option<usize> {
            let [Expr::Column(c)] = args else { return None };
            group_idx(&c.name)
        };
        if (params.distinct && func.name() == "count") || func.name() == "approx_distinct" {
            let j = distinct_of(&params.args)?;
            if !agg.group_expr.is_empty() || req.g.is_some_and(|g| g != j) {
                return None;
            }
            req.g = Some(j);
            aggs.push((Agg::Distinct, None));
            continue;
        }
        if params.distinct {
            return None;
        }
        let a = match func.name() {
            "count" => Agg::Count,
            "sum" => Agg::Sum,
            "min" => Agg::Min,
            "max" => Agg::Max,
            "avg" => Agg::Avg,
            "var" | "var_samp" | "variance" => Agg::VarSamp,
            "var_pop" | "variance_pop" => Agg::VarPop,
            "stddev" | "stddev_samp" => Agg::StdSamp,
            "stddev_pop" => Agg::StdPop,
            _ => return None,
        };
        let arg = match (a, params.args.as_slice()) {
            (Agg::Count, []) => None,
            (Agg::Count, [Expr::Literal(v, _)]) if !v.is_null() => None,
            // COUNT(value column): its non-NULL rows; columns holding NULL/NaN are refused at
            // execution, so it is the row count (how DataFusion rewrites SUM(x + 1)).
            (Agg::Count, [arg]) => {
                let j = value_idx(column_name(arg)?)?;
                if !cols.contains(&j) {
                    cols.push(j);
                }
                None
            }
            (Agg::Count, _) => return None,
            (_, [arg]) => {
                let (n, ka, kb) = affine(arg)?;
                let j = value_idx(n)?;
                if !cols.contains(&j) {
                    cols.push(j);
                }
                Some((j, ka, kb))
            }
            _ => return None,
        };
        aggs.push((a, arg));
    }
    let mut vcol: Option<usize> = None;
    let mut key_lits: Option<Vec<ScalarValue>> = None;
    let (mut t0, mut t1) = (i64::MIN, i64::MAX);
    for p in &preds {
        match p {
            Expr::BinaryExpr(BinaryExpr { left, op, right }) if *op != Operator::Or => {
                // A value column compared after an exact widening to f64 (`CAST(i16 AS DOUBLE) >= x`,
                // how a float literal meets an integer column) is compared as the column itself.
                let widened = |e: &Expr| -> Option<String> {
                    let Expr::Cast(c) = e else { return None };
                    let Expr::Column(col) = c.expr.as_ref() else { return None };
                    value_idx(&col.name)?;
                    let src = t.schema.field_with_name(&col.name).ok()?.data_type().clone();
                    let exact = matches!(
                        src,
                        DataType::Int8 | DataType::Int16 | DataType::Int32 | DataType::UInt8 | DataType::UInt16 | DataType::UInt32 | DataType::Float32 | DataType::Float64
                    );
                    (exact && *c.field.data_type() == DataType::Float64).then(|| col.name.clone())
                };
                let (col, op, lit) = match (left.as_ref(), right.as_ref()) {
                    (Expr::Column(c), Expr::Literal(v, _)) => (c.name.clone(), *op, v),
                    (Expr::Literal(v, _), Expr::Column(c)) => (c.name.clone(), op.swap()?, v),
                    (e, Expr::Literal(v, _)) => (widened(e)?, *op, v),
                    (Expr::Literal(v, _), e) => (widened(e)?, op.swap()?, v),
                    _ => return None,
                };
                let col = col.as_str();
                if col == time_name {
                    let x = lit_i64(lit, &time_type)?;
                    match op {
                        Operator::Gt => t0 = t0.max(x.checked_add(1)?),
                        Operator::GtEq => t0 = t0.max(x),
                        Operator::Lt => t1 = t1.min(x.checked_sub(1)?),
                        Operator::LtEq => t1 = t1.min(x),
                        Operator::Eq => {
                            t0 = t0.max(x);
                            t1 = t1.min(x);
                        }
                        _ => return None,
                    }
                } else if let Some(j) = value_idx(col) {
                    // The value filter is applied to the aggregated column: aggregates over other
                    // columns under it are not answered here.
                    if vcol.is_some_and(|v| v != j) || req.vmin.is_some() || cols.iter().any(|&c| c != j) {
                        return None;
                    }
                    vcol = Some(j);
                    req.v = j;
                    let x = lit_f64(lit)?;
                    req.vmin = Some(match op {
                        Operator::GtEq => x,
                        Operator::Gt => next_up(x),
                        _ => return None,
                    });
                } else if let (Some(j), Operator::Eq) = (group_idx(col), op) {
                    if req.g.is_some_and(|g| g != j) || key_lits.is_some() {
                        return None;
                    }
                    req.g = Some(j);
                    key_lits = Some(vec![lit.clone()]);
                } else {
                    return None;
                }
            }
            Expr::Between(b) if !b.negated => {
                let Expr::Column(c) = b.expr.as_ref() else { return None };
                let (Expr::Literal(lo, _), Expr::Literal(hi, _)) = (b.low.as_ref(), b.high.as_ref()) else { return None };
                if c.name != time_name {
                    return None;
                }
                t0 = t0.max(lit_i64(lo, &time_type)?);
                t1 = t1.min(lit_i64(hi, &time_type)?);
            }
            // `g = a OR g = b ...` (how IN lists arrive after optimization)
            Expr::BinaryExpr(BinaryExpr { op: Operator::Or, .. }) => {
                fn ors(e: &Expr, out: &mut Vec<Expr>) {
                    match e {
                        Expr::BinaryExpr(BinaryExpr { left, op: Operator::Or, right }) => {
                            ors(left, out);
                            ors(right, out);
                        }
                        _ => out.push(e.clone()),
                    }
                }
                let mut alts = Vec::new();
                ors(p, &mut alts);
                let mut col: Option<String> = None;
                let mut ks = Vec::new();
                for a in &alts {
                    let Expr::BinaryExpr(BinaryExpr { left, op: Operator::Eq, right }) = a else { return None };
                    let (c, v) = match (left.as_ref(), right.as_ref()) {
                        (Expr::Column(c), Expr::Literal(v, _)) | (Expr::Literal(v, _), Expr::Column(c)) => (c.name.clone(), v.clone()),
                        _ => return None,
                    };
                    if col.as_ref().is_some_and(|x| *x != c) {
                        return None;
                    }
                    col = Some(c);
                    ks.push(v);
                }
                let j = group_idx(col.as_deref()?)?;
                if req.g.is_some_and(|g| g != j) || key_lits.is_some() {
                    return None;
                }
                req.g = Some(j);
                key_lits = Some(ks);
            }
            Expr::InList(l) if !l.negated => {
                let Expr::Column(c) = l.expr.as_ref() else { return None };
                let j = group_idx(&c.name)?;
                if req.g.is_some_and(|g| g != j) || key_lits.is_some() {
                    return None;
                }
                req.g = Some(j);
                let mut ks = Vec::new();
                for e in &l.list {
                    let Expr::Literal(v, _) = e else { return None };
                    ks.push(v.clone());
                }
                key_lits = Some(ks);
            }
            _ => return None,
        }
    }
    // A key filter on a column the query does not group by: group by it internally, then sum.
    if key_lits.is_some() && agg.group_expr.is_empty() {
        // handled at execution: cells are collapsed
    }
    req.t0 = (t0 != i64::MIN).then_some(t0);
    req.t1 = (t1 != i64::MAX).then_some(t1);
    if let Some(j) = vcol {
        if !cols.contains(&j) {
            cols.push(j);
        }
    }
    req.v = cols.first().copied().unwrap_or(0);
    req.m2 = aggs.iter().any(|(a, _)| matches!(a, Agg::VarSamp | Agg::VarPop | Agg::StdSamp | Agg::StdPop));
    if bins.len() > 3 {
        return None;
    }
    Some(Plan { table: t, req, key_lits, aggs, cols, g_pos, bins })
}

fn key_of_scalar(v: &ScalarValue) -> Option<Key> {
    if v.is_null() {
        return Some(Key::Null);
    }
    if let Ok(ScalarValue::Int64(Some(i))) = v.cast_to(&DataType::Int64) {
        if v.data_type().is_integer() || matches!(v.data_type(), DataType::Boolean | DataType::Date32) {
            return Some(Key::I(i));
        }
    }
    match v {
        ScalarValue::Utf8(Some(s)) | ScalarValue::LargeUtf8(Some(s)) | ScalarValue::Utf8View(Some(s)) => Some(Key::S(s.clone())),
        _ => None,
    }
}

/// Group key values as an array of type `dt`.
fn keys_array(keys: &[Key], dt: &DataType) -> Option<ArrayRef> {
    let ints = keys.iter().all(|k| matches!(k, Key::I(_) | Key::Null));
    let a: ArrayRef = if ints {
        Arc::new(Int64Array::from(keys.iter().map(|k| if let Key::I(i) = k { Some(*i) } else { None }).collect::<Vec<_>>()))
    } else {
        Arc::new(StringArray::from(keys.iter().map(|k| if let Key::S(s) = k { Some(s.as_str()) } else { None }).collect::<Vec<_>>()))
    };
    let a = if ints && matches!(dt, DataType::Date32) { cast(&a, &DataType::Int32).ok()? } else { a };
    cast(&a, dt).ok()
}

fn execute(agg: &Aggregate, p: &Plan, explain: &mut Vec<String>) -> Result<Option<LogicalPlan>, String> {
    let started = std::time::Instant::now();
    let t = &p.table;
    let snap = t.read();
    let view = snap.view();
    // SQL sums over NaN or NULL are NaN / skip NULL; the index keeps NULL as NaN and skips both:
    // only use it when the aggregated value columns have neither.
    // The value filter's column too: the index's `vmin` skips NaN rows, but `v >= x` holds on NaN
    // in SQL (NaN sorts above every number).
    for &j in p.cols.iter().chain(p.req.vmin.map(|_| p.req.v).as_slice()) {
        if view.parts.iter().any(|d| d.granules.iter().any(|g| g.v[j].nan > 0)) || view.tail.iter().any(|c| c.v[j].iter().any(|x| x.is_nan())) {
            return Ok(None);
        }
    }
    let mut req = p.req.clone();
    req.count_only = p.cols.is_empty() && req.vmin.is_none();
    if let (Some(g), Some(lits)) = (req.g, &p.key_lits) {
        let d = t.dict(g);
        let mut ids = Vec::new();
        for l in lits {
            let Some(k) = key_of_scalar(l) else { return Ok(None) };
            if let Some(&id) = d.ids.get(&k) {
                ids.push(id);
            }
        }
        req.keys = Some(ids);
    }
    let groups = req.g.map_or(1, |g| t.group_count(g));
    // Time buckets: each becomes an index bucket over the rows in range, and a map from the
    // index's bucket number to the value SQL gives (a start time, or a bucket number).
    // `value(k)` = start + k * step, capped at `cap`.
    let mut bin_vals: Vec<(i64, i64, i64)> = Vec::new();
    if !p.bins.is_empty() {
        let Some((lo, hi)) = super::index::time_range(&view) else { return Ok(None) };
        let (lo, hi) = (lo.max(req.t0.unwrap_or(i64::MIN)), hi.min(req.t1.unwrap_or(i64::MAX)));
        // buckets of `w` from the `origin`-aligned start of the rows in range: (o, base, last)
        let aligned = |origin: i64, w: i64| -> Option<(i64, i64, i64)> {
            let k = lo.checked_sub(origin)?.div_euclid(w);
            let o = origin.checked_add(k.checked_mul(w)?)?;
            Some((o, k, (hi - o) / w))
        };
        let mut cells: u64 = 1;
        for &(_, b) in &p.bins {
            let (bucket, val) = match b {
                _ if lo > hi => (super::index::Bucket { o: 0, w: 1, m: 0 }, (0, 0, 0)),
                Bin::Date { w, origin } => {
                    let Some((o, _, m)) = aligned(origin, w) else { return Ok(None) };
                    (super::index::Bucket { o, w, m }, (o, w, i64::MAX))
                }
                Bin::Int { o, w, m, .. } if lo >= o => {
                    // no row before `o`: number the buckets from the first one in range
                    let Some((o2, base, last)) = aligned(o, w) else { return Ok(None) };
                    let cap = m.unwrap_or(i64::MAX);
                    if base > cap {
                        (super::index::Bucket { o: o2, w, m: 0 }, (cap, 0, cap))
                    } else {
                        (super::index::Bucket { o: o2, w, m: last.min(cap - base) }, (base, 1, cap))
                    }
                }
                Bin::Int { o, w, m, below: true } => {
                    let last = if hi < o { 0 } else { (hi - o) / w };
                    (super::index::Bucket { o, w, m: last.min(m.unwrap_or(i64::MAX)) }, (0, 1, i64::MAX))
                }
                // rows before `o` divide toward zero: not a bucket of the index
                Bin::Int { .. } => return Ok(None),
            };
            cells = cells.saturating_mul(bucket.m as u64 + 1);
            req.buckets.push(bucket);
            bin_vals.push(val);
        }
        if cells > 50_000_000 {
            return Ok(None);
        }
    }
    // One pass per value column (the first also gives the counts); cells line up by (group, bucket).
    let first = p.cols.first().copied().unwrap_or(req.v);
    req.v = first;
    // over the memory budget: DataFusion answers instead (it spills)
    let too_large = |e: &String| e == super::index::TOO_MANY_CELLS;
    let (cells, mut st) = match super::index::agg(&view, &req, groups) {
        Err(e) if too_large(&e) => return Ok(None),
        r => r?,
    };
    let mut other: HashMap<usize, HashMap<(u32, usize), super::index::Acc>> = HashMap::new();
    for &j in p.cols.iter().skip(1) {
        let mut rj = req.clone();
        rj.v = j;
        let (cj, sj) = match super::index::agg(&view, &rj, groups) {
            Err(e) if too_large(&e) => return Ok(None),
            r => r?,
        };
        st.granules_from_totals += sj.granules_from_totals;
        st.granules_scanned += sj.granules_scanned;
        other.insert(j, cj.into_vec().into_iter().map(|(g, b, a)| ((g, b), a)).collect());
    }
    let granules_total: usize = view.parts.iter().map(|d| d.granules.len()).sum::<usize>() + view.tail.len();
    explain.push(format!(
        "{{\"table\":\"{}\",\"aggregates\":[{}],\"group_by\":{},\"time_from\":{},\"time_to\":{},\"value_min\":{},\"granules_total\":{granules_total},\"granules_from_totals\":{},\"granules_scanned\":{},\"ms\":{:.3}}}",
        crate::server::json_escape(&t.name),
        p.aggs.iter().map(|(a, _)| format!("\"{}\"", match a { Agg::Count => "count", Agg::Sum => "sum", Agg::Min => "min", Agg::Max => "max", Agg::Avg => "avg", Agg::VarSamp => "var_samp", Agg::VarPop => "var_pop", Agg::StdSamp => "stddev_samp", Agg::StdPop => "stddev_pop", Agg::Distinct => "count_distinct" })).collect::<Vec<_>>().join(","),
        req.g.map_or("null".to_string(), |g| format!("\"{}\"", crate::server::json_escape(&t.spec.groups[g]))),
        req.t0.map_or("null".to_string(), |x| x.to_string()),
        req.t1.map_or("null".to_string(), |x| x.to_string()),
        req.vmin.filter(|x| x.is_finite()).map_or("null".to_string(), |x| x.to_string()),
        st.granules_from_totals,
        st.granules_scanned,
        started.elapsed().as_secs_f64() * 1e3,
    ));
    // Per cell: the accumulator of each value column read.
    let col_pos = |j: usize| p.cols.iter().position(|&c| c == j).unwrap();
    let mut cells: Vec<(u32, usize, Vec<super::index::Acc>)> = cells
        .into_vec()
        .into_iter()
        .map(|(g, b, a)| {
            let mut accs = vec![a];
            for &j in p.cols.iter().skip(1) {
                accs.push(other[&j].get(&(g, b)).cloned().unwrap_or_default());
            }
            (g, b, accs)
        })
        .collect();
    let grouped = !agg.group_expr.is_empty();
    let by_g = p.g_pos.is_some();
    // distinct non-NULL keys among the cells with rows (before they are collapsed)
    let distinct = req.g.map(|g| {
        let d = t.dict(g);
        let mut seen: std::collections::HashSet<u32> = std::collections::HashSet::new();
        for c in &cells {
            if c.2[0].count > 0 && d.keys[c.0 as usize] != Key::Null {
                seen.insert(c.0);
            }
        }
        seen.len() as i64
    });
    if !by_g {
        // collapse group ids (a key filter grouped internally): one cell per bucket
        let mut per: std::collections::BTreeMap<usize, Vec<super::index::Acc>> = std::collections::BTreeMap::new();
        for (_, b, a) in &cells {
            let accs = per.entry(*b).or_insert_with(|| vec![super::index::Acc::default(); p.cols.len().max(1)]);
            for (acc, a) in accs.iter_mut().zip(a) {
                acc.merge_acc(a);
            }
        }
        cells = per.into_iter().map(|(b, a)| (0, b, a)).collect();
        if !grouped && cells.is_empty() {
            cells = vec![(0, 0, vec![super::index::Acc::default(); p.cols.len().max(1)])];
        }
    }
    let schema = agg.schema.as_arrow();
    let n = cells.len();
    let mut cols: Vec<ArrayRef> = Vec::new();
    let mut fi = 0;
    if grouped {
        for pos in 0..agg.group_expr.len() {
            if p.g_pos == Some(pos) {
                let d = t.dict(req.g.unwrap());
                let keys: Vec<Key> = cells.iter().map(|c| d.keys[c.0 as usize].clone()).collect();
                let Some(a) = keys_array(&keys, schema.field(pos).data_type()) else { return Ok(None) };
                cols.push(a);
            } else if let Some(k) = p.bins.iter().position(|b| b.0 == pos) {
                // the cell's bucket number of bucket k (row-major over req.buckets)
                let stride: usize = req.buckets[k + 1..].iter().map(|b| b.m as usize + 1).product();
                let size = req.buckets[k].m as usize + 1;
                let (start, step, cap) = bin_vals[k];
                let vals: ArrayRef = Arc::new(Int64Array::from(cells.iter().map(|c| (start + ((c.1 / stride) % size) as i64 * step).min(cap)).collect::<Vec<_>>()));
                cols.push(cast(&vals, schema.field(pos).data_type()).map_err(|e| e.to_string())?);
            } else {
                return Ok(None);
            }
        }
        fi = agg.group_expr.len();
    }
    const EXACT: f64 = 9.007_199_254_740_992e15;
    for (k, (a, arg)) in p.aggs.iter().enumerate() {
        let f = schema.field(fi + k);
        let (j, ka, kb) = arg.unwrap_or((first, 1.0, 0.0));
        let acc = |c: &(u32, usize, Vec<super::index::Acc>)| c.2[if p.cols.is_empty() { 0 } else { col_pos(j) }].clone();
        let col: ArrayRef = match a {
            Agg::Count => cast(&(Arc::new(Int64Array::from(cells.iter().map(|c| c.2[0].count as i64).collect::<Vec<_>>())) as ArrayRef), f.data_type()).map_err(|e| e.to_string())?,
            Agg::Distinct => {
                let n = distinct.ok_or("distinct without a group column")?;
                cast(&(Arc::new(Int64Array::from(vec![n; cells.len()])) as ArrayRef), f.data_type()).map_err(|e| e.to_string())?
            }
            Agg::VarSamp | Agg::VarPop | Agg::StdSamp | Agg::StdPop => {
                let mut v = Vec::with_capacity(cells.len());
                for c in &cells {
                    let x = acc(c);
                    let (n, sample) = (x.vn as f64, matches!(a, Agg::VarSamp | Agg::StdSamp));
                    if x.vn > 0 && x.m2.is_nan() {
                        return Ok(None); // a part written before M2 was stored
                    }
                    // VAR(a*x + b) = a^2 VAR(x); like DataFusion, NULL below 2 (sample) / 1 values.
                    let var = (x.vn > sample as u64).then(|| ka * ka * x.m2.max(0.0) / if sample { n - 1.0 } else { n });
                    v.push(if matches!(a, Agg::StdSamp | Agg::StdPop) { var.map(f64::sqrt) } else { var });
                }
                if *f.data_type() != DataType::Float64 {
                    return Ok(None);
                }
                Arc::new(Float64Array::from(v))
            }
            Agg::Avg => Arc::new(Float64Array::from(cells.iter().map(|c| { let x = acc(c); (x.count > 0).then(|| (ka * x.sum + kb * x.count as f64) / x.count as f64) }).collect::<Vec<_>>())),
            Agg::Sum | Agg::Min | Agg::Max => {
                let mut inexact = false;
                let v: Vec<Option<f64>> = cells
                    .iter()
                    .map(|c| {
                        let x = acc(c);
                        (x.count > 0).then(|| match a {
                            // SUM(a*x + b) = a*SUM(x) + b*COUNT(x); every term must stay exact.
                            Agg::Sum => {
                                let (s, n) = (ka * x.sum, kb * x.count as f64);
                                inexact |= x.sum.abs() >= EXACT || s.abs() >= EXACT || n.abs() >= EXACT;
                                s + n
                            }
                            Agg::Min => if ka >= 0.0 { ka * x.min + kb } else { ka * x.max + kb },
                            _ => if ka >= 0.0 { ka * x.max + kb } else { ka * x.min + kb },
                        })
                    })
                    .collect();
                // An integer SUM is exact in f64 only below 2^53.
                if f.data_type().is_integer() && (inexact || v.iter().flatten().any(|x| x.abs() >= EXACT)) {
                    return Ok(None);
                }
                if matches!(f.data_type(), DataType::Decimal128(..) | DataType::Decimal256(..)) {
                    return Ok(None);
                }
                let a: ArrayRef = Arc::new(Float64Array::from(v));
                cast(&a, f.data_type()).map_err(|e| e.to_string())?
            }
        };
        cols.push(col);
    }
    let _ = n;
    // A few rows stay literal rows (a plan with no table scan, which skips the heavy-query
    // queue); more go in as one in-memory batch: planning thousands of literal rows costs far
    // more than the aggregation (60 ms for 9,040 groups).
    if (1..=256).contains(&cells.len()) {
        let rows: Vec<Vec<Expr>> = (0..cells.len())
            .map(|r| cols.iter().map(|c| ScalarValue::try_from_array(c, r).map(|v| Expr::Literal(v, None))).collect::<DFResult<Vec<_>>>())
            .collect::<DFResult<_>>()
            .map_err(|e| e.to_string())?;
        return Ok(Some(LogicalPlan::Values(Values { schema: agg.schema.clone(), values: rows })));
    }
    // Columns named c0, c1, .. in the batch, projected to the aggregate's names.
    let mem_schema = Arc::new(Schema::new(cols.iter().enumerate().map(|(i, c)| Field::new(format!("c{i}"), c.data_type().clone(), true)).collect::<Vec<_>>()));
    let batches = if cells.is_empty() { vec![] } else { vec![RecordBatch::try_new(mem_schema.clone(), cols).map_err(|e| e.to_string())?] };
    let mt = MemTable::try_new(mem_schema, vec![batches]).map_err(|e| e.to_string())?;
    let scan = datafusion::logical_expr::LogicalPlanBuilder::scan("__speedy_index", provider_as_source(Arc::new(mt)), None).map_err(|e| e.to_string())?.build().map_err(|e| e.to_string())?;
    let exprs: Vec<Expr> = scan
        .schema()
        .columns()
        .into_iter()
        .zip(agg.schema.iter())
        .map(|(c, (q, f))| Expr::Column(c).alias_qualified(q.cloned(), f.name()))
        .collect();
    Ok(Some(datafusion::logical_expr::LogicalPlanBuilder::from(scan).project(exprs).and_then(|b| b.build()).map_err(|e| e.to_string())?))
}

/// Replaces index-answerable aggregates over general tables. Returns the plan and how many
/// aggregates were answered from the index.
pub fn rewrite_plan(plan: LogicalPlan) -> DFResult<(LogicalPlan, usize)> {
    rewrite_plan_explained(plan).map(|(p, n, _)| (p, n))
}

/// `rewrite_plan`, also describing each aggregate the index answered (JSON objects: table,
/// aggregates, filters, granules from stored totals and scanned, ms) for EXPLAIN.
pub fn rewrite_plan_explained(plan: LogicalPlan) -> DFResult<(LogicalPlan, usize, Vec<String>)> {
    let mut used = 0;
    let mut explain = Vec::new();
    // SPEEDYDB_NO_INDEX=1: never answer from the index (for comparisons)
    // (nor in a SERIALIZABLE transaction, which the scan refuses)
    let serial = crate::sql::apptables::VIEW.try_with(|v| v.reads.is_some()).unwrap_or(false);
    if serial || std::env::var("SPEEDYDB_NO_INDEX").is_ok_and(|v| v == "1") {
        return Ok((plan, 0, explain));
    }
    let out = plan.transform_up(|node| {
        if let LogicalPlan::Aggregate(agg) = &node {
            if let Some(p) = match_aggregate(agg) {
                if let Some(new) = execute(agg, &p, &mut explain).map_err(df_err)? {
                    used += 1;
                    return Ok(Transformed::yes(new));
                }
            }
        }
        Ok(Transformed::no(node))
    })?;
    Ok((out.data, used, explain))
}

// ---------------------------------------------------------------------------------------------
// ASOF JOIN

/// `asof_join('left', 'right', 'time', 'by')`: every left row, plus the columns of the last
/// right row with the same `by` and right.time <= left.time (NULLs when there is none). Right
/// columns whose names clash with left ones are prefixed `right_`. `by` may be '' (no key).
pub struct AsofJoin {
    /// The context it is registered in, weakly: a strong one is a cycle (the context holds this
    /// function), and the context with every table registered in it, files open, would never be
    /// freed.
    context: Box<dyn Fn() -> Option<SessionContext> + Send + Sync>,
}

impl AsofJoin {
    pub fn new(ctx: &SessionContext) -> Self {
        let state = ctx.state_weak_ref();
        Self { context: Box::new(move || state.upgrade().map(|s| SessionContext::new_with_state(s.read().clone()))) }
    }
}

impl std::fmt::Debug for AsofJoin {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("AsofJoin")
    }
}

pub(super) fn str_arg(e: &Expr) -> DFResult<String> {
    match e {
        Expr::Literal(ScalarValue::Utf8(Some(s)) | ScalarValue::Utf8View(Some(s)) | ScalarValue::LargeUtf8(Some(s)), _) => Ok(s.clone()),
        _ => Err(DataFusionError::Plan("asof_join takes string literals: asof_join('left', 'right', 'time', 'by')".into())),
    }
}

impl TableFunctionImpl for AsofJoin {
    fn call_with_args(&self, args: datafusion::catalog::TableFunctionArgs) -> DFResult<Arc<dyn TableProvider>> {
        let a = args.exprs();
        if a.len() < 3 || a.len() > 4 {
            return Err(DataFusionError::Plan("asof_join('left', 'right', 'time' [, 'by'])".into()));
        }
        let (l, r, tcol) = (str_arg(&a[0])?, str_arg(&a[1])?, str_arg(&a[2])?);
        let by = if a.len() == 4 { str_arg(&a[3])? } else { String::new() };
        let ctx = (self.context)().ok_or_else(|| DataFusionError::Internal("asof_join: the SQL context is gone".into()))?;
        let (ls, rs) = std::thread::scope(|s| {
            s.spawn(|| {
                let rt = tokio::runtime::Builder::new_current_thread().build().map_err(|e| DataFusionError::External(Box::new(e)))?;
                rt.block_on(async {
                    let ls = ctx.table_provider(l.as_str()).await?.schema();
                    let rs = ctx.table_provider(r.as_str()).await?.schema();
                    Ok::<_, DataFusionError>((ls, rs))
                })
            })
            .join()
            .map_err(|_| DataFusionError::Internal("asof_join schema lookup panicked".into()))?
        })?;
        ls.index_of(&tcol)?;
        rs.index_of(&tcol)?;
        if !by.is_empty() {
            ls.index_of(&by)?;
            rs.index_of(&by)?;
        }
        let mut fields: Vec<Field> = ls.fields().iter().map(|f| f.as_ref().clone()).collect();
        let mut right_cols = Vec::new();
        for (i, f) in rs.fields().iter().enumerate() {
            if f.name() == &by {
                continue;
            }
            let name = if ls.index_of(f.name()).is_ok() { format!("right_{}", f.name()) } else { f.name().clone() };
            fields.push(Field::new(name, f.data_type().clone(), true));
            right_cols.push(i);
        }
        Ok(Arc::new(AsofProvider { ctx, left: l, right: r, time: tcol, by, schema: Arc::new(Schema::new(fields)), right_cols }))
    }
}

/// ASOF joins answered from the indexes (for tests and `/metrics`).
pub static ASOF_FROM_INDEX: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(0);

/// One side of an ASOF join read from a general table's index.
struct IndexSide {
    t: Vec<i64>,
    /// Value columns by schema position.
    v: Vec<(usize, Vec<f64>)>,
    /// Group ids in the table's own dictionary.
    g: Vec<u32>,
    /// Rows per source (parts, then the tail), in order.
    lens: Vec<usize>,
}

/// The general table behind `name`, when it can serve an ASOF side from its index: `time` is
/// its time column (Int64 or a timestamp), `by` its first group column, and every other column
/// in `need` a Float64 value column. Returns the table and those value columns' index slots.
async fn index_table(ctx: &SessionContext, name: &str, time: &str, by: &str, need: &[usize]) -> DFResult<Option<(Arc<GTable>, Vec<(usize, usize)>)>> {
    let p = ctx.table_provider(name).await?;
    let Some(gp) = p.downcast_ref::<GTableProvider>() else { return Ok(None) };
    let t = gp.table.clone();
    let s = t.schema.clone();
    if s.field(t.time_col).name() != time || !matches!(s.field(t.time_col).data_type(), DataType::Int64 | DataType::Timestamp(..)) {
        return Ok(None);
    }
    if t.group_cols.first().is_none_or(|&g| s.field(g).name() != by) {
        return Ok(None);
    }
    let mut vals = Vec::new();
    for &c in need {
        if c == t.time_col || c == t.group_cols[0] {
            continue;
        }
        match t.value_cols.iter().position(|&v| v == c) {
            Some(j) if s.field(c).data_type() == &DataType::Float64 => vals.push((c, j)),
            _ => return Ok(None),
        }
    }
    Ok(Some((t, vals)))
}

fn read_side(t: &GTable, vals: &[(usize, usize)]) -> Result<Option<IndexSide>, String> {
    let snap = t.read();
    let js: Vec<usize> = vals.iter().map(|x| x.1).collect();
    let (tt, v, g, clean, lens) = super::index::read_columns(&snap.view(), &js, 0)?;
    if !clean {
        return Ok(None);
    }
    Ok(Some(IndexSide { t: tt, v: vals.iter().map(|x| x.0).zip(v).collect(), g, lens }))
}

/// ASOF joins run as sorted streams (tests).
pub static ASOF_STREAMED: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(0);

/// Left tables whose ASOF joins always stream (tests: per name, so parallel tests keep theirs).
#[cfg(test)]
pub static FORCE_STREAM: std::sync::Mutex<std::collections::BTreeSet<String>> = std::sync::Mutex::new(std::collections::BTreeSet::new());

impl AsofProvider {
    /// Whether the in-memory join would take over a quarter of the memory budget (both sides'
    /// needed columns, about 16 bytes a value): then it streams. SPEEDYDB_ASOF_STREAM=always or
    /// never decides instead.
    async fn too_big(&self, lneed: &[usize], rneed: &[usize]) -> DFResult<bool> {
        match std::env::var("SPEEDYDB_ASOF_STREAM").as_deref() {
            Ok("always") | Ok("1") => return Ok(true),
            Ok("never") | Ok("0") => return Ok(false),
            _ => {}
        }
        #[cfg(test)]
        if FORCE_STREAM.lock().unwrap().contains(&self.left) {
            return Ok(true);
        }
        let rows = |t: String| async move {
            let b = self.ctx.sql(&format!("SELECT COUNT(*) FROM \"{}\"", t.replace('"', "\"\""))).await?.collect().await?;
            let n = b.first().and_then(|b| b.column(0).as_any().downcast_ref::<Int64Array>().map(|a| a.value(0))).unwrap_or(0);
            Ok::<u64, DataFusionError>(n.max(0) as u64)
        };
        let (l, r) = (rows(self.left.clone()).await?, rows(self.right.clone()).await?);
        let bytes = l * (lneed.len() as u64 + 1) * 16 + r * (rneed.len() as u64 + 1) * 16;
        Ok(bytes > super::budget::budget().cap() as u64 / 4)
    }

    /// The join answered from both tables' indexes (no Vortex decode, no string keys), or None
    /// when a side is not a general table that can serve it, or holds NULL/NaN values.
    async fn from_index(&self, proj: &[usize], nl: usize, ls: &SchemaRef, rs: &SchemaRef, lneed: &[usize], rneed: &[usize]) -> DFResult<Option<RecordBatch>> {
        if self.by.is_empty() {
            return Ok(None);
        }
        let Some((lt, lvals)) = index_table(&self.ctx, &self.left, &self.time, &self.by, lneed).await? else { return Ok(None) };
        let Some((rt, rvals)) = index_table(&self.ctx, &self.right, &self.time, &self.by, rneed).await? else { return Ok(None) };
        // The key column itself is only in the index as dictionary ids: not served here.
        if proj.iter().any(|&p| p < nl && ls.field(ls.index_of(self.schema.field(p).name()).unwrap_or(usize::MAX).min(ls.fields().len() - 1)).name() == &self.by) {
            return Ok(None);
        }
        let e = |s: String| DataFusionError::Execution(s);
        let t0 = std::time::Instant::now();
        let (l, r) = rayon::join(|| read_side(&lt, &lvals), || read_side(&rt, &rvals));
        let t_read = t0.elapsed();
        let (Some(l), Some(r)) = (l.map_err(e)?, r.map_err(e)?) else { return Ok(None) };
        // Left ids to right ids through the dictionaries; NULL keys and keys the right side
        // lacks get `none`, which no right row has.
        let (ld, rd) = (lt.dict(0), rt.dict(0));
        let nkeys = rd.keys.len();
        let none = nkeys as u32;
        let lmap: Vec<u32> = ld.keys.iter().map(|k| if matches!(k, Key::Null) { none } else { rd.ids.get(k).copied().unwrap_or(none) }).collect();
        let rnull = rd.ids.get(&Key::Null).copied();
        let lk: Vec<u32> = l.g.iter().map(|&g| lmap.get(g as usize).copied().unwrap_or(none)).collect();
        let rk: Vec<u32> = r.g.iter().map(|&g| if Some(g) == rnull { none } else { g }).collect();
        let t_keys = t0.elapsed();
        let idx = asof_indices_runs(&l.t, &lk, &r.t, &rk, nkeys, &r.lens);
        let t_match = t0.elapsed();
        let take_idx = UInt32Array::from(idx);
        let time_arr = |t: &[i64], f: &Field| -> DFResult<ArrayRef> { Ok(cast(&(Arc::new(Int64Array::from(t.to_vec())) as ArrayRef), f.data_type())?) };
        let pschema = Arc::new(self.schema.project(proj)?);
        let mut cols: Vec<ArrayRef> = Vec::with_capacity(proj.len());
        for &p in proj {
            if p < nl {
                let c = ls.index_of(self.schema.field(p).name())?;
                if c == lt.time_col {
                    cols.push(time_arr(&l.t, ls.field(c))?);
                } else {
                    let v = &l.v.iter().find(|x| x.0 == c).ok_or_else(|| DataFusionError::Internal("asof index column".into()))?.1;
                    cols.push(Arc::new(Float64Array::from(v.clone())));
                }
            } else {
                // Right columns gathered straight from the index vectors by match (NULL: none).
                use datafusion::arrow::array::Array;
                use rayon::prelude::*;
                let c = self.right_cols[p - nl];
                let idx = take_idx.values();
                let valid = take_idx.nulls().cloned();
                if c == rt.time_col {
                    let g: Vec<i64> = idx.par_iter().map(|&i| r.t.get(i as usize).copied().unwrap_or(0)).collect();
                    let a: ArrayRef = Arc::new(Int64Array::new(g.into(), valid));
                    cols.push(cast(&a, rs.field(c).data_type())?);
                } else {
                    let v = &r.v.iter().find(|x| x.0 == c).ok_or_else(|| DataFusionError::Internal("asof index column".into()))?.1;
                    let g: Vec<f64> = idx.par_iter().map(|&i| v.get(i as usize).copied().unwrap_or(0.0)).collect();
                    cols.push(Arc::new(Float64Array::new(g.into(), valid)));
                }
            }
        }
        ASOF_FROM_INDEX.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
        if std::env::var_os("SPEEDYDB_ASOF_TRACE").is_some() {
            eprintln!("asof index: read {t_read:?}, keys {:?}, match {:?}, take {:?}", t_keys - t_read, t_match - t_keys, t0.elapsed() - t_match);
        }
        Ok(Some(RecordBatch::try_new_with_options(pschema, cols, &datafusion::arrow::record_batch::RecordBatchOptions::new().with_row_count(Some(l.t.len())))?))
    }
}

struct AsofProvider {
    ctx: SessionContext,
    left: String,
    right: String,
    time: String,
    by: String,
    schema: SchemaRef,
    right_cols: Vec<usize>,
}

impl std::fmt::Debug for AsofProvider {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "asof_join({}, {})", self.left, self.right)
    }
}

/// ASOF match: right rows grouped by key with a counting sort into one contiguous array of
/// (time, row), each key's run sorted by (time, row) (skipped when already in order, the usual
/// case for data that arrives in time order), then a binary search per left row. Returns, per left
/// row, the matching right row index (or None): the last right row of its key at or before its time.
pub(super) fn asof_indices(lt: &[i64], lk: &[u32], rt: &[i64], rk: &[u32], nkeys: usize) -> Vec<Option<u32>> {
    use rayon::prelude::*;
    // Right rows with key >= nkeys (NULL time or key) take part in no match. Parallel counting
    // sort: per chunk counts per key, then every (key, chunk) pair writes its own range.
    const CHUNK: usize = 1 << 20;
    let nchunks = rk.len().div_ceil(CHUNK).max(1);
    let counts: Vec<Vec<usize>> = (0..nchunks)
        .into_par_iter()
        .map(|c| {
            let mut n = vec![0usize; nkeys];
            for &k in &rk[(c * CHUNK).min(rk.len())..((c + 1) * CHUNK).min(rk.len())] {
                if (k as usize) < nkeys {
                    n[k as usize] += 1;
                }
            }
            n
        })
        .collect();
    let mut start = vec![0usize; nkeys + 1];
    let mut offs = vec![vec![0usize; nkeys]; nchunks];
    let mut at = 0usize;
    for k in 0..nkeys {
        start[k] = at;
        for c in 0..nchunks {
            offs[c][k] = at;
            at += counts[c][k];
        }
    }
    start[nkeys] = at;
    let mut flat: Vec<(i64, u32)> = vec![(0, 0); at];
    struct Out(*mut (i64, u32));
    unsafe impl Sync for Out {}
    unsafe impl Send for Out {}
    let out = Out(flat.as_mut_ptr());
    offs.into_par_iter().enumerate().for_each(|(c, mut pos)| {
        let out = &out;
        let lo = (c * CHUNK).min(rk.len());
        for i in lo..((c + 1) * CHUNK).min(rk.len()) {
            let k = rk[i] as usize;
            if k < nkeys {
                // SAFETY: each (key, chunk) pair owns the disjoint range offs[c][k]..+counts[c][k].
                unsafe { out.0.add(pos[k]).write((rt[i], i as u32)) };
                pos[k] += 1;
            }
        }
    });
    // split into per-key runs and sort those that are not in order
    let mut runs: Vec<&mut [(i64, u32)]> = Vec::with_capacity(nkeys);
    let mut rest: &mut [(i64, u32)] = &mut flat;
    for k in 0..nkeys {
        let (run, tail) = rest.split_at_mut(start[k + 1] - start[k]);
        runs.push(run);
        rest = tail;
    }
    runs.par_iter_mut().for_each(|r| {
        if !r.windows(2).all(|w| w[0] <= w[1]) {
            r.sort_unstable();
        }
    });
    let flat = &flat;
    lt.par_iter()
        .zip(lk.par_iter())
        .map(|(&t, &k)| {
            let k = k as usize;
            if k >= nkeys {
                return None;
            }
            let run = &flat[start[k]..start[k + 1]];
            let n = run.partition_point(|&(rt, _)| rt <= t);
            (n > 0).then(|| run[n - 1].1)
        })
        .collect()
}

/// ASOF match over a right side made of sources (index parts, then the tail). A source whose
/// rows already form one run per key with time ascending (a part sorted by group, then time) is
/// searched in place; the others go through the counting sort of `asof_indices`. Per left row
/// the answer is the right row with the greatest (time, row) at or before its time over all
/// sources, which is exactly what `asof_indices` returns on the whole side.
pub(super) fn asof_indices_runs(lt: &[i64], lk: &[u32], rt: &[i64], rk: &[u32], nkeys: usize, lens: &[usize]) -> Vec<Option<u32>> {
    use rayon::prelude::*;
    let offs: Vec<usize> = lens.iter().scan(0usize, |a, &l| {
        let o = *a;
        *a += l;
        Some(o)
    }).collect();
    // Per source: run starts per key (len nkeys + 1, relative to the source), or None if unsorted.
    let runs: Vec<Option<Vec<u32>>> = offs
        .par_iter()
        .zip(lens.par_iter())
        .map(|(&o, &n)| {
            let (t, k) = (&rt[o..o + n], &rk[o..o + n]);
            let mut start = vec![u32::MAX; nkeys + 2];
            let mut prev = u32::MAX;
            for i in 0..n {
                let key = k[i].min(nkeys as u32);
                if key != prev {
                    if start[key as usize] != u32::MAX {
                        return None; // a key in two runs
                    }
                    start[key as usize] = i as u32;
                    prev = key;
                } else if t[i] < t[i - 1] {
                    return None;
                }
            }
            // end of key k's run: the next run's start, found by sorting the run starts
            let mut st: Vec<(u32, usize)> = start.iter().enumerate().filter(|x| *x.1 != u32::MAX).map(|(k, &s)| (s, k)).collect();
            st.sort_unstable();
            let mut end = vec![0u32; nkeys + 1];
            let mut begin = vec![0u32; nkeys + 1];
            for (j, &(s, k)) in st.iter().enumerate() {
                begin[k.min(nkeys)] = s;
                end[k.min(nkeys)] = st.get(j + 1).map_or(n as u32, |x| x.0);
            }
            // pack as [begin, end) pairs
            Some(begin.into_iter().zip(end).flat_map(|(b, e)| [b, e]).collect())
        })
        .collect();
    // Each left row searches every in-place source, so keep only the 8 largest sorted sources
    // (the parts); the rest join the unsorted ones.
    let mut runs = runs;
    let mut sorted: Vec<usize> = (0..lens.len()).filter(|&s| runs[s].is_some()).collect();
    sorted.sort_unstable_by_key(|&s| std::cmp::Reverse(lens[s]));
    for &s in sorted.iter().skip(8) {
        runs[s] = None;
    }
    if std::env::var_os("SPEEDYDB_ASOF_TRACE").is_some() {
        eprintln!("asof runs: {} sources, {} searched in place", lens.len(), sorted.len().min(8));
    }
    // Unsorted sources: one counting-sort pass over their rows together.
    let loose: Vec<usize> = (0..lens.len()).filter(|&s| runs[s].is_none()).collect();
    let loose_idx: Option<Vec<Option<u32>>> = (!loose.is_empty()).then(|| {
        let rows: Vec<u32> = loose.iter().flat_map(|&s| (offs[s]..offs[s] + lens[s]).map(|i| i as u32)).collect();
        let t: Vec<i64> = rows.par_iter().map(|&i| rt[i as usize]).collect();
        let k: Vec<u32> = rows.par_iter().map(|&i| rk[i as usize]).collect();
        asof_indices(lt, lk, &t, &k, nkeys).into_par_iter().map(|m| m.map(|j| rows[j as usize])).collect()
    });
    lt.par_iter()
        .zip(lk.par_iter())
        .enumerate()
        .map(|(li, (&t, &k))| {
            let k = k as usize;
            if k >= nkeys {
                return None;
            }
            let mut best: Option<(i64, u32)> = loose_idx.as_ref().and_then(|x| x[li]).map(|j| (rt[j as usize], j));
            for (s, r) in runs.iter().enumerate() {
                let Some(r) = r else { continue };
                let (b, e) = (r[2 * k] as usize, r[2 * k + 1] as usize);
                if b == e {
                    continue;
                }
                let run = &rt[offs[s] + b..offs[s] + e];
                let n = run.partition_point(|&x| x <= t);
                if n > 0 {
                    let cand = (run[n - 1], (offs[s] + b + n - 1) as u32);
                    if best.is_none_or(|bb| cand > bb) {
                        best = Some(cand);
                    }
                }
            }
            best.map(|b| b.1)
        })
        .collect()
}

/// FxHash (rustc's): fast for short keys such as symbols.
#[derive(Default, Clone, Copy)]
pub(crate) struct Fx(u64);
impl std::hash::Hasher for Fx {
    fn finish(&self) -> u64 {
        self.0
    }
    fn write(&mut self, bytes: &[u8]) {
        let mut c = bytes.chunks_exact(8);
        for w in &mut c {
            self.add(u64::from_le_bytes(w.try_into().unwrap()));
        }
        let r = c.remainder();
        if !r.is_empty() {
            let mut b = [0u8; 8];
            b[..r.len()].copy_from_slice(r);
            self.add(u64::from_le_bytes(b) ^ ((r.len() as u64) << 56));
        }
    }
    fn write_u8(&mut self, i: u8) {
        self.add(i as u64)
    }
    fn write_u64(&mut self, i: u64) {
        self.add(i)
    }
    fn write_usize(&mut self, i: usize) {
        self.add(i as u64)
    }
}
impl Fx {
    #[inline]
    fn add(&mut self, w: u64) {
        self.0 = (self.0.rotate_left(5) ^ w).wrapping_mul(0x517c_c1b7_2722_0a95);
    }
}
pub(crate) type FxMap<K, V> = std::collections::HashMap<K, V, std::hash::BuildHasherDefault<Fx>>;

/// Time column as i64 (Date32 as days); NULL as `None` in the mask.
pub(super) fn times_of(a: &ArrayRef) -> Result<(Vec<i64>, Option<Vec<bool>>), String> {
    use datafusion::arrow::array::Array;
    let x = match a.data_type() {
        DataType::Date32 => cast(&cast(a, &DataType::Int32).map_err(|e| e.to_string())?, &DataType::Int64),
        _ => cast(a, &DataType::Int64),
    }
    .map_err(|e| e.to_string())?;
    let p = x.as_any().downcast_ref::<Int64Array>().ok_or("time column")?;
    let valid = (p.null_count() > 0).then(|| (0..p.len()).map(|i| p.is_valid(i)).collect());
    Ok((p.values().to_vec(), valid))
}


/// Join keys of the left and right `by` columns as dense ids shared by both sides, read straight
/// from the Arrow arrays (no per-row allocation for strings). NULL keys get `u32::MAX`.
pub(super) fn join_keys(l: &ArrayRef, r: &ArrayRef) -> Result<(Vec<u32>, Vec<u32>, usize), String> {
    use datafusion::arrow::array::{Array, AsArray};
    let as_utf8 = |a: &ArrayRef| -> Result<ArrayRef, String> {
        match a.data_type() {
            DataType::Utf8 => Ok(a.clone()),
            DataType::Dictionary(_, _) | DataType::LargeUtf8 | DataType::Utf8View => cast(a, &DataType::Utf8).map_err(|e| e.to_string()),
            t if t.is_integer() => cast(a, &DataType::Int64).map_err(|e| e.to_string()),
            _ => cast(a, &DataType::Utf8).map_err(|e| e.to_string()),
        }
    };
    let (l, r) = (as_utf8(l)?, as_utf8(r)?);
    if l.data_type() != r.data_type() {
        let (l2, r2) = (cast(&l, &DataType::Utf8).map_err(|e| e.to_string())?, cast(&r, &DataType::Utf8).map_err(|e| e.to_string())?);
        return join_keys(&l2, &r2);
    }
    if let DataType::Int64 = l.data_type() {
        let (la, ra) = (l.as_primitive::<datafusion::arrow::datatypes::Int64Type>(), r.as_primitive::<datafusion::arrow::datatypes::Int64Type>());
        let mut m: FxMap<i64, u32> = FxMap::default();
        let mut id = |a: &datafusion::arrow::array::Int64Array, i: usize| -> u32 {
            if a.is_null(i) {
                return u32::MAX;
            }
            let n = m.len() as u32;
            *m.entry(a.value(i)).or_insert(n)
        };
        let rk = (0..ra.len()).map(|i| id(ra, i)).collect();
        let lk = (0..la.len()).map(|i| id(la, i)).collect();
        return Ok((lk, rk, m.len()));
    }
    let (la, ra) = (l.as_string::<i32>(), r.as_string::<i32>());
    let mut m: FxMap<&str, u32> = FxMap::default();
    let rk = str_ids(ra, &mut m);
    let lk = str_ids(la, &mut m);
    let n = m.len();
    Ok((lk, rk, n))
}

/// Dense ids for the strings of `a`, shared through `m`: chunks are mapped in parallel with local
/// dictionaries, which are then merged into `m` (small: one entry per distinct key) and applied.
fn str_ids<'a>(a: &'a datafusion::arrow::array::StringArray, m: &mut FxMap<&'a str, u32>) -> Vec<u32> {
    use datafusion::arrow::array::Array;
    use rayon::prelude::*;
    const CHUNK: usize = 1 << 18;
    let n = a.len();
    let parts: Vec<(Vec<u32>, Vec<&'a str>)> = (0..n.div_ceil(CHUNK))
        .into_par_iter()
        .map(|c| {
            let mut local: FxMap<&'a str, u32> = FxMap::default();
            let mut dict: Vec<&'a str> = Vec::new();
            let lo = c * CHUNK;
            let hi = (lo + CHUNK).min(n);
            let mut ids = Vec::with_capacity(hi - lo);
            for i in lo..hi {
                if a.is_null(i) {
                    ids.push(u32::MAX);
                    continue;
                }
                let v: &'a str = a.value(i);
                let id = *local.entry(v).or_insert_with(|| {
                    dict.push(v);
                    (dict.len() - 1) as u32
                });
                ids.push(id);
            }
            (ids, dict)
        })
        .collect();
    let remaps: Vec<Vec<u32>> = parts
        .iter()
        .map(|(_, dict)| {
            dict.iter()
                .map(|&v| {
                    let k = m.len() as u32;
                    *m.entry(v).or_insert(k)
                })
                .collect()
        })
        .collect();
    let mut out = vec![0u32; n];
    out.par_chunks_mut(CHUNK).zip(parts.par_iter().zip(remaps.par_iter())).for_each(|(o, ((ids, _), map))| {
        for (x, &id) in o.iter_mut().zip(ids) {
            *x = if id == u32::MAX { u32::MAX } else { map[id as usize] };
        }
    });
    out
}

#[async_trait]
impl TableProvider for AsofProvider {
    fn schema(&self) -> SchemaRef {
        self.schema.clone()
    }
    fn table_type(&self) -> TableType {
        TableType::Temporary
    }
    async fn scan(&self, state: &dyn Session, projection: Option<&[usize]>, filters: &[Expr], limit: Option<usize>) -> DFResult<Arc<dyn ExecutionPlan>> {
        let nl = self.schema.fields().len() - self.right_cols.len();
        let proj: Vec<usize> = projection.map(|p| p.to_vec()).unwrap_or_else(|| (0..self.schema.fields().len()).collect());
        let ls = self.ctx.table_provider(self.left.as_str()).await?.schema();
        let rs = self.ctx.table_provider(self.right.as_str()).await?.schema();
        // Read only what the answer needs: the projected columns plus time and key.
        let mut lneed: Vec<usize> = proj.iter().filter(|&&p| p < nl).copied().collect();
        let mut rneed: Vec<usize> = proj.iter().filter(|&&p| p >= nl).map(|&p| self.right_cols[p - nl]).collect();
        lneed.push(ls.index_of(&self.time)?);
        rneed.push(rs.index_of(&self.time)?);
        if !self.by.is_empty() {
            lneed.push(ls.index_of(&self.by)?);
            rneed.push(rs.index_of(&self.by)?);
        }
        lneed.sort_unstable();
        lneed.dedup();
        rneed.sort_unstable();
        rneed.dedup();
        let qi = |s: &str| format!("\"{}\"", s.replace('"', "\"\""));
        let read = |t: &str, sc: &SchemaRef, need: &[usize]| {
            let cols: Vec<String> = need.iter().map(|&i| qi(sc.field(i).name())).collect();
            format!("SELECT {} FROM {}", cols.join(", "), qi(t))
        };
        let trace = std::env::var_os("SPEEDYDB_ASOF_TRACE").is_some();
        let t0 = std::time::Instant::now();
        // Too big for memory: sorted streams merged in bounded memory (asof_stream.rs)
        if self.too_big(&lneed, &rneed).await? {
            let order = |t: &str, sc: &SchemaRef, need: &[usize]| {
                let mut o = Vec::new();
                if !self.by.is_empty() {
                    o.push(format!("{} ASC NULLS LAST", qi(&self.by)));
                }
                o.push(format!("{} ASC NULLS LAST", qi(&self.time)));
                format!("{} ORDER BY {}", read(t, sc, need), o.join(", "))
            };
            let lp = self.ctx.sql(&order(&self.left, &ls, &lneed)).await?.create_physical_plan().await?;
            let rp = self.ctx.sql(&order(&self.right, &rs, &rneed)).await?.create_physical_plan().await?;
            let one = |p: Arc<dyn ExecutionPlan>| -> Arc<dyn ExecutionPlan> {
                use datafusion::physical_plan::ExecutionPlanProperties;
                if p.output_partitioning().partition_count() == 1 { p } else { Arc::new(datafusion::physical_plan::sorts::sort_preserving_merge::SortPreservingMergeExec::new(p.output_ordering().cloned().expect("ORDER BY gives an ordering"), p)) }
            };
            let (lp, rp) = (one(lp), one(rp));
            let (lsub, rsub) = (lp.schema(), rp.schema());
            let out = proj
                .iter()
                .map(|&p| {
                    Ok(if p < nl {
                        super::asof_stream::Out::Left(lsub.index_of(self.schema.field(p).name())?)
                    } else {
                        super::asof_stream::Out::Right(rsub.index_of(rs.field(self.right_cols[p - nl]).name())?)
                    })
                })
                .collect::<DFResult<Vec<_>>>()?;
            let pschema = Arc::new(self.schema.project(&proj)?);
            let s = super::asof_stream::AsofStream {
                l_time: lsub.index_of(&self.time)?,
                r_time: rsub.index_of(&self.time)?,
                l_key: if self.by.is_empty() { None } else { Some(lsub.index_of(&self.by)?) },
                r_key: if self.by.is_empty() { None } else { Some(rsub.index_of(&self.by)?) },
                left: lp,
                right: rp,
                schema: pschema.clone(),
                out,
            };
            ASOF_STREAMED.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
            let st = datafusion::catalog::streaming::StreamingTable::try_new(pschema, vec![Arc::new(s)])?;
            return st.scan(state, None, filters, limit).await;
        }
        if let Some(out) = self.from_index(&proj, nl, &ls, &rs, &lneed, &rneed).await? {
            if trace {
                eprintln!("asof: from the index, {:?}", t0.elapsed());
            }
            let mt = MemTable::try_new(out.schema(), vec![vec![out]])?;
            return mt.scan(state, None, filters, limit).await;
        }
        let (lq, rq) = (read(&self.left, &ls, &lneed), read(&self.right, &rs, &rneed));
        let lb = self.ctx.sql(&lq).await?.collect().await?;
        let rb = self.ctx.sql(&rq).await?.collect().await?;
        let lsub = Arc::new(ls.project(&lneed)?);
        let rsub = Arc::new(rs.project(&rneed)?);
        let l = datafusion::arrow::compute::concat_batches(&lsub, &lb)?;
        let r = datafusion::arrow::compute::concat_batches(&rsub, &rb)?;
        let e = |s: String| DataFusionError::Execution(s);
        let lt = times_of(l.column(lsub.index_of(&self.time)?)).map_err(e)?;
        let t_read = t0.elapsed();
        let rt = times_of(r.column(rsub.index_of(&self.time)?)).map_err(e)?;
        let (lk, rk, nkeys) = if self.by.is_empty() {
            (vec![0u32; l.num_rows()], vec![0u32; r.num_rows()], 1)
        } else {
            join_keys(l.column(lsub.index_of(&self.by)?), r.column(rsub.index_of(&self.by)?)).map_err(e)?
        };
        // NULL times and NULL keys never match: give them a key no right row has.
        let none = nkeys as u32;
        let (lt_v, lvalid) = lt;
        let (rt_v, rvalid) = rt;
        let fix = |k: Vec<u32>, valid: &Option<Vec<bool>>| -> Vec<u32> {
            match valid {
                None => k.into_iter().map(|k| if k == u32::MAX { none } else { k }).collect(),
                Some(v) => k.into_iter().zip(v).map(|(k, &ok)| if ok && k != u32::MAX { k } else { none }).collect(),
            }
        };
        let lk = fix(lk, &lvalid);
        let rk = fix(rk, &rvalid);
        let t_keys = t0.elapsed();
        let idx = asof_indices(&lt_v, &lk, &rt_v, &rk, nkeys);
        let t_match = t0.elapsed();
        let take_idx = UInt32Array::from(idx);
        let pschema = Arc::new(self.schema.project(&proj)?);
        let mut cols: Vec<ArrayRef> = Vec::with_capacity(proj.len());
        for &p in &proj {
            if p < nl {
                cols.push(l.column(lsub.index_of(self.schema.field(p).name())?).clone());
            } else {
                let rc = self.right_cols[p - nl];
                cols.push(take(r.column(rsub.index_of(rs.field(rc).name())?), &take_idx, None)?);
            }
        }
        let out = RecordBatch::try_new_with_options(pschema.clone(), cols, &datafusion::arrow::record_batch::RecordBatchOptions::new().with_row_count(Some(l.num_rows())))?;
        if trace {
            eprintln!(
                "asof: read+concat {:?} ({:?} types {:?}), times+keys {:?}, match {:?}, take {:?}",
                t_read,
                r.num_rows(),
                rsub.fields().iter().map(|f| f.data_type().to_string()).collect::<Vec<_>>(),
                t_keys - t_read,
                t_match - t_keys,
                t0.elapsed() - t_match
            );
        }
        let mt = MemTable::try_new(pschema, vec![vec![out]])?;
        mt.scan(state, None, filters, limit).await
    }
}

#[cfg(test)]
mod asof_runs_tests {
    /// The in-place search over sorted sources equals the counting sort over the whole side, with
    /// sorted and unsorted sources, equal times across sources, keys absent from some sources and
    /// rows with no key.
    #[test]
    fn asof_runs_equal_counting_sort() {
        let mut x = 88172645463325252u64;
        let mut rnd = move |m: u64| {
            x ^= x << 13;
            x ^= x >> 7;
            x ^= x << 17;
            x % m
        };
        for case in 0..40 {
            let nkeys = 1 + rnd(9) as usize;
            let nsrc = 1 + rnd(5) as usize;
            let (mut rt, mut rk, mut lens) = (Vec::new(), Vec::new(), Vec::new());
            for s in 0..nsrc {
                let n = rnd(400) as usize;
                let mut rows: Vec<(u32, i64)> = (0..n).map(|_| (rnd(nkeys as u64 + 1) as u32, rnd(300) as i64)).collect();
                if s + 1 < nsrc || case % 3 == 0 {
                    rows.sort_by_key(|r| (r.0, r.1)); // a sorted part (the `none` key too)
                }
                rk.extend(rows.iter().map(|r| r.0));
                rt.extend(rows.iter().map(|r| r.1));
                lens.push(n);
            }
            let ln = 500;
            let lt: Vec<i64> = (0..ln).map(|_| rnd(320) as i64 - 10).collect();
            let lk: Vec<u32> = (0..ln).map(|_| rnd(nkeys as u64 + 1) as u32).collect();
            assert_eq!(super::asof_indices_runs(&lt, &lk, &rt, &rk, nkeys, &lens), super::asof_indices(&lt, &lk, &rt, &rk, nkeys), "case {case}");
        }
    }
}

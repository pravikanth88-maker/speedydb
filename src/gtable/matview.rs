//! Incremental materialized views (R7, I7), ClickHouse-style insert triggers:
//!
//! ```sql
//! CREATE MATERIALIZED VIEW per_min AS
//!   SELECT date_bin(INTERVAL '1 minute', ts) AS m, sym, COUNT(*) AS n, SUM(size) AS vol, AVG(price) AS px
//!   FROM trades WHERE size > 0 GROUP BY 1, 2
//! SELECT * FROM per_min WHERE sym = 'A'
//! DROP MATERIALIZED VIEW per_min
//! ```
//!
//! The view keeps partial aggregates in a durable table of its own (`<view>__mv`): every commit to
//! the source table also commits that batch's partials there, in the same transaction
//! (`txn::commit`), so after a crash the view holds exactly the committed rows. Rows already in
//! the source are added when the view is made. Reading the view merges the partials
//! (`SUM` of sums and counts, `MIN` of minimums, ..), so it costs a GROUP BY over the partial rows,
//! not over the source.
//!
//! Shape: `SELECT <keys and aggregates, optionally renamed> FROM <general table> [WHERE ..]
//! GROUP BY <keys>`; keys are any deterministic expressions of the source's columns; aggregates
//! are `COUNT(*)`, `COUNT(x)`, `SUM`, `AVG`, `MIN`, `MAX` of numbers (no DISTINCT or FILTER).
//! MIN/MAX come out as BIGINT or DOUBLE. As in ClickHouse, DELETE and UPDATE on the source do not
//! change the view; dropping the source needs its views dropped first.

use super::{GTable, Spec, Tables};
use datafusion::arrow::array::{Array, ArrayRef, BooleanArray, Float64Array, Int64Array, RecordBatch, TimestampNanosecondArray, UInt32Array};
use datafusion::arrow::compute::{cast, filter_record_batch, take};
use datafusion::arrow::datatypes::{DataType, Field, Schema, SchemaRef, TimeUnit};
use datafusion::arrow::row::{RowConverter, SortField};
use datafusion::common::DFSchema;
use datafusion::logical_expr::{Expr, ExprSchemable, LogicalPlan};
use datafusion::physical_expr::PhysicalExpr;
use datafusion::prelude::SessionContext;
use futures::StreamExt;
use std::sync::Arc;

#[derive(Clone, Copy, Debug, PartialEq)]
enum K {
    CountStar,
    Count,
    Sum,
    Avg,
    Min,
    Max,
}

/// One view on a source table: how to turn a source batch into partial rows.
pub struct MatView {
    pub name: String,
    /// The table it reads (weakly: the table holds its views).
    pub source: std::sync::Weak<GTable>,
    pub backing: Arc<GTable>,
    filter: Option<Arc<dyn PhysicalExpr>>,
    keys: Vec<Arc<dyn PhysicalExpr>>,
    /// Each aggregate, its argument, and whether it adds as f64 (else i64).
    aggs: Vec<(K, Option<Arc<dyn PhysicalExpr>>, bool)>,
}

impl std::fmt::Debug for MatView {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "MatView({})", self.name)
    }
}

fn e2s<E: std::fmt::Display>(e: E) -> String {
    e.to_string()
}

impl MatView {
    /// The partial rows of a (conformed) source batch: one per key, None when no row passes.
    pub fn partials(&self, b: &RecordBatch) -> Result<Option<RecordBatch>, String> {
        let b = match &self.filter {
            Some(f) => {
                let m = f.evaluate(b).and_then(|v| v.into_array(b.num_rows())).map_err(e2s)?;
                let m = m.as_any().downcast_ref::<BooleanArray>().ok_or("view filter is not boolean")?;
                filter_record_batch(b, m).map_err(e2s)?
            }
            None => b.clone(),
        };
        let n = b.num_rows();
        if n == 0 {
            return Ok(None);
        }
        let keys: Vec<ArrayRef> = self.keys.iter().map(|k| k.evaluate(&b).and_then(|v| v.into_array(n))).collect::<Result<_, _>>().map_err(e2s)?;
        // group id per row, first row of each group
        let mut gid = vec![0u32; n];
        let mut first: Vec<u32> = Vec::new();
        if keys.is_empty() {
            first.push(0);
        } else {
            let conv = RowConverter::new(keys.iter().map(|k| SortField::new(k.data_type().clone())).collect()).map_err(e2s)?;
            let rows = conv.convert_columns(&keys).map_err(e2s)?;
            let mut seen: hashbrown::HashMap<datafusion::arrow::row::Row<'_>, u32> = hashbrown::HashMap::new();
            for (i, g) in gid.iter_mut().enumerate() {
                let next = first.len() as u32;
                let id = *seen.entry(rows.row(i)).or_insert_with(|| {
                    first.push(i as u32);
                    next
                });
                *g = id;
            }
        }
        let ng = first.len();
        let firsts = UInt32Array::from(first);
        let now = std::time::SystemTime::now().duration_since(std::time::UNIX_EPOCH).map(|d| d.as_nanos() as i64).unwrap_or(0);
        let mut cols: Vec<ArrayRef> = vec![Arc::new(TimestampNanosecondArray::from(vec![now; ng]))];
        for k in &keys {
            cols.push(take(k, &firsts, None).map_err(e2s)?);
        }
        for (k, arg, float) in &self.aggs {
            let a = match arg {
                Some(a) => Some(a.evaluate(&b).and_then(|v| v.into_array(n)).map_err(e2s)?),
                None => None,
            };
            let valid = |i: usize| a.as_ref().is_none_or(|a| a.is_valid(i));
            match k {
                K::CountStar | K::Count => {
                    let mut c = vec![0i64; ng];
                    for i in 0..n {
                        if *k == K::CountStar || valid(i) {
                            c[gid[i] as usize] += 1;
                        }
                    }
                    cols.push(Arc::new(Int64Array::from(c)));
                }
                K::Sum | K::Avg => {
                    let a = a.as_ref().unwrap();
                    let mut cnt = vec![0i64; ng];
                    if *float {
                        let v = cast(a, &DataType::Float64).map_err(e2s)?;
                        let v = v.as_any().downcast_ref::<Float64Array>().unwrap();
                        let mut s = vec![0f64; ng];
                        for i in 0..n {
                            if v.is_valid(i) {
                                s[gid[i] as usize] += v.value(i);
                                cnt[gid[i] as usize] += 1;
                            }
                        }
                        cols.push(Arc::new(Float64Array::from(s)));
                    } else {
                        let v = cast(a, &DataType::Int64).map_err(e2s)?;
                        let v = v.as_any().downcast_ref::<Int64Array>().unwrap();
                        let mut s = vec![0i64; ng];
                        for i in 0..n {
                            if v.is_valid(i) {
                                let g = gid[i] as usize;
                                s[g] = s[g].checked_add(v.value(i)).ok_or_else(|| format!("view {}: SUM overflows BIGINT", self.name))?;
                                cnt[g] += 1;
                            }
                        }
                        cols.push(Arc::new(Int64Array::from(s)));
                    }
                    cols.push(Arc::new(Int64Array::from(cnt)));
                }
                K::Min | K::Max => {
                    let a = a.as_ref().unwrap();
                    let max = *k == K::Max;
                    if *float {
                        let v = cast(a, &DataType::Float64).map_err(e2s)?;
                        let v = v.as_any().downcast_ref::<Float64Array>().unwrap();
                        let mut m: Vec<Option<f64>> = vec![None; ng];
                        for i in 0..n {
                            if v.is_valid(i) {
                                let x = v.value(i);
                                let g = &mut m[gid[i] as usize];
                                // NaN is the greatest value, as in DataFusion's MIN/MAX
                                *g = Some(match *g {
                                    None => x,
                                    Some(y) if max => if x.total_cmp(&y).is_gt() { x } else { y },
                                    Some(y) => if x.total_cmp(&y).is_lt() { x } else { y },
                                });
                            }
                        }
                        cols.push(Arc::new(Float64Array::from(m)));
                    } else {
                        let v = cast(a, &DataType::Int64).map_err(e2s)?;
                        let v = v.as_any().downcast_ref::<Int64Array>().unwrap();
                        let mut m: Vec<Option<i64>> = vec![None; ng];
                        for i in 0..n {
                            if v.is_valid(i) {
                                let x = v.value(i);
                                let g = &mut m[gid[i] as usize];
                                *g = Some(match *g {
                                    None => x,
                                    Some(y) => if max { x.max(y) } else { x.min(y) },
                                });
                            }
                        }
                        cols.push(Arc::new(Int64Array::from(m)));
                    }
                }
            }
        }
        let schema = self.backing.schema.clone();
        let cols = cols.into_iter().zip(schema.fields()).map(|(c, f)| if c.data_type() == f.data_type() { Ok(c) } else { cast(&c, f.data_type()) }).collect::<Result<Vec<_>, _>>().map_err(e2s)?;
        RecordBatch::try_new(schema, cols).map(Some).map_err(e2s)
    }
}

/// `CREATE MATERIALIZED VIEW [IF NOT EXISTS] name AS <select>`: (name, if_not_exists, select).
pub fn parse_create(sql: &str) -> Option<(String, bool, String)> {
    let s = sql.trim().trim_end_matches(';').trim();
    let mut w = s.splitn(4, char::is_whitespace).filter(|x| !x.is_empty());
    let (a, b, c) = (w.next()?, w.next()?, w.next()?);
    if !a.eq_ignore_ascii_case("create") || !b.eq_ignore_ascii_case("materialized") || !c.eq_ignore_ascii_case("view") {
        return None;
    }
    let mut rest = s[s.to_ascii_lowercase().find("view")? + 4..].trim_start();
    let mut ine = false;
    if rest.len() > 13 && rest[..13].eq_ignore_ascii_case("if not exists") {
        ine = true;
        rest = rest[13..].trim_start();
    }
    let end = rest.find(char::is_whitespace)?;
    let name = unquote(&rest[..end]);
    let rest = rest[end..].trim_start();
    if rest.len() < 3 || !rest[..2].eq_ignore_ascii_case("as") || !rest.as_bytes()[2].is_ascii_whitespace() {
        return None;
    }
    Some((name, ine, rest[2..].trim().to_string()))
}

/// `DROP MATERIALIZED VIEW [IF EXISTS] name`: (name, if_exists).
pub fn parse_drop(sql: &str) -> Option<(String, bool)> {
    let s = sql.trim().trim_end_matches(';').trim();
    let w: Vec<&str> = s.split_whitespace().collect();
    if w.len() < 4 || !w[0].eq_ignore_ascii_case("drop") || !w[1].eq_ignore_ascii_case("materialized") || !w[2].eq_ignore_ascii_case("view") {
        return None;
    }
    match w.as_slice() {
        [_, _, _, i, e, n] if i.eq_ignore_ascii_case("if") && e.eq_ignore_ascii_case("exists") => Some((unquote(n), true)),
        [_, _, _, n] => Some((unquote(n), false)),
        _ => None,
    }
}

fn unquote(n: &str) -> String {
    match n.strip_prefix('"').and_then(|x| x.strip_suffix('"')) {
        Some(q) => q.replace("\"\"", "\""),
        None => n.to_lowercase(),
    }
}

fn q(n: &str) -> String {
    format!("\"{}\"", n.replace('"', "\"\""))
}

/// The backing table's name.
pub fn backing_name(view: &str) -> String {
    format!("{view}__mv")
}

/// Makes view `name` over `select` (or, with `backfill` false, attaches an existing one at
/// startup), registers it as a SQL view of `ctx`. `full_sql`: the statement, kept with the
/// backing table to attach it again after a restart.
pub async fn create(ctx: &SessionContext, engine: &crate::sql::SqlEngine, tables: &Tables, name: &str, select: &str, full_sql: &str, backfill: bool) -> Result<(), String> {
    if !name.chars().all(|c| c.is_ascii_alphanumeric() || c == '_') || name.is_empty() {
        return Err("view names are letters, digits and _".into());
    }
    let root = tables.data_dir.clone().ok_or("materialized views need --data-dir")?;
    let state = ctx.state();
    let plan = state.create_logical_plan(select).await.map_err(e2s)?;
    // Projection (renames) over Aggregate over [Filter over] TableScan
    let (proj, agg) = match &plan {
        LogicalPlan::Projection(p) => match p.input.as_ref() {
            LogicalPlan::Aggregate(a) => (Some(p.clone()), a.clone()),
            _ => return Err(shape_err()),
        },
        LogicalPlan::Aggregate(a) => (None, a.clone()),
        _ => return Err(shape_err()),
    };
    let (filter, scan) = match agg.input.as_ref() {
        LogicalPlan::Filter(f) => match f.input.as_ref() {
            LogicalPlan::TableScan(s) => (Some(f.predicate.clone()), s.clone()),
            _ => return Err(shape_err()),
        },
        LogicalPlan::TableScan(s) => (None, s.clone()),
        _ => return Err(shape_err()),
    };
    let src_name = scan.table_name.table().to_string();
    let src = tables.get(&src_name).ok_or_else(|| format!("materialized views read a durable table; {src_name} is not one"))?;
    if super::txn::db_dir(&src.dir) != root {
        return Err(format!("{src_name} was given on the command line: views need tables made in --data-dir (one transaction log)"));
    }
    if src.name.ends_with("__mv") {
        return Err("a view over a view's backing table is not supported".into());
    }
    let dfs = DFSchema::try_from_qualified_schema(scan.table_name.clone(), &src.schema).map_err(e2s)?;
    let phys = |e: &Expr| -> Result<Arc<dyn PhysicalExpr>, String> {
        if e.is_volatile() {
            return Err(format!("view expression {e} is not deterministic"));
        }
        state.create_physical_expr(e.clone(), &dfs).map_err(e2s)
    };
    let filter_p = filter.as_ref().map(&phys).transpose()?;
    let mut keys_p = Vec::new();
    let mut fields: Vec<Field> = vec![Field::new("__ts", DataType::Timestamp(TimeUnit::Nanosecond, None), false)];
    let mut finals: Vec<String> = Vec::new(); // per aggregate output column: the merging SQL
    let mut key_names: Vec<String> = Vec::new();
    for (i, g) in agg.group_expr.iter().enumerate() {
        keys_p.push(phys(g)?);
        let t = g.get_type(&dfs).map_err(e2s)?;
        fields.push(Field::new(format!("k{i}"), t, true));
        key_names.push(format!("k{i}"));
    }
    let mut aggs = Vec::new();
    for (j, a) in agg.aggr_expr.iter().enumerate() {
        let inner = match a {
            Expr::Alias(al) => al.expr.as_ref(),
            e => e,
        };
        let Expr::AggregateFunction(f) = inner else { return Err(format!("{a} is not an aggregate")) };
        let p = &f.params;
        if p.distinct || p.filter.is_some() || !p.order_by.is_empty() {
            return Err(format!("{a}: DISTINCT, FILTER and ORDER BY are not supported in materialized views"));
        }
        let fname = f.func.name().to_ascii_lowercase();
        let arg = p.args.first();
        let literal = matches!(arg, Some(Expr::Literal(v, _)) if !v.is_null());
        let k = match (fname.as_str(), p.args.len()) {
            ("count", 0) => K::CountStar,
            ("count", 1) if literal => K::CountStar,
            ("count", 1) => K::Count,
            ("sum", 1) => K::Sum,
            ("avg", 1) => K::Avg,
            ("min", 1) => K::Min,
            ("max", 1) => K::Max,
            _ => return Err(format!("{a}: materialized views take COUNT, SUM, AVG, MIN and MAX")),
        };
        let (argp, float) = match k {
            K::CountStar => (None, false),
            _ => {
                let e = arg.unwrap();
                let t = e.get_type(&dfs).map_err(e2s)?;
                if k != K::Count && !(t.is_integer() || t.is_floating()) {
                    return Err(format!("{a}: needs an integer or floating-point argument (got {t})"));
                }
                (Some(phys(e)?), t.is_floating() || k == K::Avg)
            }
        };
        let num = if float { DataType::Float64 } else { DataType::Int64 };
        let fin = match k {
            K::CountStar | K::Count => {
                fields.push(Field::new(format!("c{j}"), DataType::Int64, false));
                format!("COALESCE(SUM(c{j}), 0)")
            }
            K::Sum => {
                fields.push(Field::new(format!("s{j}"), num, false));
                fields.push(Field::new(format!("n{j}"), DataType::Int64, false));
                format!("CASE WHEN SUM(n{j}) > 0 THEN SUM(s{j}) END")
            }
            K::Avg => {
                fields.push(Field::new(format!("s{j}"), DataType::Float64, false));
                fields.push(Field::new(format!("n{j}"), DataType::Int64, false));
                format!("CASE WHEN SUM(n{j}) > 0 THEN SUM(s{j}) / CAST(SUM(n{j}) AS DOUBLE) END")
            }
            K::Min => {
                fields.push(Field::new(format!("m{j}"), num, true));
                format!("MIN(m{j})")
            }
            K::Max => {
                fields.push(Field::new(format!("m{j}"), num, true));
                format!("MAX(m{j})")
            }
        };
        finals.push(fin);
        aggs.push((k, argp, float));
    }
    if aggs.is_empty() {
        return Err("a materialized view needs at least one aggregate".into());
    }
    // the view's columns: the select's outputs, each a key or an aggregate (maybe renamed)
    let ng = agg.group_expr.len();
    let agg_out: Vec<String> = agg.schema.fields().iter().map(|f| f.name().clone()).collect();
    let pick = |i: usize| if i < ng { key_names[i].clone() } else { finals[i - ng].clone() };
    let mut select_list = Vec::new();
    match &proj {
        None => {
            for (i, n) in agg_out.iter().enumerate() {
                select_list.push(format!("{} AS {}", pick(i), q(n)));
            }
        }
        Some(p) => {
            for (e, (_, f)) in p.expr.iter().zip(p.schema.iter()) {
                // a key or an aggregate: as a column of the aggregate, or as the expression itself
                let inner = e.clone().unalias_nested().data;
                let by_col = match &inner {
                    Expr::Column(c) => agg.schema.index_of_column(c).ok(),
                    _ => None,
                };
                let same = |x: &Expr| x.clone().unalias_nested().data == inner;
                let i = by_col
                    .or_else(|| agg.group_expr.iter().position(same))
                    .or_else(|| agg.aggr_expr.iter().position(same).map(|j| ng + j))
                    .ok_or_else(|| format!("view column {e}: only keys and aggregates (optionally renamed)"))?;
                select_list.push(format!("{} AS {}", pick(i), q(f.name())));
            }
        }
    }
    let bname = backing_name(name);
    let schema: SchemaRef = Arc::new(Schema::new(fields));
    let backing = match tables.get(&bname) {
        Some(t) if !backfill => t,
        Some(_) => return Err(format!("{bname} exists")),
        None if backfill => {
            let dir = root.join(&bname);
            if dir.exists() {
                crate::storage::disk::remove_dir_all(&dir).map_err(e2s)?; // a create that crashed before its spec
            }
            // the first partial column as the index's value (a general table needs one)
            let spec = Spec { time: "__ts".into(), values: vec![schema.field(1 + key_names.len()).name().clone()], ..Default::default() };
            let t = GTable::open(&bname, &dir, Some(spec), Some(schema.clone()), tables.durable).inspect_err(|_| {
                let _ = crate::storage::disk::remove_dir_all(&dir);
            })?;
            super::http::install(tables, engine, t.clone())?;
            t
        }
        None => return Err(format!("view {name}: its table {bname} is missing")),
    };
    if backing.schema.fields().len() != schema.fields().len() || backing.schema.fields().iter().zip(schema.fields()).any(|(a, b)| a.data_type() != b.data_type()) {
        return Err(format!("view {name}: {bname} does not match the view's query"));
    }
    let view = Arc::new(MatView { name: name.to_string(), source: Arc::downgrade(&src), backing: backing.clone(), filter: filter_p, keys: keys_p, aggs });
    let group_by = if key_names.is_empty() { String::new() } else { format!(" GROUP BY {}", key_names.join(", ")) };
    let view_sql = format!("CREATE VIEW {} AS SELECT {} FROM {}{group_by}", q(name), select_list.join(", "), q(&bname));
    if backfill {
        // Attach under the source's view gate: commits in flight finish (they hold it to read),
        // later ones carry the view; the snapshot then holds exactly the rows before the view.
        let snap = {
            let _w = src.view_gate.write().unwrap();
            src.views.write().unwrap().push(view.clone());
            src.snapshot()
        };
        let r = backfill_from(ctx, &src, &view, snap).await;
        if let Err(e) = r {
            src.views.write().unwrap().retain(|v| !Arc::ptr_eq(v, &view));
            let _ = engine.drop_durable(&bname);
            return Err(e);
        }
        super::write_atomic(&backing.dir.join("view.sql"), full_sql.as_bytes())?;
        backing.changed();
    } else {
        src.views.write().unwrap().push(view.clone());
    }
    ctx.sql(&view_sql).await.map_err(e2s)?.collect().await.map_err(e2s)?;
    Ok(())
}

fn shape_err() -> String {
    "a materialized view is SELECT <keys and aggregates> FROM <table> [WHERE ..] GROUP BY <keys>".into()
}

/// The snapshot's rows (parts and tail) through the view into its table, in commits of about
/// a million rows. Merges wait meanwhile (they would remove part files the snapshot names).
async fn backfill_from(ctx: &SessionContext, src: &GTable, view: &MatView, snap: super::Snapshot) -> Result<(), String> {
    let _m = src.merging.lock().unwrap();
    let state = ctx.state();
    let mut batches: Vec<RecordBatch> = Vec::new();
    let files: Vec<std::path::PathBuf> = snap.parts.iter().flat_map(|p| p.files.iter().cloned()).collect();
    let mut flush = |bs: &mut Vec<RecordBatch>| -> Result<(), String> {
        if bs.is_empty() {
            return Ok(());
        }
        let b = datafusion::arrow::compute::concat_batches(&view.backing.schema, bs.iter()).map_err(e2s)?;
        bs.clear();
        view.backing.commit_plain(b).map(|_| ())
    };
    let mut rows = 0usize;
    let mut add = |b: &RecordBatch, batches: &mut Vec<RecordBatch>| -> Result<(), String> {
        let b = src.conform(b.clone())?;
        if let Some(p) = view.partials(&b)? {
            rows += p.num_rows();
            batches.push(p);
        }
        if rows >= 1 << 20 {
            rows = 0;
            flush(batches)?;
        }
        Ok(())
    };
    if !files.is_empty() {
        let lt = super::listing_table(&state, &files, src.schema.clone())?;
        let plan = lt.scan(&state, None, &[], None).await.map_err(e2s)?;
        let mut s = datafusion::physical_plan::execute_stream(plan, ctx.task_ctx()).map_err(e2s)?;
        while let Some(b) = s.next().await {
            add(&b.map_err(e2s)?, &mut batches)?;
        }
    }
    for b in &snap.tail {
        add(b, &mut batches)?;
    }
    std::mem::drop(add);
    flush(&mut batches)
}

/// `DROP MATERIALIZED VIEW`: detaches the view from its source, drops the SQL view and its table.
pub fn drop(ctx: &SessionContext, engine: &crate::sql::SqlEngine, tables: &Tables, name: &str) -> Result<bool, String> {
    let bname = backing_name(name);
    let Some(backing) = tables.get(&bname) else { return Ok(false) };
    for t in tables.map.read().unwrap().values() {
        let _w = t.view_gate.write().unwrap();
        t.views.write().unwrap().retain(|v| !Arc::ptr_eq(&v.backing, &backing));
    }
    std::mem::drop(backing);
    let _ = ctx.deregister_table(name);
    engine.drop_durable(&bname)?;
    Ok(true)
}

/// On a standby, whose tables were opened anew: the views read these.
pub async fn renew_all(ctx: &SessionContext, engine: &crate::sql::SqlEngine, tables: &Tables) -> Result<usize, String> {
    let list: Vec<Arc<GTable>> = tables.map.read().unwrap().values().cloned().collect();
    for t in &list {
        t.views.write().unwrap().clear();
        if let Ok(sql) = std::fs::read_to_string(t.dir.join("view.sql"))
            && let Some((name, _, _)) = parse_create(&sql)
        {
            let _ = ctx.deregister_table(name.as_str());
        }
    }
    std::mem::drop(list);
    reattach_all(ctx, engine, tables).await
}

/// After startup: every view whose table holds a `view.sql` is attached again (no backfill:
/// its table already holds every committed row's partials).
pub async fn reattach_all(ctx: &SessionContext, engine: &crate::sql::SqlEngine, tables: &Tables) -> Result<usize, String> {
    let list: Vec<Arc<GTable>> = tables.map.read().unwrap().values().cloned().collect();
    let mut n = 0;
    for t in list {
        let p = t.dir.join("view.sql");
        if !p.exists() {
            continue;
        }
        let sql = std::fs::read_to_string(&p).map_err(e2s)?;
        let (name, _, select) = parse_create(&sql).ok_or_else(|| format!("{}: not a CREATE MATERIALIZED VIEW", p.display()))?;
        create(ctx, engine, tables, &name, &select, &sql, false).await.map_err(|e| format!("view {name}: {e}"))?;
        n += 1;
    }
    Ok(n)
}

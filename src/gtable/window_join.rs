//! Window join (R6, T2): for each left row, aggregates of the right rows with the same key whose
//! time is within [t - before, t + after].
//!
//! ```sql
//! SELECT * FROM window_join('trades', 'quotes', 'ts', 'sym', '1s', '0s', 'avg(bid)', 'max(ask)', 'count(*)')
//! ```
//!
//! Arguments: left, right, time column (both sides), key column ('' for none), how far before and
//! after (a duration: `500ms`, `1s`, `5m`, `2h`, `1d`, `100us`, `10ns`, or a plain number in the
//! time column's own units), then one or more aggregates of right columns: `count(*)`,
//! `count(c)`, `sum`, `avg`, `min`, `max`, `first`, `last` (first/last by time in the window; on
//! equal times, first is the smallest value at the earliest time and last the largest at the
//! latest, so the answer never depends on the order rows were read in).
//! Output: every left column, then one column per aggregate named like `avg_bid` (`count` for
//! `count(*)`). An empty window gives count 0 and NULL for the others. Left rows with a NULL time
//! or key get an empty window; right rows with a NULL time or key are never in one; NULL values
//! are skipped by every aggregate but `count(*)`.
//!
//! How: the right side sorted by (key, time); per left row two binary searches find the window;
//! count/sum/avg come from prefix sums (O(1) per row), min/max/first/last scan or index the window.

use super::sql::{join_keys, str_arg, times_of};
use async_trait::async_trait;
use datafusion::arrow::array::{Array, ArrayRef, Float64Array, Int64Array, RecordBatch};
use datafusion::arrow::compute::{cast, concat_batches};
use datafusion::arrow::datatypes::{DataType, Field, Schema, SchemaRef, TimeUnit};
use datafusion::catalog::{Session, TableFunctionImpl, TableProvider};
use datafusion::common::Result as DFResult;
use datafusion::datasource::{MemTable, TableType};
use datafusion::error::DataFusionError;
use datafusion::logical_expr::Expr;
use datafusion::physical_plan::ExecutionPlan;
use datafusion::prelude::SessionContext;
use std::sync::Arc;

#[derive(Clone, Copy, Debug, PartialEq)]
enum Agg {
    CountStar,
    Count,
    Sum,
    Avg,
    Min,
    Max,
    First,
    Last,
}

pub struct WindowJoin {
    context: Box<dyn Fn() -> Option<SessionContext> + Send + Sync>,
}

impl WindowJoin {
    pub fn new(ctx: &SessionContext) -> Self {
        let state = ctx.state_weak_ref();
        Self { context: Box::new(move || state.upgrade().map(|s| SessionContext::new_with_state(s.read().clone()))) }
    }
}

impl std::fmt::Debug for WindowJoin {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("WindowJoin")
    }
}

const USAGE: &str = "window_join('left', 'right', 'time', 'key' or '', 'before', 'after', 'agg(col)', ..)";

/// A duration in the time column's units: `<number><unit>` or a plain number (already in them).
fn duration(s: &str, t: &DataType) -> DFResult<i64> {
    let s = s.trim();
    let split = s.find(|c: char| !(c.is_ascii_digit() || c == '.')).unwrap_or(s.len());
    let (num, unit) = (&s[..split], s[split..].trim());
    let n: f64 = num.parse().map_err(|_| DataFusionError::Plan(format!("window_join: bad duration {s:?}")))?;
    if unit.is_empty() {
        return Ok(n as i64);
    }
    let ns: f64 = match unit {
        "ns" => 1.0,
        "us" | "U" => 1e3,
        "ms" | "T" => 1e6,
        "s" => 1e9,
        "m" => 60e9,
        "h" => 3600e9,
        "d" => 86400e9,
        _ => return Err(DataFusionError::Plan(format!("window_join: unknown unit in {s:?} (ns, us, ms, s, m, h, d)"))),
    };
    let per: f64 = match t {
        DataType::Timestamp(TimeUnit::Second, _) => 1e9,
        DataType::Timestamp(TimeUnit::Millisecond, _) | DataType::Date64 => 1e6,
        DataType::Timestamp(TimeUnit::Microsecond, _) => 1e3,
        DataType::Timestamp(TimeUnit::Nanosecond, _) => 1.0,
        DataType::Date32 => 86400e9,
        _ => return Err(DataFusionError::Plan(format!("window_join: the time column is {t}: give the window as a plain number"))),
    };
    let v = n * ns / per;
    if v.fract() != 0.0 {
        return Err(DataFusionError::Plan(format!("window_join: {s:?} is not a whole number of the time column's units")));
    }
    Ok(v as i64)
}

fn parse_agg(s: &str) -> DFResult<(Agg, Option<String>)> {
    let s = s.trim();
    let open = s.find('(').filter(|_| s.ends_with(')')).ok_or_else(|| DataFusionError::Plan(format!("window_join: aggregate {s:?} is not like avg(col)")))?;
    let f = s[..open].trim().to_ascii_lowercase();
    let arg = s[open + 1..s.len() - 1].trim().trim_matches('"').to_string();
    let k = match (f.as_str(), arg.as_str()) {
        ("count", "*") => return Ok((Agg::CountStar, None)),
        ("count", _) => Agg::Count,
        ("sum", _) => Agg::Sum,
        ("avg", _) => Agg::Avg,
        ("min", _) => Agg::Min,
        ("max", _) => Agg::Max,
        ("first", _) => Agg::First,
        ("last", _) => Agg::Last,
        _ => return Err(DataFusionError::Plan(format!("window_join: {f} is not one of count, sum, avg, min, max, first, last"))),
    };
    if arg.is_empty() || arg == "*" {
        return Err(DataFusionError::Plan(format!("window_join: {s:?} needs a column")));
    }
    Ok((k, Some(arg)))
}

impl TableFunctionImpl for WindowJoin {
    fn call_with_args(&self, args: datafusion::catalog::TableFunctionArgs) -> DFResult<Arc<dyn TableProvider>> {
        let a = args.exprs();
        if a.len() < 7 {
            return Err(DataFusionError::Plan(USAGE.into()));
        }
        let s: Vec<String> = a.iter().map(str_arg).collect::<DFResult<_>>().map_err(|_| DataFusionError::Plan(format!("{USAGE}: string literals")))?;
        let ctx = (self.context)().ok_or_else(|| DataFusionError::Internal("window_join: the SQL context is gone".into()))?;
        let (l, r) = (s[0].clone(), s[1].clone());
        let (ls, rs) = std::thread::scope(|sc| {
            sc.spawn(|| {
                let rt = tokio::runtime::Builder::new_current_thread().build().map_err(|e| DataFusionError::External(Box::new(e)))?;
                rt.block_on(async { Ok::<_, DataFusionError>((ctx.table_provider(l.as_str()).await?.schema(), ctx.table_provider(r.as_str()).await?.schema())) })
            })
            .join()
            .map_err(|_| DataFusionError::Internal("window_join schema lookup panicked".into()))?
        })?;
        let time = s[2].clone();
        let tty = ls.field(ls.index_of(&time)?).data_type().clone();
        rs.index_of(&time)?;
        let by = s[3].clone();
        if !by.is_empty() {
            ls.index_of(&by)?;
            rs.index_of(&by)?;
        }
        let (before, after) = (duration(&s[4], &tty)?, duration(&s[5], &tty)?);
        if before < 0 || after < 0 {
            return Err(DataFusionError::Plan("window_join: before and after are distances (not negative)".into()));
        }
        let mut aggs = Vec::new();
        let mut fields: Vec<Field> = ls.fields().iter().map(|f| f.as_ref().clone()).collect();
        for x in &s[6..] {
            let (k, c) = parse_agg(x)?;
            let name = match &c {
                None => "count".to_string(),
                Some(c) => {
                    let f = rs.field(rs.index_of(c)?);
                    if k != Agg::Count && !f.data_type().is_numeric() {
                        return Err(DataFusionError::Plan(format!("window_join: {x} needs a numeric column")));
                    }
                    format!("{}_{c}", x[..x.find('(').unwrap()].trim().to_ascii_lowercase())
                }
            };
            if fields.iter().any(|f| f.name() == &name) {
                return Err(DataFusionError::Plan(format!("window_join: two output columns named {name}")));
            }
            fields.push(match k {
                Agg::CountStar | Agg::Count => Field::new(name, DataType::Int64, false),
                _ => Field::new(name, DataType::Float64, true),
            });
            aggs.push((k, c));
        }
        Ok(Arc::new(WindowProvider { ctx, left: s[0].clone(), right: s[1].clone(), time, by, before, after, aggs, schema: Arc::new(Schema::new(fields)) }))
    }
}

struct WindowProvider {
    ctx: SessionContext,
    left: String,
    right: String,
    time: String,
    by: String,
    before: i64,
    after: i64,
    aggs: Vec<(Agg, Option<String>)>,
    schema: SchemaRef,
}

impl std::fmt::Debug for WindowProvider {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "window_join({}, {})", self.left, self.right)
    }
}

fn q(s: &str) -> String {
    format!("\"{}\"", s.replace('"', "\"\""))
}

/// One right column's values, in the right side's (key, time) order.
struct Col {
    v: Vec<f64>,
    ok: Vec<bool>,
    /// Prefix sums of v (where ok) and of ok, length n + 1.
    sum: Vec<f64>,
    cnt: Vec<i64>,
}

#[async_trait]
impl TableProvider for WindowProvider {
    fn schema(&self) -> SchemaRef {
        self.schema.clone()
    }
    fn table_type(&self) -> TableType {
        TableType::Temporary
    }
    async fn scan(&self, state: &dyn Session, projection: Option<&[usize]>, filters: &[Expr], limit: Option<usize>) -> DFResult<Arc<dyn ExecutionPlan>> {
        let e = |s: String| DataFusionError::Execution(s);
        let lb = self.ctx.sql(&format!("SELECT * FROM {}", q(&self.left))).await?.collect().await?;
        let ls = self.ctx.table_provider(self.left.as_str()).await?.schema();
        let l = concat_batches(&ls, &lb)?;
        let mut rcols = vec![q(&self.time)];
        if !self.by.is_empty() {
            rcols.push(q(&self.by));
        }
        let mut names: Vec<String> = Vec::new();
        for (_, c) in &self.aggs {
            if let Some(c) = c
                && !names.contains(c)
            {
                names.push(c.clone());
                rcols.push(q(c));
            }
        }
        let rdf = self.ctx.sql(&format!("SELECT {} FROM {}", rcols.join(", "), q(&self.right))).await?;
        let rsch: SchemaRef = Arc::new(rdf.schema().as_arrow().clone());
        let r = concat_batches(&rsch, &rdf.collect().await?)?;
        let ty = ls.field(ls.index_of(&self.time)?).data_type().clone();
        let rt_col = cast(r.column(0), &ty)?;
        let (lt, lvalid) = times_of(l.column(ls.index_of(&self.time)?)).map_err(e)?;
        let (rt, rvalid) = times_of(&rt_col).map_err(e)?;
        let (mut lk, mut rk, nkeys) = if self.by.is_empty() { (vec![0; l.num_rows()], vec![0; r.num_rows()], 1) } else { join_keys(l.column(ls.index_of(&self.by)?), r.column(1)).map_err(e)? };
        // NULL keys or times: out of every window
        let none = u32::MAX;
        for (k, i) in lk.iter_mut().zip(0..) {
            if lvalid.as_ref().is_some_and(|v| !v[i]) {
                *k = none;
            }
        }
        for (k, i) in rk.iter_mut().zip(0..) {
            if rvalid.as_ref().is_some_and(|v| !v[i]) {
                *k = none;
            }
        }
        // right rows by (key, time), the NULL key's rows dropped; runs per key
        let mut order: Vec<u32> = (0..r.num_rows() as u32).filter(|&i| rk[i as usize] != none).collect();
        order.sort_unstable_by_key(|&i| (rk[i as usize], rt[i as usize], i));
        let mut start = vec![0usize; nkeys + 1];
        for &i in &order {
            start[rk[i as usize] as usize + 1] += 1;
        }
        for k in 0..nkeys {
            start[k + 1] += start[k];
        }
        let st: Vec<i64> = order.iter().map(|&i| rt[i as usize]).collect();
        let mut cols: Vec<(String, Col)> = Vec::new();
        for (j, c) in names.iter().enumerate() {
            let a = r.column(if self.by.is_empty() { 1 } else { 2 } + j);
            let num = a.data_type().is_numeric();
            let f = if num { Some(cast(a, &DataType::Float64)?) } else { None };
            let fv = f.as_ref().map(|f| f.as_any().downcast_ref::<Float64Array>().unwrap().clone());
            let mut v = Vec::with_capacity(order.len());
            let mut ok = Vec::with_capacity(order.len());
            for &i in &order {
                let i = i as usize;
                ok.push(a.is_valid(i));
                v.push(fv.as_ref().map_or(0.0, |x| x.value(i)));
            }
            let mut sum = vec![0.0; order.len() + 1];
            let mut cnt = vec![0i64; order.len() + 1];
            for i in 0..order.len() {
                sum[i + 1] = sum[i] + if ok[i] { v[i] } else { 0.0 };
                cnt[i + 1] = cnt[i] + ok[i] as i64;
            }
            cols.push((c.clone(), Col { v, ok, sum, cnt }));
        }
        let n = l.num_rows();
        let mut outs: Vec<ArrayRef> = Vec::new();
        // the window of each left row: [lo, hi) in `order`
        let win: Vec<(usize, usize)> = (0..n)
            .map(|i| {
                let k = lk[i];
                if k == none || k as usize >= nkeys {
                    return (0, 0);
                }
                let (a, b) = (start[k as usize], start[k as usize + 1]);
                let run = &st[a..b];
                let lo = run.partition_point(|&t| t < lt[i].saturating_sub(self.before));
                let hi = run.partition_point(|&t| t <= lt[i].saturating_add(self.after));
                (a + lo, a + hi.max(lo))
            })
            .collect();
        for (k, c) in &self.aggs {
            let col = c.as_ref().map(|c| &cols.iter().find(|x| &x.0 == c).unwrap().1);
            let arr: ArrayRef = match (k, col) {
                (Agg::CountStar, _) => Arc::new(Int64Array::from(win.iter().map(|&(a, b)| (b - a) as i64).collect::<Vec<_>>())),
                (Agg::Count, Some(c)) => Arc::new(Int64Array::from(win.iter().map(|&(a, b)| c.cnt[b] - c.cnt[a]).collect::<Vec<_>>())),
                (Agg::Sum, Some(c)) => Arc::new(win.iter().map(|&(a, b)| (c.cnt[b] > c.cnt[a]).then(|| c.sum[b] - c.sum[a])).collect::<Float64Array>()),
                (Agg::Avg, Some(c)) => Arc::new(win.iter().map(|&(a, b)| (c.cnt[b] > c.cnt[a]).then(|| (c.sum[b] - c.sum[a]) / (c.cnt[b] - c.cnt[a]) as f64)).collect::<Float64Array>()),
                (Agg::Min | Agg::Max, Some(c)) => {
                    let max = *k == Agg::Max;
                    Arc::new(
                        win.iter()
                            .map(|&(a, b)| {
                                // NaN is the greatest value, as in DataFusion's MIN/MAX
                                let it = (a..b).filter(|&i| c.ok[i]).map(|i| c.v[i]);
                                if max { it.max_by(f64::total_cmp) } else { it.min_by(f64::total_cmp) }
                            })
                            .collect::<Float64Array>(),
                    )
                }
                (Agg::First, Some(c)) => Arc::new(
                    win.iter()
                        .map(|&(a, b)| {
                            let i = (a..b).find(|&i| c.ok[i])?;
                            (i..b).take_while(|&j| st[j] == st[i]).filter(|&j| c.ok[j]).map(|j| c.v[j]).reduce(|x, y| if y.total_cmp(&x).is_lt() { y } else { x })
                        })
                        .collect::<Float64Array>(),
                ),
                (Agg::Last, Some(c)) => Arc::new(
                    win.iter()
                        .map(|&(a, b)| {
                            let i = (a..b).rev().find(|&i| c.ok[i])?;
                            (a..=i).rev().take_while(|&j| st[j] == st[i]).filter(|&j| c.ok[j]).map(|j| c.v[j]).reduce(|x, y| if y.total_cmp(&x).is_gt() { y } else { x })
                        })
                        .collect::<Float64Array>(),
                ),
                _ => return Err(DataFusionError::Internal("window_join aggregate".into())),
            };
            outs.push(arr);
        }
        let mut all: Vec<ArrayRef> = l.columns().to_vec();
        all.extend(outs);
        let out = RecordBatch::try_new_with_options(self.schema.clone(), all, &datafusion::arrow::record_batch::RecordBatchOptions::new().with_row_count(Some(n)))?;
        let mt = MemTable::try_new(self.schema.clone(), vec![vec![out]])?;
        mt.scan(state, projection, filters, limit).await
    }
}

#[cfg(test)]
mod tests {
    use super::WindowJoin;
    use datafusion::arrow::array::{Array, Float64Array, Int64Array, RecordBatch, StringArray, TimestampMillisecondArray};
    use datafusion::arrow::datatypes::{DataType, Field, Schema, TimeUnit};
    use datafusion::datasource::MemTable;
    use datafusion::prelude::SessionContext;
    use std::sync::Arc;

    /// Random trades and quotes (NULL keys, times and values; repeated times; keys only on one
    /// side), split into batches and partitions: every aggregate equals a brute force over the
    /// right rows, with a millisecond timestamp and windows given as durations.
    #[test]
    fn window_join_matches_brute_force() {
        let rt = tokio::runtime::Builder::new_multi_thread().enable_all().build().unwrap();
        let ctx = SessionContext::new();
        ctx.register_udtf("window_join", Arc::new(WindowJoin::new(&ctx)));
        let mut x: u64 = 7;
        let mut rnd = |m: u64| {
            x = x.wrapping_mul(6364136223846793005).wrapping_add(1442695040888963407);
            (x >> 33) % m
        };
        type Row = (Option<i64>, Option<String>, Option<f64>);
        let mut make = |n: usize, keys: u64| -> Vec<Row> {
            (0..n)
                .map(|_| {
                    let t = (rnd(20) != 0).then(|| rnd(60_000) as i64);
                    let k = (rnd(15) != 0).then(|| format!("K{}", rnd(keys)));
                    let v = (rnd(10) != 0).then(|| rnd(1000) as f64 / 4.0);
                    (t, k, v)
                })
                .collect()
        };
        let quotes = make(6000, 7);
        let trades = make(1500, 9);
        let schema = |v: &str| Arc::new(Schema::new(vec![Field::new("ts", DataType::Timestamp(TimeUnit::Millisecond, None), true), Field::new("sym", DataType::Utf8, true), Field::new(v, DataType::Float64, true)]));
        let table = |rows: &[Row], v: &str| {
            let s = schema(v);
            let parts: Vec<Vec<RecordBatch>> = rows
                .chunks(1000)
                .map(|c| {
                    vec![RecordBatch::try_new(
                        s.clone(),
                        vec![
                            Arc::new(TimestampMillisecondArray::from(c.iter().map(|r| r.0).collect::<Vec<_>>())),
                            Arc::new(StringArray::from(c.iter().map(|r| r.1.clone()).collect::<Vec<_>>())),
                            Arc::new(Float64Array::from(c.iter().map(|r| r.2).collect::<Vec<_>>())),
                        ],
                    )
                    .unwrap()]
                })
                .collect();
            Arc::new(MemTable::try_new(s, parts).unwrap())
        };
        ctx.register_table("quotes", table(&quotes, "bid")).unwrap();
        ctx.register_table("trades", table(&trades, "price")).unwrap();
        for (before, after, bms, ams) in [("1s", "0s", 1000, 0), ("250ms", "2s", 250, 2000), ("0", "0", 0, 0)] {
            let sql = format!(
                "SELECT CAST(ts AS BIGINT), sym, price, count, count_bid, sum_bid, avg_bid, min_bid, max_bid, first_bid, last_bid \
                 FROM window_join('trades', 'quotes', 'ts', 'sym', '{before}', '{after}', 'count(*)', 'count(bid)', 'sum(bid)', 'avg(bid)', 'min(bid)', 'max(bid)', 'first(bid)', 'last(bid)')"
            );
            let b = rt.block_on(async { ctx.sql(&sql).await.unwrap().collect().await.unwrap() });
            let mut got: Vec<String> = Vec::new();
            for b in &b {
                for i in 0..b.num_rows() {
                    let f = |c: usize| {
                        let a = b.column(c);
                        if a.is_null(i) {
                            return "-".to_string();
                        }
                        match a.data_type() {
                            DataType::Int64 => a.as_any().downcast_ref::<Int64Array>().unwrap().value(i).to_string(),
                            DataType::Utf8 => a.as_any().downcast_ref::<StringArray>().unwrap().value(i).to_string(),
                            _ => format!("{:.6}", a.as_any().downcast_ref::<Float64Array>().unwrap().value(i)),
                        }
                    };
                    got.push((0..11).map(f).collect::<Vec<_>>().join("|"));
                }
            }
            let mut want: Vec<String> = Vec::new();
            for t in &trades {
                let mut w: Vec<(i64, usize, Option<f64>)> = Vec::new();
                if let (Some(tt), Some(tk)) = (t.0, &t.1) {
                    for (j, q) in quotes.iter().enumerate() {
                        if let (Some(qt), Some(qk)) = (q.0, &q.1)
                            && qk == tk
                            && qt >= tt - bms
                            && qt <= tt + ams
                        {
                            w.push((qt, j, q.2));
                        }
                    }
                }
                // by time, then value: first/last on equal times are the smallest/largest value
                w.sort_by(|x, y| x.0.cmp(&y.0).then(x.2.partial_cmp(&y.2).unwrap()));
                let vals: Vec<f64> = w.iter().filter_map(|x| x.2).collect();
                let o = |v: Option<f64>| v.map_or("-".to_string(), |v| format!("{v:.6}"));
                let n = vals.len();
                want.push(
                    [
                        t.0.map_or("-".into(), |v| v.to_string()),
                        t.1.clone().unwrap_or("-".into()),
                        o(t.2),
                        w.len().to_string(),
                        n.to_string(),
                        o((n > 0).then(|| vals.iter().sum())),
                        o((n > 0).then(|| vals.iter().sum::<f64>() / n as f64)),
                        o(vals.iter().copied().reduce(f64::min)),
                        o(vals.iter().copied().reduce(f64::max)),
                        o(vals.first().copied()),
                        o(vals.last().copied()),
                    ]
                    .join("|"),
                );
            }
            got.sort();
            want.sort();
            assert_eq!(got.len(), want.len());
            for (g, w) in got.iter().zip(&want) {
                assert_eq!(g, w, "window {before} {after}");
            }
            assert!(want.iter().any(|w| !w.contains("|0|0|")), "some windows are not empty");
        }
        // errors: unknown unit, bad aggregate, non-numeric sum
        for bad in [
            "window_join('trades', 'quotes', 'ts', 'sym', '1y', '0s', 'count(*)')",
            "window_join('trades', 'quotes', 'ts', 'sym', '1s', '0s', 'median(bid)')",
            "window_join('trades', 'quotes', 'ts', 'sym', '1s', '0s', 'sum(sym)')",
        ] {
            assert!(rt.block_on(async { ctx.sql(&format!("SELECT * FROM {bad}")).await }).is_err(), "{bad}");
        }
    }
}

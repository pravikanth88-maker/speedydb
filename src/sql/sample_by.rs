//! QuestDB-style time sampling for tables with a designated time column (general tables):
//!
//! ```sql
//! SELECT ts, sym, avg(price), vwap(price, size), first(price), last(price)
//! FROM trades WHERE ts >= '2024-01-02' SAMPLE BY 5m FILL(PREV) [ALIGN TO CALENDAR]
//! [ORDER BY ..] [LIMIT ..]
//! ```
//!
//! becomes `GROUP BY date_bin(INTERVAL '5 minutes', ts, epoch)` with the other selected columns
//! as keys (answered from the index's time buckets when the aggregates allow), ordered by keys
//! then time unless the query orders it, and the fill applied to the result: missing buckets
//! between the first and the last one get NULL, a constant, the previous value or a linear
//! interpolation (one mode for all aggregates, or one per aggregate). `vwap(p, s)` is
//! `sum(p * s) / sum(s)`; `first(x)` / `last(x)` are `first_value` / `last_value` by time.
//! Units: U (µs), T (ms), s, m, h, d; calendar units (months, years) are not fixed strides and
//! are refused.

use super::SqlOutput;
use datafusion::arrow::array::{Array, ArrayRef, RecordBatch};
use datafusion::arrow::compute::{cast, concat_batches};
use datafusion::arrow::datatypes::{DataType, TimeUnit};
use datafusion::common::ScalarValue;
use datafusion::sql::sqlparser::ast::{Expr, FunctionArg, FunctionArgExpr, FunctionArguments, GroupByExpr, Ident, SelectItem, SetExpr, Statement, TableFactor, visit_expressions_mut};
use datafusion::sql::sqlparser::dialect::PostgreSqlDialect;
use datafusion::sql::sqlparser::parser::Parser;
use std::collections::HashMap;
use std::ops::ControlFlow;

#[derive(Clone, Debug, PartialEq)]
pub enum FillMode {
    Null,
    Prev,
    Linear,
    Const(String),
}

#[derive(Debug)]
pub struct Sample {
    /// The query to run instead.
    pub sql: String,
    /// With FILL: the query without its ORDER BY / LIMIT (ordered by keys, then time), and that
    /// tail, applied to the filled rows.
    pub sql_no_tail: String,
    pub tail: String,
    /// Bucket width in the time column's units.
    pub stride: i64,
    /// Output positions: the bucket, the keys, the aggregates (in select order).
    pub bucket_pos: usize,
    pub key_pos: Vec<usize>,
    pub agg_pos: Vec<usize>,
    /// None: no fill (QuestDB's FILL(NONE)).
    pub fill: Option<Vec<FillMode>>,
    /// Whether the query gave its own ORDER BY (else results are by keys, then time).
    pub ordered: bool,
}

/// Byte offsets of `needle` (ASCII, lowercase, matched case-insensitively at word bounds) in
/// `sql`, outside quotes.
pub(crate) fn find_kw(sql: &str, needle: &str) -> Option<usize> {
    let b = sql.as_bytes();
    let n = needle.as_bytes();
    let mut quote: Option<u8> = None;
    let mut i = 0;
    while i < b.len() {
        let c = b[i];
        match quote {
            Some(q) if c == q => quote = None,
            Some(_) => {}
            None if c == b'\'' || c == b'"' => quote = Some(c),
            None => {
                let starts_word = i == 0 || !(b[i - 1].is_ascii_alphanumeric() || b[i - 1] == b'_');
                if starts_word && i + n.len() <= b.len() && b[i..i + n.len()].eq_ignore_ascii_case(n) {
                    let end = i + n.len();
                    if end == b.len() || !(b[end].is_ascii_alphanumeric() || b[end] == b'_') {
                        return Some(i);
                    }
                }
            }
        }
        i += 1;
    }
    None
}

/// `SAMPLE BY` followed by whitespace-separated words (`sample   by`).
fn find_sample_by(sql: &str) -> Option<(usize, usize)> {
    let mut from = 0;
    while let Some(i) = find_kw(&sql[from..], "sample") {
        let at = from + i;
        let rest = &sql[at + 6..];
        let trimmed = rest.trim_start();
        if trimmed.len() >= 2 && trimmed[..2].eq_ignore_ascii_case("by") && trimmed[2..].starts_with(|c: char| c.is_whitespace()) {
            return Some((at, at + 6 + (rest.len() - trimmed.len()) + 2));
        }
        from = at + 6;
    }
    None
}

fn parse_expr(s: &str) -> Result<Expr, String> {
    Parser::new(&PostgreSqlDialect {}).try_with_sql(s).and_then(|mut p| p.parse_expr()).map_err(|e| format!("SAMPLE BY: {e}"))
}

fn args_of(f: &datafusion::sql::sqlparser::ast::Function) -> Option<Vec<String>> {
    let FunctionArguments::List(l) = &f.args else { return None };
    l.args
        .iter()
        .map(|a| match a {
            FunctionArg::Unnamed(FunctionArgExpr::Expr(e)) => Some(e.to_string()),
            _ => None,
        })
        .collect()
}

/// `Some(rewrite)` if `sql` has `SAMPLE BY`. `time_of(table)`: the table's designated time
/// column and its type.
pub fn rewrite(sql: &str, time_of: impl Fn(&str) -> Option<(String, DataType)>) -> Result<Option<Sample>, String> {
    let Some((at, after)) = find_sample_by(sql) else { return Ok(None) };
    let head = &sql[..at];
    // <n><unit>
    let rest = sql[after..].trim_start();
    let digits = rest.chars().take_while(|c| c.is_ascii_digit()).count();
    let n: i64 = rest[..digits].parse().map_err(|_| "SAMPLE BY needs <n><unit>, e.g. 5m".to_string())?;
    let unit_len = rest[digits..].chars().take_while(|c| c.is_ascii_alphabetic()).count();
    let unit = &rest[digits..digits + unit_len];
    let (unit_ns, unit_name): (i64, &str) = match unit {
        "U" | "us" => (1_000, "microseconds"),
        "T" | "ms" => (1_000_000, "milliseconds"),
        "s" => (1_000_000_000, "seconds"),
        "m" => (60_000_000_000, "minutes"),
        "h" => (3_600_000_000_000, "hours"),
        "d" => (86_400_000_000_000, "days"),
        "M" | "y" => return Err("SAMPLE BY: months and years are not fixed strides; use d (days) or GROUP BY date_trunc".into()),
        u => return Err(format!("SAMPLE BY: unknown unit {u:?} (U, T, s, m, h, d)")),
    };
    if n <= 0 {
        return Err("SAMPLE BY: the stride must be positive".into());
    }
    let mut rest = rest[digits + unit_len..].trim_start();
    // FILL(...)
    let mut fill: Option<Vec<FillMode>> = None;
    if rest.len() >= 4 && rest[..4].eq_ignore_ascii_case("fill") {
        let r = rest[4..].trim_start();
        let close = r.find(')').filter(|_| r.starts_with('(')).ok_or("SAMPLE BY: FILL(...) not closed")?;
        let modes: Vec<String> = r[1..close].split(',').map(|x| x.trim().to_string()).collect();
        rest = r[close + 1..].trim_start();
        if !(modes.len() == 1 && modes[0].eq_ignore_ascii_case("none")) {
            fill = Some(
                modes
                    .iter()
                    .map(|m| match m.to_ascii_lowercase().as_str() {
                        "null" => Ok(FillMode::Null),
                        "prev" => Ok(FillMode::Prev),
                        "linear" => Ok(FillMode::Linear),
                        "none" => Err("SAMPLE BY: NONE only as the whole fill".to_string()),
                        _ => Ok(FillMode::Const(m.trim_matches('\'').to_string())),
                    })
                    .collect::<Result<_, _>>()?,
            );
        }
    }
    // ALIGN TO CALENDAR (the default here: buckets from the epoch); FIRST OBSERVATION is not
    // supported
    if let Some(i) = find_kw(rest, "align") {
        if i == 0 {
            let r = rest[5..].trim_start();
            let words: Vec<&str> = r.split_whitespace().take(2).collect();
            if words.len() == 2 && words[0].eq_ignore_ascii_case("to") && words[1].eq_ignore_ascii_case("calendar") {
                let skip = r.find(words[1]).unwrap() + words[1].len();
                rest = r[skip..].trim_start();
            } else {
                return Err("SAMPLE BY: only ALIGN TO CALENDAR is supported".into());
            }
        }
    }
    let tail = rest;
    if !(tail.is_empty() || tail.starts_with(';') || find_kw(tail, "order") == Some(0) || find_kw(tail, "limit") == Some(0)) {
        return Err(format!("SAMPLE BY: unexpected {:?}", tail.split_whitespace().next().unwrap_or("")));
    }
    let ordered = find_kw(tail, "order").is_some();

    let mut stmts = Parser::parse_sql(&PostgreSqlDialect {}, head).map_err(|e| format!("SAMPLE BY: {e}"))?;
    let [Statement::Query(q)] = stmts.as_mut_slice() else { return Err("SAMPLE BY: one SELECT".into()) };
    let SetExpr::Select(sel) = q.body.as_mut() else { return Err("SAMPLE BY: one SELECT".into()) };
    if !matches!(&sel.group_by, GroupByExpr::Expressions(v, _) if v.is_empty()) {
        return Err("SAMPLE BY groups by the selected columns: no GROUP BY".into());
    }
    let [from] = sel.from.as_slice() else { return Err("SAMPLE BY: one table".into()) };
    if !from.joins.is_empty() {
        return Err("SAMPLE BY: one table, no joins".into());
    }
    let TableFactor::Table { name, .. } = &from.relation else { return Err("SAMPLE BY: FROM a table".into()) };
    let tname = name.0.last().map(|p| p.to_string().trim_matches('"').to_string()).unwrap_or_default();
    let (ts, dt) = time_of(&tname).ok_or_else(|| format!("SAMPLE BY needs a table with a designated time column; {tname} has none"))?;
    let per_unit: i64 = match &dt {
        DataType::Timestamp(TimeUnit::Second, _) => 1_000_000_000,
        DataType::Timestamp(TimeUnit::Millisecond, _) => 1_000_000,
        DataType::Timestamp(TimeUnit::Microsecond, _) => 1_000,
        DataType::Timestamp(TimeUnit::Nanosecond, _) => 1,
        d => return Err(format!("SAMPLE BY needs a timestamp time column ({ts} is {d})")),
    };
    let ns = n.checked_mul(unit_ns).ok_or("SAMPLE BY: stride too large")?;
    if ns % per_unit != 0 {
        return Err(format!("SAMPLE BY: {n}{unit} is finer than {ts}'s unit"));
    }
    let ts_sql = format!("\"{}\"", ts.replace('"', "\"\""));
    let bin = format!("date_bin(INTERVAL '{n} {unit_name}', {ts_sql}, TIMESTAMP '1970-01-01 00:00:00')");

    // macros
    let first_last = |f: &str, x: &str| format!("{f}({x} ORDER BY {ts_sql})");
    let mut err = None;
    let _ = visit_expressions_mut(&mut sel.projection, |e| {
        if let Expr::Function(f) = e {
            let name = f.name.to_string().to_ascii_lowercase();
            let new = match (name.as_str(), args_of(f).as_deref()) {
                ("vwap", Some([p, s])) => Some(format!("(SUM(({p}) * ({s})) / SUM({s}))")),
                ("first", Some([x])) => Some(first_last("first_value", x)),
                ("last", Some([x])) => Some(first_last("last_value", x)),
                ("vwap" | "first" | "last", _) => {
                    err = Some(format!("SAMPLE BY: wrong arguments to {name}"));
                    None
                }
                _ => None,
            };
            if let Some(n) = new {
                match parse_expr(&n) {
                    Ok(x) => *e = x,
                    Err(x) => err = Some(x),
                }
            }
        }
        ControlFlow::<()>::Continue(())
    });
    if let Some(e) = err {
        return Err(e);
    }

    // the time column becomes the bucket; other plain columns are keys; the rest aggregates
    let (mut bucket_pos, mut key_pos, mut agg_pos) = (None, Vec::new(), Vec::new());
    for (i, item) in sel.projection.iter_mut().enumerate() {
        let (expr, alias) = match item {
            SelectItem::UnnamedExpr(e) => (e.clone(), None),
            SelectItem::ExprWithAlias { expr, alias } => (expr.clone(), Some(alias.clone())),
            _ => return Err("SAMPLE BY: name the columns (no *)".into()),
        };
        let col = match &expr {
            Expr::Identifier(id) => Some(id.value.clone()),
            Expr::CompoundIdentifier(ids) => ids.last().map(|id| id.value.clone()),
            _ => None,
        };
        match col {
            Some(c) if c == ts && bucket_pos.is_none() => {
                *item = SelectItem::ExprWithAlias { expr: parse_expr(&bin)?, alias: alias.unwrap_or_else(|| Ident::with_quote('"', &ts)) };
                bucket_pos = Some(i);
            }
            Some(_) => key_pos.push(i),
            None => agg_pos.push(i),
        }
    }
    let bucket_pos = bucket_pos.ok_or_else(|| format!("SAMPLE BY: select the time column {ts}"))?;
    if let Some(f) = &fill {
        if f.len() != 1 && f.len() != agg_pos.len() {
            return Err(format!("SAMPLE BY: FILL has {} modes for {} aggregates", f.len(), agg_pos.len()));
        }
    }
    let ordinals = |v: &[usize]| v.iter().map(|i| (i + 1).to_string()).collect::<Vec<_>>();
    let mut group = ordinals(&key_pos);
    group.push((bucket_pos + 1).to_string());
    let base = format!("{} GROUP BY {}", stmts[0], group.join(", "));
    let sql_no_tail = format!("{base} ORDER BY {}", group.join(", "));
    let mut out = if ordered { base } else { sql_no_tail.clone() };
    let tail = tail.trim_end().trim_end_matches(';').trim_end().to_string();
    if !tail.is_empty() {
        out.push(' ');
        out += &tail;
    }
    Ok(Some(Sample { sql: out, sql_no_tail, tail, stride: ns / per_unit, bucket_pos, key_pos, agg_pos, fill, ordered }))
}

/// Missing buckets filled as asked: per key, every bucket from the first to the last one of
/// the whole result.
pub fn fill(out: SqlOutput, s: &Sample) -> Result<SqlOutput, String> {
    let Some(modes) = &s.fill else { return Ok(out) };
    let schema = out.schema.clone();
    let all = concat_batches(&schema, &out.batches).map_err(|e| e.to_string())?;
    let n = all.num_rows();
    if n == 0 {
        return Ok(out);
    }
    let buckets_arr = cast(all.column(s.bucket_pos), &DataType::Int64).map_err(|e| e.to_string())?;
    let buckets = buckets_arr.as_any().downcast_ref::<datafusion::arrow::array::Int64Array>().ok_or("bucket column")?;
    let (lo, hi) = (0..n).filter(|&r| buckets.is_valid(r)).map(|r| buckets.value(r)).fold((i64::MAX, i64::MIN), |(a, b), x| (a.min(x), b.max(x)));
    let per_key = ((hi - lo) / s.stride + 1) as usize;
    // rows by key, in first-seen order
    let mut order: Vec<String> = Vec::new();
    let mut by_key: HashMap<String, (Vec<ScalarValue>, HashMap<i64, usize>)> = HashMap::new();
    for r in 0..n {
        let key: Vec<ScalarValue> = s.key_pos.iter().map(|&c| ScalarValue::try_from_array(all.column(c), r)).collect::<Result<_, _>>().map_err(|e| e.to_string())?;
        let k = format!("{key:?}");
        let e = by_key.entry(k.clone()).or_insert_with(|| {
            order.push(k);
            (key, HashMap::new())
        });
        if buckets.is_valid(r) {
            e.1.insert(buckets.value(r), r);
        }
    }
    if per_key.saturating_mul(order.len()) > 10_000_000 {
        return Err(format!("SAMPLE BY FILL would make {} rows; narrow the time range or widen the stride", per_key * order.len()));
    }
    let mode_of = |i: usize| if modes.len() == 1 { &modes[0] } else { &modes[i] };
    let ncols = schema.fields().len();
    let mut cols: Vec<Vec<ScalarValue>> = vec![Vec::new(); ncols];
    let get = |c: usize, r: usize| ScalarValue::try_from_array(all.column(c), r).map_err(|e| e.to_string());
    for k in &order {
        let (key, rows) = &by_key[k];
        let present: Vec<i64> = {
            let mut v: Vec<i64> = rows.keys().copied().collect();
            v.sort_unstable();
            v
        };
        for step in 0..per_key {
            let b = lo + step as i64 * s.stride;
            for (ki, &c) in s.key_pos.iter().enumerate() {
                cols[c].push(key[ki].clone());
            }
            cols[s.bucket_pos].push(ScalarValue::Int64(Some(b)).cast_to(schema.field(s.bucket_pos).data_type()).map_err(|e| e.to_string())?);
            if let Some(&r) = rows.get(&b) {
                for &c in &s.agg_pos {
                    cols[c].push(get(c, r)?);
                }
                continue;
            }
            // neighbours with a row
            let i = present.partition_point(|&x| x < b);
            let prev = i.checked_sub(1).map(|j| present[j]);
            let next = present.get(i).copied();
            for (ai, &c) in s.agg_pos.iter().enumerate() {
                let dt = schema.field(c).data_type();
                let null = ScalarValue::try_from(dt).map_err(|e| e.to_string())?;
                let v = match mode_of(ai) {
                    FillMode::Null => null,
                    FillMode::Prev => match prev {
                        Some(p) => get(c, rows[&p])?,
                        None => null,
                    },
                    FillMode::Linear => match (prev, next) {
                        (Some(p), Some(q)) => {
                            let f = |b: i64| -> Result<Option<f64>, String> {
                                let v = get(c, rows[&b])?.cast_to(&DataType::Float64).map_err(|e| e.to_string())?;
                                Ok(match v {
                                    ScalarValue::Float64(x) => x,
                                    _ => None,
                                })
                            };
                            match (f(p)?, f(q)?) {
                                (Some(a), Some(z)) => ScalarValue::Float64(Some(a + (z - a) * (b - p) as f64 / (q - p) as f64)).cast_to(dt).map_err(|e| e.to_string())?,
                                _ => null,
                            }
                        }
                        _ => null,
                    },
                    FillMode::Const(x) => {
                        if x.eq_ignore_ascii_case("null") {
                            null
                        } else {
                            ScalarValue::Utf8(Some(x.clone())).cast_to(dt).map_err(|e| format!("FILL value {x:?} for a {dt} column: {e}"))?
                        }
                    }
                };
                cols[c].push(v);
            }
        }
    }
    let arrays: Vec<ArrayRef> = cols
        .into_iter()
        .zip(schema.fields())
        .map(|(v, f)| if v.is_empty() { Ok(datafusion::arrow::array::new_empty_array(f.data_type())) } else { ScalarValue::iter_to_array(v).and_then(|a| Ok(cast(&a, f.data_type())?)) })
        .collect::<Result<_, _>>()
        .map_err(|e| e.to_string())?;
    let batch = RecordBatch::try_new(schema.clone(), arrays).map_err(|e| e.to_string())?;
    let rows = batch.num_rows();
    Ok(SqlOutput { schema, batches: vec![batch], fast_path_aggregates: out.fast_path_aggregates, tag: format!("SELECT {rows}"), explain: out.explain })
}

#[cfg(test)]
mod tests {
    use super::*;

    fn ts_of(t: &str) -> Option<(String, DataType)> {
        (t == "trades").then(|| ("ts".to_string(), DataType::Timestamp(TimeUnit::Nanosecond, None)))
    }

    #[test]
    fn rewrites_sample_by_with_keys_macros_and_tail() {
        let s = rewrite("select ts, sym, avg(price), vwap(price, size) from trades where sym <> 'x' sample by 5m fill(prev, 0) order by 2 limit 10", ts_of).unwrap().unwrap();
        assert!(s.sql.contains("date_bin(INTERVAL '5 minutes', \"ts\", TIMESTAMP '1970-01-01 00:00:00') AS \"ts\""), "{}", s.sql);
        assert!(s.sql.contains("(SUM((price) * (size)) / SUM(size))"), "{}", s.sql);
        assert!(s.sql.ends_with("GROUP BY 2, 1 order by 2 limit 10"), "{}", s.sql);
        assert!(s.sql_no_tail.ends_with("GROUP BY 2, 1 ORDER BY 2, 1") && s.tail == "order by 2 limit 10", "{}", s.sql_no_tail);
        assert_eq!((s.bucket_pos, s.key_pos.clone(), s.agg_pos.clone(), s.stride), (0, vec![1], vec![2, 3], 300_000_000_000));
        assert_eq!(s.fill, Some(vec![FillMode::Prev, FillMode::Const("0".into())]));
        let s = rewrite("SELECT ts, first(price), last(price) FROM trades SAMPLE BY 250T ALIGN TO CALENDAR", ts_of).unwrap().unwrap();
        assert!(s.sql.contains("first_value(price ORDER BY \"ts\")") && s.sql.ends_with("GROUP BY 1 ORDER BY 1"), "{}", s.sql);
        assert!(rewrite("SELECT 'sample by 5m' FROM trades", ts_of).unwrap().is_none());
        for bad in [
            "SELECT ts, avg(price) FROM trades SAMPLE BY 1M",
            "SELECT avg(price) FROM trades SAMPLE BY 1h",
            "SELECT ts, avg(price) FROM other SAMPLE BY 1h",
            "SELECT ts, avg(price) FROM trades GROUP BY ts SAMPLE BY 1h",
            "SELECT ts, avg(price), sum(size) FROM trades SAMPLE BY 1h FILL(PREV, NULL, 0)",
            "SELECT ts, avg(price) FROM trades SAMPLE BY 1h ALIGN TO FIRST OBSERVATION",
        ] {
            assert!(rewrite(bad, ts_of).is_err(), "{bad}");
        }
    }
}

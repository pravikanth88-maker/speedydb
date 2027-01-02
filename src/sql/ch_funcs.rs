//! ClickHouse SQL function compatibility (docs/PLAN_MIGRATION.md, step 5).
//!
//! Translates ClickHouse's common analytical function names and curried syntax on top of
//! DataFusion's own operators (preserving vectorization and SPB pushdown), and registers
//! exact UDAFs/UDFs where DataFusion lacks an equivalent:
//!   - `argMax(val, arg)` / `argMin(val, arg)`: skips rows where either `val` or `arg` is NULL,
//!     matching ClickHouse 26.10.
//!   - `ch_add_months(d, n)`: adds `n` calendar months with end-of-month clamping
//!     (`2025-01-31` + 1 month = `2025-02-28`).
//!
//! Rewrites are token-aware (never modify string literals, quoted identifiers, or comments)
//! and leave DDL / `IF EXISTS` / `IF NOT EXISTS` untouched.

use std::sync::Arc;

use datafusion::arrow::array::{Array, ArrayRef, Date32Array, Int64Array};
use datafusion::arrow::compute::cast;
use datafusion::arrow::datatypes::{DataType, Field, FieldRef};
use datafusion::common::{Result, ScalarValue};
use datafusion::logical_expr::function::{AccumulatorArgs, StateFieldsArgs};
use datafusion::logical_expr::{
    Accumulator, AggregateUDF, AggregateUDFImpl, ColumnarValue, ScalarUDF, ScalarUDFImpl,
    Signature, Volatility,
};

pub fn register(ctx: &datafusion::prelude::SessionContext) {
    ctx.register_udaf(AggregateUDF::from(ArgExtreme::new(true)));
    ctx.register_udaf(AggregateUDF::from(ArgExtreme::new(false)));
    ctx.register_udaf(AggregateUDF::from(QuantileExact::new()));
    ctx.register_udf(ScalarUDF::from(AddMonths::new()));
}

// ---------------------------------------------------------------------------
// ch_quantile_exact(val, p) — discrete ClickHouse quantileExact(p)(val)
// ---------------------------------------------------------------------------

#[derive(Debug, PartialEq, Eq, Hash)]
struct QuantileExact {
    sig: Signature,
}

impl QuantileExact {
    fn new() -> Self {
        Self { sig: Signature::any(2, Volatility::Immutable) }
    }
}

impl AggregateUDFImpl for QuantileExact {
    fn name(&self) -> &str {
        "ch_quantile_exact"
    }

    fn signature(&self) -> &Signature {
        &self.sig
    }

    fn return_type(&self, _arg_types: &[DataType]) -> Result<DataType> {
        Ok(DataType::Float64)
    }

    fn state_fields(&self, _args: StateFieldsArgs) -> Result<Vec<FieldRef>> {
        Ok(vec![
            Arc::new(Field::new("vals", DataType::List(Arc::new(Field::new("item", DataType::Float64, true))), true)),
            Arc::new(Field::new("p", DataType::Float64, true)),
        ])
    }

    fn accumulator(&self, _args: AccumulatorArgs) -> Result<Box<dyn Accumulator>> {
        Ok(Box::new(QuantileExactAcc { vals: Vec::new(), p: None }))
    }
}

#[derive(Debug)]
struct QuantileExactAcc {
    vals: Vec<f64>,
    p: Option<f64>,
}

impl Accumulator for QuantileExactAcc {
    fn update_batch(&mut self, values: &[ArrayRef]) -> Result<()> {
        let va = cast(&values[0], &DataType::Float64)?;
        let pa = cast(&values[1], &DataType::Float64)?;
        let vs = va.as_any().downcast_ref::<datafusion::arrow::array::Float64Array>().unwrap();
        let ps = pa.as_any().downcast_ref::<datafusion::arrow::array::Float64Array>().unwrap();
        for i in 0..vs.len() {
            if self.p.is_none() && !ps.is_null(i) {
                self.p = Some(ps.value(i));
            }
            if !vs.is_null(i) && !vs.value(i).is_nan() {
                self.vals.push(vs.value(i));
            }
        }
        Ok(())
    }

    fn evaluate(&mut self) -> Result<ScalarValue> {
        if self.vals.is_empty() {
            return Ok(ScalarValue::Float64(None));
        }
        let p = self.p.unwrap_or(0.5).clamp(0.0, 1.0);
        self.vals.sort_by(|a, b| a.total_cmp(b));
        let idx = ((self.vals.len() as f64) * p).floor() as usize;
        let idx = idx.min(self.vals.len() - 1);
        Ok(ScalarValue::Float64(Some(self.vals[idx])))
    }

    fn size(&self) -> usize {
        std::mem::size_of_val(self) + self.vals.capacity() * std::mem::size_of::<f64>()
    }

    fn state(&mut self) -> Result<Vec<ScalarValue>> {
        let items: Vec<ScalarValue> = self.vals.iter().copied().map(|v| ScalarValue::Float64(Some(v))).collect();
        let list = ScalarValue::new_list_nullable(&items, &DataType::Float64);
        Ok(vec![ScalarValue::List(list), ScalarValue::Float64(self.p)])
    }

    fn merge_batch(&mut self, states: &[ArrayRef]) -> Result<()> {
        let la = states[0].as_any().downcast_ref::<datafusion::arrow::array::ListArray>().unwrap();
        let ps = states[1].as_any().downcast_ref::<datafusion::arrow::array::Float64Array>().unwrap();
        for i in 0..la.len() {
            if self.p.is_none() && !ps.is_null(i) {
                self.p = Some(ps.value(i));
            }
            if !la.is_null(i) {
                let sub = la.value(i);
                let vs = sub.as_any().downcast_ref::<datafusion::arrow::array::Float64Array>().unwrap();
                for j in 0..vs.len() {
                    if !vs.is_null(j) && !vs.value(j).is_nan() {
                        self.vals.push(vs.value(j));
                    }
                }
            }
        }
        Ok(())
    }
}

// ---------------------------------------------------------------------------
// argMax(val, arg) / argMin(val, arg)
// ---------------------------------------------------------------------------

#[derive(Debug, PartialEq, Eq, Hash)]
struct ArgExtreme {
    is_max: bool,
    sig: Signature,
}

impl ArgExtreme {
    fn new(is_max: bool) -> Self {
        Self { is_max, sig: Signature::any(2, Volatility::Immutable) }
    }
}

impl AggregateUDFImpl for ArgExtreme {
    fn name(&self) -> &str {
        if self.is_max { "argmax" } else { "argmin" }
    }

    fn signature(&self) -> &Signature {
        &self.sig
    }

    fn return_type(&self, arg_types: &[DataType]) -> Result<DataType> {
        Ok(arg_types[0].clone())
    }

    fn state_fields(&self, args: StateFieldsArgs) -> Result<Vec<FieldRef>> {
        let vt = args.input_fields[0].data_type().clone();
        let kt = args.input_fields[1].data_type().clone();
        Ok(vec![
            Arc::new(Field::new("val", vt, true)),
            Arc::new(Field::new("key", kt, true)),
        ])
    }

    fn accumulator(&self, args: AccumulatorArgs) -> Result<Box<dyn Accumulator>> {
        let vt = args.exprs[0].data_type(args.schema)?;
        let kt = args.exprs[1].data_type(args.schema)?;
        Ok(Box::new(ArgExtremeAcc {
            is_max: self.is_max,
            val: ScalarValue::try_from(&vt)?,
            key: ScalarValue::try_from(&kt)?,
            has: false,
        }))
    }
}

#[derive(Debug)]
struct ArgExtremeAcc {
    is_max: bool,
    val: ScalarValue,
    key: ScalarValue,
    has: bool,
}

impl ArgExtremeAcc {
    fn better(&self, cand: &ScalarValue) -> bool {
        if !self.has {
            return true;
        }
        match cand.partial_cmp(&self.key) {
            Some(std::cmp::Ordering::Greater) => self.is_max,
            Some(std::cmp::Ordering::Less) => !self.is_max,
            _ => false,
        }
    }
}

impl Accumulator for ArgExtremeAcc {
    fn update_batch(&mut self, values: &[ArrayRef]) -> Result<()> {
        let (vals, keys) = (&values[0], &values[1]);
        for i in 0..vals.len() {
            if vals.is_null(i) || keys.is_null(i) {
                continue;
            }
            let k = ScalarValue::try_from_array(keys, i)?;
            if self.better(&k) {
                self.val = ScalarValue::try_from_array(vals, i)?;
                self.key = k;
                self.has = true;
            }
        }
        Ok(())
    }

    fn evaluate(&mut self) -> Result<ScalarValue> {
        Ok(self.val.clone())
    }

    fn size(&self) -> usize {
        std::mem::size_of_val(self) + self.val.size() + self.key.size()
    }

    fn state(&mut self) -> Result<Vec<ScalarValue>> {
        Ok(vec![self.val.clone(), self.key.clone()])
    }

    fn merge_batch(&mut self, states: &[ArrayRef]) -> Result<()> {
        self.update_batch(states)
    }
}

// ---------------------------------------------------------------------------
// ch_add_months(date_or_ts, n)
// ---------------------------------------------------------------------------

#[derive(Debug, PartialEq, Eq, Hash)]
struct AddMonths {
    sig: Signature,
}

impl AddMonths {
    fn new() -> Self {
        Self { sig: Signature::any(2, Volatility::Immutable) }
    }
}

fn days_to_ymd(z: i32) -> (i32, u32, u32) {
    // Howard Hinnant's civil_from_days (proleptic Gregorian, 1970-01-01 = 0).
    let z = z as i64 + 719468;
    let era = z.div_euclid(146097);
    let doe = (z - era * 146097) as u64;
    let yoe = (doe - doe / 1460 + doe / 36524 - doe / 146096) / 365;
    let y = yoe as i64 + era * 400;
    let doy = doe - (365 * yoe + yoe / 4 - yoe / 100);
    let mp = (5 * doy + 2) / 153;
    let d = doy - (153 * mp + 2) / 5 + 1;
    let m = if mp < 10 { mp + 3 } else { mp - 9 };
    ((y + if m <= 2 { 1 } else { 0 }) as i32, m as u32, d as u32)
}

fn ymd_to_days(y: i32, m: u32, d: u32) -> i32 {
    let y = y as i64 - if m <= 2 { 1 } else { 0 };
    let era = y.div_euclid(400);
    let yoe = (y - era * 400) as u64;
    let m = m as u64;
    let d = d as u64;
    let doy = (153 * (if m > 2 { m - 3 } else { m + 9 }) + 2) / 5 + d - 1;
    let doe = yoe * 365 + yoe / 4 - yoe / 100 + doy;
    (era * 146097 + doe as i64 - 719468) as i32
}

fn days_in_month(y: i32, m: u32) -> u32 {
    match m {
        1 | 3 | 5 | 7 | 8 | 10 | 12 => 31,
        4 | 6 | 9 | 11 => 30,
        2 => {
            let leap = (y % 4 == 0 && y % 100 != 0) || y % 400 == 0;
            if leap { 29 } else { 28 }
        }
        _ => 30,
    }
}

fn add_months_days(days: i32, delta: i64) -> i32 {
    let (y, m, d) = days_to_ymd(days);
    let total = y as i64 * 12 + (m as i64 - 1) + delta;
    let ny = total.div_euclid(12) as i32;
    let nm = (total.rem_euclid(12) + 1) as u32;
    let nd = d.min(days_in_month(ny, nm));
    ymd_to_days(ny, nm, nd)
}

impl ScalarUDFImpl for AddMonths {
    fn name(&self) -> &str {
        "ch_add_months"
    }

    fn signature(&self) -> &Signature {
        &self.sig
    }

    fn return_type(&self, _arg_types: &[DataType]) -> Result<DataType> {
        Ok(DataType::Date32)
    }

    fn invoke_with_args(&self, args: datafusion::logical_expr::ScalarFunctionArgs) -> Result<ColumnarValue> {
        let arrs = ColumnarValue::values_to_arrays(&args.args)?;
        let d_arr = cast(&arrs[0], &DataType::Date32)?;
        let n_arr = cast(&arrs[1], &DataType::Int64)?;
        let ds = d_arr.as_any().downcast_ref::<Date32Array>().unwrap();
        let ns = n_arr.as_any().downcast_ref::<Int64Array>().unwrap();
        let out: Date32Array = (0..ds.len())
            .map(|i| {
                if ds.is_null(i) || ns.is_null(i) {
                    None
                } else {
                    Some(add_months_days(ds.value(i), ns.value(i)))
                }
            })
            .collect();
        Ok(ColumnarValue::Array(Arc::new(out)))
    }
}

// ---------------------------------------------------------------------------
// Token-aware SQL rewriter
// ---------------------------------------------------------------------------

const CH_HINTS: &[&str] = &[
    "sumif(", "countif(", "avgif(", "minif(", "maxif(",
    "argmaxif(", "argminif(", "any(", "anyif(",
    "uniq(", "uniqexact(", "uniqif(", "uniqexactif(", "countdistinct(",
    "grouparray(", "groupuniqarray(", "groupuniqarrayif(",
    "multiif(", "if(", "ifnull(", "isnull(", "isnotnull(",
    "quantile(", "quantileexact(", "quantileif(", "quantileexactif(",
    "median(", "medianif(",
    "toyear(", "tomonth(", "toquarter(", "todayofmonth(",
    "tostartofmonth(", "tostartofyear(", "tostartofweek(",
    "todate(", "todate32(", "today(", "now64(", "tounixtimestamp(", "timezone(",
    "currentdatabase(", "startswith(", "endswith(", "where ", "and 1", "and 0", "not ",
    "tointervalyear(", "tointervalday(",
    "using ", "limit ", "with fill", "order by",
    "tostring(", "touint8(", "touint16(", "touint32(", "touint64(",
    "toint32(", "toint64(", "tofloat32(", "tofloat64(",
    "addmonths(", "adddays(", "addyears(", "datediff(",
    "match(", "position(", "positioncaseinsensitive(",
    "splitbychar(", "replaceall(", "replaceone(", "replaceregexpall(",
    "transform(", "in [", "in[", "[",
    "empty(", "notempty(",
    "has(", "hasany(", "arrayjoin(", "arraymap(", "arrayfilter(", "arrayexists(",
];

/// Strips ClickHouse's `FINAL` keyword after `FROM <table> [AS alias]` / `JOIN <table> [AS alias]`
/// ONLY when `is_replacing(table)` is true. Returns an explicit error if `FINAL` is used on a
/// non-replacing table (never silently ignores it).
pub fn strip_final<F: Fn(&str) -> bool>(sql: &str, is_replacing: F) -> std::result::Result<Option<String>, String> {
    let lower = sql.to_ascii_lowercase();
    if !lower.contains("final") {
        return Ok(None);
    }
    let b = sql.as_bytes();
    let mut out = String::with_capacity(sql.len());
    let mut changed = false;
    let mut i = 0;
    let mut expect_table = false;
    let mut last_table: Option<String> = None;
    while i < b.len() {
        if b[i] == b'\'' {
            let s = i;
            i += 1;
            while i < b.len() {
                if b[i] == b'\'' {
                    if i + 1 < b.len() && b[i + 1] == b'\'' { i += 2; } else { i += 1; break; }
                } else { i += 1; }
            }
            out.push_str(&sql[s..i]);
            continue;
        }
        if b[i] == b'"' {
            let s = i;
            i += 1;
            while i < b.len() {
                if b[i] == b'"' {
                    if i + 1 < b.len() && b[i + 1] == b'"' { i += 2; } else { i += 1; break; }
                } else { i += 1; }
            }
            let tok = &sql[s..i];
            if expect_table {
                last_table = Some(tok.trim_matches('"').to_string());
                expect_table = false;
            }
            out.push_str(tok);
            continue;
        }
        if b[i] == b'-' && i + 1 < b.len() && b[i + 1] == b'-' {
            let s = i;
            while i < b.len() && b[i] != b'\n' { i += 1; }
            out.push_str(&sql[s..i]);
            continue;
        }
        if b[i] == b'/' && i + 1 < b.len() && b[i + 1] == b'*' {
            let s = i;
            i += 2;
            while i + 1 < b.len() && !(b[i] == b'*' && b[i + 1] == b'/') { i += 1; }
            i = (i + 2).min(b.len());
            out.push_str(&sql[s..i]);
            continue;
        }
        if is_ident_char(b[i]) && (i == 0 || !is_ident_char(b[i - 1])) {
            let s = i;
            while i < b.len() && is_ident_char(b[i]) { i += 1; }
            let word = &sql[s..i];
            let lw = word.to_ascii_lowercase();
            if matches!(lw.as_str(), "from" | "join") {
                expect_table = true;
                last_table = None;
                out.push_str(word);
                continue;
            }
            if expect_table {
                // Handle schema.table: keep updating until no dot follows.
                if i < b.len() && b[i] == b'.' {
                    out.push_str(word);
                    out.push('.');
                    i += 1;
                    continue;
                }
                last_table = Some(word.to_string());
                expect_table = false;
                out.push_str(word);
                continue;
            }
            if lw == "final" && let Some(tbl) = last_table.take() {
                // Opt-in only for read-only snapshots already exported from ClickHouse with FINAL.
                let snapshot_ok = matches!(std::env::var("SPEEDYDB_FINAL_SNAPSHOT").as_deref(), Ok("on") | Ok("1"));
                if !is_replacing(&tbl) && !snapshot_ok {
                    return Err(format!("FINAL requires a replacing table: {tbl} has no replace_key (use WITH (replace_key = '...'))"));
                }
                changed = true;
                // Trim one trailing space we just wrote before FINAL if present.
                if out.ends_with(' ') {
                    out.pop();
                }
                continue;
            }
            if matches!(lw.as_str(), "where" | "group" | "order" | "having" | "limit" | "union" | "on" | "set" | "values" | "select") {
                last_table = None;
            }
            out.push_str(word);
            continue;
        }
        push_char(&mut out, b, &mut i);
    }
    Ok(changed.then_some(out))
}

/// Rewrites ClickHouse function syntax inside SELECT/WITH/EXPLAIN statements.
/// Returns `None` when no ClickHouse function call is present (zero overhead on plain SQL).
pub fn rewrite(sql: &str) -> Option<String> {
    let lower = sql.to_ascii_lowercase();
    let head = lower.trim_start();
    if head.starts_with("create view ") || head.starts_with("create or replace view ") {
        // Rewrite ClickHouse expressions inside the view's query body after ` AS `.
        if let Some(as_pos) = lower.find(" as ") {
            let body = &sql[as_pos + 4..];
            if CH_HINTS.iter().any(|h| body.to_ascii_lowercase().contains(h)) {
                let new_body = rewrite_expr(body);
                if new_body != body {
                    return Some(format!("{}{}", &sql[..as_pos + 4], new_body));
                }
            }
        }
        return None;
    }
    if !(head.starts_with("select") || head.starts_with("with") || head.starts_with("explain")) {
        return None;
    }
    if !CH_HINTS.iter().any(|h| lower.contains(h)) {
        return None;
    }
    let out = rewrite_expr(sql);
    let out = rewrite_tuple_in(&out);
    let out = rewrite_order_by_pos(&out);
    let out = rewrite_limit_by(&out);
    let out = rewrite_with_fill(&out);
    (out != sql).then_some(out)
}

/// Copies the whole UTF-8 character starting at byte `*i` of `b` (a `&str`'s bytes, `*i` on a
/// character boundary) into `out`, and moves `*i` past it. Copying `b[i] as char` instead splits
/// every non-ASCII character into Latin-1 ones.
pub(crate) fn push_char(out: &mut String, b: &[u8], i: &mut usize) {
    let n = match b[*i] {
        0x00..=0x7f => 1,
        0xc0..=0xdf => 2,
        0xe0..=0xef => 3,
        _ => 4,
    }
    .min(b.len() - *i);
    match std::str::from_utf8(&b[*i..*i + n]) {
        Ok(s) => out.push_str(s),
        Err(_) => out.push('\u{FFFD}'),
    }
    *i += n;
}

fn is_ident_char(b: u8) -> bool {
    b.is_ascii_alphanumeric() || b == b'_'
}

/// Finds the index of the matching `)` for `(` at `open`. Returns `None` if unbalanced.
fn match_paren(bytes: &[u8], open: usize) -> Option<usize> {
    let mut depth = 0usize;
    let mut i = open;
    while i < bytes.len() {
        match bytes[i] {
            b'\'' => {
                i += 1;
                while i < bytes.len() {
                    if bytes[i] == b'\'' {
                        if i + 1 < bytes.len() && bytes[i + 1] == b'\'' {
                            i += 2;
                        } else {
                            i += 1;
                            break;
                        }
                    } else {
                        i += 1;
                    }
                }
            }
            b'"' => {
                i += 1;
                while i < bytes.len() {
                    if bytes[i] == b'"' {
                        if i + 1 < bytes.len() && bytes[i + 1] == b'"' {
                            i += 2;
                        } else {
                            i += 1;
                            break;
                        }
                    } else {
                        i += 1;
                    }
                }
            }
            b'-' if i + 1 < bytes.len() && bytes[i + 1] == b'-' => {
                while i < bytes.len() && bytes[i] != b'\n' {
                    i += 1;
                }
            }
            b'/' if i + 1 < bytes.len() && bytes[i + 1] == b'*' => {
                i += 2;
                while i + 1 < bytes.len() && !(bytes[i] == b'*' && bytes[i + 1] == b'/') {
                    i += 1;
                }
                i = (i + 2).min(bytes.len());
            }
            b'(' => {
                depth += 1;
                i += 1;
            }
            b')' => {
                depth -= 1;
                if depth == 0 {
                    return Some(i);
                }
                i += 1;
            }
            _ => i += 1,
        }
    }
    None
}

/// Splits `inner` on top-level commas, respecting quotes, comments, and nested parens/brackets.
fn split_args(inner: &str) -> Vec<String> {
    let b = inner.as_bytes();
    let mut out = Vec::new();
    let (mut start, mut i, mut depth) = (0usize, 0usize, 0usize);
    while i < b.len() {
        match b[i] {
            b'\'' => {
                i += 1;
                while i < b.len() {
                    if b[i] == b'\'' {
                        if i + 1 < b.len() && b[i + 1] == b'\'' { i += 2; } else { i += 1; break; }
                    } else { i += 1; }
                }
            }
            b'"' => {
                i += 1;
                while i < b.len() {
                    if b[i] == b'"' {
                        if i + 1 < b.len() && b[i + 1] == b'"' { i += 2; } else { i += 1; break; }
                    } else { i += 1; }
                }
            }
            b'(' | b'[' => { depth += 1; i += 1; }
            b')' | b']' => { depth = depth.saturating_sub(1); i += 1; }
            b',' if depth == 0 => {
                out.push(inner[start..i].trim().to_string());
                i += 1;
                start = i;
            }
            _ => i += 1,
        }
    }
    let tail = inner[start..].trim();
    if !tail.is_empty() || !out.is_empty() {
        out.push(tail.to_string());
    }
    out
}

fn rewrite_expr(sql: &str) -> String {
    let b = sql.as_bytes();
    let mut out = String::with_capacity(sql.len());
    let mut i = 0;
    while i < b.len() {
        // Copy string literals verbatim.
        if b[i] == b'\'' {
            let start = i;
            i += 1;
            while i < b.len() {
                if b[i] == b'\'' {
                    if i + 1 < b.len() && b[i + 1] == b'\'' { i += 2; } else { i += 1; break; }
                } else { i += 1; }
            }
            out.push_str(&sql[start..i]);
            continue;
        }
        // Copy double-quoted identifiers verbatim.
        if b[i] == b'"' {
            let start = i;
            i += 1;
            while i < b.len() {
                if b[i] == b'"' {
                    if i + 1 < b.len() && b[i + 1] == b'"' { i += 2; } else { i += 1; break; }
                } else { i += 1; }
            }
            out.push_str(&sql[start..i]);
            continue;
        }
        // Copy line comments verbatim.
        if b[i] == b'-' && i + 1 < b.len() && b[i + 1] == b'-' {
            let start = i;
            while i < b.len() && b[i] != b'\n' { i += 1; }
            out.push_str(&sql[start..i]);
            continue;
        }
        // Copy block comments verbatim.
        if b[i] == b'/' && i + 1 < b.len() && b[i + 1] == b'*' {
            let start = i;
            i += 2;
            while i + 1 < b.len() && !(b[i] == b'*' && b[i + 1] == b'/') { i += 1; }
            i = (i + 2).min(b.len());
            out.push_str(&sql[start..i]);
            continue;
        }
        // Identifier token.
        if is_ident_char(b[i]) && (i == 0 || !is_ident_char(b[i - 1])) {
            let start = i;
            while i < b.len() && is_ident_char(b[i]) { i += 1; }
            let name = &sql[start..i];
            let lname = name.to_ascii_lowercase();
            // Skip whitespace only when checking for `(`.
            let mut j = i;
            while j < b.len() && b[j].is_ascii_whitespace() { j += 1; }
            // Avoid rewriting `foo.bar(` (qualified name) or `AS bar`.
            let qualified = start > 0 && b[start - 1] == b'.';
            if !qualified && j < b.len() && b[j] == b'(' && let Some(close) = match_paren(b, j) {
                let raw_inner = &sql[j + 1..close];
                let args: Vec<String> = split_args(raw_inner).into_iter().map(|a| rewrite_expr(&a)).collect();
                // Curried quantile(p)(x) / quantileExact(p)(x) / quantileIf(p)(x, cond)
                if matches!(lname.as_str(), "quantile" | "quantileexact" | "quantileif" | "quantileexactif") && args.len() == 1 {
                    let mut k = close + 1;
                    while k < b.len() && b[k].is_ascii_whitespace() { k += 1; }
                    if k < b.len() && b[k] == b'(' && let Some(close2) = match_paren(b, k) {
                        let args2: Vec<String> = split_args(&sql[k + 1..close2]).into_iter().map(|a| rewrite_expr(&a)).collect();
                        let p = &args[0];
                        if lname.contains("exact") {
                            if lname.ends_with("if") && args2.len() == 2 {
                                out.push_str(&format!("ch_quantile_exact(CASE WHEN {} THEN {} END, {p})", args2[1], args2[0]));
                                i = close2 + 1;
                                continue;
                            } else if !lname.ends_with("if") && args2.len() == 1 {
                                out.push_str(&format!("ch_quantile_exact({}, {p})", args2[0]));
                                i = close2 + 1;
                                continue;
                            }
                        } else if lname.ends_with("if") && args2.len() == 2 {
                            out.push_str(&format!("PERCENTILE_CONT({p}) WITHIN GROUP (ORDER BY CASE WHEN {} THEN {} END)", args2[1], args2[0]));
                            i = close2 + 1;
                            continue;
                        } else if !lname.ends_with("if") && args2.len() == 1 {
                            out.push_str(&format!("PERCENTILE_CONT({p}) WITHIN GROUP (ORDER BY {})", args2[0]));
                            i = close2 + 1;
                            continue;
                        }
                    }
                }
                // Never rewrite PostgreSQL quantified comparisons (`= ANY(arr)`, `<> ANY($1)`, `< ANY(...)`).
                let prev_non_ws = sql[..start].bytes().rev().find(|c| !c.is_ascii_whitespace());
                let is_pg_quantifier = lname == "any" && matches!(prev_non_ws, Some(b'=' | b'<' | b'>' | b'!'));
                if !is_pg_quantifier && let Some(repl) = replace_call(&lname, &args) {
                    out.push_str(&repl);
                    i = close + 1;
                    continue;
                }
                // Not a ClickHouse rewrite: keep name and recursively rewrite arguments.
                out.push_str(name);
                out.push_str(&sql[i..j + 1]);
                out.push_str(&rewrite_expr(raw_inner));
                out.push(')');
                i = close + 1;
                continue;
            }
            out.push_str(name);
            continue;
        }
        push_char(&mut out, b, &mut i);
    }
    // Rewrite bare ClickHouse boolean predicates `WHERE 1` / `WHERE 0` (when not followed by an operator).
    let mut fixed = String::with_capacity(out.len() + 8);
    let bytes = out.as_bytes();
    let mut k = 0usize;
    // `x BETWEEN a AND 1`: that AND is BETWEEN's, and its 1 a number
    let mut betweens = 0usize;
    while k < bytes.len() {
        if bytes[k] == b'\'' {
            let s = k;
            k += 1;
            while k < bytes.len() {
                if bytes[k] == b'\'' {
                    if k + 1 < bytes.len() && bytes[k + 1] == b'\'' { k += 2; } else { k += 1; break; }
                } else { k += 1; }
            }
            fixed.push_str(&out[s..k]);
            continue;
        }
        if is_ident_char(bytes[k]) && (k == 0 || !is_ident_char(bytes[k - 1])) {
            let s = k;
            while k < bytes.len() && is_ident_char(bytes[k]) { k += 1; }
            let word = &out[s..k];
            if word.eq_ignore_ascii_case("where") {
                fixed.push_str(word);
                let mut sp = k;
                while sp < bytes.len() && bytes[sp].is_ascii_whitespace() { sp += 1; }
                if sp < bytes.len() && (bytes[sp] == b'1' || bytes[sp] == b'0') {
                    let dig = bytes[sp];
                    let after = sp + 1;
                    let is_bare = if after >= bytes.len() {
                        true
                    } else if is_ident_char(bytes[after]) || bytes[after] == b'.' {
                        false
                    } else {
                        let mut nx = after;
                        while nx < bytes.len() && bytes[nx].is_ascii_whitespace() { nx += 1; }
                        if nx >= bytes.len() || matches!(bytes[nx], b';' | b')' | b',') {
                            true
                        } else {
                            let rest = &out[nx..].to_ascii_lowercase();
                            ["and", "or", "group", "order", "having", "limit", "union", "format"]
                                .iter()
                                .any(|kw| rest.starts_with(kw) && rest.as_bytes().get(kw.len()).is_none_or(|c| !is_ident_char(*c)))
                        }
                    };
                    if is_bare {
                        fixed.push_str(&out[k..sp]);
                        fixed.push_str(if dig == b'1' { "TRUE" } else { "FALSE" });
                        k = after;
                        continue;
                    }
                }
                continue;
            }
            if word.eq_ignore_ascii_case("between") {
                betweens += 1;
            }
            if word.eq_ignore_ascii_case("and") && betweens > 0 {
                betweens -= 1;
                fixed.push_str(word);
                continue;
            }
            if word.eq_ignore_ascii_case("and") {
                fixed.push_str(word);
                let mut sp = k;
                while sp < bytes.len() && bytes[sp].is_ascii_whitespace() { sp += 1; }
                if sp < bytes.len() && (bytes[sp] == b'1' || bytes[sp] == b'0') {
                    let dig = bytes[sp];
                    let after = sp + 1;
                    let is_bare = if after >= bytes.len() {
                        true
                    } else if is_ident_char(bytes[after]) || bytes[after] == b'.' {
                        false
                    } else {
                        let mut nx = after;
                        while nx < bytes.len() && bytes[nx].is_ascii_whitespace() { nx += 1; }
                        if nx >= bytes.len() || matches!(bytes[nx], b';' | b')' | b',') {
                            true
                        } else {
                            let rest = &out[nx..].to_ascii_lowercase();
                            ["and", "or", "group", "order", "having", "limit", "union", "format"]
                                .iter()
                                .any(|kw| rest.starts_with(kw) && rest.as_bytes().get(kw.len()).is_none_or(|c| !is_ident_char(*c)))
                        }
                    };
                    if is_bare {
                        fixed.push_str(&out[k..sp]);
                        fixed.push_str(if dig == b'1' { "TRUE" } else { "FALSE" });
                        k = after;
                        continue;
                    }
                }
                continue;
            }
            if word.eq_ignore_ascii_case("not") {
                let mut sp = k;
                while sp < bytes.len() && bytes[sp].is_ascii_whitespace() { sp += 1; }
                let ns = sp;
                let mut ne = sp;
                // Handle `NOT deleted`, `NOT s.deleted`, `NOT "deleted"`, `NOT s."deleted"`.
                while ne < bytes.len() && (is_ident_char(bytes[ne]) || bytes[ne] == b'.' || bytes[ne] == b'"') {
                    ne += 1;
                }
                if ne > ns {
                    let full_expr = &out[ns..ne];
                    let col_name = full_expr.rsplit('.').next().unwrap_or(full_expr).trim_matches('"');
                    if matches!(col_name.to_ascii_lowercase().as_str(), "deleted" | "disabled" | "revoked" | "archived" | "hidden" | "suspect") {
                        // (a ClickHouse flag is a number, a PostgreSQL one true/false: the cast takes both)
                        fixed.push_str(&format!("(NOT CAST({full_expr} AS BOOLEAN))"));
                        k = ne;
                        continue;
                    }
                }
            }
            if word.eq_ignore_ascii_case("using") {
                let mut sp = k;
                while sp < bytes.len() && bytes[sp].is_ascii_whitespace() { sp += 1; }
                if sp < bytes.len() && bytes[sp] != b'(' && (is_ident_char(bytes[sp]) || bytes[sp] == b'"') {
                    let cs = sp;
                    let mut ce = sp;
                    if bytes[ce] == b'"' {
                        ce += 1;
                        while ce < bytes.len() && bytes[ce] != b'"' { ce += 1; }
                        ce = (ce + 1).min(bytes.len());
                    } else {
                        while ce < bytes.len() && is_ident_char(bytes[ce]) { ce += 1; }
                    }
                    let col = &out[cs..ce];
                    fixed.push_str(word);
                    fixed.push_str(&out[k..sp]);
                    fixed.push('(');
                    fixed.push_str(col);
                    fixed.push(')');
                    k = ce;
                    continue;
                }
            }
            if word.eq_ignore_ascii_case("in") {
                let mut sp = k;
                while sp < bytes.len() && bytes[sp].is_ascii_whitespace() { sp += 1; }
                if sp < bytes.len() && bytes[sp] == b'[' {
                    // Find matching ']' respecting string literals and nested brackets.
                    let mut depth = 0usize;
                    let mut q = sp;
                    let mut close = None;
                    while q < bytes.len() {
                        match bytes[q] {
                            b'\'' => {
                                q += 1;
                                while q < bytes.len() {
                                    if bytes[q] == b'\'' {
                                        if q + 1 < bytes.len() && bytes[q + 1] == b'\'' { q += 2; } else { q += 1; break; }
                                    } else { q += 1; }
                                }
                            }
                            b'[' => { depth += 1; q += 1; }
                            b']' => {
                                depth -= 1;
                                if depth == 0 { close = Some(q); break; }
                                q += 1;
                            }
                            _ => q += 1,
                        }
                    }
                    if let Some(end_br) = close {
                        fixed.push_str(word);
                        fixed.push_str(&out[k..sp]);
                        fixed.push('(');
                        fixed.push_str(&out[sp + 1..end_br]);
                        fixed.push(')');
                        k = end_br + 1;
                        continue;
                    }
                }
            }
            fixed.push_str(word);
            continue;
        }
        push_char(&mut fixed, bytes, &mut k);
    }
    fixed
}

/// Rewrites ClickHouse tuple-IN predicates with literal tuple lists:
/// `(c1, c2) IN (('a', 'b'), ('c', 'd'))` -> `((c1 = 'a' AND c2 = 'b') OR (c1 = 'c' AND c2 = 'd'))`.
/// Leaves `IN (SELECT ...)` subqueries untouched.
fn rewrite_tuple_in(sql: &str) -> String {
    let lower = sql.to_ascii_lowercase();
    if !lower.contains(" in (") && !lower.contains(" in(") {
        return sql.to_string();
    }
    let b = sql.as_bytes();
    let mut out = String::with_capacity(sql.len() + 64);
    let mut i = 0usize;
    while i < b.len() {
        if b[i] == b'\'' {
            let s = i;
            i += 1;
            while i < b.len() {
                if b[i] == b'\'' {
                    if i + 1 < b.len() && b[i + 1] == b'\'' { i += 2; } else { i += 1; break; }
                } else { i += 1; }
            }
            out.push_str(&sql[s..i]);
            continue;
        }
        if b[i] == b'(' {
            if let Some(lhs_close) = match_paren(b, i) {
                let lhs_inner = &sql[i + 1..lhs_close];
                let lhs_cols = split_args(lhs_inner);
                if lhs_cols.len() >= 2 && !lhs_inner.to_ascii_lowercase().contains("select ") {
                    let mut j = lhs_close + 1;
                    while j < b.len() && b[j].is_ascii_whitespace() { j += 1; }
                    if lower[j..].starts_with("in") && lower.as_bytes().get(j + 2).is_some_and(|c| c.is_ascii_whitespace() || *c == b'(') {
                        let mut k = j + 2;
                        while k < b.len() && b[k].is_ascii_whitespace() { k += 1; }
                        if k < b.len() && b[k] == b'(' {
                            if let Some(rhs_close) = match_paren(b, k) {
                                let rhs_inner = sql[k + 1..rhs_close].trim();
                                let rhs_l = rhs_inner.to_ascii_lowercase();
                                if !rhs_l.starts_with("select") && !rhs_l.starts_with("with") && rhs_inner.starts_with('(') {
                                    let tuples = split_args(rhs_inner);
                                    let mut or_parts = Vec::with_capacity(tuples.len());
                                    let mut ok = !tuples.is_empty();
                                    for tup in &tuples {
                                        let t = tup.trim();
                                        let Some(ti) = t.strip_prefix('(').and_then(|s| s.strip_suffix(')')) else {
                                            ok = false;
                                            break;
                                        };
                                        let vals = split_args(ti);
                                        if vals.len() != lhs_cols.len() {
                                            ok = false;
                                            break;
                                        }
                                        let ands: Vec<String> = lhs_cols
                                            .iter()
                                            .zip(vals.iter())
                                            .map(|(c, v)| format!("{c} = {v}"))
                                            .collect();
                                        or_parts.push(format!("({})", ands.join(" AND ")));
                                    }
                                    if ok {
                                        out.push_str(&format!("({})", or_parts.join(" OR ")));
                                        i = rhs_close + 1;
                                        continue;
                                    }
                                }
                            }
                        }
                    }
                }
            }
        }
        push_char(&mut out, b, &mut i);
    }
    out
}

/// Finds top-level keyword position (outside quotes/parens), returning byte index.
fn find_top_kw(sql: &str, kw: &str) -> Option<usize> {
    let b = sql.as_bytes();
    let lower = sql.to_ascii_lowercase();
    let kl = kw.len();
    let mut i = 0usize;
    let mut depth = 0usize;
    while i < b.len() {
        match b[i] {
            b'\'' | b'"' => {
                let q = b[i];
                i += 1;
                while i < b.len() {
                    if b[i] == q {
                        if i + 1 < b.len() && b[i + 1] == q { i += 2; } else { i += 1; break; }
                    } else { i += 1; }
                }
            }
            b'(' => { depth += 1; i += 1; }
            b')' => { depth = depth.saturating_sub(1); i += 1; }
            _ if depth == 0 && (i == 0 || !is_ident_char(b[i - 1])) && lower[i..].starts_with(kw) && b.get(i + kl).is_none_or(|c| !is_ident_char(*c)) => {
                return Some(i);
            }
            _ => i += 1,
        }
    }
    None
}

/// Works around DataFusion's positional `ORDER BY <N>` failure when the N-th SELECT item
/// is an arithmetic expression over an aggregate (e.g. `sum(qty_kg) / 1000 ... ORDER BY 3 DESC`).
/// Appends `AS _ch_ord_<N>` when unaliased and rewrites the positional key to `_ch_ord_<N>`.
fn rewrite_order_by_pos(sql: &str) -> String {
    let trimmed = sql.trim();
    let lower = trimmed.to_ascii_lowercase();
    if !lower.starts_with("select ") || !lower.contains("group by") || !lower.contains("order by") {
        return sql.to_string();
    }
    let Some(from_pos) = find_top_kw(trimmed, "from") else { return sql.to_string() };
    let Some(ord_pos) = find_top_kw(trimmed, "order by") else { return sql.to_string() };
    if ord_pos <= from_pos {
        return sql.to_string();
    }
    let ord_end = find_top_kw(&trimmed[ord_pos + 8..], "limit")
        .map(|p| ord_pos + 8 + p)
        .unwrap_or(trimmed.len());
    let ord_body = trimmed[ord_pos + 8..ord_end].trim();
    let ord_items = split_args(ord_body);
    let sel_body = trimmed[7..from_pos].trim();
    let mut sel_items = split_args(sel_body);
    let mut changed = false;
    let mut new_ord = Vec::with_capacity(ord_items.len());
    for item in ord_items {
        let mut parts = item.split_whitespace();
        if let Some(first) = parts.next()
            && let Ok(n) = first.parse::<usize>()
            && n >= 1
            && n <= sel_items.len()
        {
            let rest: Vec<&str> = parts.collect();
            let expr = sel_items[n - 1].trim();
            let el = expr.to_ascii_lowercase();
            let has_agg_arith = (el.contains("sum(") || el.contains("avg(") || el.contains("count(") || el.contains("min(") || el.contains("max("))
                && (expr.contains('/') || expr.contains('*') || expr.contains('+') || expr.contains('-'));
            if has_agg_arith && !el.contains(" as ") {
                let alias = format!("_ch_ord_{n}");
                sel_items[n - 1] = format!("{expr} AS {alias}");
                if rest.is_empty() {
                    new_ord.push(alias);
                } else {
                    new_ord.push(format!("{alias} {}", rest.join(" ")));
                }
                changed = true;
                continue;
            }
        }
        new_ord.push(item);
    }
    if !changed {
        return sql.to_string();
    }
    let tail = &trimmed[ord_end..];
    let sep = if tail.is_empty() || tail.starts_with(char::is_whitespace) { "" } else { " " };
    format!(
        "SELECT {} {}ORDER BY {}{sep}{tail}",
        sel_items.join(", "),
        &trimmed[from_pos..ord_pos],
        new_ord.join(", ")
    )
}

/// Rewrites ClickHouse `SELECT <cols> FROM ... ORDER BY <ord> LIMIT <n> BY <by_cols>` using
/// `ROW_NUMBER() OVER (PARTITION BY <by_cols> ORDER BY <ord>)`.
fn rewrite_limit_by(sql: &str) -> String {
    let trimmed = sql.trim().trim_end_matches(';').trim();
    let lower = trimmed.to_ascii_lowercase();
    if !lower.starts_with("select ") || !lower.contains(" by ") || !lower.contains("limit ") {
        return sql.to_string();
    }
    let Some(lim_pos) = find_top_kw(trimmed, "limit") else { return sql.to_string() };
    let after_lim = trimmed[lim_pos + 5..].trim();
    let Some(by_rel) = find_top_kw(after_lim, "by") else { return sql.to_string() };
    let n_str = after_lim[..by_rel].trim();
    if n_str.is_empty() || !n_str.bytes().all(|c| c.is_ascii_digit()) {
        return sql.to_string();
    }
    let by_cols = after_lim[by_rel + 2..].trim();
    if by_cols.is_empty() {
        return sql.to_string();
    }
    let Some(from_pos) = find_top_kw(trimmed, "from") else { return sql.to_string() };
    let sel_list = trimmed[7..from_pos].trim();
    let sel_items = split_args(sel_list);
    if sel_items.is_empty() || sel_list == "*" {
        return sql.to_string();
    }
    let outer_cols: Vec<String> = sel_items
        .iter()
        .map(|it| {
            let t = it.trim();
            let tl = t.to_ascii_lowercase();
            if let Some(p) = tl.rfind(" as ") {
                t[p + 4..].trim().to_string()
            } else {
                t.to_string()
            }
        })
        .collect();
    let (body_no_ord, ord_clause) = match find_top_kw(&trimmed[..lim_pos], "order by") {
        Some(op) => (trimmed[from_pos..op].trim_end(), trimmed[op + 8..lim_pos].trim()),
        None => (trimmed[from_pos..lim_pos].trim_end(), "1"),
    };
    let mut out = format!(
        "SELECT {} FROM (SELECT {sel_list}, ROW_NUMBER() OVER (PARTITION BY {by_cols} ORDER BY {ord_clause}) AS _ch_rn {body_no_ord}) AS _ch_lb WHERE _ch_rn <= {n_str}",
        outer_cols.join(", ")
    );
    if ord_clause != "1" {
        out.push_str(&format!(" ORDER BY {ord_clause}"));
    }
    out
}

/// Rewrites ClickHouse `ORDER BY <col> [ASC|DESC] WITH FILL [FROM a] [TO b] [STEP s]` on a
/// grouped query into a `generate_series` LEFT JOIN so missing buckets are emitted cleanly.
fn rewrite_with_fill(sql: &str) -> String {
    let trimmed = sql.trim().trim_end_matches(';').trim();
    let lower = trimmed.to_ascii_lowercase();
    if !lower.starts_with("select ") || !lower.contains("with fill") {
        return sql.to_string();
    }
    let Some(wf_pos) = find_top_kw(trimmed, "with fill") else { return sql.to_string() };
    let Some(ord_pos) = find_top_kw(&trimmed[..wf_pos], "order by") else { return sql.to_string() };
    let ord_expr = trimmed[ord_pos + 8..wf_pos].trim();
    let mut ord_parts = ord_expr.split_whitespace();
    let Some(key_col) = ord_parts.next() else { return sql.to_string() };
    let dir = ord_parts.next().unwrap_or("ASC");
    let tail = trimmed[wf_pos + 9..].trim();
    let tl = tail.to_ascii_lowercase();
    // Parse optional FROM / TO / STEP literals (numeric or DATE '...').
    let extract = |kw: &str| -> Option<String> {
        let p = find_top_kw(tail, kw)?;
        let rest = tail[p + kw.len()..].trim();
        if rest.to_ascii_lowercase().starts_with("date ") {
            let q1 = rest.find('\'')?;
            let q2 = rest[q1 + 1..].find('\'')?;
            Some(rest[..q1 + 1 + q2 + 1].to_string())
        } else if rest.to_ascii_lowercase().starts_with("interval ") {
            let end = ["from", "to", "step", "limit"]
                .iter()
                .filter_map(|k| find_top_kw(rest, k))
                .min()
                .unwrap_or(rest.len());
            Some(rest[..end].trim().to_string())
        } else {
            rest.split_whitespace().next().map(str::to_string)
        }
    };
    let (Some(from_v), Some(to_v)) = (extract("from"), extract("to")) else {
        // DataFusion's generate_series requires literal bounds; keep SQL unchanged without FROM/TO.
        return sql.to_string();
    };
    let _ = tl;
    let step_v = extract("step").unwrap_or_else(|| {
        if from_v.to_ascii_lowercase().starts_with("date ") {
            "INTERVAL '1 day'".into()
        } else {
            "1".into()
        }
    });
    let base_q = trimmed[..ord_pos].trim_end();
    format!(
        "SELECT _wf_g.value AS {key_col}, _wf_b.* FROM generate_series({from_v}, {to_v}, {step_v}) AS _wf_g(value) LEFT JOIN ({base_q}) AS _wf_b ON _wf_b.{key_col} = _wf_g.value ORDER BY _wf_g.value {dir}"
    )
}

fn replace_call(lname: &str, args: &[String]) -> Option<String> {
    Some(match (lname, args) {
        ("sumif", [x, c]) => {
            let xt = x.trim();
            if xt.parse::<i128>().is_ok() || xt.parse::<f64>().is_ok() {
                format!("COALESCE(SUM(CASE WHEN {c} THEN {x} END), 0)")
            } else {
                format!("SUM(CASE WHEN {c} THEN {x} END)")
            }
        }
        ("countif", [c]) => format!("COALESCE(SUM(CASE WHEN {c} THEN 1 ELSE 0 END), 0)"),
        ("avgif", [x, c]) => format!("AVG(CASE WHEN {c} THEN {x} END)"),
        ("minif", [x, c]) => format!("MIN(CASE WHEN {c} THEN {x} END)"),
        ("maxif", [x, c]) => format!("MAX(CASE WHEN {c} THEN {x} END)"),
        ("argmaxif", [v, k, c]) => format!("argMax(CASE WHEN {c} THEN {v} END, CASE WHEN {c} THEN {k} END)"),
        ("argminif", [v, k, c]) => format!("argMin(CASE WHEN {c} THEN {v} END, CASE WHEN {c} THEN {k} END)"),
        ("any", [x]) => format!("any_value({x})"),
        ("anyif", [x, c]) => format!("any_value(CASE WHEN {c} THEN {x} END)"),
        ("uniq" | "uniqexact" | "countdistinct", [x]) => format!("COUNT(DISTINCT {x})"),
        ("uniqif" | "uniqexactif", [x, c]) => format!("COUNT(DISTINCT CASE WHEN {c} THEN {x} END)"),
        ("grouparray", [x]) => format!("ARRAY_AGG({x})"),
        ("groupuniqarray", [x]) => format!("ARRAY_AGG(DISTINCT {x})"),
        ("groupuniqarrayif", [x, c]) => format!("ARRAY_AGG(DISTINCT CASE WHEN {c} THEN {x} END)"),
        ("median", [x]) => format!("PERCENTILE_CONT(0.5) WITHIN GROUP (ORDER BY {x})"),
        ("medianif", [x, c]) => format!("PERCENTILE_CONT(0.5) WITHIN GROUP (ORDER BY CASE WHEN {c} THEN {x} END)"),
        ("if", [c, t, f]) => format!("CASE WHEN {c} THEN {t} ELSE {f} END"),
        ("ifnull", [x, y]) => format!("COALESCE({x}, {y})"),
        ("isnull", [x]) => format!("({x} IS NULL)"),
        ("isnotnull", [x]) => format!("({x} IS NOT NULL)"),
        ("multiif", a) if a.len() >= 3 && a.len() % 2 == 1 => {
            let mut s = String::from("CASE");
            for pair in a[..a.len() - 1].chunks_exact(2) {
                s.push_str(&format!(" WHEN {} THEN {}", pair[0], pair[1]));
            }
            s.push_str(&format!(" ELSE {} END", a[a.len() - 1]));
            s
        }
        ("toyear", [x]) => format!("CAST(EXTRACT(YEAR FROM {x}) AS INT)"),
        ("tomonth", [x]) => format!("CAST(EXTRACT(MONTH FROM {x}) AS INT)"),
        ("toquarter", [x]) => format!("CAST(EXTRACT(QUARTER FROM {x}) AS INT)"),
        ("todayofmonth", [x]) => format!("CAST(EXTRACT(DAY FROM {x}) AS INT)"),
        ("tostartofmonth", [x]) => format!("CAST(DATE_TRUNC('month', {x}) AS DATE)"),
        ("tostartofyear", [x]) => format!("CAST(DATE_TRUNC('year', {x}) AS DATE)"),
        // ClickHouse's week modes: even ones start on Sunday (mode 0 is the default), odd ones on Monday
        ("tostartofweek", [x]) => format!("CAST(DATE_TRUNC('week', CAST({x} AS DATE) + INTERVAL '1' DAY) - INTERVAL '1' DAY AS DATE)"),
        ("tostartofweek", [x, m]) => match m.trim().parse::<u8>().ok()? % 2 {
            0 => format!("CAST(DATE_TRUNC('week', CAST({x} AS DATE) + INTERVAL '1' DAY) - INTERVAL '1' DAY AS DATE)"),
            _ => format!("CAST(DATE_TRUNC('week', {x}) AS DATE)"),
        },
        ("todate" | "todate32", [x]) => format!("CAST({x} AS DATE)"),
        ("today", []) => "CURRENT_DATE".into(),
        ("now64", _) => "NOW()".into(),
        ("timezone", []) => "'UTC'".into(),
        ("currentdatabase", []) => "'public'".into(),
        ("startswith", [s, p]) => format!("starts_with({s}, {p})"),
        ("endswith", [s, p]) => format!("ends_with({s}, {p})"),
        ("tounixtimestamp", [x]) => format!("CAST(EXTRACT(EPOCH FROM {x}) AS BIGINT)"),
        ("tointervalyear", [n]) => {
            if n.trim().parse::<i64>().is_ok() {
                format!("INTERVAL '{}' YEAR", n.trim())
            } else {
                format!("CAST(CAST({n} AS VARCHAR) || ' years' AS INTERVAL)")
            }
        }
        ("tointervalday", [n]) => {
            if n.trim().parse::<i64>().is_ok() {
                format!("INTERVAL '{}' DAY", n.trim())
            } else {
                format!("CAST(CAST({n} AS VARCHAR) || ' days' AS INTERVAL)")
            }
        }
        ("tostring", [x]) => format!("CAST({x} AS VARCHAR)"),
        ("touint8", [x]) => format!("CAST({x} AS UTINYINT)"),
        ("touint16", [x]) => format!("CAST({x} AS USMALLINT)"),
        ("touint32", [x]) => format!("CAST({x} AS UINTEGER)"),
        ("touint64", [x]) => format!("CAST({x} AS UBIGINT)"),
        ("toint32", [x]) => format!("CAST({x} AS INTEGER)"),
        ("toint64", [x]) => format!("CAST({x} AS BIGINT)"),
        ("tofloat32", [x]) => format!("CAST({x} AS FLOAT)"),
        ("tofloat64", [x]) => format!("CAST({x} AS DOUBLE)"),
        ("addmonths", [x, n]) => format!("ch_add_months({x}, {n})"),
        ("addyears", [x, n]) => format!("ch_add_months({x}, ({n}) * 12)"),
        ("adddays", [x, n]) => format!("(CAST({x} AS DATE) + CAST({n} AS INT))"),
        ("datediff", [u, a, b]) => {
            let unit = u.trim().trim_matches('\'').to_ascii_lowercase();
            match unit.as_str() {
                "day" | "days" => format!("(CAST({b} AS DATE) - CAST({a} AS DATE))"),
                // (ClickHouse counts the boundaries crossed: weeks from Monday, whole hours, minutes)
                "week" | "weeks" => format!("CAST((CAST(DATE_TRUNC('week', {b}) AS DATE) - CAST(DATE_TRUNC('week', {a}) AS DATE)) / 7 AS BIGINT)"),
                "month" | "months" => format!("CAST((EXTRACT(YEAR FROM {b}) - EXTRACT(YEAR FROM {a})) * 12 + (EXTRACT(MONTH FROM {b}) - EXTRACT(MONTH FROM {a})) AS BIGINT)"),
                "year" | "years" => format!("CAST(EXTRACT(YEAR FROM {b}) - EXTRACT(YEAR FROM {a}) AS BIGINT)"),
                "second" | "seconds" => format!("(CAST(EXTRACT(EPOCH FROM {b}) AS BIGINT) - CAST(EXTRACT(EPOCH FROM {a}) AS BIGINT))"),
                "minute" | "minutes" => format!("CAST((EXTRACT(EPOCH FROM DATE_TRUNC('minute', {b})) - EXTRACT(EPOCH FROM DATE_TRUNC('minute', {a}))) / 60 AS BIGINT)"),
                "hour" | "hours" => format!("CAST((EXTRACT(EPOCH FROM DATE_TRUNC('hour', {b})) - EXTRACT(EPOCH FROM DATE_TRUNC('hour', {a}))) / 3600 AS BIGINT)"),
                _ => return None,
            }
        }
        ("match", [s, p]) => format!("regexp_like({s}, {p})"),
        ("position", [h, n]) => format!("STRPOS({h}, {n})"),
        ("positioncaseinsensitive", [h, n]) => format!("STRPOS(LOWER({h}), LOWER({n}))"),
        ("splitbychar", [sep, s]) => format!("string_to_array({s}, {sep})"),
        ("replaceall", [s, from, to]) => format!("replace({s}, {from}, {to})"),
        ("replaceone", [s, from, to]) => format!("regexp_replace({s}, {from}, {to})"),
        ("transform", [x, from_arr, to_arr, def]) => {
            let fa = from_arr.trim().strip_prefix('[').and_then(|s| s.strip_suffix(']'))?;
            let ta = to_arr.trim().strip_prefix('[').and_then(|s| s.strip_suffix(']'))?;
            let keys = split_args(fa);
            let vals = split_args(ta);
            if keys.is_empty() || keys.len() != vals.len() {
                return None;
            }
            let mut s = format!("CASE {x}");
            for (k, v) in keys.iter().zip(vals.iter()) {
                s.push_str(&format!(" WHEN {k} THEN {v}"));
            }
            s.push_str(&format!(" ELSE {def} END"));
            s
        }
        ("replaceregexpall", [s, pat, repl]) => format!("regexp_replace({s}, {pat}, {repl}, 'g')"),
        ("empty", [s]) => format!("(length({s}) = 0)"),
        ("notempty", [s]) => format!("(length({s}) > 0)"),
        ("has", [a, e]) => format!("array_has({a}, {e})"),
        ("hasany", [a, b]) => format!("arrays_overlap({a}, {b})"),
        ("arrayjoin", [a]) => format!("unnest({a})"),
        ("arraymap", [lam, arr]) => {
            let (var, body) = lam.split_once("->")?;
            let (v, b) = (var.trim(), rewrite_expr(body.trim()));
            format!("list_transform({arr}, {v} -> {b})")
        }
        ("arrayfilter", [lam, arr]) => {
            let (var, body) = lam.split_once("->")?;
            let (v, b) = (var.trim(), rewrite_expr(body.trim()));
            format!("list_filter({arr}, {v} -> {b})")
        }
        ("arrayexists", [lam, arr]) => {
            let (var, body) = lam.split_once("->")?;
            let (v, b) = (var.trim(), rewrite_expr(body.trim()));
            format!("(COALESCE(array_length(list_filter({arr}, {v} -> {b})), 0) > 0)")
        }
        _ => return None,
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::catalog::Role;
    use crate::sql::SqlEngine;

    #[test]
    fn rewriter_leaves_literals_and_handles_nested() {
        assert_eq!(rewrite("SELECT 'sumIf(a, b)' AS s"), None);
        assert_eq!(rewrite("SELECT id FROM li WHERE id = ANY($1)"), None);
        assert_eq!(rewrite("SELECT id FROM li WHERE 3 <> ANY(arr)"), None);
        assert_eq!(rewrite("SELECT any(x) FROM t").unwrap(), "SELECT any_value(x) FROM t");
        assert_eq!(
            rewrite("SELECT multiIf(a = 1, 'x', a = 2, 'y', 'z'), quantile(0.5)(v) FROM t").unwrap(),
            "SELECT CASE WHEN a = 1 THEN 'x' WHEN a = 2 THEN 'y' ELSE 'z' END, PERCENTILE_CONT(0.5) WITHIN GROUP (ORDER BY v) FROM t"
        );
        assert_eq!(
            rewrite("SELECT anyIf(x, x > 0), toQuarter(d), transform(s, ['A', 'B'], ['Alpha', 'Beta'], s) FROM t WHERE k IN ['u', 'v']").unwrap(),
            "SELECT any_value(CASE WHEN x > 0 THEN x END), CAST(EXTRACT(QUARTER FROM d) AS INT), CASE s WHEN 'A' THEN 'Alpha' WHEN 'B' THEN 'Beta' ELSE s END FROM t WHERE k IN ('u', 'v')"
        );
        assert_eq!(
            rewrite("SELECT a FROM t1 INNER JOIN t2 USING dataset WHERE NOT suspect").unwrap(),
            "SELECT a FROM t1 INNER JOIN t2 USING (dataset) WHERE (NOT CAST(suspect AS BOOLEAN))"
        );
        assert_eq!(
            rewrite("SELECT route FROM t WHERE (route, metric) IN [('M', 'fob'), ('I', 'net')]").unwrap(),
            "SELECT route FROM t WHERE ((route = 'M' AND metric = 'fob') OR (route = 'I' AND metric = 'net'))"
        );
        assert_eq!(
            rewrite("SELECT state, acres FROM sat ORDER BY as_of DESC LIMIT 1 BY state").unwrap(),
            "SELECT state, acres FROM (SELECT state, acres, ROW_NUMBER() OVER (PARTITION BY state ORDER BY as_of DESC) AS _ch_rn FROM sat) AS _ch_lb WHERE _ch_rn <= 1 ORDER BY as_of DESC"
        );
        assert_eq!(
            rewrite("SELECT country, sum(v), sum(q) / 1000 FROM t GROUP BY country ORDER BY 3 DESC LIMIT 5").unwrap(),
            "SELECT country, sum(v), sum(q) / 1000 AS _ch_ord_3 FROM t GROUP BY country ORDER BY _ch_ord_3 DESC LIMIT 5"
        );
        assert_eq!(
            rewrite("SELECT d, count(*) AS n FROM t GROUP BY d ORDER BY d ASC WITH FILL FROM 1 TO 5 STEP 1").unwrap(),
            "SELECT _wf_g.value AS d, _wf_b.* FROM generate_series(1, 5, 1) AS _wf_g(value) LEFT JOIN (SELECT d, count(*) AS n FROM t GROUP BY d) AS _wf_b ON _wf_b.d = _wf_g.value ORDER BY _wf_g.value ASC"
        );
        assert_eq!(
            rewrite("SELECT d, count(*) AS n FROM t GROUP BY d ORDER BY d ASC WITH FILL"),
            None
        );
    }

    #[test]
    fn add_months_clamps_end_of_month() {
        let d = ymd_to_days(2025, 1, 31);
        assert_eq!(days_to_ymd(add_months_days(d, 1)), (2025, 2, 28));
        assert_eq!(days_to_ymd(add_months_days(ymd_to_days(2024, 1, 31), 1)), (2024, 2, 29));
        assert_eq!(days_to_ymd(add_months_days(ymd_to_days(2025, 3, 31), -1)), (2025, 2, 28));
    }

    #[test]
    fn weeks_and_date_diffs_count_as_clickhouse() {
        let e = SqlEngine::new(Some(128)).unwrap();
        let q = "SELECT \
            CAST(toStartOfWeek(DATE '2027-01-03') AS VARCHAR) AS sun, \
            CAST(toStartOfWeek(DATE '2027-01-09') AS VARCHAR) AS sat, \
            CAST(toStartOfWeek(DATE '2027-01-09', 1) AS VARCHAR) AS mon, \
            dateDiff('hour', TIMESTAMP '2027-01-01 10:59:00', TIMESTAMP '2027-01-01 11:01:00') AS h, \
            dateDiff('minute', TIMESTAMP '2027-01-01 10:59:59', TIMESTAMP '2027-01-01 11:00:00') AS mi, \
            dateDiff('week', DATE '2027-01-03', DATE '2027-01-04') AS w, \
            dateDiff('week', DATE '2027-01-04', DATE '2027-01-10') AS w0";
        let o = e.execute(q, Role::Admin).unwrap();
        let v: serde_json::Value = serde_json::from_str(&crate::sql::to_json(&o).unwrap()).unwrap();
        let row = v["rows"][0].as_array().unwrap();
        // 3 January 2027 is a Sunday
        assert_eq!(row[0].as_str(), Some("2027-01-03"));
        assert_eq!(row[1].as_str(), Some("2027-01-03"));
        assert_eq!(row[2].as_str(), Some("2027-01-04"));
        assert_eq!(row[3].as_i64(), Some(1));
        assert_eq!(row[4].as_i64(), Some(1));
        assert_eq!(row[5].as_i64(), Some(1));
        assert_eq!(row[6].as_i64(), Some(0));
    }

    #[test]
    fn not_flag_works_on_true_false_and_number_columns() {
        let e = SqlEngine::new(Some(128)).unwrap();
        for q in [
            "SELECT count(*) AS n FROM (SELECT true AS deleted UNION ALL SELECT false) t WHERE NOT deleted",
            "SELECT count(*) AS n FROM (SELECT CAST(1 AS TINYINT UNSIGNED) AS deleted UNION ALL SELECT CAST(0 AS TINYINT UNSIGNED)) t WHERE NOT deleted",
        ] {
            let o = e.execute(q, Role::Admin).unwrap_or_else(|x| panic!("{q}: {x:?}"));
            let v: serde_json::Value = serde_json::from_str(&crate::sql::to_json(&o).unwrap()).unwrap();
            assert_eq!(v["rows"][0][0].as_i64(), Some(1), "{q}");
        }
    }

    #[test]
    fn rewriting_keeps_text_that_is_not_ascii() {
        let q = "SELECT if(größe > 1, 'ä', 'b') AS x FROM t WHERE straße = 'München' -- größe";
        let out = rewrite(q).unwrap();
        assert!(out.contains("größe > 1") && out.contains("WHERE straße = 'München'"), "{out}");
        assert_eq!(rewrite("SELECT a FROM t WHERE x BETWEEN 0.5 AND 1 AND y = 2 AND 1").unwrap(), "SELECT a FROM t WHERE x BETWEEN 0.5 AND 1 AND y = 2 AND TRUE");
        assert_eq!(rewrite("SELECT a FROM t WHERE x BETWEEN 0 AND 1"), None);
        let f = strip_final("SELECT größe FROM t FINAL WHERE straße = 1", |_| true).unwrap().unwrap();
        assert_eq!(f, "SELECT größe FROM t WHERE straße = 1");
    }

    #[test]
    fn clickhouse_functions_answer_as_clickhouse() {
        let e = SqlEngine::new(Some(128)).unwrap();
        let q = "SELECT \
            sumIf(x, x > 100) AS sum_empty, \
            countIf(x > 100) AS cnt_empty, \
            avgIf(x, x > 100) AS avg_empty, \
            sumIf(x, x >= 20) AS sum_some, \
            countIf(x >= 20) AS cnt_some, \
            avgIf(x, x >= 20) AS avg_some, \
            argMax(s, k) AS amax, \
            argMin(s, k) AS amin, \
            uniqExact(k) AS uq, \
            toYear(DATE '2025-07-15') AS yr, \
            toMonth(DATE '2025-07-15') AS mo, \
            CAST(toStartOfMonth(DATE '2025-07-15') AS VARCHAR) AS som, \
            CAST(addMonths(DATE '2025-01-31', 1) AS VARCHAR) AS addm, \
            match('hello world', 'w.*d') AS m1, \
            match('hello', '^z') AS m0, \
            has(['a', 'b'], 'b') AS h1, \
            multiIf(1=2, 10, 2=2, 20, 30) AS mi, \
            quantile(0.5)(x) AS med \
            FROM (SELECT 10 AS x, 'a' AS s, 2 AS k UNION ALL SELECT 20, 'b', 5 UNION ALL SELECT 30, NULL, 9) t";
        let o = e.execute(q, Role::Admin).unwrap();
        let json = crate::sql::to_json(&o).unwrap();
        let v: serde_json::Value = serde_json::from_str(&json).unwrap();
        let cols: Vec<&str> = v["columns"].as_array().unwrap().iter().map(|x| x.as_str().unwrap()).collect();
        let row = v["rows"][0].as_array().unwrap();
        let get = |name: &str| &row[cols.iter().position(|c| *c == name).unwrap()];
        assert!(get("sum_empty").is_null());
        assert_eq!(get("cnt_empty").as_i64(), Some(0));
        assert!(get("avg_empty").is_null());
        assert_eq!(get("sum_some").as_i64(), Some(50));
        assert_eq!(get("cnt_some").as_i64(), Some(2));
        assert_eq!(get("avg_some").as_f64(), Some(25.0));
        assert_eq!(get("amax").as_str(), Some("b"));
        assert_eq!(get("amin").as_str(), Some("a"));
        assert_eq!(get("uq").as_i64(), Some(3));
        assert_eq!(get("yr").as_i64(), Some(2025));
        assert_eq!(get("mo").as_i64(), Some(7));
        assert_eq!(get("som").as_str(), Some("2025-07-01"));
        assert_eq!(get("addm").as_str(), Some("2025-02-28"));
        assert_eq!(get("m1").as_bool(), Some(true));
        assert_eq!(get("m0").as_bool(), Some(false));
        assert_eq!(get("h1").as_bool(), Some(true));
        assert_eq!(get("mi").as_i64(), Some(20));
        assert_eq!(get("med").as_f64(), Some(20.0));
    }
}

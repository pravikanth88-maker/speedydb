// A DataFusion table over SPB part files.
//
// `scan` keeps the blocks whose statistics do not rule out the filters (comparisons of a
// column with a constant, BETWEEN and IN on integer-like and float columns), splits them in
// order into as many partitions as the session has, and reports exact statistics: rows, NULLs,
// and min and max of integer-like and float columns, so DataFusion answers COUNT(*), MIN and
// MAX from them as it does for Parquet.
//
// Filters run inside the scan, before the columns they do not need are decoded (late
// materialization, as DuckDB's filter pushdown and Parquet's row filters do): per block,
// integer comparisons first from the integer blocks themselves, then any other filter
// (LIKE, functions, ...) over its own columns; the remaining columns are decoded only for
// blocks with rows left, and the filter's columns are reused when also selected.
//
// Filters that operators above hand down while the query runs (DataFusion's dynamic filters:
// a top-k's current cut-off, a join's build-side bounds) skip blocks whose min and max rule
// them out, through DataFusion's PruningPredicate as for Parquet row groups. They are only
// used to skip blocks: the operator above still applies them.

use super::file::{Kind, PartFile};
use async_trait::async_trait;
use datafusion::arrow::buffer::BooleanBuffer;
use datafusion::arrow::datatypes::{DataType, i256, Schema, SchemaRef, TimeUnit};
use datafusion::catalog::{Session, TableProvider};
use datafusion::common::stats::Precision;
use datafusion::common::tree_node::TreeNodeRecursion;
use datafusion::common::{ColumnStatistics, Result as DFResult, ScalarValue, Statistics};
use datafusion::datasource::TableType;
use datafusion::error::DataFusionError;
use datafusion::execution::{SendableRecordBatchStream, TaskContext};
use datafusion::logical_expr::{BinaryExpr, Expr, Operator, TableProviderFilterPushDown};
use datafusion::physical_expr::{EquivalenceProperties, PhysicalExpr};
use datafusion::physical_plan::execution_plan::{Boundedness, EmissionType};
use datafusion::physical_plan::stream::RecordBatchStreamAdapter;
use datafusion::physical_plan::{DisplayAs, DisplayFormatType, ExecutionPlan, Partitioning, PlanProperties};
use std::path::{Path, PathBuf};
use std::sync::Arc;

/// The part files of a table directory (`*.spb`, by name).
pub fn part_paths(dir: &Path) -> Result<Vec<PathBuf>, String> {
    let mut v: Vec<PathBuf> = std::fs::read_dir(dir)
        .map_err(|e| format!("{}: {e}", dir.display()))?
        .flatten()
        .map(|e| e.path())
        .filter(|p| p.is_file() && p.extension().is_some_and(|x| x == super::file::EXT))
        .collect();
    v.sort();
    Ok(v)
}

/// Suffix of a text column's lengths (`URL#len`): Int32 byte lengths read from the stored
/// lengths, without decoding the text (`with_lengths`).
pub const LEN_SUFFIX: &str = "#len";

/// Marks a column of `cols` that is the lengths of the text column it names.
pub(super) const LEN: usize = 1 << 40;

/// A column of `cols` holding each row's place in the table (`with_places`); it has the `LEN`
/// bit too, as nothing about it is stored either.
const PLACE: usize = LEN | 1 << 41;

/// A place: the file's number above these bits, the row in the file below.
const PLACE_BITS: u32 = 40;

/// Rows wanted, by (file, block): one bit per row of the block.
type Picked = Arc<std::collections::HashMap<(usize, usize), BooleanBuffer>>;

/// Per block a scan has read, the rows its filters kept (None: no row). For another scan of the
/// same table, which then need not test them again.
pub type Marks = Arc<std::sync::Mutex<std::collections::HashMap<(usize, usize), Option<BooleanBuffer>>>>;

#[derive(Debug, Clone)]
pub struct SpbTable {
    pub(super) schema: SchemaRef,
    /// For each column of `schema`, its column in the files (with `LEN`: that text's lengths).
    pub(super) cols: Vec<usize>,
    pub(super) files: Arc<Vec<Arc<PartFile>>>,
    /// Per file, the blocks that may hold wanted rows (an index outside the file chose them);
    /// a file without an entry: all of them.
    pub(super) keep: Arc<Vec<Option<Vec<bool>>>>,
    /// Only these rows (`with_rows_at`).
    picked: Option<Picked>,
}

/// Parts of a table with `schema`, open. Parts may lack columns added to the table after they
/// were written: those are NULL there.
pub fn files_as(paths: &[PathBuf], schema: &SchemaRef) -> Result<Vec<Arc<PartFile>>, String> {
    let files = super::file::open_parts(None, paths)?;
    files
        .into_iter()
        .map(|f| {
            let all = schema.fields().iter().all(|c| f.schema.index_of(c.name()).is_ok());
            if all { Ok(f) } else { f.with_columns(schema) }.map(Arc::new)
        })
        .collect()
}

impl SpbTable {
    /// The table over `paths`, which must share one schema.
    pub fn open(paths: &[PathBuf]) -> Result<SpbTable, String> {
        Self::open_in(None, paths)
    }

    /// `open`, for parts of the directory `dir` (its footer index, if any, spares reading each
    /// part's own footer).
    pub fn open_in(dir: Option<&Path>, paths: &[PathBuf]) -> Result<SpbTable, String> {
        Self::of_files(super::file::open_parts(dir, paths)?.into_iter().map(Arc::new).collect())
    }

    /// The table over part files already open (they must share one schema).
    pub fn of_files(files: Vec<Arc<PartFile>>) -> Result<SpbTable, String> {
        let mut schema = files.first().map(|f| f.schema.clone()).ok_or("SPB table: no part files")?;
        // a part added without the hidden columns (text codes) an import puts after the others:
        // the table is read without them
        if files.iter().any(|f| f.schema.fields() != schema.fields()) {
            let plain = crate::sql::codes::visible(&schema);
            let k = plain.fields().len();
            if files.iter().all(|f| crate::sql::codes::visible(&f.schema).fields() == plain.fields() && f.schema.fields()[..k] == plain.fields()[..]) {
                schema = plain;
            }
        }
        let k = schema.fields().len();
        if let Some(f) = files.iter().find(|f| f.schema.fields().get(..k) != Some(&schema.fields()[..]) || (f.schema.fields().len() > k && crate::sql::codes::visible(&f.schema).fields() != schema.fields())) {
            return Err(format!("{}: its columns differ from the table's", f.path.display()));
        }
        let cols = (0..schema.fields().len()).collect();
        Ok(SpbTable { schema, cols, files: Arc::new(files), keep: Default::default(), picked: None })
    }

    /// The table over parts of a table with `schema` (`files_as`).
    pub fn open_as(paths: &[PathBuf], schema: &SchemaRef) -> Result<SpbTable, String> {
        Self::of_files(files_as(paths, schema)?)?.with_schema(schema.clone())
    }

    /// The same table with each text column's byte lengths as one more column, `<name>#len`
    /// (Int32, NULL where the text is), read without decoding the text.
    pub fn with_lengths(&self) -> SpbTable {
        let mut fields: Vec<Arc<datafusion::arrow::datatypes::Field>> = self.schema.fields().iter().cloned().collect();
        let mut cols = self.cols.clone();
        for (i, f) in self.schema.fields().iter().enumerate() {
            let fc = self.cols[i];
            if fc & LEN == 0 && self.files.first().is_some_and(|p| p.kinds[fc] == Kind::Text) && self.schema.index_of(&format!("{}{LEN_SUFFIX}", f.name())).is_err() {
                fields.push(Arc::new(datafusion::arrow::datatypes::Field::new(format!("{}{LEN_SUFFIX}", f.name()), DataType::Int32, f.is_nullable())));
                cols.push(fc | LEN);
            }
        }
        SpbTable { schema: Arc::new(Schema::new_with_metadata(fields, self.schema.metadata().clone())), cols, files: self.files.clone(), keep: self.keep.clone(), picked: self.picked.clone() }
    }

    pub fn open_dir(dir: &Path) -> Result<SpbTable, String> {
        Self::open_in(Some(dir), &part_paths(dir)?)
    }

    /// The same files showing only the columns of `schema` (by name, same types).
    pub fn with_schema(&self, schema: SchemaRef) -> Result<SpbTable, String> {
        let cols = schema
            .fields()
            .iter()
            .map(|f| match self.schema.index_of(f.name()) {
                Ok(i) if self.schema.field(i).data_type() == f.data_type() => Ok(self.cols[i]),
                _ => Err(format!("SPB table has no column {} of type {}", f.name(), f.data_type())),
            })
            .collect::<Result<_, _>>()?;
        Ok(SpbTable { schema, cols, files: self.files.clone(), keep: self.keep.clone(), picked: self.picked.clone() })
    }

    pub fn rows(&self) -> u64 {
        self.files.iter().map(|f| f.rows).sum()
    }

    /// The same table reading, of each file with an entry in `rows`, only the blocks holding
    /// one of those row positions (the others still read in full). Rows are not filtered
    /// here: the query's filters still apply to every row read.
    pub fn with_kept_rows(&self, rows: &[Option<&roaring::RoaringTreemap>]) -> SpbTable {
        let keep = self
            .files
            .iter()
            .zip(rows.iter().chain(std::iter::repeat(&None)))
            .map(|(f, r)| {
                r.map(|r| {
                    let mut at = 0u64;
                    f.block_rows
                        .iter()
                        .map(|&n| {
                            let s = at;
                            at += n as u64;
                            r.range_cardinality(s..at) > 0
                        })
                        .collect()
                })
            })
            .collect();
        SpbTable { keep: Arc::new(keep), ..self.clone() }
    }

    /// The same table with one more column, returned by name: each row's place (Int64), to read
    /// chosen rows again with `with_rows_at`. None when places do not fit.
    pub fn with_places(&self) -> Option<(SpbTable, String)> {
        if self.files.len() >= 1 << (62 - PLACE_BITS) || self.files.iter().any(|f| f.rows >= 1 << PLACE_BITS) {
            return None;
        }
        let mut name = "#place".to_string();
        while self.schema.index_of(&name).is_ok() {
            name.insert(0, '#');
        }
        let mut fields: Vec<Arc<datafusion::arrow::datatypes::Field>> = self.schema.fields().iter().cloned().collect();
        fields.push(Arc::new(datafusion::arrow::datatypes::Field::new(&name, DataType::Int64, false)));
        let mut cols = self.cols.clone();
        cols.push(PLACE);
        Some((SpbTable { schema: Arc::new(Schema::new_with_metadata(fields, self.schema.metadata().clone())), cols, ..self.clone() }, name))
    }

    /// The same table holding only the rows at `places`.
    pub fn with_rows_at(&self, places: &[i64]) -> Result<SpbTable, String> {
        let mut places = places.to_vec();
        places.sort_unstable();
        let mut picked = std::collections::HashMap::new();
        let mut at = 0;
        for (fi, f) in self.files.iter().enumerate() {
            let mut start = (fi as i64) << PLACE_BITS;
            for (b, &n) in f.block_rows.iter().enumerate() {
                let to = at + places[at..].partition_point(|&p| p < start + n as i64);
                if to > at {
                    let mut m = datafusion::arrow::array::BooleanBufferBuilder::new(n as usize);
                    m.append_n(n as usize, false);
                    for &p in &places[at..to] {
                        m.set_bit(usize::try_from(p - start).map_err(|_| "no such row")?, true);
                    }
                    picked.insert((fi, b), m.finish());
                    at = to;
                }
                start += n as i64;
            }
        }
        if at < places.len() {
            return Err("no such row".into());
        }
        Ok(SpbTable { picked: Some(Arc::new(picked)), ..self.clone() })
    }
}

// ---- pruning ---------------------------------------------------------------------------

/// A filter on one column that block statistics can rule out.
#[derive(Debug, Clone)]
pub(super) enum Pred {
    /// integer-like, compared as i64 (or u64 when `unsigned`)
    Int { col: usize, op: Operator, v: i64, unsigned: bool },
    Float { col: usize, op: Operator, v: f64 },
    /// `col IN (values)` (integer-like)
    IntIn { col: usize, vs: Vec<i64>, unsigned: bool },
    /// `col BETWEEN lo AND hi`
    IntRange { col: usize, lo: i64, hi: i64, unsigned: bool },
}

/// A constant as the i64 an integer-like column of type `dt` stores, when it has that type.
fn int_of(sv: &ScalarValue, dt: &DataType) -> Option<i64> {
    use ScalarValue as S;
    Some(match (sv, dt) {
        (S::Int8(Some(x)), DataType::Int8) => *x as i64,
        (S::Int16(Some(x)), DataType::Int16) => *x as i64,
        (S::Int32(Some(x)), DataType::Int32) => *x as i64,
        (S::Int64(Some(x)), DataType::Int64) => *x,
        (S::UInt8(Some(x)), DataType::UInt8) => *x as i64,
        (S::UInt16(Some(x)), DataType::UInt16) => *x as i64,
        (S::UInt32(Some(x)), DataType::UInt32) => *x as i64,
        (S::UInt64(Some(x)), DataType::UInt64) => *x as i64,
        (S::Date32(Some(x)), DataType::Date32) => *x as i64,
        (S::Date64(Some(x)), DataType::Date64) => *x,
        (S::TimestampSecond(Some(x), _), DataType::Timestamp(TimeUnit::Second, _)) => *x,
        (S::TimestampMillisecond(Some(x), _), DataType::Timestamp(TimeUnit::Millisecond, _)) => *x,
        (S::TimestampMicrosecond(Some(x), _), DataType::Timestamp(TimeUnit::Microsecond, _)) => *x,
        (S::TimestampNanosecond(Some(x), _), DataType::Timestamp(TimeUnit::Nanosecond, _)) => *x,
        _ => return None,
    })
}

/// A decimal constant as its whole number and scale.
fn decimal_of(sv: &ScalarValue) -> Option<(i256, i8)> {
    use ScalarValue as S;
    Some(match sv {
        S::Decimal32(Some(x), _, s) => (i256::from_i128(*x as i128), *s),
        S::Decimal64(Some(x), _, s) => (i256::from_i128(*x as i128), *s),
        S::Decimal128(Some(x), _, s) => (i256::from_i128(*x), *s),
        S::Decimal256(Some(x), _, s) => (*x, *s),
        _ => return None,
    })
}

/// `column op constant` as a comparison of the integers the column stores. A decimal constant
/// may have another scale than the column; one with more digits after the point than the column
/// has lies between two of its values (`x > 1.005` is `x > 1.00` for two digits).
fn bound(op: Operator, sv: &ScalarValue, dt: &DataType) -> Option<(Operator, i64)> {
    let Some((_, to)) = super::file::decimal(dt) else { return Some((op, int_of(sv, dt)?)) };
    let (v, from) = decimal_of(sv)?;
    let ten = |n: i32| i256::from_i128(10).checked_pow(n as u32);
    let by = to as i32 - from as i32;
    let (v, exact) = if by >= 0 {
        (v.checked_mul(ten(by)?)?, true)
    } else {
        let d = ten(-by)?;
        let (q, r) = (v.checked_div(d)?, v.checked_rem(d)?);
        // rounded down, also below zero
        (if r < i256::ZERO { q.checked_sub(i256::ONE)? } else { q }, r == i256::ZERO)
    };
    let v = v.to_i128().and_then(|v| i64::try_from(v).ok())?;
    let op = match op {
        _ if exact => op,
        Operator::Lt | Operator::LtEq => Operator::LtEq,
        Operator::Gt | Operator::GtEq => Operator::Gt,
        _ => return None,
    };
    Some((op, v))
}

/// A constant equal to one of the integers a column of type `dt` stores.
fn equal_of(sv: &ScalarValue, dt: &DataType) -> Option<i64> {
    bound(Operator::Eq, sv, dt).map(|b| b.1)
}

fn float_of(sv: &ScalarValue, dt: &DataType) -> Option<f64> {
    match (sv, dt) {
        (ScalarValue::Float64(Some(x)), DataType::Float64) => Some(*x),
        (ScalarValue::Float32(Some(x)), DataType::Float32) => Some(*x as f64),
        _ => None,
    }
}

fn swap(op: Operator) -> Option<Operator> {
    use Operator::*;
    Some(match op {
        Eq => Eq,
        NotEq => NotEq,
        Lt => Gt,
        LtEq => GtEq,
        Gt => Lt,
        GtEq => LtEq,
        _ => return None,
    })
}

impl SpbTable {
    fn col_of(&self, e: &Expr) -> Option<(usize, &DataType, Kind)> {
        // a decimal column cast to a decimal type that holds all its values (as DataFusion
        // compares with a constant of another scale): the values are the same
        let (e, wider) = match e {
            Expr::Cast(c) => (c.expr.as_ref(), Some(super::file::decimal(c.field.data_type())?)),
            e => (e, None),
        };
        let Expr::Column(c) = e else { return None };
        let i = self.schema.index_of(&c.name).ok()?;
        if let Some((p, s)) = wider {
            let (p0, s0) = super::file::decimal(self.schema.field(i).data_type())?;
            if s < s0 || (p as i32 - s as i32) < p0 as i32 - s0 as i32 {
                return None;
            }
        }
        let fc = self.cols[i];
        if fc & LEN != 0 {
            return None;
        }
        Some((fc, self.schema.field(i).data_type(), self.files.first()?.kinds[fc]))
    }

    /// Filters the scan applies exactly (integer-like columns); floats only prune blocks.
    fn exact(&self, e: &Expr) -> Option<Pred> {
        self.pred(e).filter(|p| !matches!(p, Pred::Float { .. }))
    }

    fn pred(&self, e: &Expr) -> Option<Pred> {
        match e {
            // `x = a OR x = b ...` (DataFusion's form of a short IN list)
            Expr::BinaryExpr(BinaryExpr { op: Operator::Or, .. }) => {
                let mut terms = Vec::new();
                let mut stack = vec![e];
                while let Some(t) = stack.pop() {
                    match t {
                        Expr::BinaryExpr(BinaryExpr { left, op: Operator::Or, right }) => {
                            stack.push(right);
                            stack.push(left);
                        }
                        t => terms.push(self.pred(t)?),
                    }
                }
                let (mut col0, mut vs, mut uns) = (None, Vec::new(), false);
                for t in terms {
                    let (col, v, unsigned) = match t {
                        Pred::Int { col, op: Operator::Eq, v, unsigned } => (col, vec![v], unsigned),
                        Pred::IntIn { col, vs, unsigned } => (col, vs, unsigned),
                        _ => return None,
                    };
                    if col0.is_some_and(|c| c != col) {
                        return None;
                    }
                    (col0, uns) = (Some(col), unsigned);
                    vs.extend(v);
                }
                Some(Pred::IntIn { col: col0?, vs, unsigned: uns })
            }
            Expr::BinaryExpr(BinaryExpr { left, op, right }) => {
                let (col, op, lit) = match (left.as_ref(), right.as_ref()) {
                    (c @ (Expr::Column(_) | Expr::Cast(_)), Expr::Literal(v, _)) => (c, *op, v),
                    (Expr::Literal(v, _), c @ (Expr::Column(_) | Expr::Cast(_))) => (c, swap(*op)?, v),
                    _ => return None,
                };
                swap(op)?;
                let (fc, dt, kind) = self.col_of(col)?;
                match kind {
                    Kind::Int => {
                        let (op, v) = bound(op, lit, dt)?;
                        Some(Pred::Int { col: fc, op, v, unsigned: *dt == DataType::UInt64 })
                    }
                    Kind::Float => Some(Pred::Float { col: fc, op, v: float_of(lit, dt)? }),
                    Kind::Text | Kind::Wide | Kind::Nested => None,
                }
            }
            Expr::Between(b) if !b.negated => {
                let (fc, dt, kind) = self.col_of(&b.expr)?;
                let (Expr::Literal(lo, _), Expr::Literal(hi, _)) = (b.low.as_ref(), b.high.as_ref()) else { return None };
                (kind == Kind::Int).then_some(())?;
                let (lo, hi) = (bound(Operator::GtEq, lo, dt)?, bound(Operator::LtEq, hi, dt)?);
                let lo = if lo.0 == Operator::Gt { lo.1.checked_add(1)? } else { lo.1 };
                Some(Pred::IntRange { col: fc, lo, hi: hi.1, unsigned: *dt == DataType::UInt64 })
            }
            Expr::InList(l) if !l.negated => {
                let (fc, dt, kind) = self.col_of(&l.expr)?;
                (kind == Kind::Int).then_some(())?;
                let vs = l.list.iter().map(|x| if let Expr::Literal(v, _) = x { equal_of(v, dt) } else { None }).collect::<Option<Vec<i64>>>()?;
                Some(Pred::IntIn { col: fc, vs, unsigned: *dt == DataType::UInt64 })
            }
            _ => None,
        }
    }
}

fn ucmp(x: i64, y: i64, unsigned: bool) -> std::cmp::Ordering {
    if unsigned { (x as u64).cmp(&(y as u64)) } else { x.cmp(&y) }
}

/// True when every valid row of block `b` passes `p` (from its min and max).
fn all_match(f: &PartFile, b: usize, p: &Pred) -> bool {
    use Operator::*;
    let (col, unsigned) = match p {
        Pred::Int { col, unsigned, .. } | Pred::IntIn { col, unsigned, .. } | Pred::IntRange { col, unsigned, .. } => (*col, *unsigned),
        Pred::Float { .. } => return false,
    };
    let e = f.entry(b, col);
    if !e.has_stats() {
        return false;
    }
    let c = |x: i64, y: i64| ucmp(x, y, unsigned);
    match p {
        Pred::Int { op, v, .. } => match op {
            Eq => c(e.min, *v).is_eq() && c(e.max, *v).is_eq(),
            NotEq => c(*v, e.min).is_lt() || c(*v, e.max).is_gt(),
            Lt => c(e.max, *v).is_lt(),
            LtEq => c(e.max, *v).is_le(),
            Gt => c(e.min, *v).is_gt(),
            GtEq => c(e.min, *v).is_ge(),
            _ => false,
        },
        Pred::IntRange { lo, hi, .. } => c(*lo, e.min).is_le() && c(e.max, *hi).is_le(),
        Pred::IntIn { vs, .. } => c(e.min, e.max).is_eq() && vs.iter().any(|v| c(*v, e.min).is_eq()),
        Pred::Float { .. } => false,
    }
}

/// The rows of block `b` passing all of `preds` (exact ones), None when all rows do. `buf` is
/// scratch for decoded values.
pub(super) fn block_mask(f: &PartFile, b: usize, preds: &[Pred], buf: &mut Vec<i64>) -> Result<Option<BooleanBuffer>, String> {
    use Operator::*;
    let rows = f.block_rows[b] as usize;
    let mut acc: Option<BooleanBuffer> = None;
    let encoded = encoded_filters();
    // equality and IN first: they keep the fewest rows, and a block left empty stops early
    let mut order: Vec<&Pred> = preds.iter().collect();
    if encoded {
        order.sort_by_key(|p| match p {
            Pred::Int { op: Eq, .. } | Pred::IntIn { .. } => 0,
            Pred::IntRange { .. } => 1,
            _ => 2,
        });
    }
    for p in order {
        if encoded && acc.as_ref().is_some_and(|a| a.count_set_bits() == 0) {
            return Ok(acc);
        }
        let col = match p {
            Pred::Int { col, .. } | Pred::IntIn { col, .. } | Pred::IntRange { col, .. } => *col,
            Pred::Float { .. } => continue,
        };
        if f.entry(b, col).nulls == 0 && all_match(f, b, p) {
            continue;
        }
        // equality: a block whose lists of values lack every wanted one has no rows
        let wanted = match p {
            Pred::Int { op: Eq, v, .. } => Some(std::slice::from_ref(v)),
            Pred::IntIn { vs, .. } => Some(&vs[..]),
            _ => None,
        };
        if let Some(vs) = wanted
            && !f.int_holds(b, col, vs)?
        {
            return Ok(Some(BooleanBuffer::new_unset(rows)));
        }
        if encoded {
            // tested on the encoding: once per run or distinct value where it has them
            let m = match p {
                Pred::Int { op, v: x, unsigned, .. } => {
                    let (x, u) = (*x, *unsigned);
                    match (op, u) {
                        (Eq, _) => f.int_mask(b, col, |v| v == x)?,
                        (NotEq, _) => f.int_mask(b, col, |v| v != x)?,
                        (Lt, false) => f.int_mask(b, col, |v| v < x)?,
                        (LtEq, false) => f.int_mask(b, col, |v| v <= x)?,
                        (Gt, false) => f.int_mask(b, col, |v| v > x)?,
                        (GtEq, false) => f.int_mask(b, col, |v| v >= x)?,
                        (Lt, true) => f.int_mask(b, col, |v| (v as u64) < x as u64)?,
                        (LtEq, true) => f.int_mask(b, col, |v| (v as u64) <= x as u64)?,
                        (Gt, true) => f.int_mask(b, col, |v| (v as u64) > x as u64)?,
                        (GtEq, true) => f.int_mask(b, col, |v| (v as u64) >= x as u64)?,
                        _ => return Err(format!("SPB filter: operator {op}")),
                    }
                }
                Pred::IntRange { lo, hi, unsigned, .. } => {
                    let (lo, hi, u) = (*lo, *hi, *unsigned);
                    f.int_mask(b, col, |v| ucmp(v, lo, u).is_ge() && ucmp(v, hi, u).is_le())?
                }
                Pred::IntIn { vs, .. } => {
                    if vs.len() > 16 {
                        let mut s = vs.clone();
                        s.sort_unstable();
                        f.int_mask(b, col, |v| s.binary_search(&v).is_ok())?
                    } else {
                        f.int_mask(b, col, |v| vs.contains(&v))?
                    }
                }
                Pred::Float { .. } => unreachable!(),
            };
            acc = Some(match acc {
                Some(a) => &a & &m,
                None => m,
            });
            continue;
        }
        let nulls = f.ints(b, col, buf)?;
        let v = &buf[..rows];
        let m = match p {
            Pred::Int { op, v: x, unsigned, .. } => {
                let (x, u) = (*x, *unsigned);
                match (op, u) {
                    (Eq, _) => BooleanBuffer::collect_bool(rows, |i| v[i] == x),
                    (NotEq, _) => BooleanBuffer::collect_bool(rows, |i| v[i] != x),
                    (Lt, false) => BooleanBuffer::collect_bool(rows, |i| v[i] < x),
                    (LtEq, false) => BooleanBuffer::collect_bool(rows, |i| v[i] <= x),
                    (Gt, false) => BooleanBuffer::collect_bool(rows, |i| v[i] > x),
                    (GtEq, false) => BooleanBuffer::collect_bool(rows, |i| v[i] >= x),
                    (Lt, true) => BooleanBuffer::collect_bool(rows, |i| (v[i] as u64) < x as u64),
                    (LtEq, true) => BooleanBuffer::collect_bool(rows, |i| (v[i] as u64) <= x as u64),
                    (Gt, true) => BooleanBuffer::collect_bool(rows, |i| (v[i] as u64) > x as u64),
                    (GtEq, true) => BooleanBuffer::collect_bool(rows, |i| (v[i] as u64) >= x as u64),
                    _ => return Err(format!("SPB filter: operator {op}")),
                }
            }
            Pred::IntRange { lo, hi, unsigned, .. } => {
                let (lo, hi, u) = (*lo, *hi, *unsigned);
                BooleanBuffer::collect_bool(rows, |i| ucmp(v[i], lo, u).is_ge() && ucmp(v[i], hi, u).is_le())
            }
            Pred::IntIn { vs, .. } => BooleanBuffer::collect_bool(rows, |i| vs.contains(&v[i])),
            Pred::Float { .. } => unreachable!(),
        };
        // NULL compares to nothing
        let m = match nulls {
            Some(n) => &m & n.inner(),
            None => m,
        };
        acc = Some(match acc {
            Some(a) => &a & &m,
            None => m,
        });
    }
    Ok(acc)
}

/// Reading ahead over a run of units (part, block) in the order they are read: the next stretch
/// of contiguous blocks of one part, up to `window` bytes of the columns asked for, is asked for
/// before the one being read is done (two in flight), and a unit is read only once its stretch
/// is in (without read-ahead helpers, the kernel was only asked and nothing waits).
pub(super) struct Ahead {
    window: u64,
    /// units asked for so far: [0, upto)
    upto: usize,
    /// stretches asked for and not yet passed: first unit, end, ticket (waited on when reached)
    q: std::collections::VecDeque<(usize, usize, Option<super::file::reader::Ticket>)>,
}

impl Ahead {
    pub(super) fn new(window: u64) -> Ahead {
        Ahead { window, upto: 0, q: Default::default() }
    }

    /// Before reading unit `i` of `units` (`cols` of each): asks for what is next and waits
    /// until unit `i`'s stretch is read. `most`: blocks per stretch at most.
    pub(super) fn at(&mut self, i: usize, units: &[(usize, usize)], files: &[Arc<PartFile>], cols: &[usize], most: usize) {
        while self.q.front().is_some_and(|s| s.1 <= i) {
            self.q.pop_front();
        }
        if self.upto <= i {
            // skipped past what was asked for (a block skipped without reading): start here
            self.q.clear();
            self.upto = i;
        }
        while self.q.len() < 2 && self.upto < units.len() {
            let (f, b) = units[self.upto];
            let file = &files[f];
            let (mut end, mut bytes, mut j) = (b, 0u64, self.upto);
            while j < units.len() && units[j].0 == f && units[j].1 == end && (bytes < self.window && j - self.upto < most || j == self.upto) {
                bytes += cols.iter().map(|&c| file.col_bytes(end, c)).sum::<u64>();
                end += 1;
                j += 1;
            }
            let t = file.prefetch(b..end, cols);
            self.q.push_back((self.upto, j, Some(t)));
            self.upto = j;
        }
        if let Some(s) = self.q.front_mut()
            && s.0 <= i
            && let Some(t) = s.2.take()
        {
            t.wait();
        }
    }
}

/// SPEEDYDB_SPB_PROBE_BLOCKS: blocks a filtered scan reads in short stretches before choosing
/// which columns to read ahead (0: long stretches from the start, as before).
fn probe_blocks() -> usize {
    static N: std::sync::OnceLock<usize> = std::sync::OnceLock::new();
    *N.get_or_init(|| std::env::var("SPEEDYDB_SPB_PROBE_BLOCKS").ok().and_then(|v| v.parse().ok()).unwrap_or(4))
}

/// SPEEDYDB_SPB_STRIPE: blocks per run when dealing a scan's blocks to its partitions in turn
/// (0, the default: each partition gets one contiguous share).
fn stripe() -> usize {
    static N: std::sync::OnceLock<usize> = std::sync::OnceLock::new();
    *N.get_or_init(|| std::env::var("SPEEDYDB_SPB_STRIPE").ok().and_then(|v| v.parse().ok()).unwrap_or(0))
}

/// Bytes a scan partition asks for ahead (SPEEDYDB_SPB_PREFETCH_MB, 0: none ahead).
pub(super) fn prefetch_window() -> u64 {
    static N: std::sync::OnceLock<u64> = std::sync::OnceLock::new();
    *N.get_or_init(|| std::env::var("SPEEDYDB_SPB_PREFETCH_MB").ok().and_then(|v| v.parse().ok()).unwrap_or(64)) << 20
}

/// Filters tested on the encoding (`Block::mask_where`); SPEEDYDB_SPB_ENCODED_FILTER=off
/// decodes every value first, as before.
fn encoded_filters() -> bool {
    static ON: std::sync::OnceLock<bool> = std::sync::OnceLock::new();
    *ON.get_or_init(|| !matches!(std::env::var("SPEEDYDB_SPB_ENCODED_FILTER").as_deref(), Ok("off") | Ok("0")))
}

/// True when block `b` of `f` may hold rows passing `p`.
fn may_match(f: &PartFile, b: usize, p: &Pred) -> bool {
    use Operator::*;
    let cmp = |x: i64, y: i64, unsigned: bool| if unsigned { (x as u64).cmp(&(y as u64)) } else { x.cmp(&y) };
    match p {
        Pred::Int { col, op, v, unsigned } => {
            let e = f.entry(b, *col);
            // an integer block without statistics holds only NULLs: no comparison is true
            if !e.has_stats() {
                return false;
            }
            let (lo, hi) = (cmp(e.min, *v, *unsigned), cmp(e.max, *v, *unsigned));
            match op {
                Eq => lo.is_le() && hi.is_ge(),
                NotEq => !(lo.is_eq() && hi.is_eq()),
                Lt => lo.is_lt(),
                LtEq => lo.is_le(),
                Gt => hi.is_gt(),
                GtEq => hi.is_ge(),
                _ => true,
            }
        }
        Pred::IntRange { col, lo, hi, unsigned } => {
            let e = f.entry(b, *col);
            e.has_stats() && cmp(e.max, *lo, *unsigned).is_ge() && cmp(e.min, *hi, *unsigned).is_le()
        }
        Pred::IntIn { col, vs, unsigned } => {
            let e = f.entry(b, *col);
            e.has_stats() && vs.iter().any(|v| cmp(e.min, *v, *unsigned).is_le() && cmp(e.max, *v, *unsigned).is_ge())
        }
        Pred::Float { col, op, v } => {
            let e = f.entry(b, *col);
            // without statistics (NULLs only, or a NaN): may match
            if !e.has_stats() {
                return true;
            }
            let (lo, hi) = (f64::from_bits(e.min as u64), f64::from_bits(e.max as u64));
            match op {
                Eq => lo <= *v && *v <= hi,
                NotEq => !(lo == *v && hi == *v),
                Lt => lo < *v,
                LtEq => lo <= *v,
                Gt => hi > *v,
                GtEq => hi >= *v,
                _ => true,
            }
        }
    }
}

// ---- statistics ------------------------------------------------------------------------

/// An integer-like value of type `dt` as a scalar.
pub(super) fn scalar_of(x: i64, dt: &DataType) -> Option<ScalarValue> {
    use ScalarValue as S;
    Some(match dt {
        DataType::Boolean => S::Boolean(Some(x != 0)),
        DataType::Int8 => S::Int8(Some(x as i8)),
        DataType::Int16 => S::Int16(Some(x as i16)),
        DataType::Int32 => S::Int32(Some(x as i32)),
        DataType::Int64 => S::Int64(Some(x)),
        DataType::UInt8 => S::UInt8(Some(x as u8)),
        DataType::UInt16 => S::UInt16(Some(x as u16)),
        DataType::UInt32 => S::UInt32(Some(x as u32)),
        DataType::UInt64 => S::UInt64(Some(x as u64)),
        DataType::Date32 => S::Date32(Some(x as i32)),
        DataType::Date64 => S::Date64(Some(x)),
        DataType::Timestamp(TimeUnit::Second, tz) => S::TimestampSecond(Some(x), tz.clone()),
        DataType::Timestamp(TimeUnit::Millisecond, tz) => S::TimestampMillisecond(Some(x), tz.clone()),
        DataType::Timestamp(TimeUnit::Microsecond, tz) => S::TimestampMicrosecond(Some(x), tz.clone()),
        DataType::Timestamp(TimeUnit::Nanosecond, tz) => S::TimestampNanosecond(Some(x), tz.clone()),
        DataType::Decimal32(p, s) => S::Decimal32(Some(x as i32), *p, *s),
        DataType::Decimal64(p, s) => S::Decimal64(Some(x), *p, *s),
        DataType::Decimal128(p, s) => S::Decimal128(Some(x as i128), *p, *s),
        DataType::Decimal256(p, s) => S::Decimal256(Some(i256::from_i128(x as i128)), *p, *s),
        _ => return None,
    })
}

/// Exact statistics of the units (file, block) for the table columns `proj`.
fn stats_of(t: &SpbTable, units: &[(usize, usize)], proj: &[usize]) -> Statistics {
    let rows: u64 = units.iter().map(|&(f, b)| t.files[f].block_rows[b] as u64).sum();
    let mut s = Statistics::new_unknown(&t.schema.project(proj).unwrap()).with_num_rows(Precision::Exact(rows as usize));
    for (k, &c) in proj.iter().enumerate() {
        // lengths: the text's NULLs, no bounds
        let (fc, len) = (t.cols[c] & !LEN, t.cols[c] & LEN != 0);
        let dt = t.schema.field(c).data_type();
        if t.cols[c] == PLACE {
            s.column_statistics[k].null_count = Precision::Exact(0);
            continue;
        }
        let nulls: u64 = units.iter().map(|&(f, b)| t.files[f].entry(b, fc).nulls as u64).sum();
        let mut cs = ColumnStatistics::new_unknown();
        cs.null_count = Precision::Exact(nulls as usize);
        let kind = t.files.first().map(|f| f.kinds[fc]).filter(|_| !len);
        let entries = || units.iter().map(|&(f, b)| *t.files[f].entry(b, fc));
        match kind {
            Some(Kind::Int) if dt != &DataType::Boolean => {
                let unsigned = *dt == DataType::UInt64;
                let es: Vec<_> = entries().filter(|e| e.has_stats()).collect();
                let key = |x: i64| if unsigned { x ^ i64::MIN } else { x };
                if let (Some(lo), Some(hi)) = (es.iter().map(|e| e.min).min_by_key(|&x| key(x)), es.iter().map(|e| e.max).max_by_key(|&x| key(x))) {
                    if let (Some(lo), Some(hi)) = (scalar_of(lo, dt), scalar_of(hi, dt)) {
                        cs.min_value = Precision::Exact(lo);
                        cs.max_value = Precision::Exact(hi);
                    }
                }
            }
            Some(Kind::Float) => {
                let es: Vec<_> = entries().collect();
                // bounds only when every block has them or holds only NULLs (a NaN voids them)
                let all_null = |&(f, b): &(usize, usize)| t.files[f].entry(b, fc).nulls == t.files[f].block_rows[b];
                if units.iter().all(|u| t.files[u.0].entry(u.1, fc).has_stats() || all_null(u)) && es.iter().any(|e| e.has_stats()) {
                    let lo = es.iter().filter(|e| e.has_stats()).map(|e| f64::from_bits(e.min as u64)).fold(f64::INFINITY, f64::min);
                    let hi = es.iter().filter(|e| e.has_stats()).map(|e| f64::from_bits(e.max as u64)).fold(f64::NEG_INFINITY, f64::max);
                    let (lo, hi) = if *dt == DataType::Float32 { (ScalarValue::Float32(Some(lo as f32)), ScalarValue::Float32(Some(hi as f32))) } else { (ScalarValue::Float64(Some(lo)), ScalarValue::Float64(Some(hi))) };
                    cs.min_value = Precision::Exact(lo);
                    cs.max_value = Precision::Exact(hi);
                }
            }
            _ => {}
        }
        s.column_statistics[k] = cs;
    }
    s
}

// ---- the table -------------------------------------------------------------------------

#[async_trait]
impl TableProvider for SpbTable {
    fn schema(&self) -> SchemaRef {
        self.schema.clone()
    }
    fn table_type(&self) -> TableType {
        TableType::Base
    }
    fn supports_filters_pushdown(&self, filters: &[&Expr]) -> DFResult<Vec<TableProviderFilterPushDown>> {
        Ok(filters.iter().map(|f| if self.exact(f).is_some() || self.compile(&[(*f).clone()]).is_some() { TableProviderFilterPushDown::Exact } else { TableProviderFilterPushDown::Inexact }).collect())
    }
    async fn scan(&self, state: &dyn Session, projection: Option<&[usize]>, filters: &[Expr], limit: Option<usize>) -> DFResult<Arc<dyn ExecutionPlan>> {
        Ok(Arc::new(self.plan(state.config().target_partitions(), projection, filters, limit)?))
    }
}

impl SpbTable {
    /// The scan, its blocks dealt to at most `partitions` partitions (1: every block in file
    /// order, one stream).
    pub(super) fn plan(&self, partitions: usize, projection: Option<&[usize]>, filters: &[Expr], limit: Option<usize>) -> DFResult<SpbScanExec> {
        let proj: Vec<usize> = projection.map_or_else(|| (0..self.schema.fields().len()).collect(), |p| p.to_vec());
        let preds: Vec<Pred> = filters.iter().filter_map(|f| self.pred(f)).collect();
        let mut units = Vec::new();
        for (fi, f) in self.files.iter().enumerate() {
            for b in 0..f.blocks() {
                if self.keep.get(fi).and_then(|k| k.as_ref()).is_none_or(|k| k.get(b).copied().unwrap_or(true)) && self.picked.as_ref().is_none_or(|p| p.contains_key(&(fi, b))) && preds.iter().all(|p| may_match(f, b, p)) {
                    units.push((fi, b));
                }
            }
        }
        let n = partitions.clamp(1, units.len().max(1));
        let exact: Vec<Pred> = filters.iter().filter_map(|f| self.exact(f)).collect();
        // the others run in the scan too (they were accepted as exact when they compile)
        let others: Vec<Expr> = filters.iter().filter(|f| self.exact(f).is_none()).cloned().collect();
        let rest = if others.is_empty() {
            None
        } else {
            Some(Arc::new(self.compile(&others).ok_or_else(|| DataFusionError::Internal(format!("SPB scan: filter does not compile: {others:?}")))?))
        };
        let mut scan = SpbScanExec::new(self.clone(), units, proj, exact, limit, n);
        scan.pick = self.picked.clone();
        if rest.is_some() || scan.pick.is_some() {
            scan.stats = Arc::new(scan.stats.as_ref().clone().to_inexact());
        }
        scan.rest = rest;
        Ok(scan)
    }
}

/// An SPB table whose files are each sorted by `order` (merge inputs written by a live table):
/// one stream per file, in file then block order, declared sorted when the projection keeps
/// the order's columns.
#[derive(Debug)]
pub struct SpbSorted {
    pub table: SpbTable,
    pub order: Vec<datafusion::logical_expr::SortExpr>,
}

#[async_trait]
impl TableProvider for SpbSorted {
    fn schema(&self) -> SchemaRef {
        self.table.schema.clone()
    }
    fn table_type(&self) -> TableType {
        TableType::Base
    }
    fn supports_filters_pushdown(&self, filters: &[&Expr]) -> DFResult<Vec<TableProviderFilterPushDown>> {
        self.table.supports_filters_pushdown(filters)
    }
    async fn scan(&self, state: &dyn Session, projection: Option<&[usize]>, filters: &[Expr], limit: Option<usize>) -> DFResult<Arc<dyn ExecutionPlan>> {
        let mut scans: Vec<Arc<dyn ExecutionPlan>> = Vec::new();
        for f in self.table.files.iter() {
            let one = SpbTable { schema: self.table.schema.clone(), cols: self.table.cols.clone(), files: Arc::new(vec![f.clone()]), keep: Default::default(), picked: None };
            let s = one.plan(1, projection, filters, limit)?;
            let df_schema = datafusion::common::DFSchema::try_from(s.schema.as_ref().clone())?;
            let props = datafusion::execution::context::ExecutionProps::new();
            let ordering = datafusion::physical_expr::create_physical_sort_exprs(&self.order, &df_schema, &props, &datafusion::logical_expr::physical_planning_context::PhysicalPlanningContext::default()).ok().and_then(datafusion::physical_expr::LexOrdering::new);
            scans.push(Arc::new(match ordering {
                Some(o) => s.with_ordering(o),
                None => s,
            }));
        }
        match scans.len() {
            0 => Ok(Arc::new(self.table.plan(1, projection, filters, limit)?)),
            1 => Ok(scans.pop().unwrap()),
            _ => datafusion::physical_plan::union::UnionExec::try_new(scans),
        }
    }
}

/// A filter evaluated in the scan: its conjuncts, each over its own columns, in order.
#[derive(Debug)]
pub(super) struct Rest {
    parts: Vec<Conj>,
}

#[derive(Debug)]
struct Conj {
    expr: Arc<dyn PhysicalExpr>,
    /// a test searched on the compressed text (`text_test`), and NOT
    like: Option<(super::text::Test, bool)>,
    /// `col = ''` (false) or `col <> ''` (true): answered from the stored lengths
    empty: Option<bool>,
    /// its columns, as table columns
    cols: Vec<usize>,
    /// for each of them, the struct fields it looks at (`used_fields`)
    fields: Vec<Option<Vec<bool>>>,
    schema: SchemaRef,
}

/// For each column of `schema`: when it is a struct and `exprs` look only at some of its fields
/// (`col['field']`), which ones. The scan then decodes only those.
fn used_fields<'a>(exprs: impl IntoIterator<Item = &'a Arc<dyn PhysicalExpr>>, schema: &Schema) -> Vec<Option<Vec<bool>>> {
    use datafusion::physical_expr::ScalarFunctionExpr;
    use datafusion::physical_expr::expressions::{Column, Literal};
    fn walk(e: &Arc<dyn PhysicalExpr>, schema: &Schema, used: &mut [Option<Vec<bool>>]) {
        if let Some(f) = e.downcast_ref::<ScalarFunctionExpr>()
            && f.fun().name() == "get_field"
            && let [c, name, ..] = f.args()
            && let (Some(c), Some(name)) = (c.downcast_ref::<Column>(), name.downcast_ref::<Literal>())
            && let Some(DataType::Struct(fs)) = schema.fields().get(c.index()).map(|f| f.data_type())
            && let Some(Some(name)) = name.value().try_as_str()
            && let Some((k, _)) = fs.find(name)
        {
            if let Some(Some(u)) = used.get_mut(c.index()) {
                u[k] = true;
            }
            return;
        }
        if let Some(c) = e.downcast_ref::<Column>() {
            // the whole column
            if let Some(u) = used.get_mut(c.index()) {
                *u = None;
            }
        }
        e.children().into_iter().for_each(|c| walk(c, schema, used));
    }
    let mut used: Vec<Option<Vec<bool>>> = schema.fields().iter().map(|f| if let DataType::Struct(fs) = f.data_type() { Some(vec![false; fs.len()]) } else { None }).collect();
    exprs.into_iter().for_each(|e| walk(e, schema, &mut used));
    used.into_iter().map(|u| u.filter(|u| u.contains(&false))).collect()
}

impl std::fmt::Display for Rest {
    fn fmt(&self, f: &mut std::fmt::Formatter) -> std::fmt::Result {
        write!(f, "{}", self.parts.iter().map(|c| c.expr.to_string()).collect::<Vec<_>>().join(" AND "))
    }
}

impl SpbTable {
    /// `filters` as physical expressions, one per conjunct over the columns it reads, when
    /// every one is deterministic and refers only to this table's columns. Conjuncts over
    /// fewer columns come first (they decode least and may rule a block out early).
    fn compile(&self, filters: &[Expr]) -> Option<Rest> {
        let mut parts: Vec<Conj> = filters.iter().flat_map(|f| datafusion::logical_expr::utils::split_conjunction(f)).map(|e| self.compile_one(e)).collect::<Option<_>>()?;
        parts.sort_by_key(|c| c.cols.len());
        (!parts.is_empty()).then_some(Rest { parts })
    }

    fn compile_one(&self, e: &Expr) -> Option<Conj> {
        use datafusion::common::tree_node::{Transformed, TreeNode};
        let e = e.clone();
        if e.is_volatile() {
            return None;
        }
        let mut ok = true;
        let _ = e.apply(|x| {
            if matches!(x, Expr::ScalarSubquery(_) | Expr::Exists(_) | Expr::InSubquery(_) | Expr::OuterReferenceColumn(..) | Expr::Placeholder(_) | Expr::AggregateFunction(_) | Expr::WindowFunction(_)) {
                ok = false;
                return Ok(TreeNodeRecursion::Stop);
            }
            Ok(TreeNodeRecursion::Continue)
        });
        if !ok {
            return None;
        }
        let mut cols: Vec<usize> = e.column_refs().iter().map(|c| self.schema.index_of(&c.name).ok()).collect::<Option<_>>()?;
        cols.sort_unstable();
        cols.dedup();
        let schema = Arc::new(self.schema.project(&cols).ok()?);
        let unq = e.transform(|x| Ok(match x {
            Expr::Column(c) => Transformed::yes(Expr::Column(datafusion::common::Column::new_unqualified(c.name))),
            x => Transformed::no(x),
        })).ok()?.data;
        let df = datafusion::common::DFSchema::try_from(schema.as_ref().clone()).ok()?;
        let expr = datafusion::physical_expr::create_physical_expr(&unq, &df, &datafusion::execution::context::ExecutionProps::new(), &datafusion::logical_expr::physical_planning_context::PhysicalPlanningContext::default()).ok()?;
        let like = match like_pattern(&expr) {
            Some((l, neg)) => Some((super::text::Test::Like(l), neg)),
            None if cols.len() == 1 && more_likes() && crate::sql::joins2('c') => text_test(&expr, &mut 0).map(|t| (t, false)),
            None => None,
        };
        let empty = empty_test(&expr);
        (expr.data_type(&schema).ok()? == DataType::Boolean).then(|| Conj { fields: used_fields([&expr], &schema), expr, like, empty, cols, schema })
    }
}

/// Beyond `LIKE '%text%'`: starts, ends, several texts and `=` on the compressed text
/// (SPEEDYDB_LIKE_CODES=off: such filters decompress, for comparisons).
fn more_likes() -> bool {
    static ON: std::sync::OnceLock<bool> = std::sync::OnceLock::new();
    *ON.get_or_init(|| crate::sql::switched_on("SPEEDYDB_LIKE_CODES"))
}

/// `col [NOT] LIKE 'a%b%c'` (case-sensitive, `%` the only wildcard), `col = 'text'` or
/// `col <> 'text'`.
fn like_pattern(e: &Arc<dyn PhysicalExpr>) -> Option<(super::text::Like, bool)> {
    use datafusion::physical_expr::expressions::{BinaryExpr, Column, LikeExpr, Literal};
    use super::text::Like;
    if let Some(b) = e.downcast_ref::<BinaryExpr>() {
        let neg = match b.op() {
            Operator::Eq => false,
            Operator::NotEq => true,
            _ => return None,
        };
        let (c, l) = if b.left().downcast_ref::<Column>().is_some() { (b.left(), b.right()) } else { (b.right(), b.left()) };
        c.downcast_ref::<Column>()?;
        return match l.downcast_ref::<Literal>()?.value() {
            ScalarValue::Utf8(Some(s)) | ScalarValue::Utf8View(Some(s)) | ScalarValue::LargeUtf8(Some(s)) if more_likes() => Some((Like::equal(s)?, neg)),
            _ => None,
        };
    }
    let l = e.downcast_ref::<LikeExpr>()?;
    if l.case_insensitive() || l.expr().downcast_ref::<Column>().is_none() {
        return None;
    }
    let s = match l.pattern().downcast_ref::<Literal>()?.value() {
        ScalarValue::Utf8(Some(s)) | ScalarValue::Utf8View(Some(s)) | ScalarValue::LargeUtf8(Some(s)) => s.clone(),
        _ => return None,
    };
    let p = Like::new(&s)?;
    (p.only_contains().is_some() || more_likes()).then(|| (p, l.negated()))
}

/// Most `LIKE`s and `=`s in one such test: each is a pass over the block's values.
const MOST_TESTS: usize = 16;

/// `IN`, `AND`, `OR` and `NOT` of what `like_pattern` takes, all on one column (the caller's to check).
fn text_test(e: &Arc<dyn PhysicalExpr>, n: &mut usize) -> Option<super::text::Test> {
    use super::text::{Like, Test};
    use datafusion::physical_expr::expressions::{BinaryExpr, Column, InListExpr, Literal, NotExpr};
    if let Some((l, neg)) = like_pattern(e) {
        *n += 1;
        let t = Test::Like(l);
        return (*n <= MOST_TESTS).then(|| if neg { Test::Not(Box::new(t)) } else { t });
    }
    if let Some(x) = e.downcast_ref::<NotExpr>() {
        return Some(Test::Not(Box::new(text_test(x.arg(), n)?)));
    }
    if let Some(l) = e.downcast_ref::<InListExpr>() {
        l.expr().downcast_ref::<Column>()?;
        *n += l.list().len();
        if *n > MOST_TESTS || l.list().is_empty() {
            return None;
        }
        // (a NULL in the list is no text: None)
        let any = l
            .list()
            .iter()
            .map(|v| match v.downcast_ref::<Literal>()?.value() {
                ScalarValue::Utf8(Some(s)) | ScalarValue::Utf8View(Some(s)) | ScalarValue::LargeUtf8(Some(s)) => Some(Test::Like(Like::equal(s)?)),
                _ => None,
            })
            .collect::<Option<Vec<_>>>()?;
        return Some(if l.negated() { Test::Not(Box::new(Test::Any(any))) } else { Test::Any(any) });
    }
    let b = e.downcast_ref::<BinaryExpr>()?;
    let and = match b.op() {
        Operator::And => true,
        Operator::Or => false,
        _ => return None,
    };
    let two = vec![text_test(b.left(), n)?, text_test(b.right(), n)?];
    Some(if and { Test::All(two) } else { Test::Any(two) })
}

/// `col = ''` (Some(false)) or `col <> ''` (Some(true)), either way round.
fn empty_test(e: &Arc<dyn PhysicalExpr>) -> Option<bool> {
    use datafusion::physical_expr::expressions::{BinaryExpr, Column, Literal};
    let b = e.downcast_ref::<BinaryExpr>()?;
    let neg = match b.op() {
        Operator::Eq => false,
        Operator::NotEq => true,
        _ => return None,
    };
    let is_empty = |x: &Arc<dyn PhysicalExpr>| x.downcast_ref::<Literal>().is_some_and(|l| matches!(l.value(), ScalarValue::Utf8(Some(s)) | ScalarValue::Utf8View(Some(s)) | ScalarValue::LargeUtf8(Some(s)) if s.is_empty()));
    let is_col = |x: &Arc<dyn PhysicalExpr>| x.downcast_ref::<Column>().is_some();
    ((is_col(b.left()) && is_empty(b.right())) || (is_empty(b.left()) && is_col(b.right()))).then_some(neg)
}

/// Which goes first in a scan, the number tests from above or its own text tests: both are tried
/// on the first blocks and one in 16 later ones, and the one that takes less time per block is used.
/// (Which is better depends on how costly each is here and how few rows it leaves.)
#[derive(Debug, Default)]
struct Turns {
    asked: std::sync::atomic::AtomicU64,
    /// (nanoseconds, blocks) with the numbers first, and with the texts first
    took: [(std::sync::atomic::AtomicU64, std::sync::atomic::AtomicU64); 2],
}

impl Turns {
    fn numbers_first(&self) -> bool {
        use std::sync::atomic::Ordering::Relaxed;
        let t = self.asked.fetch_add(1, Relaxed);
        if t < 8 {
            return t % 2 == 0;
        }
        let [a, b] = [0, 1].map(|i| (self.took[i].0.load(Relaxed) as f64, self.took[i].1.load(Relaxed) as f64));
        let numbers = a.1 == 0.0 || b.1 == 0.0 || a.0 / a.1 <= b.0 / b.1;
        numbers != (t % 16 == 15)
    }

    fn add(&self, numbers: bool, t: std::time::Duration) {
        use std::sync::atomic::Ordering::Relaxed;
        let x = &self.took[!numbers as usize];
        x.0.fetch_add(t.as_nanos() as u64, Relaxed);
        x.1.fetch_add(1, Relaxed);
    }
}

/// Reads blocks of SPB files: partition `i` reads its share of the kept blocks, in order.
#[derive(Debug)]
pub struct SpbScanExec {
    pub(super) table: SpbTable,
    pub(super) parts: Vec<Vec<(usize, usize)>>,
    pub(super) proj: Vec<usize>,
    /// filters applied exactly, on file columns
    pub(super) preds: Arc<Vec<Pred>>,
    /// any other filter, run in the scan before the remaining columns are decoded
    pub(super) rest: Option<Arc<Rest>>,
    /// filters from above (over the output columns), to skip blocks by their statistics
    dynamic: Vec<Arc<dyn PhysicalExpr>>,
    schema: SchemaRef,
    pub(super) limit: Option<usize>,
    stats: Arc<Statistics>,
    cache: Arc<PlanProperties>,
    /// blocks read and blocks skipped, per partition (EXPLAIN ANALYZE)
    metrics: datafusion::physical_plan::metrics::ExecutionPlanMetricsSet,
    /// blocks dealt best first for a top-k on this output column (descending: largest first)
    order: Option<(usize, bool)>,
    /// that top-k's k, when every row the scan returns reaches it (no filter in between): a
    /// block then passes on only its rows at or better than its k-th best (`cut_rows`)
    cut: Option<usize>,
    /// blocks handed out per run: a partition done with its share helps the others
    shares: Arc<super::share::Shares>,
    /// for each output column, the struct fields looked at above (`used_fields`; empty: not known)
    fields: Arc<Vec<Option<Vec<bool>>>>,
    /// a sample (`sample`) or chosen rows (`with_rows_at`): the rows read of each block
    pick: Option<Picked>,
    /// keys other tables of a join have left (`sql::transfer`), waited for before the first block
    uses: Arc<Vec<crate::sql::transfer::Use>>,
    /// the filters they became
    /// their filters, once the keys are there (None: a table has no keys left, no row is wanted)
    used: Arc<tokio::sync::OnceCell<Option<Vec<Arc<dyn PhysicalExpr>>>>>,
    /// this table's keys were read for other tables: that read is waited for, and its marks used
    after: Option<(Arc<crate::sql::transfer::Transfer>, Marks)>,
    /// this is such a read
    marks: Option<Marks>,
    turns: Arc<Turns>,
}

impl SpbScanExec {
    /// Whether it reads every row its filters keep (no limit, no sample).
    pub fn whole(&self) -> bool {
        self.limit.is_none() && self.pick.is_none() && self.cut.is_none()
    }

    pub fn filtered(&self) -> bool {
        !self.preds.is_empty() || self.rest.is_some()
    }

    /// Rows in its blocks, before its filters.
    pub fn rows(&self) -> usize {
        self.parts.iter().flatten().map(|&(f, b)| self.table.files[f].block_rows[b]).map(|n| n as usize).sum()
    }

    /// The same scan, its rows cut down by other tables' keys, reading after and leaving marks.
    pub fn with_uses(&self, uses: &[crate::sql::transfer::Use], after: Option<(Arc<crate::sql::transfer::Transfer>, Marks)>, marks: Option<Marks>) -> SpbScanExec {
        SpbScanExec { uses: Arc::new(self.uses.iter().chain(uses).cloned().collect()), used: Default::default(), after, marks, ..self.clone_node() }
    }

    /// A scan of output columns `keys` (first; any others `uses` test come after them) with this
    /// scan's filters and `uses`.
    pub fn keys_only(&self, keys: &[usize], uses: &[crate::sql::transfer::Use]) -> SpbScanExec {
        let mut cols = keys.to_vec();
        for &c in uses.iter().flat_map(|u| &u.cols) {
            if !cols.contains(&c) {
                cols.push(c);
            }
        }
        let units = self.parts.iter().flatten().copied().collect();
        let n = self.parts.len().max(1);
        let s = SpbScanExec::new(self.table.clone(), units, cols.iter().map(|&c| self.proj[c]).collect(), self.preds.to_vec(), None, n);
        let uses = uses.iter().map(|u| crate::sql::transfer::Use { from: u.from.clone(), cols: u.cols.iter().map(|c| cols.iter().position(|x| x == c).unwrap()).collect() }).collect();
        SpbScanExec { rest: self.rest.clone(), uses: Arc::new(uses), ..s }
    }

    fn new(table: SpbTable, units: Vec<(usize, usize)>, proj: Vec<usize>, preds: Vec<Pred>, limit: Option<usize>, n: usize) -> SpbScanExec {
        let schema = Arc::new(table.schema.project(&proj).unwrap());
        let mut stats = stats_of(&table, &units, &proj);
        if !preds.is_empty() {
            stats = stats.to_inexact();
        }
        if let Some(l) = limit {
            stats.num_rows = stats.num_rows.min(&Precision::Exact(l)).to_inexact();
            stats.column_statistics.iter_mut().for_each(|c| *c = c.clone().to_inexact());
        }
        // contiguous shares of about equal rows; or, with SPEEDYDB_SPB_STRIPE=K, runs of K
        // blocks dealt in turn, so all partitions read near one another (one area of the disk)
        let total: u64 = units.iter().map(|&(f, b)| table.files[f].block_rows[b] as u64).sum();
        let per = total.div_ceil(n as u64).max(1);
        let mut parts: Vec<Vec<(usize, usize)>> = vec![Vec::new()];
        let stripe = stripe();
        if stripe > 0 && n > 1 {
            parts = vec![Vec::new(); n.min(units.len().div_ceil(stripe)).max(1)];
            let k = parts.len();
            for (i, u) in units.into_iter().enumerate() {
                parts[(i / stripe) % k].push(u);
            }
        } else {
            let mut acc = 0u64;
            for u in units {
                if acc >= per && parts.len() < n {
                    parts.push(Vec::new());
                    acc = 0;
                }
                acc += table.files[u.0].block_rows[u.1] as u64;
                parts.last_mut().unwrap().push(u);
            }
        }
        let cache = Arc::new(PlanProperties::new(EquivalenceProperties::new(schema.clone()), Partitioning::UnknownPartitioning(parts.len()), EmissionType::Incremental, Boundedness::Bounded));
        SpbScanExec { table, parts, proj, preds: Arc::new(preds), rest: None, dynamic: Vec::new(), schema, limit, stats: Arc::new(stats), cache, metrics: Default::default(), order: None, cut: None, shares: Default::default(), fields: Default::default(), pick: None, uses: Default::default(), used: Default::default(), after: None, marks: None, turns: Default::default() }
    }

    /// The same scan with its blocks dealt best first for a top-k on output column `col`
    /// (`desc`: largest values first): blocks sorted by their minimum (maximum when
    /// descending), then dealt round-robin to the partitions, so every partition starts with
    /// blocks among the best of the table. The top-k's threshold, handed down as a dynamic
    /// filter, then tightens within a few blocks and the rest are skipped by their statistics
    /// before any column is decoded (DuckDB skips row groups by zone maps the same way).
    /// Blocks without statistics come last. None: not an integer-like or float column.
    pub fn ordered(&self, col: usize, desc: bool, cut: Option<usize>) -> Option<SpbScanExec> {
        // a scan declared sorted keeps its blocks in file order
        if self.cache.output_ordering().is_some() {
            return None;
        }
        let c = *self.proj.get(col)?;
        let fc = self.table.cols[c];
        if fc & LEN != 0 {
            return None;
        }
        let dt = self.table.schema.field(c).data_type().clone();
        let kind = self.table.files.first()?.kinds[fc];
        if !matches!(kind, Kind::Int | Kind::Float) || dt == DataType::Boolean {
            return None;
        }
        let unsigned = dt == DataType::UInt64;
        // a key that sorts exactly as the values do, best first; None without statistics
        // (integers as i128: through f64, values past 2^53 could swap places)
        #[derive(Clone, Copy)]
        enum OrdKey {
            Int(i128),
            Float(f64),
        }
        let key = |&(f, b): &(usize, usize)| -> Option<OrdKey> {
            let e = self.table.files[f].entry(b, fc);
            if !e.has_stats() {
                return None;
            }
            let v = if desc { e.max } else { e.min };
            match kind {
                Kind::Float => {
                    let x = f64::from_bits(v as u64);
                    (!x.is_nan()).then_some(OrdKey::Float(if desc { -x } else { x }))
                }
                _ => {
                    let x = if unsigned { v as u64 as i128 } else { v as i128 };
                    Some(OrdKey::Int(if desc { -x } else { x }))
                }
            }
        };
        let mut units: Vec<((usize, usize), Option<OrdKey>)> = self.parts.iter().flatten().map(|u| (*u, key(u))).collect();
        units.sort_by(|a, b| match (a.1, b.1) {
            (Some(OrdKey::Int(x)), Some(OrdKey::Int(y))) => x.cmp(&y),
            (Some(OrdKey::Float(x)), Some(OrdKey::Float(y))) => x.total_cmp(&y),
            (Some(_), None) => std::cmp::Ordering::Less,
            (None, Some(_)) => std::cmp::Ordering::Greater,
            _ => std::cmp::Ordering::Equal,
        });
        let n = self.parts.len().max(1);
        let mut parts = vec![Vec::new(); n];
        for (i, (u, _)) in units.into_iter().enumerate() {
            parts[i % n].push(u);
        }
        // the cut needs an integer-like key (compared as i64; UInt64 could overflow)
        let cut = cut.filter(|&k| k > 0 && kind == Kind::Int && !unsigned && topk_cut_enabled());
        Some(SpbScanExec { parts, metrics: Default::default(), order: Some((col, desc)), cut, ..self.clone_node() })
    }

    /// The same scan (one partition) declared sorted by `o`.
    fn with_ordering(self, o: datafusion::physical_expr::LexOrdering) -> SpbScanExec {
        debug_assert!(self.parts.len() <= 1);
        let cache = Arc::new(PlanProperties::new(EquivalenceProperties::new_with_orderings(self.schema.clone(), [o]), Partitioning::UnknownPartitioning(self.parts.len()), EmissionType::Incremental, Boundedness::Bounded));
        SpbScanExec { cache, ..self }
    }

    fn clone_node(&self) -> SpbScanExec {
        SpbScanExec {
            table: self.table.clone(),
            parts: self.parts.clone(),
            proj: self.proj.clone(),
            preds: self.preds.clone(),
            rest: self.rest.clone(),
            dynamic: self.dynamic.clone(),
            schema: self.schema.clone(),
            limit: self.limit,
            stats: self.stats.clone(),
            cache: self.cache.clone(),
            metrics: Default::default(),
            order: self.order,
            cut: self.cut,
            shares: Default::default(),
            fields: self.fields.clone(),
            pick: self.pick.clone(),
            uses: self.uses.clone(),
            used: self.used.clone(),
            after: self.after.clone(),
            marks: self.marks.clone(),
            turns: self.turns.clone(),
        }
    }

    /// This scan over about `pieces` runs of `rows` neighbouring rows, spread evenly over its
    /// blocks (one partition per file), and the rows those hold before its filters. None: the
    /// scan stops at a limit.
    pub fn sample(&self, pieces: usize, rows: usize) -> Option<(SpbScanExec, usize)> {
        if self.limit.is_some() || pieces == 0 {
            return None;
        }
        let units: Vec<((usize, usize), usize)> = self.parts.iter().flatten().map(|&(f, b)| ((f, b), self.table.files[f].block_rows[b] as usize)).collect();
        let total: usize = units.iter().map(|u| u.1).sum();
        let mut pick = std::collections::HashMap::new();
        let mut parts: Vec<Vec<(usize, usize)>> = Vec::new();
        let (mut start, mut read) = (0usize, 0usize);
        for (u, n) in units {
            // piece i sits at the middle of the i-th equal share of the rows
            let runs: Vec<(usize, usize)> = (0..pieces)
                .map(|i| (total as u128 * (2 * i as u128 + 1) / (2 * pieces as u128)) as usize)
                .filter(|at| (start..start + n).contains(at))
                .map(|at| {
                    let a = (at - start).min(n.saturating_sub(rows));
                    (a, (a + rows).min(n))
                })
                .collect();
            start += n;
            if runs.is_empty() {
                continue;
            }
            let m = BooleanBuffer::collect_bool(n, |i| runs.iter().any(|r| (r.0..r.1).contains(&i)));
            read += m.count_set_bits();
            pick.insert(u, m);
            match parts.last_mut() {
                Some(p) if p[0].0 == u.0 => p.push(u),
                _ => parts.push(vec![u]),
            }
        }
        if parts.is_empty() {
            return None;
        }
        let cache = Arc::new(PlanProperties::new(EquivalenceProperties::new(self.schema.clone()), Partitioning::UnknownPartitioning(parts.len()), EmissionType::Incremental, Boundedness::Bounded));
        Some((SpbScanExec { parts, cache, stats: Arc::new(Statistics::new_unknown(&self.schema)), pick: Some(Arc::new(pick)), order: None, cut: None, ..self.clone_node() }, read))
    }

    pub fn blocks(&self) -> usize {
        self.parts.iter().map(|p| p.len()).sum()
    }

    pub fn schema_ref(&self) -> &SchemaRef {
        &self.schema
    }
}

/// Column `c` (of `SpbTable::cols`) of block `b`: its values, or with `LEN` its text's lengths.
/// (`file`: the file's number, for places)
fn read_col(f: &PartFile, file: usize, b: usize, c: usize) -> Result<datafusion::arrow::array::ArrayRef, String> {
    if c == PLACE {
        let from = ((file as i64) << PLACE_BITS) + f.block_rows[..b].iter().map(|&n| n as i64).sum::<i64>();
        return Ok(Arc::new(datafusion::arrow::array::Int64Array::from_iter_values(from..from + f.block_rows[b] as i64)));
    }
    if c & LEN != 0 { f.lengths(b, c & !LEN) } else { f.read(b, c) }
}

/// `read_col` (or its rows `sel`); of a struct only the fields marked, if any are.
fn read_part(f: &PartFile, file: usize, b: usize, c: usize, sel: Option<&[usize]>, fields: Option<&Vec<bool>>) -> Result<datafusion::arrow::array::ArrayRef, String> {
    match (fields, sel) {
        (Some(u), _) => f.read_fields(b, c, sel, u),
        (None, Some(sel)) => f.read_rows(b, c, sel),
        (None, None) => read_col(f, file, b, c),
    }
}

/// Columns `cols` of block `b`, only the rows passing `preds`; None when none do.
/// Rows left in a block at or below 1 in this many: text is decoded per row.
const SELECTIVE: usize = 4;
/// The same where the alternative is a search of the compressed text, which costs far less a row.
const SELECTIVE_CODES: usize = 16;

/// `cut`: (file column, descending, k) of a top-k that takes every row returned (`cut_rows`).
/// `left`: gets the rows returned, unless that is all of the block's.
#[allow(clippy::too_many_arguments)]
fn read_filtered(keys_first: bool, f: &PartFile, file: usize, b: usize, cols: &[usize], fields: &[Option<Vec<bool>>], schema: &SchemaRef, preds: &[Pred], rest: Option<(&Rest, &[Vec<usize>])>, dynamic: &[RowFilter], cut: Option<(usize, bool, usize)>, pick: Option<&BooleanBuffer>, buf: &mut Vec<i64>, left: &mut Option<BooleanBuffer>) -> Result<Option<datafusion::arrow::array::RecordBatch>, String> {
    use datafusion::arrow::array::{Array, ArrayRef, AsArray, BooleanArray, RecordBatch, RecordBatchOptions};
    let mut mask = if preds.is_empty() { None } else { block_mask(f, b, preds, buf)? };
    if let Some(p) = pick {
        mask = Some(mask.map_or_else(|| p.clone(), |m| &m & p));
    }
    if mask.as_ref().is_some_and(|m| m.count_set_bits() == 0) {
        return Ok(None);
    }
    // the other filters, conjunct by conjunct over their own columns (kept for the output)
    let rows = f.block_rows[b] as usize;
    let mut have: Vec<(usize, ArrayRef)> = Vec::new();
    // Tests of numbers from above (a join's keys, a top-k's bound) come before this scan's own tests
    // of texts, which then look only at the rows left.
    let early = |rf: &RowFilter| rf.cols.iter().all(|&c| c & LEN != 0 || matches!(f.kinds[c], Kind::Int | Kind::Float));
    let first = keys_first && rest.is_some_and(|(_, fc)| fc.iter().flatten().any(|&c| c & LEN == 0 && matches!(f.kinds[c], Kind::Text | Kind::Nested)));
    if first {
        for rf in dynamic.iter().filter(|rf| early(rf)) {
            if !test_rows(f, file, b, rf, &mut mask, &mut have)? {
                return Ok(None);
            }
        }
    }
    if let Some((r, fcols)) = rest {
        for (conj, fc) in r.parts.iter().zip(fcols) {
            // few rows left: tested on those alone (fewer still where the compressed text can be searched)
            let few = if conj.like.is_some() || conj.empty.is_some() { SELECTIVE_CODES } else { SELECTIVE };
            if first && let Some(old) = mask.as_ref().filter(|m| m.count_set_bits() * few <= rows) {
                let sel: Vec<usize> = old.set_indices().collect();
                let keep = BooleanArray::new(old.clone(), None);
                let arrays: Vec<ArrayRef> = fc
                    .iter()
                    .zip(&conj.fields)
                    .map(|(&c, u)| match have.iter().find(|h| h.0 == c) {
                        Some(h) => datafusion::arrow::compute::filter(h.1.as_ref(), &keep).map_err(|e| e.to_string()),
                        None if c & LEN != 0 => datafusion::arrow::compute::filter(read_col(f, file, b, c)?.as_ref(), &keep).map_err(|e| e.to_string()),
                        None => read_part(f, file, b, c, Some(&sel), u.as_ref()),
                    })
                    .collect::<Result<_, String>>()?;
                let batch = RecordBatch::try_new_with_options(conj.schema.clone(), arrays, &RecordBatchOptions::new().with_row_count(Some(sel.len()))).map_err(|e| e.to_string())?;
                let hit = truth(&conj.expr.evaluate(&batch).and_then(|v| v.into_array(sel.len())).map_err(|e| e.to_string())?)?;
                let m = spread_rows(&sel, &hit, rows);
                if m.count_set_bits() == 0 {
                    return Ok(None);
                }
                mask = Some(m);
                continue;
            }
            // a substring search on the compressed text itself
            let (found, neg) = match (&conj.like, conj.empty, &fc[..]) {
                (Some((pat, neg)), _, [c]) if *c & LEN == 0 && !have.iter().any(|h| h.0 == *c) => (f.like(b, *c, pat)?, *neg),
                (_, Some(neg), [c]) if *c & LEN == 0 && !have.iter().any(|h| h.0 == *c) => (f.empty(b, *c)?.map(|(v, n)| (v.iter().map(|x| !x).collect(), n)), !neg),
                _ => (None, false),
            };
            let m = if let Some((v, nulls)) = found {
                // NULL rows pass neither test nor its negation
                match &nulls {
                    Some(n) => BooleanBuffer::collect_bool(rows, |i| n.is_valid(i) && (v[i] != neg)),
                    None => BooleanBuffer::collect_bool(rows, |i| v[i] != neg),
                }
            } else {
                let arrays: Vec<ArrayRef> = fc
                    .iter()
                    .zip(&conj.fields)
                    .map(|(&c, u)| match have.iter().find(|h| h.0 == c) {
                        Some(h) => Ok(h.1.clone()),
                        None => read_part(f, file, b, c, None, u.as_ref()),
                    })
                    .collect::<Result<_, String>>()?;
                for ((&c, a), u) in fc.iter().zip(&arrays).zip(&conj.fields) {
                    // (a struct with only this test's fields is of no use to the others)
                    if u.is_none() && !have.iter().any(|h| h.0 == c) {
                        have.push((c, a.clone()));
                    }
                }
                let batch = RecordBatch::try_new_with_options(conj.schema.clone(), arrays, &RecordBatchOptions::new().with_row_count(Some(rows))).map_err(|e| e.to_string())?;
                truth(&conj.expr.evaluate(&batch).and_then(|v| v.into_array(rows)).map_err(|e| e.to_string())?)?
            };
            let m = match mask {
                Some(old) => &old & &m,
                None => m,
            };
            if m.count_set_bits() == 0 {
                return Ok(None);
            }
            mask = Some(m);
        }
    }
    // a top-k's threshold over the rows, a join's keys
    for rf in dynamic.iter().filter(|rf| !first || !early(rf)) {
        if !test_rows(f, file, b, rf, &mut mask, &mut have)? {
            return Ok(None);
        }
    }
    // a top-k above takes at most k of this block's rows: only those at or better than the
    // block's k-th best key go on to have their other columns decoded (late materialization
    // within the block, as DuckDB and ClickHouse do for top-N)
    if let Some((kc, desc, k)) = cut {
        let n = mask.as_ref().map_or(rows, |m| m.count_set_bits());
        if n > k && kc & LEN == 0 {
            let a = match have.iter().find(|h| h.0 == kc) {
                Some(h) => h.1.clone(),
                None => {
                    let a = read_col(f, file, b, kc)?;
                    have.push((kc, a.clone()));
                    a
                }
            };
            if a.null_count() == 0
                // (a decimal cast to Int64 would lose its digits after the point)
                && let Some(v) = if super::file::decimal(a.data_type()).is_some() {
                    Some(super::file::order_keys(a.as_ref()).into())
                } else {
                    datafusion::arrow::compute::cast(&a, &DataType::Int64).ok().map(|v| v.as_primitive::<datafusion::arrow::datatypes::Int64Type>().values().clone())
                }
                && let Some(m) = cut_rows(&v, mask.as_ref(), desc, k)
            {
                mask = Some(m);
            }
        }
    }
    left.clone_from(&mask);
    // few rows left: text columns decode only those rows (the others are taken after decoding)
    if let Some(m) = mask.as_ref().filter(|m| !cols.is_empty() && m.count_set_bits() * SELECTIVE <= rows) {
        let sel: Vec<usize> = m.set_indices().collect();
        let keep = BooleanArray::new(m.clone(), None);
        let arrays: Vec<ArrayRef> = cols
            .iter()
            .enumerate()
            .map(|(k, &c)| match have.iter().find(|h| h.0 == c) {
                Some(h) => datafusion::arrow::compute::filter(h.1.as_ref(), &keep).map_err(|e| e.to_string()),
                None if c & LEN != 0 => {
                    let idx = datafusion::arrow::array::UInt32Array::from_iter_values(sel.iter().map(|&i| i as u32));
                    datafusion::arrow::compute::take(read_col(f, file, b, c)?.as_ref(), &idx, None).map_err(|e| e.to_string())
                }
                None => read_part(f, file, b, c, Some(&sel), fields.get(k).and_then(|u| u.as_ref())),
            })
            .collect::<Result<_, _>>()?;
        return RecordBatch::try_new_with_options(schema.clone(), arrays, &RecordBatchOptions::new().with_row_count(Some(sel.len()))).map(Some).map_err(|e| e.to_string());
    }
    let arrays: Vec<ArrayRef> = cols
        .iter()
        .enumerate()
        .map(|(k, &c)| match have.iter().find(|h| h.0 == c) {
            Some(h) => Ok(h.1.clone()),
            None => read_part(f, file, b, c, None, fields.get(k).and_then(|u| u.as_ref())),
        })
        .collect::<Result<_, _>>()?;
    let batch = RecordBatch::try_new_with_options(schema.clone(), arrays, &RecordBatchOptions::new().with_row_count(Some(rows))).map_err(|e| e.to_string())?;
    match mask {
        Some(m) if cols.is_empty() => RecordBatch::try_new_with_options(schema.clone(), vec![], &RecordBatchOptions::new().with_row_count(Some(m.count_set_bits()))).map(Some).map_err(|e| e.to_string()),
        Some(m) if m.count_set_bits() < rows => datafusion::arrow::compute::filter_record_batch(&batch, &BooleanArray::new(m, None)).map(Some).map_err(|e| e.to_string()),
        _ => Ok(Some(batch)),
    }
}

/// A filter's answer as a mask: NULL is no.
fn truth(v: &datafusion::arrow::array::ArrayRef) -> Result<BooleanBuffer, String> {
    use datafusion::arrow::array::{Array, AsArray};
    let v = v.as_boolean_opt().ok_or("SPB scan: filter is not boolean")?;
    Ok(if v.null_count() > 0 { datafusion::arrow::compute::prep_null_mask_filter(v) } else { v.clone() }.values().clone())
}

/// Tests one filter from above on a block's rows left in `mask` (text DICT blocks once per distinct value).
/// False: no row is left. Columns read whole are kept in `have`.
fn test_rows(f: &PartFile, file: usize, b: usize, rf: &RowFilter, mask: &mut Option<BooleanBuffer>, have: &mut Vec<(usize, datafusion::arrow::array::ArrayRef)>) -> Result<bool, String> {
    use datafusion::arrow::array::{Array, ArrayRef, BooleanArray, RecordBatch, RecordBatchOptions};
    let rows = f.block_rows[b] as usize;
    let eval = |batch: RecordBatch| -> Result<BooleanBuffer, String> { truth(&rf.expr.evaluate(&batch).and_then(|v| v.into_array(batch.num_rows())).map_err(|e| e.to_string())?) };
    let distinct = match &rf.cols[..] {
        [c] if *c & LEN == 0 && !have.iter().any(|h| h.0 == *c) => {
            let one = |a: ArrayRef| -> Result<Vec<bool>, String> {
                let n = a.len();
                let batch = RecordBatch::try_new_with_options(rf.schema.clone(), vec![a], &RecordBatchOptions::new().with_row_count(Some(n))).map_err(|e| e.to_string())?;
                Ok(eval(batch)?.iter().collect())
            };
            f.eval_distinct(b, *c, &one)?
        }
        _ => None,
    };
    // a text column is not decoded for this (PLAIN blocks): the top-k filters those rows
    let costly = rf.cols.iter().any(|&c| c & LEN == 0 && f.kinds[c] == Kind::Text && !have.iter().any(|h| h.0 == c));
    let m = match distinct {
        Some(v) => BooleanBuffer::from_iter(v),
        None if costly => return Ok(true),
        // earlier filters left few rows: tested on those alone
        None if mask.as_ref().is_some_and(|m| m.count_set_bits() * SELECTIVE <= rows) && super::file::selective_ints() => {
            let old = mask.take().unwrap();
            let sel: Vec<usize> = old.set_indices().collect();
            let keep = BooleanArray::new(old, None);
            let arrays: Vec<ArrayRef> = rf
                .cols
                .iter()
                .map(|&c| match have.iter().find(|h| h.0 == c) {
                    Some(h) => datafusion::arrow::compute::filter(h.1.as_ref(), &keep).map_err(|e| e.to_string()),
                    None if c & LEN != 0 => datafusion::arrow::compute::filter(read_col(f, file, b, c)?.as_ref(), &keep).map_err(|e| e.to_string()),
                    None => f.read_rows(b, c, &sel),
                })
                .collect::<Result<_, String>>()?;
            let hit = eval(RecordBatch::try_new_with_options(rf.schema.clone(), arrays, &RecordBatchOptions::new().with_row_count(Some(sel.len()))).map_err(|e| e.to_string())?)?;
            let m = spread_rows(&sel, &hit, rows);
            if m.count_set_bits() == 0 {
                return Ok(false);
            }
            *mask = Some(m);
            return Ok(true);
        }
        None => {
            let arrays: Vec<ArrayRef> = rf
                .cols
                .iter()
                .map(|&c| match have.iter().find(|h| h.0 == c) {
                    Some(h) => Ok(h.1.clone()),
                    None => read_col(f, file, b, c),
                })
                .collect::<Result<_, String>>()?;
            for (&c, a) in rf.cols.iter().zip(&arrays) {
                if !have.iter().any(|h| h.0 == c) {
                    have.push((c, a.clone()));
                }
            }
            eval(RecordBatch::try_new_with_options(rf.schema.clone(), arrays, &RecordBatchOptions::new().with_row_count(Some(rows))).map_err(|e| e.to_string())?)?
        }
    };
    let m = match mask.take() {
        Some(old) => &old & &m,
        None => m,
    };
    if m.count_set_bits() == 0 {
        return Ok(false);
    }
    *mask = Some(m);
    Ok(true)
}

/// `hit` holds one bit per row of `sel`: the same as a mask over all `rows` of the block.
fn spread_rows(sel: &[usize], hit: &BooleanBuffer, rows: usize) -> BooleanBuffer {
    let mut m = datafusion::arrow::array::BooleanBufferBuilder::new(rows);
    m.append_n(rows, false);
    for k in hit.set_indices() {
        m.set_bit(sel[k], true);
    }
    m.finish()
}

/// Dynamic filters from above, as a pruning predicate rebuilt when they change, and as row
/// filters (`RowFilter`).
struct Skip {
    exprs: Vec<Arc<dyn PhysicalExpr>>,
    schema: SchemaRef,
    proj: Vec<usize>,
    generation: Option<u64>,
    pred: Option<datafusion::physical_optimizer::pruning::PruningPredicate>,
    rows: Vec<RowFilter>,
}

/// A dynamic filter's current value (a top-k's threshold) as a filter over the rows of a block,
/// run in the scan before the other columns are decoded: on a text column's DICT block once
/// per distinct value. Rows it drops could never enter the top-k, which still applies the
/// filter itself. SPEEDYDB_TOPK_ROWS=off: blocks only.
struct RowFilter {
    expr: Arc<dyn PhysicalExpr>,
    schema: SchemaRef,
    /// its columns, as `SpbTable::cols` values
    cols: Vec<usize>,
}

fn topk_rows_enabled() -> bool {
    static ON: std::sync::OnceLock<bool> = std::sync::OnceLock::new();
    *ON.get_or_init(|| !matches!(std::env::var("SPEEDYDB_TOPK_ROWS").as_deref(), Ok("off") | Ok("0")))
}

/// `a < x OR (a = x AND ..)` (a top-k's threshold over several keys, as DataFusion writes it)
/// implies `a <= x` (`>=` for `>`): a filter on the first key alone.
fn first_key_bound(e: &Arc<dyn PhysicalExpr>) -> Option<Arc<dyn PhysicalExpr>> {
    use datafusion::physical_expr::expressions::BinaryExpr;
    let or = e.downcast_ref::<BinaryExpr>().filter(|b| *b.op() == Operator::Or)?;
    let first = or.left().downcast_ref::<BinaryExpr>()?;
    let op = match first.op() {
        Operator::Lt => Operator::LtEq,
        Operator::Gt => Operator::GtEq,
        _ => return None,
    };
    let and = or.right().downcast_ref::<BinaryExpr>().filter(|b| *b.op() == Operator::And)?;
    let eq = and.left().downcast_ref::<BinaryExpr>().filter(|b| *b.op() == Operator::Eq)?;
    (eq.left().to_string() == first.left().to_string() && eq.right().to_string() == first.right().to_string()).then(|| Arc::new(BinaryExpr::new(first.left().clone(), op, first.right().clone())) as Arc<dyn PhysicalExpr>)
}

fn row_filter(e: &Arc<dyn PhysicalExpr>, schema: &SchemaRef, proj: &[usize], t: &SpbTable) -> Option<RowFilter> {
    use datafusion::common::tree_node::{Transformed, TreeNode};
    use datafusion::physical_expr::expressions::{Column as PCol, Literal};
    if e.downcast_ref::<Literal>().is_some() {
        return None;
    }
    // over a text column and others: the first key's bound alone, if that is an integer
    let text = |e: &Arc<dyn PhysicalExpr>| datafusion::physical_expr::utils::collect_columns(e).iter().any(|c| proj.get(c.index()).is_some_and(|&p| t.cols[p] & LEN == 0 && t.files.first().is_some_and(|f| f.kinds[t.cols[p]] == Kind::Text)));
    let e = &match first_key_bound(e) {
        Some(b) if text(e) && datafusion::physical_expr::utils::collect_columns(e).len() > 1 => b,
        _ => e.clone(),
    };
    let e = &crate::sql::transfer::for_rows(e);
    let mut cs: Vec<PCol> = datafusion::physical_expr::utils::collect_columns(e).into_iter().collect();
    cs.sort_by_key(|c| c.index());
    if cs.is_empty() {
        return None;
    }
    let fields: Vec<datafusion::arrow::datatypes::Field> = cs.iter().map(|c| schema.field(c.index()).clone().with_nullable(true)).collect();
    let expr = e
        .clone()
        .transform(|x| {
            Ok(match x.downcast_ref::<PCol>() {
                Some(c) => {
                    let at = cs.iter().position(|y| y.index() == c.index()).unwrap_or(0);
                    Transformed::yes(Arc::new(PCol::new(c.name(), at)) as Arc<dyn PhysicalExpr>)
                }
                None => Transformed::no(x),
            })
        })
        .ok()?
        .data;
    let cols = cs.iter().map(|c| proj.get(c.index()).map(|&p| t.cols[p])).collect::<Option<_>>()?;
    Some(RowFilter { expr, schema: Arc::new(Schema::new(fields)), cols })
}

impl Skip {
    fn new(exprs: Vec<Arc<dyn PhysicalExpr>>, schema: SchemaRef, proj: Vec<usize>) -> Skip {
        Skip { exprs, schema, proj, generation: None, pred: None, rows: Vec::new() }
    }

    /// True when block `b` of file `f` cannot hold a row passing the filters now.
    fn rules_out(&mut self, t: &SpbTable, f: usize, b: usize) -> bool {
        use datafusion::physical_expr_common::physical_expr::{snapshot_generation, snapshot_physical_expr};
        if self.exprs.is_empty() {
            return false;
        }
        let g = self.exprs.iter().fold(0u64, |a, e| a.wrapping_add(snapshot_generation(e)));
        if self.generation != Some(g) {
            self.generation = Some(g);
            let snap: Option<Vec<_>> = self.exprs.iter().map(|e| snapshot_physical_expr(e.clone()).ok()).collect();
            self.rows = match (&snap, topk_rows_enabled()) {
                (Some(v), true) => v.iter().filter_map(|e| row_filter(e, &self.schema, &self.proj, t)).collect(),
                _ => Vec::new(),
            };
            self.pred = snap
                .and_then(|v| v.into_iter().reduce(|a, b| Arc::new(datafusion::physical_expr::expressions::BinaryExpr::new(a, Operator::And, b)) as Arc<dyn PhysicalExpr>))
                .and_then(|e| datafusion::physical_optimizer::pruning::PruningPredicate::try_new(e, self.schema.clone()).ok())
                .filter(|p| !p.always_true());
        }
        let Some(p) = &self.pred else { return false };
        let one = OneBlock { t, f, b, schema: &self.schema, proj: &self.proj };
        p.prune(&one).is_ok_and(|v| v.first() == Some(&false))
    }
}

/// One block's statistics, for a pruning predicate over the scan's output columns.
struct OneBlock<'a> {
    t: &'a SpbTable,
    f: usize,
    b: usize,
    schema: &'a SchemaRef,
    proj: &'a [usize],
}

impl OneBlock<'_> {
    fn stats(&self, c: &datafusion::common::Column) -> Option<ColumnStatistics> {
        let i = self.schema.index_of(&c.name).ok()?;
        stats_of(self.t, &[(self.f, self.b)], &[self.proj[i]]).column_statistics.pop()
    }
}

impl datafusion::common::pruning::PruningStatistics for OneBlock<'_> {
    fn min_values(&self, c: &datafusion::common::Column) -> Option<datafusion::arrow::array::ArrayRef> {
        match self.stats(c)?.min_value {
            Precision::Exact(v) => v.to_array().ok(),
            _ => None,
        }
    }
    fn max_values(&self, c: &datafusion::common::Column) -> Option<datafusion::arrow::array::ArrayRef> {
        match self.stats(c)?.max_value {
            Precision::Exact(v) => v.to_array().ok(),
            _ => None,
        }
    }
    fn num_containers(&self) -> usize {
        1
    }
    fn null_counts(&self, c: &datafusion::common::Column) -> Option<datafusion::arrow::array::ArrayRef> {
        match self.stats(c)?.null_count {
            Precision::Exact(n) => Some(Arc::new(datafusion::arrow::array::UInt64Array::from(vec![n as u64]))),
            _ => None,
        }
    }
    fn row_counts(&self) -> Option<datafusion::arrow::array::ArrayRef> {
        Some(Arc::new(datafusion::arrow::array::UInt64Array::from(vec![self.t.files[self.f].block_rows[self.b] as u64])))
    }
    fn contained(&self, _c: &datafusion::common::Column, _v: &std::collections::HashSet<ScalarValue>) -> Option<datafusion::arrow::array::BooleanArray> {
        None
    }
}

impl DisplayAs for SpbScanExec {
    fn fmt_as(&self, _t: DisplayFormatType, f: &mut std::fmt::Formatter) -> std::fmt::Result {
        let names: Vec<&str> = self.schema.fields().iter().map(|f| f.name().as_str()).collect();
        write!(f, "SpbScanExec: files={}, blocks={}, columns=[{}]", self.table.files.len(), self.blocks(), names.join(", "))?;
        if !self.preds.is_empty() {
            write!(f, ", filters={}", self.preds.len())?;
        }
        if let Some(r) = &self.rest {
            write!(f, ", filter={r}")?;
        }
        if !self.dynamic.is_empty() {
            write!(f, ", skip_by=[{}]", self.dynamic.iter().map(|d| d.to_string()).collect::<Vec<_>>().join(", "))?;
        }
        for u in self.uses.iter() {
            write!(f, ", in_keys_of=[{}]", u.cols.iter().map(|&c| self.schema.field(c).name().as_str()).collect::<Vec<_>>().join(", "))?;
        }
        if let Some((c, desc)) = self.order {
            write!(f, ", best_first={}{}", self.schema.field(c).name(), if desc { " DESC" } else { "" })?;
            if let Some(k) = self.cut {
                write!(f, ", cut={k}")?;
            }
        }
        for (c, u) in self.schema.fields().iter().zip(self.fields.iter()) {
            if let (DataType::Struct(fs), Some(u)) = (c.data_type(), u) {
                let names: Vec<&str> = fs.iter().zip(u).filter(|x| *x.1).map(|x| x.0.name().as_str()).collect();
                write!(f, ", {}=[{}]", c.name(), names.join(", "))?;
            }
        }
        if let Some(l) = self.limit {
            write!(f, ", limit={l}")?;
        }
        Ok(())
    }
}

impl ExecutionPlan for SpbScanExec {
    fn name(&self) -> &'static str {
        "SpbScanExec"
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
    /// Under a projection that looks only at some fields of a struct column: the same projection
    /// over this scan told so.
    fn try_swapping_with_projection(&self, p: &datafusion::physical_plan::projection::ProjectionExec) -> DFResult<Option<Arc<dyn ExecutionPlan>>> {
        if !self.fields.is_empty() {
            return Ok(None);
        }
        let fields = used_fields(p.expr().iter().map(|e| &e.expr), &self.schema);
        if fields.iter().all(|u| u.is_none()) {
            return Ok(None);
        }
        let scan: Arc<dyn ExecutionPlan> = Arc::new(SpbScanExec { fields: Arc::new(fields), ..self.clone_node() });
        Ok(Some(Arc::new(datafusion::physical_plan::projection::ProjectionExec::try_new(p.expr().to_vec(), scan)?)))
    }
    fn handle_child_pushdown_result(
        &self,
        _phase: datafusion::physical_plan::filter_pushdown::FilterPushdownPhase,
        r: datafusion::physical_plan::filter_pushdown::ChildPushdownResult,
        _config: &datafusion::config::ConfigOptions,
    ) -> DFResult<datafusion::physical_plan::filter_pushdown::FilterPushdownPropagation<Arc<dyn ExecutionPlan>>> {
        use datafusion::physical_plan::filter_pushdown::{FilterPushdownPropagation, PushedDown};
        // kept to skip blocks; reported as not applied, so the operator above still applies them
        let filters: Vec<Arc<dyn PhysicalExpr>> = r.parent_filters.into_iter().map(|f| f.filter).collect();
        let n = filters.len();
        let prop = FilterPushdownPropagation::with_parent_pushdown_result(vec![PushedDown::No; n]);
        if n == 0 {
            return Ok(prop);
        }
        let mut dynamic = self.dynamic.clone();
        dynamic.extend(filters);
        let node = SpbScanExec { dynamic, ..self.clone_node() };
        Ok(prop.with_updated_node(Arc::new(node) as Arc<dyn ExecutionPlan>))
    }
    fn execute(&self, partition: usize, ctx: Arc<TaskContext>) -> DFResult<SendableRecordBatchStream> {
        if partition >= self.parts.len() {
            return Err(DataFusionError::Internal(format!("SpbScanExec: no partition {partition}")));
        }
        if !self.uses.is_empty() || self.after.as_ref().is_some_and(|a| !a.0.over()) {
            // the scan itself starts once the other tables' keys are here
            let (me, uses, used) = (self.clone_node(), self.uses.clone(), self.used.clone());
            let me = SpbScanExec { uses: Default::default(), used: Default::default(), metrics: self.metrics.clone(), shares: self.shares.clone(), ..me };
            let schema = self.schema.clone();
            let run = async move {
                if let Some((t, _)) = &me.after {
                    t.ready(&ctx).await?;
                }
                let more = used
                    .get_or_try_init(|| async {
                        use futures::StreamExt;
                        let mut wait: futures::stream::FuturesUnordered<_> = uses.iter().map(|u| { let (schema, ctx) = (&me.schema, &ctx); async move { (u, u.filter(schema, ctx).await) } }).collect();
                        let mut got = Vec::new();
                        while let Some((u, f)) = wait.next().await {
                            let f = f?;
                            if u.none() {
                                return Ok(None); // (the reads still running for the others stop)
                            }
                            got.extend(f);
                        }
                        Ok::<_, DataFusionError>(Some(got))
                    })
                    .await?
                    .clone();
                let Some(more) = more else {
                    if let Some(m) = &me.marks {
                        m.lock().unwrap().extend(me.parts.iter().flatten().map(|&at| (at, None)));
                    }
                    return Ok(Box::pin(datafusion::physical_plan::EmptyRecordBatchStream::new(me.schema.clone())) as SendableRecordBatchStream);
                };
                SpbScanExec { dynamic: me.dynamic.iter().cloned().chain(more).collect(), ..me }.execute(partition, ctx)
            };
            return Ok(Box::pin(RecordBatchStreamAdapter::new(schema, futures::TryStreamExt::try_flatten(futures::stream::once(run)))));
        }
        let mut take = if self.pick.is_some() { self.shares.start_with(&self.parts, partition, false) } else { self.shares.start(&self.parts, partition) };
        let (pick, fields) = (self.pick.clone(), self.fields.clone());
        let (table, schema, limit) = (self.table.clone(), self.schema.clone(), self.limit);
        let cols: Vec<usize> = self.proj.iter().map(|&c| table.cols[c]).collect();
        let mut left = limit.unwrap_or(usize::MAX);
        let s = schema.clone();
        let preds = self.preds.clone();
        let rest = self.rest.clone();
        let turns = self.turns.clone();
        let fcols: Vec<Vec<usize>> = rest.as_ref().map_or(Vec::new(), |r| r.parts.iter().map(|p| p.cols.iter().map(|&c| table.cols[c]).collect()).collect());
        let mut buf = Vec::new();
        let mut skip = Skip::new(self.dynamic.clone(), self.schema.clone(), self.proj.clone());
        let read = datafusion::physical_plan::metrics::MetricBuilder::new(&self.metrics).counter("blocks_read", partition);
        let skipped = datafusion::physical_plan::metrics::MetricBuilder::new(&self.metrics).counter("blocks_skipped", partition);
        // The columns read for every block (the filter's, or all without one), asked for ahead
        // in stretches of up to `window` bytes over this partition's next blocks of a part.
        // Blocks dealt in top-k order are not contiguous: each is asked for as it is read.
        let window = prefetch_window();
        let first: Vec<usize> = if self.preds.is_empty() && fcols.is_empty() || self.after.is_some() {
            cols.iter().filter(|&&c| c != PLACE).map(|&c| c & !LEN).collect()
        } else {
            let mut v: Vec<usize> = self.preds.iter().map(|p| match p {
                Pred::Int { col, .. } | Pred::Float { col, .. } | Pred::IntIn { col, .. } | Pred::IntRange { col, .. } => *col,
            }).chain(fcols.iter().flatten().map(|&c| c & !LEN)).collect();
            v.sort_unstable();
            v.dedup();
            v
        };
        // the output columns too, once at least half of this partition's blocks kept rows
        let mut both: Vec<usize> = first.iter().copied().chain(cols.iter().filter(|&&c| c != PLACE).map(|&c| c & !LEN)).collect();
        both.sort_unstable();
        both.dedup();
        let (mut seen, mut kept) = (0usize, 0usize);
        let ahead_ok = window > 0 && self.order.is_none();
        let cut = self.order.zip(self.cut).map(|((c, desc), k)| (cols[c], desc, k));
        let mut ahead = Ahead::new(window);
        let mut from: Option<Arc<Vec<(usize, usize)>>> = None;
        let (after, marks) = (self.after.as_ref().map(|a| a.1.clone()), self.marks.clone());
        let mark = move |f: usize, b: usize, m: Option<BooleanBuffer>| {
            if let Some(x) = &marks {
                x.lock().unwrap().insert((f, b), m);
            }
        };
        // lazy: each block is read when the stream is polled for it
        let stream = futures::stream::iter(std::iter::from_fn(move || {
            if left == 0 {
                return None;
            }
            let (us, i) = take.next()?;
            let (f, b) = us[i];
            // blocks taken over from another partition: read ahead from there
            if from.as_ref().is_none_or(|x| !Arc::ptr_eq(x, &us)) {
                ahead = Ahead::new(window);
                from = Some(us.clone());
            }
            if ahead_ok {
                let set = if seen >= 2 && kept * 2 >= seen { &both } else { &first };
                // until the filter has shown whether rows pass, short stretches: a whole part
                // of the filter's columns alone would leave that part's output columns to be
                // read block by block (seeks)
                let most = if set.len() < both.len() && seen < probe_blocks() { 2 } else { usize::MAX };
                ahead.at(i, &us, &table.files, set, most);
            }
            seen += 1;
            let known = after.as_ref().and_then(|a| a.lock().unwrap().get(&(f, b)).cloned());
            if matches!(known, Some(None)) || skip.rules_out(&table, f, b) {
                skipped.add(1);
                mark(f, b, None);
                return Some(None);
            }
            read.add(1);
            let mut left_rows = None;
            let known = known.flatten();
            let r = match &known {
                Some(m) => read_filtered(false, &table.files[f], f, b, &cols, &fields, &s, &[], None, &skip.rows, cut, Some(m), &mut buf, &mut left_rows),
                None => {
                    let either = rest.is_some() && !skip.rows.is_empty() && crate::sql::joins2('a');
                    let numbers = either && turns.numbers_first();
                    let t = either.then(std::time::Instant::now);
                    let r = read_filtered(numbers, &table.files[f], f, b, &cols, &fields, &s, &preds, rest.as_deref().map(|r| (r, &fcols[..])), &skip.rows, cut, pick.as_ref().and_then(|p| p.get(&(f, b))), &mut buf, &mut left_rows);
                    if let Some(t) = t {
                        turns.add(numbers, t.elapsed());
                    }
                    r
                }
            };
            let r = match r {
                Err(e) => Err(DataFusionError::Execution(e)),
                Ok(None) => {
                    mark(f, b, None);
                    return Some(None);
                }
                Ok(Some(batch)) => {
                    mark(f, b, Some(left_rows.unwrap_or_else(|| BooleanBuffer::new_set(table.files[f].block_rows[b] as usize))));
                    kept += 1;
                    let n = batch.num_rows().min(left);
                    left -= n;
                    Ok(if n < batch.num_rows() { batch.slice(0, n) } else { batch })
                }
            };
            Some(Some(r))
        }).flatten());
        Ok(Box::pin(RecordBatchStreamAdapter::new(schema, stream)))
    }
    fn metrics(&self) -> Option<datafusion::physical_plan::metrics::MetricsSet> {
        Some(self.metrics.clone_inner())
    }
    fn partition_statistics(&self, partition: Option<usize>) -> DFResult<Arc<Statistics>> {
        match partition {
            None => Ok(self.stats.clone()),
            Some(i) => {
                let units = self.parts.get(i).cloned().unwrap_or_default();
                // its share at the start: it may read more or less (`share`)
                Ok(Arc::new(stats_of(&self.table, &units, &self.proj).to_inexact()))
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use datafusion::arrow::array::*;
    use datafusion::arrow::datatypes::Field;
    use datafusion::prelude::SessionContext;

    fn write(dir: &Path, name: &str, start: i64, n: i64) {
        let schema = Arc::new(Schema::new(vec![
            Field::new("k", DataType::Int64, false),
            Field::new("g", DataType::Int32, true),
            Field::new("u", DataType::UInt64, false),
            Field::new("x", DataType::Float64, true),
            Field::new("s", DataType::Utf8View, true),
            Field::new("n", DataType::Utf8View, false),
        ]));
        let mut w = super::super::file::Writer::create(&dir.join(name), schema.clone()).unwrap();
        let mut at = start;
        while at < start + n {
            let m = (start + n - at).min(30_000);
            let r = at..at + m;
            let b = RecordBatch::try_new(
                schema.clone(),
                vec![
                    Arc::new(Int64Array::from_iter_values(r.clone())),
                    Arc::new(Int32Array::from_iter(r.clone().map(|i| (i % 17 != 0).then_some((i % 100) as i32)))),
                    Arc::new(UInt64Array::from_iter_values(r.clone().map(|i| if i % 2 == 0 { i as u64 } else { u64::MAX - i as u64 }))),
                    Arc::new(Float64Array::from_iter(r.clone().map(|i| (i % 23 != 0).then_some(i as f64 * 0.5)))),
                    Arc::new(StringViewArray::from_iter(r.clone().map(|i| (i % 29 != 0).then(|| format!("v{}", i % 40))))),
                    Arc::new(StringViewArray::from_iter_values(r.map(|i| format!("n{}", i % 7)))),
                ],
            )
            .unwrap();
            w.write(&b).unwrap();
            at += m;
        }
        w.finish().unwrap();
    }

    fn rows(ctx: &SessionContext, rt: &tokio::runtime::Runtime, sql: &str) -> Vec<String> {
        let b = rt.block_on(async { ctx.sql(sql).await.unwrap().collect().await.unwrap() });
        let mut out: Vec<String> = Vec::new();
        for b in &b {
            let f: Vec<_> = b.columns().iter().map(|c| datafusion::arrow::util::display::ArrayFormatter::try_new(c.as_ref(), &Default::default()).unwrap()).collect();
            for i in 0..b.num_rows() {
                out.push(f.iter().map(|x| x.value(i).to_string()).collect::<Vec<_>>().join("|"));
            }
        }
        out
    }

    /// Sorted files scan as one stream each, declared sorted: a sort over their union plans as
    /// a streaming merge (live tables merge parts this way), and the rows come out in order.
    #[test]
    fn sorted_files_merge_without_a_full_sort() {
        let dir = std::env::temp_dir().join(format!("spb_sorted_{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&dir);
        std::fs::create_dir_all(&dir).unwrap();
        write(&dir, "p0.spb", 0, 200_000);
        write(&dir, "p1.spb", 100_000, 150_000);
        let rt = tokio::runtime::Builder::new_multi_thread().worker_threads(4).build().unwrap();
        let ctx = SessionContext::new_with_config(datafusion::prelude::SessionConfig::new().with_target_partitions(4));
        let order = vec![datafusion::prelude::col("k").sort(true, true)];
        let mut df: Option<datafusion::dataframe::DataFrame> = None;
        for f in ["p0.spb", "p1.spb"] {
            let t = SpbSorted { table: SpbTable::open(&[dir.join(f)]).unwrap(), order: order.clone() };
            let plan = rt.block_on(t.scan(&ctx.state(), None, &[], None)).unwrap();
            assert!(datafusion::physical_plan::ExecutionPlanProperties::output_ordering(&plan).is_some(), "{f}: no ordering declared");
            let d = ctx.read_table(Arc::new(t)).unwrap();
            df = Some(match df {
                None => d,
                Some(a) => a.union(d).unwrap(),
            });
        }
        let df = df.unwrap().sort(order).unwrap();
        let plan = rt.block_on(df.clone().create_physical_plan()).unwrap();
        let text = datafusion::physical_plan::displayable(plan.as_ref()).indent(false).to_string();
        assert!(text.contains("SortPreservingMergeExec") && !text.contains("SortExec:"), "{text}");
        let b = rt.block_on(df.collect()).unwrap();
        let k: Vec<i64> = b.iter().flat_map(|b| b.column(0).as_any().downcast_ref::<Int64Array>().unwrap().values().to_vec()).collect();
        assert_eq!(k.len(), 350_000);
        assert!(k.windows(2).all(|w| w[0] <= w[1]));
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn top_k_reads_best_blocks_first_and_skips_the_rest() {
        let dir = std::env::temp_dir().join(format!("spb_topk_{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&dir);
        std::fs::create_dir_all(&dir).unwrap();
        // k rises with the row: its best blocks are the first (ASC) or last (DESC) ones
        write(&dir, "p0.spb", 0, 400_000);
        write(&dir, "p1.spb", 400_000, 300_000);
        let rt = tokio::runtime::Builder::new_multi_thread().worker_threads(4).build().unwrap();
        let t = SpbTable::open_dir(&dir).unwrap();
        let all: Vec<RecordBatch> = t.files.iter().flat_map(|f| (0..f.blocks()).map(|b| f.read_batch(b, &[0, 1, 2, 3, 4, 5], &t.schema).unwrap()).collect::<Vec<_>>()).collect();
        let mem = datafusion::datasource::MemTable::try_new(t.schema.clone(), vec![all]).unwrap();
        let state = datafusion::execution::SessionStateBuilder::new().with_config(datafusion::prelude::SessionConfig::new().with_target_partitions(4)).with_default_features().with_physical_optimizer_rule(Arc::new(SpbTopKOrder)).build();
        let (a, b) = (SessionContext::new_with_state(state), SessionContext::new());
        a.register_table("t", Arc::new(t)).unwrap();
        b.register_table("t", Arc::new(mem)).unwrap();
        for (sql, col) in [
            ("SELECT k, s FROM t ORDER BY k DESC LIMIT 7", "k DESC"),
            ("SELECT n, k FROM t WHERE s <> 'v3' ORDER BY k LIMIT 7", "k"),
            ("SELECT k, x FROM t ORDER BY x DESC NULLS LAST, k LIMIT 5", "x DESC"),
            ("SELECT g, k FROM t WHERE g IS NOT NULL ORDER BY g, k LIMIT 9", "g"),
            ("SELECT u, k FROM t ORDER BY u DESC, k LIMIT 6", "u DESC"),
            ("SELECT k, s, n FROM t WHERE s <> 'v5' ORDER BY k DESC LIMIT 10 OFFSET 40000", "k DESC"),
        ] {
            assert_eq!(rows(&a, &rt, sql), rows(&b, &rt, sql), "{sql}");
            let plan = rt.block_on(async { a.sql(sql).await.unwrap().create_physical_plan().await.unwrap() });
            let shown = datafusion::physical_plan::displayable(plan.as_ref()).indent(true).to_string();
            let got = shown.split("best_first=").nth(1).map(|r| r.split([',', '\n']).next().unwrap_or(""));
            assert_eq!(got, Some(col), "{sql}: {shown}");
        }
        // the threshold as a row filter: text (DICT blocks: per distinct value), NULLs first
        for sql in [
            "SELECT s, k FROM t WHERE s <> 'v3' ORDER BY s, k LIMIT 6",
            "SELECT s, k FROM t ORDER BY s DESC NULLS FIRST, k LIMIT 6",
            "SELECT n, s, k FROM t ORDER BY n DESC, s, k LIMIT 6",
            "SELECT x, k FROM t ORDER BY x NULLS FIRST, k LIMIT 30",
            "SELECT k, n FROM t ORDER BY n, k DESC LIMIT 4",
            // few rows left by another filter: the threshold is tested on those alone
            "SELECT g, k FROM t WHERE k % 11 = 3 ORDER BY g NULLS FIRST, k LIMIT 8",
            "SELECT x, s FROM t WHERE u < 90000 ORDER BY x DESC NULLS LAST, s LIMIT 8",
            "SELECT u, x FROM t WHERE g = 7 ORDER BY u DESC, x LIMIT 8",
            "SELECT g, u, k FROM t WHERE s = 'v9' ORDER BY g DESC NULLS LAST, u, k LIMIT 8",
        ] {
            assert_eq!(rows(&a, &rt, sql), rows(&b, &rt, sql), "{sql}");
        }
        // the best blocks first: the threshold rules out nearly all others
        let plan = rt.block_on(async { a.sql("SELECT k, s FROM t ORDER BY k DESC LIMIT 7").await.unwrap().create_physical_plan().await.unwrap() });
        rt.block_on(async { datafusion::physical_plan::collect(plan.clone(), a.task_ctx()).await.unwrap() });
        let shown = datafusion::physical_plan::displayable(plan.as_ref()).indent(true).to_string();
        let mut scan = None;
        datafusion::common::tree_node::TreeNode::apply(&plan, |p| {
            if p.downcast_ref::<SpbScanExec>().is_some() {
                scan = p.metrics();
            }
            Ok(TreeNodeRecursion::Continue)
        })
        .unwrap();
        let m = scan.unwrap();
        let (read, skipped) = (m.sum_by_name("blocks_read").unwrap().as_usize(), m.sum_by_name("blocks_skipped").unwrap().as_usize());
        assert!(skipped > 0 && read <= 6, "read {read}, skipped {skipped}: {shown}");
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn a_sample_reads_runs_spread_over_the_table_through_its_filters() {
        let dir = std::env::temp_dir().join(format!("spb_sample_{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&dir);
        std::fs::create_dir_all(&dir).unwrap();
        write(&dir, "p0.spb", 0, 300_000);
        write(&dir, "p1.spb", 300_000, 100_000);
        let t = SpbTable::open_dir(&dir).unwrap();
        let rt = tokio::runtime::Builder::new_multi_thread().worker_threads(4).build().unwrap();
        let ctx = SessionContext::new();
        let keys = |s: SpbScanExec| -> Vec<i64> {
            let mut k: Vec<i64> = rt.block_on(datafusion::physical_plan::collect(Arc::new(s), ctx.task_ctx())).unwrap().iter().flat_map(|b| b.column(0).as_any().downcast_ref::<Int64Array>().unwrap().values().to_vec()).collect();
            k.sort_unstable();
            k
        };
        let (s, read) = t.plan(4, Some(&[0, 4]), &[], None).unwrap().sample(16, 1000).unwrap();
        assert_eq!((read, s.parts.len()), (16_000, 2));
        let all = keys(s);
        assert_eq!(all.len(), 16_000);
        assert!((0..16).all(|i| all.iter().any(|&k| k / 25_000 == i)), "one run in every sixteenth");
        // through filters run on the encoding and as an expression
        let f = [datafusion::prelude::col("k").gt(datafusion::prelude::lit(100_000i64)), datafusion::prelude::col("n").eq(datafusion::prelude::lit(ScalarValue::Utf8View(Some("n3".into()))))];
        let (s, _) = t.plan(4, Some(&[0]), &f, None).unwrap().sample(16, 1000).unwrap();
        let got = keys(s);
        assert!(!got.is_empty() && got.iter().all(|k| *k > 100_000 && k % 7 == 3));
        // more pieces than rows to give: every row once
        let (s, read) = t.plan(4, Some(&[0]), &[], None).unwrap().sample(16, 1 << 20).unwrap();
        assert_eq!((read, keys(s)), (400_000, (0..400_000).collect()));
        assert!(t.plan(4, Some(&[0]), &[], Some(5)).unwrap().sample(16, 1000).is_none());
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn bits_of_picked_rows_spread_over_the_block() {
        let hit = BooleanBuffer::from_iter([true, false, true, true]);
        let m = spread_rows(&[0, 9, 64, 129], &hit, 130);
        assert_eq!((m.len(), m.set_indices().collect::<Vec<_>>()), (130, vec![0, 64, 129]));
    }

    #[test]
    fn a_blocks_cut_keeps_its_top_k_and_ties() {
        let v = [5i64, 1, 9, 1, 7, 3, 3, 3, 8];
        let on = |m: &BooleanBuffer| m.set_indices().collect::<Vec<_>>();
        // k = 3 ascending: 1, 1, then every 3 (a tie at the cut)
        assert_eq!(on(&cut_rows(&v, None, false, 3).unwrap()), vec![1, 3, 5, 6, 7]);
        // descending: 9, 8, 7
        assert_eq!(on(&cut_rows(&v, None, true, 3).unwrap()), vec![2, 4, 8]);
        // within a mask (rows 0, 2, 4, 6, 8 pass): 9 and 8
        let mask = BooleanBuffer::collect_bool(v.len(), |i| i % 2 == 0);
        assert_eq!(on(&cut_rows(&v, Some(&mask), true, 2).unwrap()), vec![2, 8]);
        // no more rows than k: nothing to cut
        assert!(cut_rows(&v, Some(&mask), false, 5).is_none());
        assert!(cut_rows(&v, None, false, 0).is_none());
    }

    #[test]
    fn queries_over_spb_equal_the_same_rows_in_memory() {
        let dir = std::env::temp_dir().join(format!("spb_table_{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&dir);
        std::fs::create_dir_all(&dir).unwrap();
        write(&dir, "p0.spb", 0, 200_000);
        write(&dir, "p1.spb", 200_000, 70_001);
        let rt = tokio::runtime::Builder::new_multi_thread().worker_threads(4).build().unwrap();
        let t = SpbTable::open_dir(&dir).unwrap();
        assert_eq!(t.rows(), 270_001);
        // the reference: the same rows as a memory table
        let all: Vec<RecordBatch> = t.files.iter().flat_map(|f| (0..f.blocks()).map(|b| f.read_batch(b, &[0, 1, 2, 3, 4, 5], &t.schema).unwrap()).collect::<Vec<_>>()).collect();
        let mem = datafusion::datasource::MemTable::try_new(t.schema.clone(), vec![all]).unwrap();
        let (a, b) = (SessionContext::new(), SessionContext::new());
        a.register_table("t", Arc::new(t.clone())).unwrap();
        b.register_table("t", Arc::new(mem)).unwrap();
        for sql in [
            "SELECT COUNT(*), MIN(k), MAX(k), MIN(u), MAX(u), SUM(g), MIN(x), MAX(x) FROM t",
            "SELECT COUNT(*) FROM t WHERE k = 123456",
            "SELECT COUNT(*), SUM(k) FROM t WHERE k BETWEEN 65000 AND 140000",
            "SELECT COUNT(*) FROM t WHERE k IN (5, 70000, 269999, 999999)",
            "SELECT COUNT(*) FROM t WHERE k > 269990 OR k < 3",
            "SELECT COUNT(*) FROM t WHERE u > 18446744073709551000",
            "SELECT COUNT(*) FROM t WHERE x < 10.0",
            "SELECT g, COUNT(*) FROM t WHERE g IS NOT NULL GROUP BY g ORDER BY g LIMIT 5",
            "SELECT s, COUNT(*) FROM t GROUP BY s ORDER BY 2 DESC, 1 LIMIT 5",
            "SELECT COUNT(*) FROM t WHERE s IS NULL",
            "SELECT k, s FROM t WHERE k >= 269995 ORDER BY k",
            "SELECT COUNT(*) FROM t WHERE g = 1000",
            // filters run in the scan (late materialization): text, functions, NULLs, OR
            // across columns, with and without integer comparisons, selected or not
            "SELECT k, s FROM t WHERE s LIKE '%7%' AND k > 260000 ORDER BY k LIMIT 20",
            "SELECT COUNT(*) FROM t WHERE s LIKE '%1%'",
            "SELECT COUNT(*), SUM(k) FROM t WHERE length(s) > 3 OR g < 5",
            "SELECT COUNT(*) FROM t WHERE g + 1 > 100",
            "SELECT k FROM t WHERE k % 9973 = 0 AND (s IS NULL OR s <> 'x') ORDER BY k",
            "SELECT * FROM t WHERE s LIKE '%99%' ORDER BY k DESC LIMIT 7",
            "SELECT MIN(x), MAX(u) FROM t WHERE upper(s) LIKE '%5%'",
            "SELECT n, COUNT(*) FROM t WHERE n LIKE '%3%' AND s <> 'v1' GROUP BY n",
            "SELECT COUNT(*) FROM t WHERE s NOT LIKE '%1%'",
            "SELECT COUNT(*), MIN(k) FROM t WHERE s NOT LIKE '%v2%' AND n LIKE '%n4%'",
            "SELECT COUNT(*) FROM t WHERE s LIKE '%v_1%' OR s LIKE 'v3%'",
            "SELECT COUNT(*), MIN(k) FROM t WHERE s LIKE 'v3%'",
            "SELECT COUNT(*), MAX(k) FROM t WHERE s NOT LIKE '%7' AND n LIKE 'n%4%'",
            "SELECT COUNT(*), MIN(k) FROM t WHERE s LIKE 'v%2%1' OR s IS NULL",
            "SELECT COUNT(*), MIN(k) FROM t WHERE s <> 'v7' AND 'n4' <> n",
            "SELECT COUNT(*), MIN(k) FROM t WHERE s = 'v'",
            "SELECT k, s, n FROM t WHERE s = 'v7' AND k % 3 = 0 ORDER BY k LIMIT 50",
            "SELECT COUNT(*), MAX(s) FROM t WHERE s <> '' AND n = ''",
            "SELECT COUNT(*) FROM t WHERE '' <> s",
            "SELECT s, n, x FROM t WHERE k % 101 = 7 AND s LIKE '%v1%' ORDER BY k",
        ] {
            assert_eq!(rows(&a, &rt, sql), rows(&b, &rt, sql), "{sql}");
        }
        // pruning: one block of the 5 holds k = 123456
        let plan = rt.block_on(async { a.sql("SELECT k FROM t WHERE k = 123456").await.unwrap().create_physical_plan().await.unwrap() });
        let shown = datafusion::physical_plan::displayable(plan.as_ref()).indent(true).to_string();
        assert!(shown.contains("blocks=1,"), "{shown}");
        // a LIKE runs in the scan, not above it
        let plan = rt.block_on(async { a.sql("SELECT k FROM t WHERE s LIKE '%7%'").await.unwrap().create_physical_plan().await.unwrap() });
        let shown = datafusion::physical_plan::displayable(plan.as_ref()).indent(true).to_string();
        assert!(shown.contains("filter=") && !shown.contains("FilterExec"), "{shown}");
        // a top-k hands its cut-off down to skip blocks; answers as without it
        for sql in ["SELECT * FROM t ORDER BY k DESC LIMIT 5", "SELECT k, s FROM t WHERE s LIKE '%3%' ORDER BY k LIMIT 4", "SELECT g FROM t ORDER BY g NULLS FIRST LIMIT 3"] {
            assert_eq!(rows(&a, &rt, sql), rows(&b, &rt, sql), "{sql}");
        }
        let plan = rt.block_on(async { a.sql("SELECT * FROM t ORDER BY k DESC LIMIT 5").await.unwrap().create_physical_plan().await.unwrap() });
        let shown = datafusion::physical_plan::displayable(plan.as_ref()).indent(true).to_string();
        assert!(shown.contains("skip_by=["), "{shown}");
        // COUNT(*) from statistics: no scan at all
        let plan = rt.block_on(async { a.sql("SELECT COUNT(*) FROM t").await.unwrap().create_physical_plan().await.unwrap() });
        assert!(!datafusion::physical_plan::displayable(plan.as_ref()).indent(true).to_string().contains("SpbScanExec"));
        // a subset of the columns (the text-code tables need it)
        let sub = t.with_schema(Arc::new(t.schema.project(&[4, 0]).unwrap())).unwrap();
        let c = SessionContext::new();
        c.register_table("t", Arc::new(sub)).unwrap();
        assert_eq!(rows(&c, &rt, "SELECT MAX(k), COUNT(s) FROM t"), rows(&b, &rt, "SELECT MAX(k), COUNT(s) FROM t"));
        let _ = std::fs::remove_dir_all(&dir);
    }

    /// Decimals of every width: filters, order, totals and groups as over the same rows in
    /// memory, those of up to 18 digits filtered on the stored whole numbers.
    #[test]
    fn decimals_answer_as_the_same_rows_in_memory() {
        let dir = std::env::temp_dir().join(format!("spb_decimal_{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&dir);
        std::fs::create_dir_all(&dir).unwrap();
        let f = |n: &str, t: DataType, null: bool| Field::new(n, t, null);
        let schema = Arc::new(Schema::new(vec![
            f("k", DataType::Int64, false),
            f("p", DataType::Decimal128(18, 2), true),
            f("q", DataType::Decimal64(12, 4), false),
            f("s", DataType::Decimal32(7, 2), true),
            f("z", DataType::Decimal256(15, 3), false),
            f("w", DataType::Decimal128(38, 6), true),
            f("h", DataType::Decimal256(60, 3), true),
        ]));
        let part = |name: &str, from: i64, n: i64| {
            let r = from..from + n;
            let some = |i: i64, m: i64| i % m != 0;
            let b = RecordBatch::try_new(
                schema.clone(),
                vec![
                    Arc::new(Int64Array::from_iter_values(r.clone())),
                    Arc::new(Decimal128Array::from_iter(r.clone().map(|i| some(i, 11).then_some((i * 37 % 200_000 - 100_000) as i128))).with_precision_and_scale(18, 2).unwrap()),
                    Arc::new(Decimal64Array::from_iter_values(r.clone().map(|i| i * 7919 % 1_000_000)).with_precision_and_scale(12, 4).unwrap()),
                    Arc::new(Decimal32Array::from_iter(r.clone().map(|i| some(i, 5).then_some((i % 900 - 450) as i32))).with_precision_and_scale(7, 2).unwrap()),
                    Arc::new(Decimal256Array::from_iter_values(r.clone().map(|i| i256::from_i128((i / 1000 - 40) as i128))).with_precision_and_scale(15, 3).unwrap()),
                    Arc::new(Decimal128Array::from_iter(r.clone().map(|i| some(i, 13).then_some((i as i128 - 1000) * 10i128.pow(if i % 2 == 0 { 25 } else { 3 })))).with_precision_and_scale(38, 6).unwrap()),
                    Arc::new(Decimal256Array::from_iter(r.map(|i| some(i, 17).then(|| i256::from_i128(i as i128 % 5000).wrapping_mul(i256::from_i128(10i128.pow(38)))))).with_precision_and_scale(60, 3).unwrap()),
                ],
            )
            .unwrap();
            let mut w = super::super::file::Writer::create(&dir.join(name), schema.clone()).unwrap();
            w.write(&b).unwrap();
            w.finish().unwrap();
            b
        };
        let all = vec![part("p0.spb", 0, 150_000), part("p1.spb", 150_000, 30_001)];
        let rt = tokio::runtime::Builder::new_multi_thread().worker_threads(4).build().unwrap();
        let t = SpbTable::open_dir(&dir).unwrap();
        assert_eq!(t.schema.fields(), schema.fields());
        let mem = datafusion::datasource::MemTable::try_new(schema.clone(), vec![all]).unwrap();
        let state = datafusion::execution::SessionStateBuilder::new_from_existing(crate::sql::files::session_state(Default::default(), Default::default()));
        let (a, b) = (SessionContext::new_with_state(state.build()), SessionContext::new_with_state(crate::sql::files::session_state(Default::default(), Default::default())));
        a.register_table("t", Arc::new(t)).unwrap();
        b.register_table("t", Arc::new(mem)).unwrap();
        let plan = |sql: &str| {
            let p = rt.block_on(async { a.sql(sql).await.unwrap().create_physical_plan().await.unwrap() });
            datafusion::physical_plan::displayable(p.as_ref()).indent(false).to_string()
        };
        // (query, answered from the blocks, filters run on the stored integers)
        for (sql, blocks, ints) in [
            ("SELECT COUNT(*), SUM(k) FROM t WHERE p > 10.5", true, 1),
            ("SELECT COUNT(*), SUM(k) FROM t WHERE p > 10", true, 1),
            ("SELECT COUNT(*), SUM(k) FROM t WHERE p <= -0.01", true, 1),
            ("SELECT COUNT(*), SUM(k) FROM t WHERE 12.34 = p", true, 1),
            // more digits than the column has: between two of its values, also below zero
            ("SELECT COUNT(*), SUM(k) FROM t WHERE p > CAST(10.505 AS DECIMAL(10,3))", true, 1),
            ("SELECT COUNT(*), SUM(k) FROM t WHERE p >= CAST(-10.505 AS DECIMAL(10,3))", true, 1),
            ("SELECT COUNT(*), SUM(k) FROM t WHERE p < CAST(-10.505 AS DECIMAL(10,3))", true, 1),
            ("SELECT COUNT(*), SUM(k) FROM t WHERE p = CAST(10.505 AS DECIMAL(10,3))", false, 0),
            ("SELECT COUNT(*), SUM(k) FROM t WHERE p <> CAST(10.505 AS DECIMAL(10,3))", false, 0),
            ("SELECT COUNT(*), SUM(k) FROM t WHERE p BETWEEN -1.5 AND 2.5 AND q IN (0.1, 0.5, 8.3)", true, 3),
            ("SELECT COUNT(*), SUM(k) FROM t WHERE p <> 1.11 AND s < 3 AND z >= 0.05", true, 3),
            // past what the type holds
            ("SELECT COUNT(*) FROM t WHERE s < CAST('99999999999999999999.5' AS DECIMAL(30,1))", false, 0),
            ("SELECT SUM(p), AVG(p), MIN(p), MAX(p), COUNT(p) FROM t", true, 0),
            ("SELECT SUM(p), AVG(p), MIN(p), MAX(p), COUNT(p) FROM t WHERE k % 2 = 0", false, 0),
            ("SELECT SUM(p), AVG(p), MIN(p), MAX(p), COUNT(p) FROM t WHERE k > 70000 AND p > 0", true, 2),
            ("SELECT SUM(z), AVG(z), MIN(z), MAX(z) FROM t", true, 0),
            ("SELECT SUM(q), AVG(q), SUM(s), AVG(s), MIN(s), MAX(q) FROM t", false, 0),
            ("SELECT SUM(p) FROM t WHERE k < 0", true, 1),
            // casts and sums of other values: not the stored integers
            ("SELECT ROUND(SUM(CAST(p AS DOUBLE)), 2) FROM t", false, 0),
            ("SELECT SUM(CAST(p AS BIGINT)) FROM t", false, 0),
            ("SELECT SUM(CAST(CAST(p AS BIGINT) AS DOUBLE)) FROM t", false, 0),
            ("SELECT SUM(p + 1) AS a FROM t", false, 0),
            ("SELECT SUM(CAST(p AS BIGINT) + 1) AS b FROM t", false, 0),
            ("SELECT SUM(p * q), SUM(p - s) FROM t", false, 0),
            ("SELECT SUM(w), MIN(w), MAX(w), COUNT(w), MIN(h), MAX(h), COUNT(h) FROM t", false, 0),
            ("SELECT COUNT(*), SUM(k) FROM t WHERE w > 500 AND h > 7", false, 0),
            ("SELECT k, w, h FROM t WHERE w = 0.069 OR k = 77 ORDER BY k", false, 0),
            ("SELECT * FROM t WHERE k % 9973 = 5 ORDER BY k", false, 0),
            ("SELECT p, COUNT(*), SUM(p) FROM t WHERE p > 900 GROUP BY p ORDER BY p LIMIT 9", false, 1),
            ("SELECT k % 7, SUM(p), AVG(w) FROM t GROUP BY 1 ORDER BY 1", false, 0),
            // top-k, where digits after the point decide
            ("SELECT p, k FROM t WHERE p IS NOT NULL ORDER BY p DESC, k LIMIT 25", false, 0),
            ("SELECT p FROM t ORDER BY p NULLS LAST LIMIT 7", false, 0),
            ("SELECT q FROM t ORDER BY q DESC LIMIT 7", false, 0),
            ("SELECT w FROM t ORDER BY w DESC NULLS LAST LIMIT 7", false, 0),
        ] {
            assert_eq!(rows(&a, &rt, sql), rows(&b, &rt, sql), "{sql}");
            let shown = plan(sql);
            assert_eq!(shown.contains("SpbAggExec"), blocks, "{sql}\n{shown}");
            assert!(ints == 0 && !shown.contains("filters=") || ints == 0 && blocks || shown.contains(&format!("filters={ints}")), "{sql}\n{shown}");
        }
        // blocks ruled out by the stored bounds (z grows with k)
        assert!(plan("SELECT k FROM t WHERE z > 0.139").contains("blocks=1,"), "{}", plan("SELECT k FROM t WHERE z > 0.139"));
        let _ = std::fs::remove_dir_all(&dir);
    }
}

/// SPEEDYDB_TOPK_CUT=off: blocks under a top-k pass on every row that passes the filters.
fn topk_cut_enabled() -> bool {
    static ON: std::sync::OnceLock<bool> = std::sync::OnceLock::new();
    *ON.get_or_init(|| !matches!(std::env::var("SPEEDYDB_TOPK_CUT").as_deref(), Ok("off") | Ok("0")))
}

/// The rows of a block a top-k of `k` on key `v` can take: those (of `mask`) at or better than
/// the k-th best key, ties included (a later sort key may decide between them). Any row of
/// the final top-k is among them: fewer than k rows anywhere, so fewer than k in its block,
/// come before it. None when at most k rows pass anyway.
fn cut_rows(v: &[i64], mask: Option<&BooleanBuffer>, desc: bool, k: usize) -> Option<BooleanBuffer> {
    let mut keys: Vec<i64> = match mask {
        Some(m) => m.set_indices().map(|i| v[i]).collect(),
        None => v.to_vec(),
    };
    if k == 0 || keys.len() <= k {
        return None;
    }
    let t = if desc { *keys.select_nth_unstable_by(k - 1, |x, y| y.cmp(x)).1 } else { *keys.select_nth_unstable(k - 1).1 };
    let m = BooleanBuffer::collect_bool(v.len(), |i| if desc { v[i] >= t } else { v[i] <= t });
    Some(match mask {
        Some(old) => old & &m,
        None => m,
    })
}

// ---- top-k: blocks best first ------------------------------------------------------------

/// Deals an SPB scan's blocks best first under a top-k (`SortExec` with a fetch) whose first
/// sort key is one of the scan's integer-like or float columns, reached through projections,
/// filters, batch coalescing and repartitioning (`SpbScanExec::ordered`). Answers do not
/// change: the scan claims no order, and the top-k sorts what it gets.
/// SPEEDYDB_TOPK_ORDER=off leaves the blocks in table order.
#[derive(Debug, Default)]
pub struct SpbTopKOrder;

fn topk_order_enabled() -> bool {
    static ON: std::sync::OnceLock<bool> = std::sync::OnceLock::new();
    *ON.get_or_init(|| !matches!(std::env::var("SPEEDYDB_TOPK_ORDER").as_deref(), Ok("off") | Ok("0")))
}

/// `plan` with the SPB scan under it ordered for output column `col`, or None.
/// `cut`: the top-k's k while no node between it and the scan drops rows.
fn order_below(plan: &Arc<dyn ExecutionPlan>, col: usize, desc: bool, cut: Option<usize>) -> Option<Arc<dyn ExecutionPlan>> {
    use datafusion::physical_expr::expressions::Column as PCol;
    use datafusion::physical_plan::coalesce_partitions::CoalescePartitionsExec;
    use datafusion::physical_plan::filter::FilterExec;
    use datafusion::physical_plan::projection::ProjectionExec;
    use datafusion::physical_plan::repartition::RepartitionExec;
    if let Some(s) = plan.downcast_ref::<SpbScanExec>() {
        return s.ordered(col, desc, cut).map(|s| Arc::new(s) as Arc<dyn ExecutionPlan>);
    }
    let mut cut = cut;
    let below = if let Some(p) = plan.downcast_ref::<ProjectionExec>() {
        p.expr().get(col)?.expr.downcast_ref::<PCol>()?.index()
    } else if let Some(f) = plan.downcast_ref::<FilterExec>() {
        cut = None;
        match f.projection() {
            None => col,
            Some(pr) => *pr.get(col)?,
        }
    } else if plan.name() == "CoalesceBatchesExec" || plan.downcast_ref::<RepartitionExec>().is_some() || plan.downcast_ref::<CoalescePartitionsExec>().is_some() {
        col
    } else {
        return None;
    };
    let [child] = &plan.children()[..] else { return None };
    let new = order_below(child, below, desc, cut)?;
    #[allow(deprecated)]
    plan.clone().with_new_children(vec![new]).ok()
}

impl datafusion::physical_optimizer::PhysicalOptimizerRule for SpbTopKOrder {
    fn optimize(&self, plan: Arc<dyn ExecutionPlan>, _config: &datafusion::config::ConfigOptions) -> DFResult<Arc<dyn ExecutionPlan>> {
        use datafusion::common::tree_node::{Transformed, TreeNode};
        use datafusion::physical_expr::expressions::Column as PCol;
        use datafusion::physical_plan::sorts::sort::SortExec;
        if !topk_order_enabled() {
            return Ok(plan);
        }
        Ok(plan
            .transform_down(|p| {
                if let Some(s) = p.downcast_ref::<SortExec>()
                    && s.fetch().is_some()
                    && let first = s.expr().first()
                    && let Some(c) = first.expr.downcast_ref::<PCol>()
                    && let Some(new) = order_below(s.input(), c.index(), first.options.descending, s.fetch())
                {
                    #[allow(deprecated)]
                    let node = p.clone().with_new_children(vec![new])?;
                    return Ok(Transformed::new(node, true, TreeNodeRecursion::Jump));
                }
                Ok(Transformed::no(p))
            })?
            .data)
    }
    fn name(&self) -> &str {
        "spb_topk_best_blocks_first"
    }
    fn schema_check(&self) -> bool {
        true
    }
}

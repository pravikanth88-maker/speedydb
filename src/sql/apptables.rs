//! SQL over application tables (`crate::rows`): creating them, reading them, and INSERT, UPDATE
//! and DELETE.
//!
//! `CREATE TABLE` makes one when it states a rule only they keep (a key, UNIQUE, CHECK, DEFAULT) or
//! has no time column; every other table is a column table, as before.
//!
//! UPDATE and DELETE find their rows with an ordinary query over the same table with one more
//! column, the row number (`rowids.<table>`), so any condition, join or subquery works.

use std::sync::Arc;

use async_trait::async_trait;
use datafusion::arrow::array::*;
use datafusion::arrow::buffer::OffsetBuffer;
use datafusion::arrow::compute::{cast_with_options, CastOptions};
use datafusion::arrow::datatypes::{DataType, Field, Schema, SchemaRef, TimeUnit};
use datafusion::catalog::{MemorySchemaProvider, SchemaProvider, Session as DfSession, TableProvider};
use datafusion::common::{DFSchema, Result as DFResult, ScalarValue};
use datafusion::datasource::TableType;
use datafusion::error::DataFusionError;
use datafusion::logical_expr::{Expr, Operator, TableProviderFilterPushDown};
use datafusion::physical_plan::streaming::{PartitionStream, StreamingTableExec};
use datafusion::physical_plan::stream::RecordBatchStreamAdapter;
use datafusion::physical_plan::{ExecutionPlan, SendableRecordBatchStream};
use datafusion::sql::sqlparser::ast::{AlterTableOperation, DeferrableInitial, Assignment, AssignmentTarget, ColumnOption, ConflictTarget, CreateTable, CreateTableOptions, ForeignKeyConstraint, GeneratedAs, OnConflictAction, OnInsert, ReferentialAction, SelectItem, SequenceOptions, Expr as AExpr, FromTable, GroupByExpr, Ident, LimitClause, NonBlock, NullsDistinctOption, ObjectName, ObjectType, OrderByKind, OrderByOptions, Query, SetExpr, Statement, TableAlias, TableConstraint, TableFactor, TableObject, UpdateTableFromKind};

use super::functions::lending;
use super::pgforms::{self, JSONB, UUID, marked};
use crate::plpg::{ON_DELETE, ON_INSERT, ON_UPDATE};
use super::{DFStatement, SqlEngine, SqlOutput};
use super::partial;
use crate::rows::cond::Cond;
use crate::rows::value::{Row, Type, Value};
use crate::rows::{Column, Defer, Index, Meta, Pointer, RowError, Seq, Source, Store, Table, Then, Txn, View, json};

tokio::task_local! {
    /// What the running statement reads: one moment for all its tables.
    pub static VIEW: View;
}

/// The column that holds the row number in `rowids.<table>`.
const ROWID: &str = "__rowid";
pub(super) const ROWIDS: &str = "rowids";

type Res<T> = Result<T, RowError>;

fn arrow_type(t: Type) -> DataType {
    match t {
        Type::Bool => DataType::Boolean,
        Type::Int(2) => DataType::Int16,
        Type::Int(4) => DataType::Int32,
        Type::Int(_) => DataType::Int64,
        Type::Float(4) => DataType::Float32,
        Type::Float(_) => DataType::Float64,
        Type::Dec(p, s) => DataType::Decimal128(p, s),
        Type::Date => DataType::Date32,
        Type::Time(z) => DataType::Timestamp(TimeUnit::Microsecond, z.then(|| "+00:00".into())),
        Type::Text | Type::Json | Type::Uuid => DataType::Utf8,
        Type::Bytes => DataType::Binary,
        Type::List(_) => DataType::List(Arc::new(Field::new_list_field(arrow_type(t.item().unwrap_or(Type::Text)), true))),
    }
}

fn row_type(t: &DataType) -> Option<Type> {
    Some(match t {
        DataType::Boolean => Type::Bool,
        DataType::Int8 | DataType::Int16 => Type::Int(2),
        DataType::Int32 => Type::Int(4),
        DataType::Int64 => Type::Int(8),
        DataType::Float32 => Type::Float(4),
        DataType::Float64 => Type::Float(8),
        DataType::Decimal128(p, s) => Type::Dec(*p, *s),
        DataType::Date32 => Type::Date,
        DataType::Timestamp(_, z) => Type::Time(z.is_some()),
        DataType::Utf8 | DataType::LargeUtf8 | DataType::Utf8View => Type::Text,
        DataType::Binary | DataType::LargeBinary | DataType::BinaryView => Type::Bytes,
        DataType::List(f) | DataType::LargeList(f) => row_type(f.data_type())?.list()?,
        _ => return None,
    })
}

pub(super) fn schema_of(m: &Meta, with_ids: bool) -> SchemaRef {
    let mut f: Vec<Field> = m.columns.iter().enumerate().map(|(i, c)| {
        let f = Field::new(&c.name, arrow_type(c.ty), !(c.not_null || m.indexes.iter().any(|x| x.primary && x.columns.contains(&i))));
        match c.ty {
            Type::Json => marked(f, JSONB),
            Type::Uuid => marked(f, UUID),
            // (their arrays, and VARCHAR's, as PostgreSQL numbers them)
            Type::List(_) => match c.ty.item() {
                Some(Type::Json) => marked(f, "3807"),
                Some(Type::Uuid) => marked(f, "2951"),
                _ if c.most > 0 => marked(f, "1015"),
                _ => f,
            },
            _ if c.most > 0 => f.with_metadata(std::collections::HashMap::from([(pgforms::LENGTH.to_string(), c.most.to_string())])),
            _ => f,
        }
    }).collect();
    if with_ids {
        f.push(Field::new(ROWID, DataType::Int64, false));
    }
    Arc::new(Schema::new(f))
}

/// The columns `cols` of `rows`; a column past the last is the row number.
pub(super) fn to_batch(schema: &SchemaRef, cols: &[usize], rows: &[(u64, Row)]) -> DFResult<RecordBatch> {
    let arrays = cols
        .iter()
        .zip(schema.fields())
        .map(|(&c, f)| {
            if f.name() == ROWID {
                return Ok(Arc::new(Int64Array::from_iter_values(rows.iter().map(|r| r.0 as i64))) as ArrayRef);
            }
            to_array(f.data_type(), rows.iter().map(|r| &r.1[c]), rows.len())
        })
        .collect::<DFResult<Vec<_>>>()?;
    Ok(RecordBatch::try_new_with_options(schema.clone(), arrays, &RecordBatchOptions::new().with_row_count(Some(rows.len())))?)
}

/// `n` values as an array of type `t`.
fn to_array<'a>(t: &DataType, values: impl Iterator<Item = &'a Value>, n: usize) -> DFResult<ArrayRef> {
    macro_rules! col {
        ($b:expr, $p:pat => $x:expr) => {{
            let mut b = $b;
            for v in values {
                match v {
                    $p => b.append_value($x),
                    _ => b.append_null(),
                }
            }
            Arc::new(b.finish()) as ArrayRef
        }};
    }
    Ok(match t {
        DataType::Boolean => col!(BooleanBuilder::with_capacity(n), Value::Bool(x) => *x),
        DataType::Int16 => col!(Int16Builder::with_capacity(n), Value::Int(x) => *x as i16),
        DataType::Int32 => col!(Int32Builder::with_capacity(n), Value::Int(x) => *x as i32),
        DataType::Int64 => col!(Int64Builder::with_capacity(n), Value::Int(x) => *x),
        DataType::Float32 => col!(Float32Builder::with_capacity(n), Value::Float(x) => *x as f32),
        DataType::Float64 => col!(Float64Builder::with_capacity(n), Value::Float(x) => *x),
        DataType::Decimal128(..) => col!(Decimal128Builder::with_capacity(n).with_data_type(t.clone()), Value::Dec(x) => *x),
        DataType::Date32 => col!(Date32Builder::with_capacity(n), Value::Date(x) => *x),
        DataType::Timestamp(..) => col!(TimestampMicrosecondBuilder::with_capacity(n).with_data_type(t.clone()), Value::Time(x) => *x),
        DataType::Utf8 => col!(StringBuilder::new(), Value::Text(x) => x),
        DataType::Binary => col!(BinaryBuilder::new(), Value::Bytes(x) => x),
        DataType::List(f) => {
            let (mut items, mut lengths, mut there): (Vec<&Value>, _, _) = (Vec::new(), Vec::with_capacity(n), Vec::with_capacity(n));
            for v in values {
                let l: &[Value] = if let Value::List(l) = v { l } else { &[] };
                items.extend(l);
                lengths.push(l.len());
                there.push(!v.is_null());
            }
            let k = items.len();
            let inner = to_array(f.data_type(), items.into_iter(), k)?;
            Arc::new(ListArray::try_new(f.clone(), OffsetBuffer::from_lengths(lengths), inner, Some(there.into()))?)
        }
        t => return Err(DataFusionError::Internal(format!("application table column of type {t}"))),
    })
}

/// Arrays, as lists or as text (`{1,2,NULL}`), of values of type `t`.
fn to_lists(a: &ArrayRef, t: Type) -> Result<Vec<Value>, String> {
    use datafusion::arrow::array::AsArray;
    let list = match a.data_type() {
        DataType::Null => return Ok(vec![Value::Null; a.len()]),
        DataType::Utf8 | DataType::LargeUtf8 | DataType::Utf8View => {
            let a = cast_with_options(a, &DataType::Utf8, &CastOptions::default()).map_err(|e| e.to_string())?;
            let (mut items, mut ends) = (Vec::new(), Vec::new());
            for x in a.as_string::<i32>() {
                if let Some(x) = x {
                    items.extend(pgforms::list_items(x).ok_or_else(|| if x.trim_start().starts_with("{{") { "\u{1}0A000\u{1}arrays of arrays are not supported\u{1}".into() } else { format!("\u{1}22P02\u{1}malformed array literal: \"{x}\"\u{1}") })?);
                }
                ends.push(x.map(|_| items.len()));
            }
            let values = to_values(&(Arc::new(StringArray::from(items)) as ArrayRef), t)?;
            let mut from = 0;
            return Ok(ends.into_iter().map(|e| e.map_or(Value::Null, |e| Value::List(values[std::mem::replace(&mut from, e)..e].into()))).collect());
        }
        DataType::List(_) => a.clone(),
        DataType::LargeList(f) | DataType::FixedSizeList(f, _) => cast_with_options(a, &DataType::List(f.clone()), &CastOptions::default()).map_err(|e| e.to_string())?,
        o => return Err(format!("a value of type {o} is no array")),
    };
    let l = list.as_list::<i32>();
    if matches!(l.values().data_type(), DataType::List(_) | DataType::LargeList(_)) {
        return Err("arrays of arrays are not supported".into());
    }
    let (from, to) = (l.value_offsets()[0] as usize, l.value_offsets()[l.len()] as usize);
    let values = if l.values().data_type().is_null() { vec![Value::Null; to - from] } else { to_values(&l.values().slice(from, to - from), t)? };
    Ok((0..l.len()).map(|i| if l.is_null(i) { Value::Null } else { Value::List(values[l.value_offsets()[i] as usize - from..l.value_offsets()[i + 1] as usize - from].into()) }).collect())
}

/// Doubles as the digits they are written with: 1.005 is 1.01 in a NUMERIC(10, 2), as in PostgreSQL,
/// though the nearest double is a little less than 1.005.
pub(super) fn as_written(a: &ArrayRef) -> Option<ArrayRef> {
    let texts: StringArray = match a.data_type() {
        DataType::Float64 => a.as_any().downcast_ref::<Float64Array>()?.iter().map(|x| x.map(|x| x.to_string())).collect(),
        DataType::Float32 => a.as_any().downcast_ref::<Float32Array>()?.iter().map(|x| x.map(|x| x.to_string())).collect(),
        _ => return None,
    };
    Some(Arc::new(texts))
}

/// The day of `2026-05-01 +00` or `2026-05-01 12:00:00`; other texts as they are.
pub fn day(t: &str) -> &str {
    let date = |d: &str| d.bytes().enumerate().all(|(i, b)| if i == 4 || i == 7 { b == b'-' } else { b.is_ascii_digit() });
    match (t.get(..10), t.get(10..)) {
        (Some(d), Some(rest)) if date(d) && rest.starts_with([' ', 'T']) && rest[1..].bytes().all(|b| b.is_ascii_digit() || b":.+-Z".contains(&b)) => d,
        _ => t,
    }
}

/// `a` as values of a column of type `t`; what does not fit is an error, not NULL.
fn to_values(a: &ArrayRef, t: Type) -> Result<Vec<Value>, String> {
    if let Some(of) = t.item() {
        return to_lists(a, of);
    }
    let ty = arrow_type(t);
    let written = match ty {
        DataType::Decimal128(..) => as_written(a),
        DataType::Binary if matches!(a.data_type(), DataType::Utf8 | DataType::Utf8View | DataType::LargeUtf8) => {
            let t = cast_with_options(a, &DataType::Utf8, &CastOptions::default()).map_err(|e| e.to_string())?;
            let t = t.as_any().downcast_ref::<StringArray>().ok_or("unexpected column type")?;
            let t = t.iter().map(|x| x.map(crate::copy::bytea).transpose()).collect::<Result<Vec<_>, _>>().map_err(|(c, m)| format!("\u{1}{c}\u{1}{m}\u{1}"))?;
            Some(Arc::new(BinaryArray::from_iter(t)) as ArrayRef)
        }
        // (a day written with a time or a zone, as drivers do, is that day)
        DataType::Date32 if matches!(a.data_type(), DataType::Utf8 | DataType::Utf8View | DataType::LargeUtf8) => {
            let t = cast_with_options(a, &DataType::Utf8, &CastOptions::default()).map_err(|e| e.to_string())?;
            let t = t.as_any().downcast_ref::<StringArray>().ok_or("unexpected column type")?;
            Some(Arc::new(t.iter().map(|x| x.map(day)).collect::<StringArray>()) as ArrayRef)
        }
        _ => None,
    };
    let a = written.as_ref().unwrap_or(a);
    let a = if *a.data_type() == ty { a.clone() } else { cast_with_options(a, &ty, &CastOptions { safe: false, ..Default::default() }).map_err(|e| e.to_string())? };
    macro_rules! vals {
        ($t:ty, $f:expr) => {
            a.as_any().downcast_ref::<$t>().ok_or("unexpected column type")?.iter().map(|x| x.map_or(Value::Null, $f)).collect()
        };
    }
    if matches!(t, Type::Json | Type::Uuid) {
        let a = a.as_any().downcast_ref::<StringArray>().ok_or("unexpected column type")?;
        return a.iter().map(|x| x.map_or(Ok(Value::Null), |x| if t == Type::Uuid { json::uuid(x) } else { json::parse(x).map(|j| j.to_string()) }.map(|x| Value::Text(x.into())))).collect();
    }
    Ok(match ty {
        DataType::Boolean => vals!(BooleanArray, Value::Bool),
        DataType::Int16 => vals!(Int16Array, |x| Value::Int(x as i64)),
        DataType::Int32 => vals!(Int32Array, |x| Value::Int(x as i64)),
        DataType::Int64 => vals!(Int64Array, Value::Int),
        DataType::Float32 => vals!(Float32Array, |x| Value::Float(x as f64)),
        DataType::Float64 => vals!(Float64Array, Value::Float),
        DataType::Decimal128(..) => vals!(Decimal128Array, Value::Dec),
        DataType::Date32 => vals!(Date32Array, Value::Date),
        DataType::Timestamp(..) => vals!(TimestampMicrosecondArray, Value::Time),
        DataType::Utf8 => vals!(StringArray, |x: &str| Value::Text(x.into())),
        DataType::Binary => vals!(BinaryArray, |x: &[u8]| Value::Bytes(x.into())),
        t => return Err(format!("unsupported type {t}")),
    })
}

/// One row's values, and the row that values make.
pub(super) fn scalars_of(m: &Meta, r: &Row) -> Res<Vec<ScalarValue>> {
    let s = Arc::new(Schema::new(schema_of(m, false).fields().iter().map(|f| f.as_ref().clone().with_nullable(true)).collect::<Vec<_>>()));
    let b = to_batch(&s, &(0..m.columns.len()).collect::<Vec<_>>(), &[(0, r.clone())]).map_err(|e| e.to_string())?;
    b.columns().iter().map(|c| ScalarValue::try_from_array(c, 0).map_err(|e| RowError::Other(e.to_string()))).collect()
}

pub(super) fn values_of(m: &Meta, v: &[ScalarValue]) -> Res<Row> {
    let vals = v.iter().zip(&m.columns).map(|(v, c)| Ok(cast_to(&v.to_array().map_err(|e| e.to_string())?, c)?.remove(0))).collect::<Res<Vec<_>>>()?;
    Ok(vals.into())
}

/// An application table, or (`with_ids`) the same with its row numbers.
pub struct RowsProvider {
    store: Arc<Store>,
    pub table: Arc<Table>,
    schema: SchemaRef,
    with_ids: bool,
    /// The primary key, so that `GROUP BY id` stands for the whole row.
    rules: datafusion::common::Constraints,
}

impl std::fmt::Debug for RowsProvider {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "RowsProvider({})", self.table.meta().name)
    }
}

/// An expression typed, checked and simplified, as the planner does it for a query's.
pub(super) fn ready(state: &datafusion::execution::SessionState, e: Expr, schema: &DFSchema) -> DFResult<Expr> {
    let e = super::decimals::exact_in(e, schema)?;
    // now() and the like become the time of this statement here, as the query optimizer does it
    let cx = datafusion::logical_expr::simplify::SimplifyContext::builder().with_schema(Arc::new(schema.clone())).with_config_options(state.config_options().clone()).with_current_time().build();
    let simple = datafusion::optimizer::simplify_expressions::ExprSimplifier::new(cx);
    simple.coerce(e, schema).and_then(|e| super::checked::checked_in(e, schema)).and_then(|e| simple.simplify(e))
}

/// The rows that the best index finds for columns `fixed` to a value (not yet tested against them); None: no index
/// helps, all rows are to be read (noted for SERIALIZABLE if `all`).
pub(super) fn found(view: &View, table: &Arc<Table>, meta: &Meta, fixed: &[(usize, Value)], facts: &[Cond], with_ids: bool, all: bool) -> Option<Vec<(u64, Row)>> {
    // the index that the fixed columns go furthest into
    let only = view.only.as_ref().filter(|_| !with_ids).and_then(|o| o.get(&table.id)).map(|ids| ids.iter().filter_map(|id| view.get(table, *id).map(|r| (*id, r))).collect());
    if only.is_some() {
        return only;
    }
    let usable = meta.indexes.iter().enumerate().filter(|(_, ix)| ix.is_plain() && ix.only.as_ref().is_none_or(|c| partial::implied(c, facts, fixed)));
    // (`id IN (1, 2)`: one look for each of its values, behind what is fixed)
    let lists: Vec<(usize, Vec<Value>)> = facts.iter().filter_map(partial::one_of).collect();
    let best = usable
        .map(|(i, ix)| {
            let key: Vec<Value> = ix.columns.iter().map_while(|c| fixed.iter().find(|f| f.0 == *c).map(|f| f.1.clone())).collect();
            let list = ix.columns.get(key.len()).and_then(|c| lists.iter().find(|l| l.0 == *c)).map(|l| &l.1);
            (key, i, list)
        })
        .max_by_key(|x| (x.0.len() + x.2.is_some() as usize, x.2.is_none(), meta.indexes[x.1].only.is_some()))
        .filter(|x| !x.0.is_empty() || x.2.is_some() || meta.indexes[x.1].only.is_some());
    let best = best.map(|(key, ix, list)| {
        let keys: Vec<Vec<Value>> = match list {
            Some(l) => l.iter().map(|v| key.iter().chain([v]).cloned().collect()).collect(),
            None => vec![key],
        };
        (keys, ix)
    });
    match &best {
        Some((keys, ix)) => keys.iter().for_each(|k| view.note(table, Some((*ix, k)))),
        None if all => view.note(table, None),
        None => {}
    }
    best.map(|(keys, ix)| keys.iter().flat_map(|k| view.lookup(table, ix, k)).collect())
}

/// `v` as a value of a column, if the column can hold exactly it: `id = 1.5` is left to the filter.
pub(super) fn key_value(v: &ScalarValue, ty: Type) -> Option<Value> {
    let x = v.cast_to(&arrow_type(ty)).ok().filter(|x| x.cast_to(&v.data_type()).is_ok_and(|y| y == *v))?;
    to_values(&x.to_array().ok()?, ty).ok()?.pop().filter(|v| !v.is_null())
}

/// The columns that `filters` fix to one value.
fn fixed(filters: &[Expr], m: &Meta) -> Vec<(usize, Value)> {
    let mut out = Vec::new();
    for f in filters.iter().flat_map(datafusion::logical_expr::utils::split_conjunction) {
        let Expr::BinaryExpr(b) = f else { continue };
        let (Expr::Column(c), Expr::Literal(v, _)) = (match (b.op, &*b.left, &*b.right) {
            (Operator::Eq, l @ Expr::Column(_), r) => (l, r),
            (Operator::Eq, l, r) => (r, l),
            _ => continue,
        }) else {
            continue;
        };
        let Some(i) = m.columns.iter().position(|x| x.name == c.name) else { continue };
        if let Some(v) = key_value(v, m.columns[i].ty) {
            out.push((i, v));
        }
    }
    out
}

#[async_trait]
impl TableProvider for RowsProvider {
    fn schema(&self) -> SchemaRef {
        self.schema.clone()
    }
    fn constraints(&self) -> Option<&datafusion::common::Constraints> {
        Some(&self.rules)
    }
    fn table_type(&self) -> TableType {
        TableType::Base
    }
    fn supports_filters_pushdown(&self, filters: &[&Expr]) -> DFResult<Vec<TableProviderFilterPushDown>> {
        Ok(vec![TableProviderFilterPushDown::Inexact; filters.len()])
    }
    async fn scan(&self, _state: &dyn DfSession, projection: Option<&[usize]>, filters: &[Expr], limit: Option<usize>) -> DFResult<Arc<dyn ExecutionPlan>> {
        let view = VIEW.try_with(View::clone).unwrap_or_else(|_| self.store.view());
        let meta = self.table.meta();
        let cols: Vec<usize> = projection.map_or_else(|| (0..self.schema.fields().len()).collect(), <[usize]>::to_vec);
        let schema = Arc::new(self.schema.project(&cols)?);
        let facts: Vec<Cond> = filters.iter().flat_map(|f| partial::facts(f, &meta)).collect();
        let mut fixed = fixed(filters, &meta);
        fixed.extend(partial::fixed(&facts));
        let found = found(&view, &self.table, &meta, &fixed, &facts, self.with_ids, true);
        let part = Part { schema: schema.clone(), cols, table: self.table.clone(), view, found: found.map(Arc::new) };
        Ok(Arc::new(StreamingTableExec::try_new(schema, vec![Arc::new(part)], None, vec![], false, limit)?))
    }
}

struct Part {
    schema: SchemaRef,
    cols: Vec<usize>,
    table: Arc<Table>,
    view: View,
    found: Option<Arc<Vec<(u64, Row)>>>,
}

impl std::fmt::Debug for Part {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "{}", if self.found.is_some() { "index" } else { "all rows" })
    }
}

impl PartitionStream for Part {
    fn schema(&self) -> &SchemaRef {
        &self.schema
    }
    fn execute(&self, _ctx: Arc<datafusion::execution::TaskContext>) -> SendableRecordBatchStream {
        let (schema, cols) = (self.schema.clone(), self.cols.clone());
        let stream: futures::stream::BoxStream<'static, DFResult<RecordBatch>> = match &self.found {
            Some(rows) => {
                let batches: Vec<_> = rows.chunks(8192).map(|r| to_batch(&schema, &cols, r)).collect();
                Box::pin(futures::stream::iter(batches))
            }
            None => {
                let (table, view, schema) = (self.table.clone(), self.view.clone(), schema.clone());
                Box::pin(futures::stream::iter(std::iter::successors(Some((None, Some(0u64))), move |(_, from): &(Option<Arc<DFResult<RecordBatch>>>, Option<u64>)| {
                    let (rows, next) = view.page(&table, (*from)?);
                    Some((Some(Arc::new(to_batch(&schema, &cols, &rows))), next))
                }).filter_map(|(b, _)| b.map(|b| Arc::try_unwrap(b).unwrap_or_else(|b| match &*b {
                    Ok(b) => Ok(b.clone()),
                    Err(e) => Err(DataFusionError::Execution(e.to_string())),
                })))))
            }
        };
        Box::pin(RecordBatchStreamAdapter::new(self.schema.clone(), stream))
    }
}

pub(super) fn unquote(o: &ObjectName) -> String {
    let t = o.0.last().map(|x| x.to_string()).unwrap_or_default();
    match t.strip_prefix('"').and_then(|x| x.strip_suffix('"')) {
        Some(q) => q.replace("\"\"", "\""),
        None => t.to_lowercase(),
    }
}

pub fn ident(i: &datafusion::sql::sqlparser::ast::Ident) -> String {
    if i.quote_style.is_some() { i.value.clone() } else { i.value.to_lowercase() }
}

pub(super) fn quote(s: &str) -> String {
    format!("\"{}\"", s.replace('"', "\"\""))
}

fn fail<T>(m: impl Into<String>) -> Res<T> {
    Err(RowError::Other(m.into()))
}

fn index_columns(cols: &[datafusion::sql::sqlparser::ast::IndexColumn], names: &[String]) -> Result<Vec<usize>, String> {
    let (c, f) = index_columns_and_fns(cols, names)?;
    if !f.is_empty() {
        return Err("expression indexes are supported via CREATE INDEX, not inline constraints".into());
    }
    Ok(c)
}

fn index_columns_and_fns(cols: &[datafusion::sql::sqlparser::ast::IndexColumn], names: &[String]) -> Result<(Vec<usize>, Vec<crate::rows::IndexFn>), String> {
    let mut out_cols = Vec::with_capacity(cols.len());
    let mut out_fns = Vec::with_capacity(cols.len());
    for c in cols {
        let plain = c.operator_class.as_ref().is_none_or(|o| ["text_pattern_ops", "varchar_pattern_ops", "bpchar_pattern_ops", "text_ops", "varchar_ops", "int4_ops", "int8_ops"].contains(&unquote(o).as_str()));
        if !plain || c.column.with_fill.is_some() || !matches!(&c.column.options, OrderByOptions { nulls_first: None, .. }) {
            return Err(format!("index column {c}: unsupported index options"));
        }
        let (col_name, ifn) = match &c.column.expr {
            AExpr::Identifier(i) => (ident(i), crate::rows::IndexFn::Plain),
            AExpr::Function(f) => {
                let fname = f.name.to_string().to_ascii_lowercase();
                let ifn = match fname.as_str() {
                    "lower" => crate::rows::IndexFn::Lower,
                    "upper" => crate::rows::IndexFn::Upper,
                    "trim" | "btrim" => crate::rows::IndexFn::Trim,
                    _ => return Err(format!("index on {}: supported functions are lower(), upper(), trim()", c.column.expr)),
                };
                let args = match &f.args {
                    datafusion::sql::sqlparser::ast::FunctionArguments::List(l) => &l.args,
                    _ => return Err(format!("index on {}: expected a single column argument", c.column.expr)),
                };
                let [datafusion::sql::sqlparser::ast::FunctionArg::Unnamed(datafusion::sql::sqlparser::ast::FunctionArgExpr::Expr(AExpr::Identifier(i)))] = args.as_slice() else {
                    return Err(format!("index on {}: expected a single plain column argument", c.column.expr));
                };
                (ident(i), ifn)
            }
            other => return Err(format!("index on {other}: expected a column or lower/upper/trim(column)")),
        };
        let pos = names.iter().position(|x| *x == col_name).ok_or_else(|| format!("column \"{col_name}\" does not exist"))?;
        out_cols.push(pos);
        out_fns.push(ifn);
    }
    if out_fns.iter().all(|&f| f == crate::rows::IndexFn::Plain) {
        out_fns.clear();
    }
    Ok((out_cols, out_fns))
}

impl SqlEngine {
    /// Opens the application tables under `dir` and makes them known to SQL.
    pub fn set_rows(&self, store: Arc<Store>) -> Result<(), String> {
        let catalog = self.ctx.state().config_options().catalog.default_catalog.clone();
        let c = self.ctx.catalog(&catalog).ok_or("no catalog")?;
        let name = self.ctx.state().config_options().catalog.default_schema.clone();
        let others = c.schema(&name).ok_or("no schema")?;
        if let Some(n) = store.names().iter().find(|n| others.table_exist(n)) {
            return Err(format!("two tables are named {n}: a column table and an application table"));
        }
        c.register_schema(&name, Arc::new(Names { store: store.clone(), others, with_ids: false })).map_err(|e| e.to_string())?;
        c.register_schema(ROWIDS, Arc::new(Names { store: store.clone(), others: Arc::new(MemorySchemaProvider::new()), with_ids: true })).map_err(|e| e.to_string())?;
        pgforms::register(&self.ctx).map_err(|e| e.to_string())?;
        pgforms::register_sequences(&self.ctx, &store);
        self.rows.set(store).map_err(|_| "application tables are open already".to_string())
    }

    /// The application table a statement changes, if it is one.
    pub(super) fn changed_rows(&self, st: &Statement) -> Option<Arc<Table>> {
        let store = self.rows.get()?;
        let own = |n: &str| VIEW.try_with(|v| v.find(store, n)).unwrap_or_else(|_| store.table(n));
        let of = |f: &TableFactor| match f {
            TableFactor::Table { name, .. } => own(&unquote(name)),
            _ => None,
        };
        match st {
            Statement::Insert(i) => match &i.table {
                TableObject::TableName(n) => own(&unquote(n)),
                _ => None,
            },
            Statement::Update(u) => of(&u.table.relation),
            Statement::Delete(d) => {
                let (FromTable::WithFromKeyword(f) | FromTable::WithoutKeyword(f)) = &d.from;
                f.first().and_then(|t| of(&t.relation))
            }
            _ => None,
        }
    }

    pub fn changes_rows(&self, st: &Statement, x: Option<&Txn>) -> bool {
        match x {
            Some(x) => VIEW.sync_scope(x.view(), || self.changed_rows(st).is_some()),
            None => self.changed_rows(st).is_some(),
        }
    }

    /// INSERT, UPDATE or DELETE on an application table, as a transaction of its own; tried again
    /// when another commit got in between. None: not such a statement.
    pub async fn rows_statement(&self, st: &Statement) -> Result<Option<SqlOutput>, String> {
        let (Some(store), Some(_)) = (self.rows.get(), self.changed_rows(st)) else { return Ok(None) };
        loop {
            let mut x = store.begin();
            let out = match self.rows_dml(st, &mut x).await {
                Err(RowError::Conflict) => {
                    drop(x);
                    let store = store.clone();
                    tokio::task::spawn_blocking(move || store.catch_up()).await.map_err(|e| e.to_string())?;
                    continue;
                }
                r => r.map_err(|e| e.to_string())?,
            };
            match tokio::task::spawn_blocking(move || x.commit()).await.map_err(|e| e.to_string())? {
                Ok(()) => return Ok(Some(out)),
                Err(RowError::Conflict) => {
                    let store = store.clone();
                    tokio::task::spawn_blocking(move || store.catch_up()).await.map_err(|e| e.to_string())?;
                }
                Err(e) => return Err(e.to_string()),
            }
        }
    }

    /// Runs the statement inside `x`. It waits for transactions that hold its rows or keys.
    pub async fn rows_dml(&self, st: &Statement, x: &mut Txn) -> Res<SqlOutput> {
        let t = VIEW.sync_scope(x.view(), || self.changed_rows(st)).ok_or_else(|| RowError::Other("not an application table".into()))?;
        let t = x.use_table(&t.meta().name)?;
        let m = t.meta();
        match st {
            Statement::Insert(ins) => {
                if !ins.assignments.is_empty() || ins.overwrite || ins.partitioned.is_some() {
                    return fail("INSERT INTO t [(columns)] VALUES .. / SELECT .. [ON CONFLICT ..] [RETURNING ..] is what application tables take");
                }
                let alias = ins.table_alias.as_ref().map_or(m.name.clone(), |a| ident(&a.alias));
                let mut into: Vec<usize> = ins.columns.iter().map(|c| column(&m, &unquote(c))).collect::<Res<_>>()?;
                let mut source = ins.source.clone();
                let mut n = 1;
                let mut given = super::copying::GIVEN.try_with(|g| g.borrow_mut().take()).ok().flatten().unwrap_or_default();
                let copied = !given.is_empty();
                if let Some(c) = given.first() {
                    // (COPY: the rows are there)
                    n = c.len();
                    if into.is_empty() {
                        into = (0..m.columns.len()).collect();
                    }
                } else if let Some(q) = &mut source {
                    // DEFAULT among the values: its column is left out, or gets the default's text
                    let mut left_out = Vec::new();
                    if let SetExpr::Values(v) = q.body.as_mut() {
                        let width = v.rows.first().map_or(0, |r| r.len());
                        if into.is_empty() {
                            into = (0..width.min(m.columns.len())).collect();
                        }
                        if v.rows.iter().all(|r| r.len() == width) && width == into.len() {
                            for k in (0..width).rev() {
                                if v.rows.iter().all(|r| is_default(&r[k])) {
                                    v.rows.iter_mut().for_each(|r| drop(r.remove(k)));
                                    left_out.push(k);
                                }
                            }
                            left_out.iter().for_each(|&k| drop(into.remove(k)));
                            for r in v.rows.iter_mut() {
                                for (k, e) in r.iter_mut().enumerate().filter(|(_, e)| is_default(e)) {
                                    *e = expression(&pgforms::rewrite_expr(m.columns[into[k]].default.as_deref().unwrap_or("NULL")))?;
                                }
                            }
                            n = v.rows.len();
                        }
                    }
                    // arrays and bytes written in different ways (`'{1}'`, `ARRAY[2]`) in one column
                    let apart = match q.body.as_ref() {
                        SetExpr::Values(v) if v.rows.len() > 1 && v.rows.iter().all(|r| r.len() == into.len()) => into.iter().enumerate().any(|(k, &i)| {
                            let text = |r: &Vec<AExpr>| matches!(&r[k], AExpr::Value(v) if matches!(v.value, datafusion::sql::sqlparser::ast::Value::SingleQuotedString(_)));
                            matches!(m.columns[i].ty, Type::List(_) | Type::Bytes) && v.rows.iter().any(|r| text(r)) && !v.rows.iter().all(|r| text(r))
                        }),
                        _ => false,
                    };
                    if apart {
                        let SetExpr::Values(v) = q.body.as_ref() else { return fail("VALUES expected") };
                        let mut parts: Vec<Vec<ArrayRef>> = vec![Vec::new(); into.len()];
                        for r in &v.rows {
                            let sql = format!("VALUES ({})", r.iter().map(|e| e.to_string()).collect::<Vec<_>>().join(", "));
                            let (_, one) = self.values(&pgforms::rewrite(&sql).unwrap_or(sql), x).await?;
                            for ((p, a), &i) in parts.iter_mut().zip(&one).zip(&into) {
                                let c = &m.columns[i];
                                p.push(to_array(&arrow_type(c.ty), cast_to(a, c)?.iter(), 1).map_err(|e| e.to_string())?);
                            }
                        }
                        n = v.rows.len();
                        given = parts.iter().map(|p| super::arrays::joined(p)).collect::<Result<_, _>>()?;
                    } else if left_out.is_empty() || !into.is_empty() {
                        (n, given) = self.values(&q.to_string(), x).await?;
                        if ins.columns.is_empty() && into.is_empty() {
                            into = (0..given.len().min(m.columns.len())).collect();
                        }
                    }
                }
                if given.len() != into.len() {
                    return fail(format!("INSERT has {} expressions for {} target columns", given.len(), if ins.columns.is_empty() { m.columns.len() } else { into.len() }));
                }
                if let Some(c) = (1..into.len()).find(|&i| into[..i].contains(&into[i])) {
                    return fail(format!("column \"{}\" specified more than once", m.columns[into[c]].name));
                }
                if let Some(c) = into.iter().map(|&i| &m.columns[i]).find(|c| c.always)
                    && !copied
                    && !ins.to_string().to_ascii_uppercase().contains("OVERRIDING SYSTEM VALUE")
                {
                    return fail(format!("cannot insert a non-DEFAULT value into column \"{}\": it is an identity column defined as GENERATED ALWAYS", c.name));
                }
                let mut cols = Vec::new();
                for (i, c) in m.columns.iter().enumerate() {
                    cols.push(match into.iter().position(|&x| x == i) {
                        Some(k) => cast_to(&given[k], c)?,
                        None => self.default_values(c, n)?,
                    });
                }
                let rows = to_rows(cols, n);
                self.fire_statement(&t, true, ON_INSERT, &[], x).await?;
                let rows: Vec<Row> = self.fire_rows(&t, true, rows.into_iter().map(|r| (0, None, Some(r))).collect(), &[], x).await?.into_iter().filter_map(|c| c.2).collect();
                self.keep_rules(&m, &rows)?;
                let mut changes: Vec<Change> = Vec::with_capacity(n);
                match &ins.on {
                    None => {
                        for r in rows {
                            changes.push((x.insert(&t, r.clone())?, None, Some(r)));
                        }
                    }
                    Some(OnInsert::OnConflict(on)) => {
                        let any = matches!(on.action, OnConflictAction::DoNothing);
                        let which = self.arbiters(&m, on.conflict_target.as_ref(), any)?;
                        let mut meets: Vec<(u64, Row)> = Vec::new(); // the row that is there, and the new one
                        let mut new = std::collections::HashSet::new();
                        for r in rows {
                            let mut there = None;
                            for &ix in &which {
                                if let Some(k) = Txn::key_in(&m.indexes[ix], &r) {
                                    there = x.key_holder(&t, ix, &k, None)?;
                                    if there.is_some() {
                                        break;
                                    }
                                }
                            }
                            match there {
                                None => {
                                    let id = x.insert(&t, r.clone())?;
                                    new.insert(id);
                                    changes.push((id, None, Some(r)));
                                }
                                Some(id) if !any => {
                                    if new.contains(&id) || meets.iter().any(|m| m.0 == id) {
                                        return fail("ON CONFLICT DO UPDATE command cannot affect row a second time");
                                    }
                                    meets.push((id, r));
                                }
                                Some(_) => {}
                            }
                        }
                        if let (OnConflictAction::DoUpdate(up), false) = (&on.action, meets.is_empty()) {
                            // the rows are this transaction's now; read them as they are
                            let ids: Vec<u64> = meets.iter().map(|m| m.0).collect();
                            while !x.follow(&t, &ids)? {}
                            let old: Vec<(u64, Row)> = ids.iter().map(|id| x.get(&t, *id).map(|r| (*id, r)).ok_or(RowError::Conflict)).collect::<Res<_>>()?;
                            let made = lending(x, async { self.do_update(&m, &alias, old, meets.into_iter().map(|m| m.1).collect(), &up.assignments, up.selection.as_ref()) }).await?;
                            let (set, _) = assigned(&m, &up.assignments)?;
                            let made = self.fire_rows(&t, true, made, &set, x).await?;
                            self.keep_rules(&m, &made.iter().filter_map(|c| c.2.clone()).collect::<Vec<_>>())?;
                            changes.extend(made);
                            for (id, _, new) in changes.iter().filter(|c| c.1.is_some()) {
                                x.update(&t, *id, new.clone().expect("an update"))?;
                            }
                        }
                    }
                    Some(_) => return fail("ON DUPLICATE KEY is MySQL's; use ON CONFLICT .. DO UPDATE"),
                }
                let (n, ids) = (changes.len(), changes.iter().map(|c| c.0).collect());
                let done = self.settle(&t, changes, x).await?;
                let out = self.returning(&m.name, &alias, ins.returning.as_deref(), ids, x, format!("INSERT 0 {n}")).await?;
                let up = match &ins.on {
                    Some(OnInsert::OnConflict(on)) => match &on.action {
                        OnConflictAction::DoUpdate(up) => assigned(&m, &up.assignments)?.0,
                        _ => vec![],
                    },
                    _ => vec![],
                };
                self.fire_after(&t, done, &up, x).await?;
                self.fire_statement(&t, false, ON_INSERT, &[], x).await?;
                Ok(out)
            }
            Statement::Update(u) => {
                if u.limit.is_some() || !u.order_by.is_empty() || !u.table.joins.is_empty() || u.or.is_some() || u.output.is_some() {
                    return fail("UPDATE of an application table: UPDATE t SET .. [FROM ..] [WHERE ..] [RETURNING ..]");
                }
                let from: Vec<String> = match &u.from {
                    None => vec![],
                    Some(UpdateTableFromKind::BeforeSet(v) | UpdateTableFromKind::AfterSet(v)) => v.iter().map(|t| t.to_string()).collect(),
                };
                let (set, exprs) = assigned(&m, &u.assignments)?;
                self.fire_statement(&t, true, ON_UPDATE, &set, x).await?;
                let (ids, vals) = loop {
                    let found = self.find(&u.table.relation, &m, from.clone(), u.selection.as_ref(), &exprs, x).await?;
                    if x.follow(&t, &found.0)? {
                        break found;
                    }
                };
                let vals: Vec<Vec<Value>> = vals.iter().zip(&set).map(|(a, &i)| cast_to(a, &m.columns[i])).collect::<Res<_>>()?;
                let (mut changes, mut seen): (Vec<Change>, _) = (Vec::with_capacity(ids.len()), std::collections::HashSet::new());
                for (n, id) in ids.iter().enumerate() {
                    // (a join may find a row more than once; as in PostgreSQL, it changes once)
                    if let Some(old) = x.get(&t, *id).filter(|_| seen.insert(*id)) {
                        let mut r = old.to_vec();
                        set.iter().zip(&vals).for_each(|(&i, v)| r[i] = v[n].clone());
                        changes.push((*id, Some(old), Some(r.into())));
                    }
                }
                let changes = self.fire_rows(&t, true, changes, &set, x).await?;
                self.keep_rules(&m, &changes.iter().filter_map(|r| r.2.clone()).collect::<Vec<_>>())?;
                for (id, _, r) in &changes {
                    x.update(&t, *id, r.clone().expect("an update"))?;
                }
                let (n, ids) = (changes.len(), changes.iter().map(|c| c.0).collect());
                let done = self.settle(&t, changes, x).await?;
                let out = self.returning(&m.name, &alias_of(&u.table.relation, &m), u.returning.as_deref(), ids, x, format!("UPDATE {n}")).await?;
                self.fire_after(&t, done, &set, x).await?;
                self.fire_statement(&t, false, ON_UPDATE, &set, x).await?;
                Ok(out)
            }
            Statement::Delete(d) => {
                let (FromTable::WithFromKeyword(from) | FromTable::WithoutKeyword(from)) = &d.from;
                if !d.tables.is_empty() || d.limit.is_some() || !d.order_by.is_empty() || from.len() != 1 || !from[0].joins.is_empty() {
                    return fail("DELETE from an application table: DELETE FROM t [USING ..] [WHERE ..] [RETURNING ..]");
                }
                self.fire_statement(&t, true, ON_DELETE, &[], x).await?;
                let using: Vec<String> = d.using.iter().flatten().map(|t| t.to_string()).collect();
                let ids = loop {
                    let (ids, _) = self.find(&from[0].relation, &m, using.clone(), d.selection.as_ref(), &[], x).await?;
                    if x.follow(&t, &ids)? {
                        break ids;
                    }
                };
                let mut seen = std::collections::HashSet::new();
                let there: Vec<Change> = ids.into_iter().filter(|id| seen.insert(*id)).filter_map(|id| x.get(&t, id).map(|r| (id, Some(r), None))).collect();
                let ids: Vec<u64> = self.fire_rows(&t, true, there, &[], x).await?.into_iter().map(|c| c.0).collect();
                // read before they go
                let mut out = self.returning(&m.name, &alias_of(&from[0].relation, &m), d.returning.as_deref(), ids.clone(), x, String::new()).await?;
                let mut changes: Vec<Change> = Vec::new();
                for id in ids {
                    if let Some(old) = x.get(&t, id) {
                        x.delete(&t, id);
                        changes.push((id, Some(old), None));
                    }
                }
                out.tag = format!("DELETE {}", changes.len());
                let done = self.settle(&t, changes, x).await?;
                self.fire_after(&t, done, &[], x).await?;
                self.fire_statement(&t, false, ON_DELETE, &[], x).await?;
                Ok(out)
            }
            _ => fail("not a change of rows"),
        }
    }

    /// `DO UPDATE SET ..`: the rows as they become. The new values are `excluded`.
    fn do_update(&self, m: &Meta, alias: &str, old: Vec<(u64, Row)>, new: Vec<Row>, set: &[Assignment], cond: Option<&AExpr>) -> Res<Vec<Change>> {
        let (into, exprs) = assigned(m, set)?;
        let one = schema_of(m, false);
        let fields = |q: &str| one.fields().iter().map(|f| (Some(datafusion::common::TableReference::bare(q)), Arc::new(f.as_ref().clone().with_nullable(true)))).collect::<Vec<_>>();
        let schema = DFSchema::new_with_metadata([fields(alias), fields("excluded")].concat(), std::collections::HashMap::new()).map_err(|e| e.to_string())?;
        let arrow: SchemaRef = Arc::new(schema.as_arrow().clone());
        let both: Vec<(u64, Row)> = old.iter().zip(&new).map(|(o, n)| (0, o.1.iter().chain(n.iter()).cloned().collect::<Vec<_>>().into())).collect();
        let b = to_batch(&arrow, &(0..arrow.fields().len()).collect::<Vec<_>>(), &both).map_err(|e| e.to_string())?;
        let keep = match cond {
            None => vec![true; old.len()],
            Some(c) => {
                let r = self.evaluate_as(&c.to_string(), &schema, &b)?;
                r.as_any().downcast_ref::<BooleanArray>().ok_or_else(|| RowError::Other("ON CONFLICT DO UPDATE .. WHERE: not a condition".into()))?.iter().map(|x| x == Some(true)).collect()
            }
        };
        let vals: Vec<Vec<Value>> = exprs.iter().zip(&into).map(|(e, &i)| cast_to(&self.evaluate_as(e, &schema, &b)?, &m.columns[i])).collect::<Res<_>>()?;
        let mut out: Vec<Change> = Vec::new();
        for (n, (id, old)) in old.into_iter().enumerate().filter(|x| keep[x.0]) {
            let mut r = old.to_vec();
            into.iter().zip(&vals).for_each(|(&i, v)| r[i] = v[n].clone());
            out.push((id, Some(old), Some(r.into())));
        }
        self.keep_rules(m, &out.iter().filter_map(|c| c.2.clone()).collect::<Vec<_>>())?;
        Ok(out)
    }

    /// AFTER triggers, once all rows are changed and the rules are kept.
    async fn fire_after(&self, t: &Arc<Table>, done: Vec<(Arc<Table>, Vec<Change>, Vec<usize>)>, set: &[usize], x: &mut Txn) -> Res<()> {
        for (n, (of, changes, columns)) in done.into_iter().enumerate() {
            self.fire_rows(&of, false, changes, if n == 0 && of.id == t.id { set } else { &columns }, x).await?;
        }
        Ok(())
    }

    /// After changes are made: unique keys, foreign keys, and what the latter do to other rows.
    /// Gives all changes, by table, with the columns a foreign key's rule has set.
    async fn settle(&self, t: &Arc<Table>, changes: Vec<Change>, x: &mut Txn) -> Res<Vec<(Arc<Table>, Vec<Change>, Vec<usize>)>> {
        let mut todo = std::collections::VecDeque::from([(t.clone(), changes, vec![])]);
        let mut all = Vec::new();
        // that others point to is tested last: a rule may move the key they need into place
        let mut points: Vec<(String, Pointer, std::collections::BTreeSet<Vec<Value>>)> = Vec::new();
        while let Some((t, changes, columns)) = todo.pop_front() {
            let m = t.meta();
            let part = |r: &Row, cols: &[usize]| cols.iter().map(|&c| r[c].clone()).collect::<Vec<_>>();
            x.claim_keys(&t, &changes.iter().filter(|c| c.2.is_some()).map(|c| c.0).collect::<Vec<_>>())?;
            for p in &m.pointers {
                let keys = changes.iter().filter_map(|(_, old, new)| {
                    let k = part(new.as_ref()?, &p.columns);
                    (!k.iter().any(Value::is_null) && old.as_ref().is_none_or(|o| part(o, &p.columns) != k)).then_some(k)
                });
                if x.waits(p) {
                    let keys: Vec<_> = keys.collect();
                    keys.into_iter().for_each(|k| x.test_later(m.number, &p.name, k, false));
                    continue;
                }
                points.push((m.name.clone(), p.clone(), keys.collect()));
            }
            for (child, p) in x.pointing_to(m.number) {
                x.use_table(&child.meta().name)?;
                // keys that were there and are not any more, with what they became
                let mut gone: std::collections::BTreeMap<Vec<Value>, Option<Vec<Value>>> = Default::default();
                for (_, old, new) in &changes {
                    let Some(k) = old.as_ref().map(|o| part(o, &p.to_columns)).filter(|k| !k.iter().any(Value::is_null)) else { continue };
                    let now = new.as_ref().map(|n| part(n, &p.to_columns));
                    if now.as_ref() != Some(&k) {
                        gone.insert(k, now);
                    }
                }
                gone.retain(|k, _| x.now_with(&t, &p.to_columns, &std::collections::BTreeSet::from([k.clone()])).is_empty());
                if gone.is_empty() {
                    continue;
                }
                for k in gone.keys() {
                    x.unpoint(&t, &p.to_columns, k)?;
                }
                if x.waits(&p) {
                    // (CASCADE and its like act at once, also where the test waits)
                    gone.retain(|k, now| {
                        let refuse = (if now.is_some() { p.on_update } else { p.on_delete }) == Then::Refuse;
                        if refuse {
                            x.test_later(child.meta().number, &p.name, k.clone(), true);
                        }
                        !refuse
                    });
                    if gone.is_empty() {
                        continue;
                    }
                }
                let keys = gone.keys().cloned().collect();
                let ids = loop {
                    let ids = x.now_with(&child, &p.columns, &keys);
                    if x.follow(&child, &ids)? {
                        break ids;
                    }
                };
                if ids.is_empty() {
                    continue;
                }
                let cm = child.meta();
                let mut next: Vec<Change> = Vec::new();
                for id in ids {
                    let Some(old) = x.get(&child, id) else { continue };
                    let to = gone.get(&part(&old, &p.columns)).cloned().flatten();
                    let new = match (if to.is_some() { p.on_update } else { p.on_delete }, to) {
                        (Then::Refuse, _) => return Err(RowError::Pointer { table: m.name.clone(), rule: p.name.clone(), from: Some(cm.name.clone()) }),
                        (Then::Follow, None) => None,
                        (then, to) => {
                            let mut r = old.to_vec();
                            for (i, &c) in p.columns.iter().enumerate() {
                                r[c] = match (then, &to) {
                                    (Then::Follow, Some(to)) => to[i].clone(),
                                    (Then::Default, _) => self.default_values(&cm.columns[c], 1)?.remove(0),
                                    _ => Value::Null,
                                };
                            }
                            Some(Row::from(r))
                        }
                    };
                    next.push((id, Some(old), new));
                }
                let next = self.fire_rows(&child, true, next, &p.columns, x).await?;
                for (id, _, new) in &next {
                    match new {
                        Some(r) => drop(x.update(&child, *id, r.clone())?),
                        None => drop(x.delete(&child, *id)),
                    }
                }
                // a trigger that keeps a row back would leave it pointing to nothing
                if !x.now_with(&child, &p.columns, &keys).is_empty() && x.now_with(&t, &p.to_columns, &keys).is_empty() {
                    return Err(RowError::Pointer { table: m.name.clone(), rule: p.name.clone(), from: Some(cm.name.clone()) });
                }
                self.keep_rules(&cm, &next.iter().filter_map(|c| c.2.clone()).collect::<Vec<_>>())?;
                todo.push_back((child, next, p.columns.clone()));
            }
            all.push((t, changes, columns));
        }
        for (table, p, keys) in points {
            let to = x.numbered(p.to).ok_or_else(|| RowError::Other("the table a foreign key points to is gone".into()))?;
            let to = x.use_table(&to.meta().name)?;
            for k in keys {
                if !x.point(&to, &p.to_columns, &k)? {
                    return Err(RowError::Pointer { table, rule: p.name, from: None });
                }
            }
        }
        Ok(all)
    }

    /// The answer of a changing statement: with `RETURNING`, its expressions over the rows `ids`.
    async fn returning(&self, table: &str, alias: &str, items: Option<&[SelectItem]>, ids: Vec<u64>, x: &mut Txn, tag: String) -> Res<SqlOutput> {
        let Some(items) = items else { return Ok(done(tag)) };
        let mut view = x.view();
        let t = x.table(table).ok_or_else(|| RowError::Other("table gone".into()))?;
        view.only = Some(Arc::new(std::collections::BTreeMap::from([(t.id, ids.into_iter().collect())])));
        let sql = returning_query(table, alias, items)?;
        if let Some(b) = VIEW.sync_scope(view.clone(), || self.direct_text(&sql)) {
            let b = b.map_err(RowError::Other)?;
            return Ok(SqlOutput { schema: b.schema(), batches: vec![b], fast_path_aggregates: 0, tag, explain: None });
        }
        let run = async {
            let df = self.ctx.sql(&sql).await?;
            let schema: SchemaRef = Arc::new(df.schema().as_arrow().clone());
            let b = df.collect().await?;
            Ok::<_, DataFusionError>((b.first().map_or(schema, |x| x.schema()), b))
        };
        let (schema, batches) = lending(x, VIEW.scope(view, run)).await.map_err(|e| RowError::Other(e.to_string()))?;
        Ok(SqlOutput { schema, batches, fast_path_aggregates: 0, tag, explain: None })
    }

    /// The query whose columns are those of a statement's `RETURNING` (None: it has none).
    pub fn returned_by(&self, st: &Statement) -> Option<Result<String, String>> {
        let m = self.changed_rows(st)?.meta();
        let (items, alias) = match st {
            Statement::Insert(i) => (i.returning.as_deref()?, i.table_alias.as_ref().map_or(m.name.clone(), |a| ident(&a.alias))),
            Statement::Update(u) => (u.returning.as_deref()?, alias_of(&u.table.relation, &m)),
            Statement::Delete(d) => {
                let (FromTable::WithFromKeyword(f) | FromTable::WithoutKeyword(f)) = &d.from;
                (d.returning.as_deref()?, alias_of(&f.first()?.relation, &m))
            }
            _ => return None,
        };
        Some(returning_query(&m.name, &alias, items).map_err(|e| e.to_string()))
    }

    /// The rows of the changed table that a condition finds, and `exprs` for each.
    async fn find(&self, rel: &TableFactor, m: &Meta, others: Vec<String>, cond: Option<&AExpr>, exprs: &[String], x: &mut Txn) -> Res<(Vec<u64>, Vec<ArrayRef>)> {
        let alias = alias_of(rel, m);
        let mut sql = format!("SELECT {}.{}", quote(&alias), quote(ROWID));
        exprs.iter().enumerate().for_each(|(i, e)| sql += &format!(", ({e}) AS \"__set{i}\""));
        sql += &format!(" FROM {}.{} AS {}", quote(ROWIDS), quote(&m.name), quote(&alias));
        others.iter().for_each(|o| sql += &format!(", {o}"));
        if let Some(c) = cond {
            sql += &format!(" WHERE {c}");
        }
        let (_, mut cols) = self.values(&sql, x).await?;
        let ids = cols.remove(0);
        let ids = ids.as_any().downcast_ref::<Int64Array>().ok_or_else(|| RowError::Other("row numbers of an unexpected type".into()))?;
        Ok((ids.values().iter().map(|&i| i as u64).collect(), cols))
    }

    /// `SELECT .. FOR UPDATE` (or `FOR SHARE`, which locks as much): finds the rows, locks them,
    /// and leaves in `x`'s view for this statement only those. Returns that view and the query
    /// without its lock clause.
    pub async fn lock_query(&self, q: &Query, x: &mut Txn) -> Res<(View, String)> {
        let Some(_) = self.rows.get() else { return fail("row locks need application tables (--data-dir)") };
        let mut plain = q.clone();
        let locks = std::mem::take(&mut plain.locks);
        let (skip, wait) = (locks.iter().any(|l| l.nonblock == Some(NonBlock::SkipLocked)), !locks.iter().any(|l| l.nonblock == Some(NonBlock::Nowait)));
        let of: Vec<String> = locks.iter().filter_map(|l| l.of.as_ref().map(unquote)).collect();
        let mut ids = plain.clone();
        let SetExpr::Select(sel) = ids.body.as_mut() else { return fail("FOR UPDATE: only on a plain SELECT") };
        let grouped = !matches!(&sel.group_by, GroupByExpr::Expressions(e, m) if e.is_empty() && m.is_empty());
        if ids.with.is_some() || grouped || sel.distinct.is_some() || sel.having.is_some() || sel.from.is_empty() {
            return fail("FOR UPDATE is not allowed with WITH, GROUP BY, HAVING or DISTINCT");
        }
        let mut tables: Vec<Arc<Table>> = Vec::new();
        let mut columns = Vec::new();
        for f in sel.from.iter_mut().flat_map(|f| std::iter::once(&mut f.relation).chain(f.joins.iter_mut().map(|j| &mut j.relation))) {
            let TableFactor::Table { name, alias, .. } = f else { return fail("FOR UPDATE: only on tables, not on subqueries") };
            let n = unquote(name);
            let a = alias.as_ref().map_or(n.clone(), |a| ident(&a.name));
            if !of.is_empty() && !of.contains(&a) {
                continue;
            }
            if x.table(&n).is_none() {
                return fail(format!("FOR UPDATE: \"{n}\" is not an application table; column tables have no row locks"));
            }
            // (not while somebody has the whole table: LOCK TABLE, ALTER TABLE)
            let t = x.use_table_or(&n, wait)?;
            columns.push(format!("{}.{} AS \"__id{}\"", quote(&a), quote(ROWID), columns.len()));
            tables.push(t);
            *alias = Some(TableAlias { explicit: true, name: Ident::with_quote('"', a), columns: vec![], at: None });
            *name = ObjectName::from(vec![Ident::with_quote('"', ROWIDS), Ident::with_quote('"', n)]);
        }
        if tables.is_empty() {
            return fail("FOR UPDATE OF: no such table in the query");
        }
        let by_place = |e: &OrderByKind| matches!(e, OrderByKind::Expressions(v) if v.iter().any(|e| matches!(e.expr, AExpr::Value(_))));
        if ids.order_by.as_ref().is_some_and(|o| by_place(&o.kind)) {
            return fail("FOR UPDATE: ORDER BY a column's name, not its place");
        }
        let parsed = super::pgforms::parsed_plain(&format!("SELECT {}", columns.join(", "))).map_err(|e| e.to_string())?;
        if let Some(Statement::Query(p)) = parsed.into_iter().next()
            && let SetExpr::Select(p) = *p.body
        {
            sel.projection = p.projection;
        }
        let mut most = usize::MAX;
        if skip {
            // the first rows nobody has, not the nobody-has among the first rows
            if tables.len() > 1 {
                return fail("SKIP LOCKED: on one table (FOR UPDATE OF ..)");
            }
            match ids.limit_clause.take() {
                None => {}
                Some(LimitClause::LimitOffset { limit, offset: None, limit_by }) if limit_by.is_empty() => {
                    if let Some(l) = limit {
                        // (a parameter arrives as '1' or CAST('1' AS BIGINT))
                        let mut l = &l;
                        while let AExpr::Cast { expr, .. } | AExpr::Nested(expr) = l {
                            l = expr;
                        }
                        if matches!(l, AExpr::Value(v) if matches!(v.value, datafusion::sql::sqlparser::ast::Value::Placeholder(_))) {
                            return fail(super::prepared::NEEDS_TEXT);
                        }
                        most = l.to_string().trim_matches('\'').parse().map_err(|_| RowError::Other("SKIP LOCKED: LIMIT must be a number".into()))?;
                    }
                }
                _ => return fail("SKIP LOCKED: only with a plain LIMIT"),
            }
        }
        let sql = ids.to_string();
        let mut only: std::collections::BTreeMap<u32, std::collections::BTreeSet<u64>> = Default::default();
        loop {
            let (_, cols) = self.values(&sql, x).await?;
            let mut same = true;
            only.clear();
            for (t, c) in tables.iter().zip(&cols) {
                let c = c.as_any().downcast_ref::<Int64Array>().ok_or_else(|| RowError::Other("row numbers of an unexpected type".into()))?;
                let ids: Vec<u64> = c.iter().flatten().map(|i| i as u64).collect();
                let ids = if skip { x.lock_free_rows(t, &ids, most) } else { same &= x.lock_rows(t, &ids, wait)?; ids };
                only.entry(t.id).or_default().extend(ids);
            }
            if same {
                break;
            }
            x.refresh();
        }
        let mut view = x.view();
        view.only = Some(Arc::new(only));
        Ok((view, plain.to_string()))
    }

    /// A query's rows as whole columns, read as the transaction sees them.
    async fn values(&self, sql: &str, x: &mut Txn) -> Res<(usize, Vec<ArrayRef>)> {
        let run = async {
            let df = self.ctx.sql(sql).await?;
            let schema: SchemaRef = Arc::new(df.schema().as_arrow().clone());
            let b = df.collect().await?;
            // (types as computed: a constant beside a decimal became one after the schema was made)
            let schema = b.first().map_or(schema, |x| x.schema());
            Ok::<_, DataFusionError>(datafusion::arrow::compute::concat_batches(&schema, &b)?)
        };
        let view = x.view();
        if let Some(b) = VIEW.sync_scope(view.clone(), || self.direct_text(sql)) {
            let b = b.map_err(RowError::Other)?;
            return Ok((b.num_rows(), b.columns().to_vec()));
        }
        let b = lending(x, VIEW.scope(view, run)).await.map_err(|e| RowError::Other(e.to_string()))?;
        Ok((b.num_rows(), b.columns().to_vec()))
    }

    /// `text`, an expression over the columns of `b`, for each of its rows.
    fn evaluate(&self, text: &str, b: &RecordBatch) -> Result<ArrayRef, String> {
        self.evaluate_as(text, &DFSchema::try_from(b.schema().as_ref().clone()).map_err(|e| e.to_string())?, b)
    }

    fn evaluate_as(&self, text: &str, schema: &DFSchema, b: &RecordBatch) -> Result<ArrayRef, String> {
        self.physical(text, schema)?.evaluate(b).and_then(|v| v.into_array(b.num_rows())).map_err(|e| e.to_string())
    }

    /// An expression made ready to compute.
    pub(super) fn physical(&self, text: &str, schema: &DFSchema) -> Result<Arc<dyn datafusion::physical_plan::PhysicalExpr>, String> {
        let state = self.ctx.state();
        let e = state.create_logical_expr(&pgforms::rewrite_expr(text), schema).and_then(|e| ready(&state, e, schema)).map_err(|e| e.to_string())?;
        state.create_physical_expr(e, schema).map_err(|e| e.to_string())
    }

    fn default_values(&self, c: &Column, n: usize) -> Res<Vec<Value>> {
        let Some(d) = &c.default else { return Ok(vec![Value::Null; n]) };
        let b = RecordBatch::try_new_with_options(Arc::new(Schema::empty()), vec![], &RecordBatchOptions::new().with_row_count(Some(n))).map_err(|e| e.to_string())?;
        cast_to(&self.evaluate(d, &b)?, c)
    }

    /// Tests new rows against the table's CHECK rules. (NULL passes, as the standard says.)
    fn keep_rules(&self, m: &Meta, rows: &[Row]) -> Res<()> {
        if m.checks.is_empty() || rows.is_empty() {
            return Ok(());
        }
        let schema = schema_of(m, false);
        // NOT NULL is tested later: let its NULLs through here
        let schema = Arc::new(Schema::new(schema.fields().iter().map(|f| f.as_ref().clone().with_nullable(true)).collect::<Vec<_>>()));
        let rows: Vec<(u64, Row)> = rows.iter().map(|r| (0, r.clone())).collect();
        let b = to_batch(&schema, &(0..m.columns.len()).collect::<Vec<_>>(), &rows).map_err(|e| e.to_string())?;
        for (name, text) in &m.checks {
            let r = self.evaluate(text, &b)?;
            let r = r.as_any().downcast_ref::<BooleanArray>().ok_or_else(|| format!("CHECK {name}: not a condition"))?;
            if r.iter().any(|x| x == Some(false)) {
                return Err(RowError::Check { table: m.name.clone(), rule: name.clone() });
            }
        }
        Ok(())
    }

    /// CREATE, ALTER, DROP and TRUNCATE of application tables, their indexes and sequences, as a
    /// transaction of its own; None: the statement is about another kind of table.
    pub async fn rows_ddl(&self, st: &Statement) -> Result<Option<SqlOutput>, String> {
        if matches!(st, Statement::Lock(_)) {
            return Err("LOCK TABLE can only be used in transaction blocks".into());
        }
        let Some(store) = self.rows.get() else { return Ok(None) };
        let mut x = store.begin();
        let Some(out) = self.rows_ddl_in(st, &mut x).await.map_err(|e| e.to_string())? else { return Ok(None) };
        tokio::task::spawn_blocking(move || x.commit()).await.map_err(|e| e.to_string())?.map_err(|e| e.to_string())?;
        self.clear_plan_cache();
        Ok(Some(out))
    }

    /// Whether any table, application or not, has this name for the transaction.
    fn exists(&self, x: &Txn, name: &str) -> bool {
        x.view().made(name).map_or_else(|| self.ctx.table_exist(name).unwrap_or(false), |t| t.is_some())
    }

    /// The same inside a transaction, seen by others when it commits.
    pub async fn rows_ddl_in(&self, st: &Statement, x: &mut Txn) -> Res<Option<SqlOutput>> {
        if let Some(o) = self.code_ddl(st, x)? {
            return Ok(Some(o));
        }
        if let Statement::Lock(l) = st {
            // every mode as the strongest: nobody else changes these tables until the transaction ends
            if l.nowait {
                return fail("LOCK TABLE .. NOWAIT is not supported");
            }
            for t in &l.tables {
                let n = unquote(&t.name);
                if x.table(&n).is_none() {
                    return fail(format!("LOCK TABLE: \"{n}\" is not an application table"));
                }
                x.alone_with(&n)?;
            }
            return Ok(Some(done("LOCK TABLE".into())));
        }
        // (keys put off are tested against the tables as they were made for)
        x.settle_later()?;
        match st {
            Statement::CreateTable(ct) if !ct.temporary => self.create_rows(x, ct).await,
            Statement::CreateSequence { temporary: false, if_not_exists, name, data_type, sequence_options, .. } => {
                let max = match data_type.as_ref().map(|t| t.to_string().to_ascii_uppercase()).as_deref() {
                    Some("SMALLINT" | "INT2") => i16::MAX as i64,
                    Some("INT" | "INTEGER" | "INT4") => i32::MAX as i64,
                    _ => i64::MAX,
                };
                let s = sequence(unquote(name), max, sequence_options)?;
                if *if_not_exists && self.rows.get().is_some_and(|r| r.seqs().iter().any(|x| x.name == s.name)) {
                    return Ok(Some(done("CREATE SEQUENCE".into())));
                }
                if self.exists(x, &s.name) {
                    return fail(format!("relation \"{}\" already exists", s.name));
                }
                x.create_seq(s)?;
                Ok(Some(done("CREATE SEQUENCE".into())))
            }
            Statement::Drop { object_type: ObjectType::Sequence, names, if_exists, .. } => {
                for n in names.iter().map(unquote) {
                    if !*if_exists || self.rows.get().is_some_and(|r| r.seqs().iter().any(|x| x.name == n)) {
                        x.drop_seq(&n)?;
                    }
                }
                Ok(Some(done("DROP SEQUENCE".into())))
            }
            Statement::CreateIndex(ci) => {
                let table = unquote(&ci.table_name);
                let Some(t) = x.table(&table) else {
                    return fail(format!("CREATE INDEX: \"{table}\" is not an application table (column tables need no indexes: their blocks' statistics serve)"));
                };
                if !ci.include.is_empty() || ci.nulls_distinct == Some(false) || ci.using.as_ref().is_some_and(|u| !u.to_string().eq_ignore_ascii_case("btree")) || !ci.with.is_empty() {
                    return fail("CREATE INDEX: only ordered (btree) indexes on plain columns, without INCLUDE");
                }
                let m = t.meta();
                let only = ci.predicate.as_ref().map(|e| partial::read(&self.ctx, e, &m)).transpose()?;
                let names: Vec<String> = m.columns.iter().map(|c| c.name.clone()).collect();
                let (columns, fns) = index_columns_and_fns(&ci.columns, &names)?;
                let name = ci.name.as_ref().map(unquote).unwrap_or_else(|| free_name(&m, &columns, "idx"));
                if !(ci.if_not_exists && m.indexes.iter().any(|i| i.name == name)) {
                    x.create_index(&table, Index { name, columns, unique: ci.unique, primary: false, only, fns })?;
                }
                Ok(Some(done("CREATE INDEX".into())))
            }
            Statement::Comment { object_type, object_name, comment, .. } => {
                use datafusion::sql::sqlparser::ast::CommentObject;
                let mut parts = object_name.0.clone();
                let of = match object_type {
                    CommentObject::Table => None,
                    CommentObject::Column if parts.len() > 1 => parts.pop().and_then(|p| p.as_ident().map(ident)),
                    o => return fail(format!("COMMENT ON {o}: only tables and columns have comments")),
                };
                let table = unquote(&ObjectName(parts));
                let Some(t) = x.table(&table) else {
                    return fail(if self.exists(x, &table) { format!("COMMENT ON: \"{table}\" is not an application table") } else { format!("\u{1}42P01\u{1}relation \"{table}\" does not exist\u{1}") });
                };
                let mut m = (*t.meta()).clone();
                let what = match of {
                    Some(c) => {
                        let i = column(&m, &c)?;
                        &mut m.columns[i].comment
                    }
                    None => &mut m.comment,
                };
                *what = comment.clone().filter(|c| !c.is_empty());
                x.alter(&table, m, None)?;
                Ok(Some(done("COMMENT".into())))
            }
            Statement::Drop { object_type: ObjectType::Index, names, if_exists, .. } => {
                for n in names.iter().map(unquote) {
                    let Some(t) = x.tables().into_iter().find(|t| t.meta().indexes.iter().any(|i| i.name == n)) else {
                        if *if_exists {
                            continue;
                        }
                        return fail(format!("index \"{n}\" does not exist"));
                    };
                    let mut m = (*t.meta()).clone();
                    drop_index(&mut m, &n, x)?;
                    x.alter(&m.name.clone(), m, None)?;
                }
                Ok(Some(done("DROP INDEX".into())))
            }
            Statement::AlterIndex { name, operation: datafusion::sql::sqlparser::ast::AlterIndexOperation::RenameIndex { index_name } } => {
                let n = unquote(name);
                let Some(t) = x.tables().into_iter().find(|t| t.meta().indexes.iter().any(|i| i.name == n)) else { return fail(format!("index \"{n}\" does not exist")) };
                let mut m = (*t.meta()).clone();
                m.indexes.iter_mut().filter(|i| i.name == n).for_each(|i| i.name = unquote(index_name));
                x.alter(&m.name.clone(), m, None)?;
                Ok(Some(done("ALTER INDEX".into())))
            }
            Statement::Drop { object_type: ObjectType::Table, names, temporary: false, cascade, if_exists, .. } if names.len() > 1 || names.iter().any(|n| x.table(&unquote(n)).is_some()) => {
                let mut names: Vec<String> = names.iter().map(unquote).collect();
                for n in &names {
                    if x.table(n).is_none() {
                        if self.exists(x, n) {
                            return fail(format!("DROP TABLE: \"{n}\" is a column table; drop it on its own"));
                        }
                        if !*if_exists {
                            return fail(format!("table \"{n}\" does not exist"));
                        }
                    }
                }
                names.retain(|n| x.table(n).is_some());
                // those that point to others of the list go first
                while !names.is_empty() {
                    let free = names.iter().position(|n| {
                        let t = x.table(n).expect("in the list");
                        x.pointing_to(t.meta().number).iter().all(|(c, _)| c.id == t.id || !names.contains(&c.meta().name))
                    });
                    // (tables that point to each other: only as a whole)
                    let circle = free.is_none();
                    x.drop_table(&names.remove(free.unwrap_or(0)), *cascade || circle)?;
                }
                Ok(Some(done("DROP TABLE".into())))
            }
            Statement::Truncate(t) if t.table_names.iter().any(|n| x.table(&unquote(&n.name)).is_some()) => {
                let mut names: Vec<String> = t.table_names.iter().map(|n| unquote(&n.name)).collect();
                let cascade = t.cascade.as_ref().is_some_and(|c| c.to_string().eq_ignore_ascii_case("cascade"));
                let mut i = 0;
                while i < names.len() {
                    let Some(t) = x.table(&names[i]) else { return fail(format!("TRUNCATE: \"{}\" is not an application table", names[i])) };
                    for (c, _) in x.pointing_to(t.meta().number) {
                        let c = c.meta().name.clone();
                        if !names.contains(&c) {
                            if !cascade {
                                return fail(format!("cannot truncate a table referenced in a foreign key constraint: table \"{c}\" references \"{}\"", names[i]));
                            }
                            names.push(c);
                        }
                    }
                    i += 1;
                }
                for n in &names {
                    let m = (*x.alone_with(n)?.meta()).clone();
                    let number = m.number;
                    x.alter_rows(n, m, vec![])?;
                    if matches!(t.identity, Some(datafusion::sql::sqlparser::ast::TruncateIdentityOption::Restart))
                        && let Some(s) = self.rows.get()
                    {
                        // (as `setval`, not undone by a ROLLBACK)
                        for q in s.seqs().into_iter().filter(|q| q.owner == Some(number)) {
                            s.set_value(&q.name, q.start, false)?;
                        }
                    }
                }
                Ok(Some(done("TRUNCATE TABLE".into())))
            }
            Statement::AlterTable(a) => {
                let name = unquote(&a.name);
                if x.table(&name).is_none() {
                    return if a.if_exists && !self.exists(x, &name) { Ok(Some(done("ALTER TABLE".into()))) } else { Ok(None) };
                }
                self.alter_rows(x, name, &a.operations).await?;
                Ok(Some(done("ALTER TABLE".into())))
            }
            _ => Ok(None),
        }
    }

    async fn alter_rows(&self, x: &mut Txn, mut name: String, ops: &[AlterTableOperation]) -> Res<()> {
        use datafusion::sql::sqlparser::ast::{AlterColumnOperation as Col, RenameTableNameKind};
        let cascade = |d: &Option<datafusion::sql::sqlparser::ast::DropBehavior>| d.as_ref().is_some_and(|d| d.to_string().eq_ignore_ascii_case("cascade"));
        for op in ops {
            let t = x.alone_with(&name)?;
            let was = t.meta();
            let mut m = (*was).clone();
            let mut raw = Vec::new();
            let mut from: Option<Vec<Source>> = None;
            let mut anew: Option<Vec<(u64, Row)>> = None;
            let mut gone_seqs = Vec::new();
            match op {
                AlterTableOperation::AddColumn { column_def, if_not_exists, column_position: None, .. } => {
                    if m.columns.iter().any(|c| c.name == ident(&column_def.name)) {
                        if *if_not_exists {
                            continue;
                        }
                        return fail(format!("column \"{}\" of relation \"{name}\" already exists", ident(&column_def.name)));
                    }
                    let (add, seqs, pointers) = self.read_table(&name, std::slice::from_ref(column_def), &[]).await?;
                    let at = m.columns.len();
                    for s in seqs {
                        x.create_seq(Seq { owner: Some(m.number), ..s })?;
                    }
                    let c = add.columns.into_iter().next().expect("one column");
                    let each = c.default.as_ref().is_some_and(|d| ["nextval", "random", "uuid"].iter().any(|w| d.to_ascii_lowercase().contains(w)));
                    m.columns.push(c.clone());
                    if m.indexes.iter().any(|i| i.primary) && add.indexes.iter().any(|i| i.primary) {
                        return fail(format!("multiple primary keys for table \"{name}\" are not allowed"));
                    }
                    m.indexes.extend(add.indexes.into_iter().map(|i| Index { columns: vec![at], ..i }));
                    m.checks.extend(add.checks);
                    raw = pointers;
                    if each {
                        let rows = x.all_rows(&t);
                        let vals = self.default_values(&c, rows.len())?;
                        anew = Some(rows.into_iter().zip(vals).map(|((id, r), v)| (id, r.iter().cloned().chain([v]).collect::<Vec<_>>().into())).collect());
                    } else {
                        let v = self.default_values(&c, 1)?.remove(0);
                        from = Some((0..at).map(Source::Column).chain([Source::Value(v)]).collect());
                    }
                }
                AlterTableOperation::DropColumn { column_names, if_exists, drop_behavior, .. } => {
                    for n in column_names.iter().map(ident) {
                        let Some(i) = m.columns.iter().position(|c| c.name == n) else {
                            if *if_exists {
                                continue;
                            }
                            return fail(format!("column \"{n}\" of relation \"{name}\" does not exist"));
                        };
                        if m.columns.len() == 1 {
                            return fail("a table needs at least one column");
                        }
                        for (c, p) in x.pointing_to(m.number) {
                            if p.to_columns.contains(&i) && c.id != t.id {
                                if !cascade(drop_behavior) {
                                    return fail(format!("cannot drop column {n} of table {name} because other objects depend on it: constraint {} on table {}", p.name, c.meta().name));
                                }
                            }
                        }
                        if let Some(s) = self.rows.get() {
                            let d = m.columns[i].default.clone().unwrap_or_default();
                            gone_seqs.extend(s.seqs().into_iter().filter(|q| q.owner == Some(m.number) && d.contains(&quote(&q.name))).map(|q| q.name));
                        }
                        let left = |cols: &[usize]| cols.iter().map(|&c| if c > i { c - 1 } else { c }).collect::<Vec<_>>();
                        m.indexes.retain(|x| !x.columns.contains(&i) && !x.only.as_ref().is_some_and(|c| c.uses(i)));
                        m.indexes.iter_mut().for_each(|x| {
                            x.columns = left(&x.columns);
                            if let Some(c) = &mut x.only {
                                c.columns(&mut |c| *c -= (*c > i) as usize);
                            }
                        });
                        m.pointers.retain(|p| !p.columns.contains(&i) && !(p.to == m.number && p.to_columns.contains(&i)));
                        let me = m.number;
                        m.pointers.iter_mut().for_each(|p| {
                            p.columns = left(&p.columns);
                            if p.to == me {
                                p.to_columns = left(&p.to_columns);
                            }
                        });
                        m.checks.retain(|c| !mentions(&c.1, &n));
                        m.columns.remove(i);
                        let mut f = from.take().unwrap_or_else(|| (0..was.columns.len()).map(Source::Column).collect());
                        f.remove(i);
                        from = Some(f);
                        // tables that point here know the columns by their place
                        let mut others: Vec<String> = x.pointing_to(me).into_iter().filter(|(c, _)| c.id != t.id).map(|(c, _)| c.meta().name.clone()).collect();
                        others.dedup();
                        for o in others {
                            let mut c = (*x.alone_with(&o)?.meta()).clone();
                            c.pointers.retain(|p| p.to != me || !p.to_columns.contains(&i));
                            c.pointers.iter_mut().filter(|p| p.to == me).for_each(|p| p.to_columns = left(&p.to_columns));
                            x.alter(&o, c, None)?;
                        }
                    }
                }
                AlterTableOperation::RenameColumn { old_column_name, new_column_name } => {
                    let (old, new) = (ident(old_column_name), ident(new_column_name));
                    let i = column(&m, &old)?;
                    if m.columns.iter().any(|c| c.name == new) {
                        return fail(format!("column \"{new}\" of relation \"{name}\" already exists"));
                    }
                    m.columns[i].name = new.clone();
                    m.checks.iter_mut().for_each(|c| c.1 = renamed(&c.1, &old, &new));
                }
                AlterTableOperation::RenameTable { table_name: RenameTableNameKind::To(n) | RenameTableNameKind::As(n) } => {
                    m.name = unquote(n);
                    if self.exists(x, &m.name) {
                        return fail(format!("relation \"{}\" already exists", m.name));
                    }
                }
                AlterTableOperation::RenameConstraint { old_name, new_name } => {
                    let (old, new) = (ident(old_name), ident(new_name));
                    let names = m.indexes.iter_mut().map(|i| &mut i.name).chain(m.checks.iter_mut().map(|c| &mut c.0)).chain(m.pointers.iter_mut().map(|p| &mut p.name));
                    let mut found: Vec<_> = names.filter(|n| **n == old).collect();
                    let Some(n) = found.pop() else { return fail(format!("constraint \"{old}\" for table \"{name}\" does not exist")) };
                    *n = new;
                }
                AlterTableOperation::AddConstraint { constraint, not_valid: false } => add_rule(&mut m, constraint, &mut raw)?,
                AlterTableOperation::DropConstraint { name: n, if_exists, .. } => {
                    let n = ident(n);
                    if m.indexes.iter().any(|i| i.name == n) {
                        drop_index(&mut m, &n, x)?;
                    } else {
                        let before = m.checks.len() + m.pointers.len();
                        m.checks.retain(|c| c.0 != n);
                        m.pointers.retain(|p| p.name != n);
                        if before == m.checks.len() + m.pointers.len() {
                            if *if_exists {
                                continue;
                            }
                            return fail(format!("constraint \"{n}\" of relation \"{name}\" does not exist"));
                        }
                    }
                }
                AlterTableOperation::AlterColumn { column_name, op } => {
                    let i = column(&m, &ident(column_name))?;
                    match op {
                        Col::SetNotNull => m.columns[i].not_null = true,
                        Col::DropNotNull => {
                            if m.indexes.iter().any(|x| x.primary && x.columns.contains(&i)) {
                                return fail(format!("column \"{}\" is in a primary key", m.columns[i].name));
                            }
                            m.columns[i].not_null = false
                        }
                        Col::DropDefault => m.columns[i].default = None,
                        Col::SetDefault { value } => {
                            m.columns[i].default = Some(value.to_string());
                            if !value.to_string().to_ascii_lowercase().contains("nextval") {
                                self.default_values(&m.columns[i], 1)?;
                            }
                        }
                        Col::SetDataType { data_type, using, .. } => {
                            if let Some(ix) = m.indexes.iter().find(|x| x.only.as_ref().is_some_and(|c| c.uses(i))) {
                                return fail(format!("column \"{}\" is in the condition of index \"{}\": drop the index first, then make it again", m.columns[i].name, ix.name));
                            }
                            let mut def = datafusion::sql::sqlparser::ast::ColumnDef { name: column_name.clone(), data_type: data_type.clone(), options: vec![] };
                            def.name = Ident::with_quote('"', m.columns[i].name.clone());
                            let (new, ..) = self.read_table(&name, &[def], &[]).await?;
                            (m.columns[i].ty, m.columns[i].most) = (new.columns[0].ty, new.columns[0].most);
                            let rows = x.all_rows(&t);
                            let schema = Arc::new(Schema::new(schema_of(&was, false).fields().iter().map(|f| f.as_ref().clone().with_nullable(true)).collect::<Vec<_>>()));
                            let b = to_batch(&schema, &(0..was.columns.len()).collect::<Vec<_>>(), &rows).map_err(|e| e.to_string())?;
                            let a = match using {
                                Some(e) => self.evaluate(&e.to_string(), &b)?,
                                None => b.column(i).clone(),
                            };
                            let vals = cast_to(&a, &m.columns[i])?;
                            anew = Some(rows.into_iter().zip(vals).map(|((id, r), v)| {
                                let mut r = r.to_vec();
                                r[i] = v;
                                (id, Row::from(r))
                            }).collect());
                        }
                        Col::AddGenerated { generated_as, sequence_options } => {
                            let mut seqs = Vec::new();
                            self.number(&mut m, i, sequence_options.as_deref().unwrap_or(&[]), &mut seqs)?;
                            m.columns[i].always = !matches!(generated_as, Some(GeneratedAs::ByDefault));
                            for s in seqs {
                                x.create_seq(Seq { owner: Some(m.number), ..s })?;
                            }
                        }
                    }
                }
                AlterTableOperation::OwnerTo { new_owner } => {
                    let o = super::auth_sql::new_owner(&x.acl(), new_owner)?;
                    x.set_owner(&m.name, &o);
                    continue;
                }
                o => return fail(format!("ALTER TABLE of an application table: {o}: not supported")),
            }
            let of = |k: &ForeignKeyConstraint, m: &Meta, x: &Txn| -> Res<Arc<Meta>> {
                let to = unquote(&k.foreign_table);
                if to == m.name { Ok(Arc::new(m.clone())) } else { Ok(x.table(&to).ok_or_else(|| format!("relation \"{to}\" does not exist, or is no application table"))?.meta()) }
            };
            for (given, k) in &raw {
                let to = of(k, &m, x)?;
                let p = pointer(&m, &to, given.clone(), k)?;
                m.pointers.push(p);
            }
            let new = m.name.clone();
            let t = match anew {
                Some(rows) => x.alter_rows(&name, m.clone(), rows)?,
                None => x.alter(&name, m.clone(), from)?,
            };
            name = new;
            // rows that are there already must keep to a new rule
            let checks: Vec<_> = m.checks.iter().filter(|c| !was.checks.contains(c)).cloned().collect();
            let pointers: Vec<_> = m.pointers.iter().filter(|p| !was.pointers.iter().any(|w| w.name == p.name)).cloned().collect();
            if !checks.is_empty() || !pointers.is_empty() {
                let rows: Vec<Row> = x.all_rows(&t).into_iter().map(|r| r.1).collect();
                let only = Meta { checks, ..m.clone() };
                for part in rows.chunks(8192) {
                    self.keep_rules(&only, part).map_err(|e| match e {
                        RowError::Check { table, rule } => RowError::Other(format!("check constraint \"{rule}\" of relation \"{table}\" is violated by some row")),
                        e => e,
                    })?;
                }
                for p in pointers {
                    let to = x.numbered(p.to).ok_or_else(|| RowError::Other("table gone".into()))?;
                    let keys: std::collections::BTreeSet<Vec<Value>> = rows.iter().map(|r| p.columns.iter().map(|&c| r[c].clone()).collect::<Vec<_>>()).filter(|k| !k.iter().any(Value::is_null)).collect();
                    for k in keys {
                        if !x.point(&to, &p.to_columns, &k)? {
                            return Err(RowError::Pointer { table: name.clone(), rule: p.name, from: None });
                        }
                    }
                }
            }
            for s in gone_seqs {
                x.drop_seq(&s)?;
            }
        }
        Ok(())
    }

    /// Has the numbers of column `i` come from a sequence of its own.
    fn number(&self, m: &mut Meta, i: usize, options: &[SequenceOptions], seqs: &mut Vec<Seq>) -> Result<(), String> {
        let max = match m.columns[i].ty {
            Type::Int(2) => i16::MAX as i64,
            Type::Int(4) => i32::MAX as i64,
            Type::Int(8) => i64::MAX,
            _ => return Err(format!("identity column \"{}\" must be a whole number", m.columns[i].name)),
        };
        let base = format!("{}_{}_seq", m.name, m.columns[i].name);
        let taken = self.rows.get().map(|s| s.seqs()).unwrap_or_default();
        let n = (0..).map(|i| if i == 0 { base.clone() } else { format!("{base}{i}") }).find(|n| taken.iter().all(|s| s.name != *n)).unwrap();
        m.columns[i].default = Some(format!("nextval('{}')", quote(&n)));
        m.columns[i].not_null = true;
        seqs.push(sequence(n, max, options)?);
        Ok(())
    }

    async fn create_rows(&self, x: &mut Txn, ct: &CreateTable) -> Res<Option<SqlOutput>> {
        let ruled = !ct.constraints.is_empty()
            || ct.columns.iter().any(|c| c.options.iter().any(|o| !matches!(o.option, ColumnOption::Null | ColumnOption::NotNull | ColumnOption::Comment(_))) || c.data_type.to_string().to_ascii_uppercase().contains("SERIAL"));
        let timed = ct.columns.iter().any(|c| {
            let t = c.data_type.to_string().to_uppercase();
            t.starts_with("TIMESTAMP") || t == "DATE" || t.starts_with("DATETIME")
        });
        let options = !matches!(&ct.table_options, CreateTableOptions::None);
        if options {
            if ruled {
                return fail("CREATE TABLE: WITH (..) makes a column table, which keeps no PRIMARY KEY, UNIQUE, CHECK, DEFAULT or foreign key; leave WITH out for an application table, which does");
            }
            return Ok(None);
        }
        if ct.query.is_some() || ct.columns.is_empty() || (!ruled && timed) {
            return if ruled { fail("CREATE TABLE AS with rules on columns is not supported") } else { Ok(None) };
        }
        let name = unquote(&ct.name);
        if name.is_empty() || !name.chars().all(|c| c.is_ascii_alphanumeric() || c == '_') {
            return fail("table names are letters, digits and _");
        }
        if self.exists(x, &name) {
            return if ct.if_not_exists { Ok(Some(done("CREATE TABLE".into()))) } else { fail(format!("relation \"{name}\" already exists")) };
        }
        let (mut m, seqs, raw) = self.read_table(&name, &ct.columns, &ct.constraints).await?;
        m.number = x.new_number();
        for (given, k) in raw {
            let to = unquote(&k.foreign_table);
            let of = if to == m.name { Arc::new(m.clone()) } else { x.table(&to).ok_or_else(|| format!("relation \"{to}\" does not exist, or is no application table"))?.meta() };
            let p = pointer(&m, &of, given, &k)?;
            m.pointers.push(p);
        }
        x.create(m, seqs)?;
        if let Some(u) = super::functions::user_now() {
            x.set_owner(&name, &u);
        }
        Ok(Some(done("CREATE TABLE".into())))
    }

    /// A table as `CREATE TABLE` states it, the sequences that number its rows, and its foreign
    /// keys as they were written.
    #[allow(clippy::type_complexity)]
    async fn read_table(&self, name: &str, defs: &[datafusion::sql::sqlparser::ast::ColumnDef], rules: &[TableConstraint]) -> Result<(Meta, Vec<Seq>, Vec<(Option<String>, ForeignKeyConstraint)>), String> {
        use datafusion::sql::sqlparser::ast::{ArrayElemTypeDef, CharacterLength, DataType as A};
        // the column types as the SQL planner reads them
        let mut plain: Vec<_> = defs.to_vec();
        let mut special: Vec<Option<Type>> = vec![None; defs.len()];
        let mut serial = vec![false; defs.len()];
        // arrays are read as what they hold
        let mut lists = vec![false; defs.len()];
        for (i, c) in plain.iter_mut().enumerate() {
            c.options.clear();
            // (`key` and `index` begin a rule there)
            c.name = Ident::with_quote('"', ident(&c.name));
            if let A::Array(ArrayElemTypeDef::SquareBracket(of, _) | ArrayElemTypeDef::AngleBracket(of)) = &c.data_type {
                if matches!(**of, A::Array(_)) {
                    return Err(format!("column {}: arrays of arrays are not supported", c.name));
                }
                c.data_type = (**of).clone();
                lists[i] = true;
            }
            let t = c.data_type.to_string().to_ascii_uppercase();
            let (kind, sql) = match t.as_str() {
                "JSON" | "JSONB" => (Some(Type::Json), "TEXT"),
                "UUID" => (Some(Type::Uuid), "TEXT"),
                "SERIAL" | "SERIAL4" => (None, "INT"),
                "BIGSERIAL" | "SERIAL8" => (None, "BIGINT"),
                "SMALLSERIAL" | "SERIAL2" => (None, "SMALLINT"),
                t if t.starts_with("TIMESTAMP") && (t.contains("WITH TIME ZONE") || t.starts_with("TIMESTAMPTZ")) => (Some(Type::Time(true)), "TIMESTAMP"),
                _ => continue,
            };
            serial[i] = kind.is_none();
            if serial[i] && lists[i] {
                return Err(format!("column {}: array of serial is not implemented", c.name));
            }
            special[i] = kind;
            c.data_type = data_type(sql)?;
        }
        let sql = format!("CREATE TABLE __form ({})", plain.iter().map(|c| c.to_string()).collect::<Vec<_>>().join(", "));
        let plan = self.ctx.state().create_logical_plan(&sql).await.map_err(|e| e.to_string())?;
        let datafusion::logical_expr::LogicalPlan::Ddl(datafusion::logical_expr::DdlStatement::CreateMemoryTable(p)) = plan else { return Err("CREATE TABLE: not understood".into()) };
        let mut columns = Vec::new();
        for (((f, c), kind), list) in p.input.schema().fields().iter().zip(defs).zip(&special).zip(&lists).map(|(((f, c), k), l)| (((f, c), k), *l)) {
            let ty = kind.or(row_type(f.data_type())).ok_or_else(|| format!("column \"{}\": type {} is not supported in an application table yet", f.name(), c.data_type))?;
            let of = if let (true, A::Array(ArrayElemTypeDef::SquareBracket(of, _) | ArrayElemTypeDef::AngleBracket(of))) = (list, &c.data_type) { &**of } else { &c.data_type };
            let most = match (of, ty) {
                (A::Varchar(l) | A::CharacterVarying(l) | A::CharVarying(l) | A::Char(l) | A::Character(l) | A::Nvarchar(l), Type::Text) => match l {
                    Some(CharacterLength::IntegerLength { length, .. }) => *length as u32,
                    // (`CHAR` alone is one character)
                    None if matches!(of, A::Char(_) | A::Character(_)) => 1,
                    _ => 0,
                },
                _ => 0,
            };
            let ty = if list { ty.list().ok_or("arrays of arrays are not supported")? } else { ty };
            columns.push(Column { name: f.name().clone(), ty, not_null: false, default: None, always: false, most, comment: None });
        }
        let mut m = Meta { number: 0, name: name.to_string(), columns, indexes: vec![], checks: vec![], pointers: vec![], comment: None };
        let mut seqs: Vec<Seq> = Vec::new();
        let mut pointers: Vec<(Option<String>, ForeignKeyConstraint)> = Vec::new();
        for (i, c) in defs.iter().enumerate() {
            if serial[i] {
                self.number(&mut m, i, &[], &mut seqs)?;
            }
            for o in &c.options {
                let given = o.name.as_ref().map(ident);
                match &o.option {
                    ColumnOption::Null | ColumnOption::Comment(_) => {}
                    ColumnOption::NotNull => m.columns[i].not_null = true,
                    ColumnOption::Default(e) => m.columns[i].default = Some(e.to_string()),
                    ColumnOption::PrimaryKey(k) if k.characteristics.is_none() => add_key(&mut m, given, vec![i], true),
                    ColumnOption::Unique(k) if k.characteristics.is_none() && k.nulls_distinct != NullsDistinctOption::NotDistinct => add_key(&mut m, given, vec![i], false),
                    ColumnOption::Check(k) if k.enforced != Some(false) => {
                        let n = m.columns[i].name.clone();
                        add_check(&mut m, given.or(k.name.as_ref().map(ident)), Some(&n), &k.expr)
                    }
                    ColumnOption::Generated { generated_as: g @ (GeneratedAs::Always | GeneratedAs::ByDefault), sequence_options, generation_expr: None, .. } => {
                        self.number(&mut m, i, sequence_options.as_deref().unwrap_or(&[]), &mut seqs)?;
                        m.columns[i].always = matches!(g, GeneratedAs::Always);
                    }
                    ColumnOption::ForeignKey(k) => {
                        let mut k = k.clone();
                        k.columns = vec![c.name.clone()];
                        pointers.push((given, k));
                    }
                    o => return Err(format!("CREATE TABLE: column {}: {o}: not supported yet", c.name)),
                }
            }
        }
        for c in rules {
            add_rule(&mut m, c, &mut pointers)?;
        }
        // rules that cannot be read are refused now, not at the first INSERT
        self.keep_rules(&m, &[m.columns.iter().map(|_| Value::Null).collect::<Vec<_>>().into()]).or_else(|e| if matches!(e, RowError::Check { .. }) { Ok(()) } else { Err(e.to_string()) })?;
        for c in &m.columns {
            // (a sequence made with the table is not there yet)
            if seqs.iter().any(|s| c.default.as_ref().is_some_and(|d| d.contains(&quote(&s.name)))) {
                continue;
            }
            // (nor does a test take a number)
            if c.default.as_ref().is_some_and(|d| d.to_ascii_lowercase().contains("nextval")) {
                continue;
            }
            self.default_values(c, 1).map_err(|e| format!("column \"{}\": DEFAULT: {e}", c.name))?;
        }
        Ok((m, seqs, pointers))
    }
}

fn add_key(m: &mut Meta, name: Option<String>, columns: Vec<usize>, primary: bool) {
    let name = name.unwrap_or_else(|| if primary { format!("{}_pkey", m.name) } else { free_name(m, &columns, "key") });
    m.indexes.push(Index { name, columns, unique: true, primary, only: None, fns: vec![] });
}

fn add_check(m: &mut Meta, name: Option<String>, column: Option<&str>, e: &AExpr) {
    let base = column.map_or(format!("{}_check", m.name), |c| format!("{}_{c}_check", m.name));
    let free = (0..).map(|i| if i == 0 { base.clone() } else { format!("{base}{i}") }).find(|n| m.checks.iter().all(|c| c.0 != *n)).unwrap();
    m.checks.push((name.unwrap_or(free), e.to_string()));
}

/// Adds a rule of `CREATE TABLE` or `ALTER TABLE .. ADD`; foreign keys go to `pointers`.
fn add_rule(m: &mut Meta, c: &TableConstraint, pointers: &mut Vec<(Option<String>, ForeignKeyConstraint)>) -> Result<(), String> {
    let names: Vec<String> = m.columns.iter().map(|c| c.name.clone()).collect();
    match c {
        TableConstraint::PrimaryKey(k) if k.characteristics.is_none() && k.include.is_empty() => {
            let cols = index_columns(&k.columns, &names)?;
            add_key(m, k.name.as_ref().map(ident), cols, true)
        }
        TableConstraint::Unique(k) if k.characteristics.is_none() && k.include.is_empty() && k.nulls_distinct != NullsDistinctOption::NotDistinct => {
            let cols = index_columns(&k.columns, &names)?;
            add_key(m, k.name.as_ref().map(ident), cols, false)
        }
        TableConstraint::Check(k) if k.enforced != Some(false) => add_check(m, k.name.as_ref().map(ident), None, &k.expr),
        TableConstraint::ForeignKey(k) => pointers.push((None, k.clone())),
        c => return Err(format!("{c}: not supported yet")),
    }
    Ok(())
}

/// Takes an index, or the rule it keeps, off a table; not one that a foreign key needs.
fn drop_index(m: &mut Meta, name: &str, x: &Txn) -> Res<()> {
    let Some(i) = m.indexes.iter().find(|i| i.name == name).cloned() else { return fail(format!("index \"{name}\" does not exist")) };
    let serves = |i: &Index, p: &Pointer| i.unique && i.only.is_none() && i.is_plain() && i.columns.len() == p.to_columns.len() && p.to_columns.iter().all(|c| i.columns.contains(c));
    for (c, p) in x.pointing_to(m.number) {
        if serves(&i, &p) && !m.indexes.iter().any(|o| o.name != i.name && serves(o, &p)) {
            return fail(format!("cannot drop constraint {name} on table {} because other objects depend on it: constraint {} on table {}", m.name, p.name, c.meta().name));
        }
    }
    m.indexes.retain(|x| x.name != name);
    Ok(())
}

fn renamed(sql: &str, old: &str, new: &str) -> String {
    let Ok(mut e) = expression(sql) else { return sql.to_string() };
    let _ = datafusion::sql::sqlparser::ast::visit_expressions_mut(&mut e, |e| {
        if let AExpr::Identifier(i) = e
            && ident(i) == old
        {
            *i = Ident::with_quote('"', new);
        }
        std::ops::ControlFlow::<()>::Continue(())
    });
    e.to_string()
}

pub fn mentions(sql: &str, column: &str) -> bool {
    renamed(sql, column, "\u{1}") != renamed(sql, "\u{1}", "\u{1}")
}

/// The tables of a schema as the running statement sees them: a transaction's own first, then the
/// application tables, then all others.
pub struct Names {
    pub store: Arc<Store>,
    pub others: Arc<dyn SchemaProvider>,
    pub with_ids: bool,
}

impl std::fmt::Debug for Names {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "application tables and {:?}", self.others)
    }
}

impl Names {
    fn rows(&self, name: &str) -> Option<Arc<dyn TableProvider>> {
        let t = VIEW.try_with(|v| v.find(&self.store, name)).unwrap_or_else(|_| self.store.table(name))?;
        let m = t.meta();
        let schema = schema_of(&m, self.with_ids);
        let key = m.indexes.iter().find(|i| i.primary).map(|i| datafusion::common::Constraint::PrimaryKey(i.columns.clone()));
        let rules = datafusion::common::Constraints::new_unverified(key.into_iter().collect());
        Some(Arc::new(RowsProvider { store: self.store.clone(), table: t, schema, with_ids: self.with_ids, rules }))
    }
}

#[async_trait]
impl SchemaProvider for Names {
    fn table_names(&self) -> Vec<String> {
        if self.with_ids {
            return vec![]; // nobody's business
        }
        let mut n = self.others.table_names();
        n.extend(VIEW.try_with(|v| v.names(&self.store)).unwrap_or_else(|_| self.store.names()));
        n
    }
    async fn table(&self, name: &str) -> DFResult<Option<Arc<dyn TableProvider>>> {
        match self.rows(name) {
            Some(t) => Ok(Some(t)),
            None => self.others.table(name).await,
        }
    }
    fn register_table(&self, name: String, t: Arc<dyn TableProvider>) -> DFResult<Option<Arc<dyn TableProvider>>> {
        self.others.register_table(name, t)
    }
    fn deregister_table(&self, name: &str) -> DFResult<Option<Arc<dyn TableProvider>>> {
        self.others.deregister_table(name)
    }
    fn table_exist(&self, name: &str) -> bool {
        self.rows(name).is_some() || self.others.table_exist(name)
    }
}

/// A changed row: its number, what it was, what it is.
pub(super) type Change = (u64, Option<Row>, Option<Row>);

fn alias_of(rel: &TableFactor, m: &Meta) -> String {
    match rel {
        TableFactor::Table { alias: Some(a), .. } => ident(&a.name),
        _ => m.name.clone(),
    }
}

fn is_default(e: &AExpr) -> bool {
    matches!(e, AExpr::Identifier(i) if i.quote_style.is_none() && i.value.eq_ignore_ascii_case("default"))
}

fn parser(sql: &str) -> Result<datafusion::sql::sqlparser::parser::Parser<'_>, String> {
    datafusion::sql::sqlparser::parser::Parser::new(&datafusion::sql::sqlparser::dialect::PostgreSqlDialect {}).try_with_sql(sql).map_err(|e| e.to_string())
}

fn expression(sql: &str) -> Result<AExpr, String> {
    parser(sql)?.parse_expr().map_err(|e| e.to_string())
}

fn data_type(sql: &str) -> Result<datafusion::sql::sqlparser::ast::DataType, String> {
    parser(sql)?.parse_data_type().map_err(|e| e.to_string())
}

/// `SET a = .., b = ..`: the columns, and the texts of their new values.
fn assigned(m: &Meta, set: &[Assignment]) -> Res<(Vec<usize>, Vec<String>)> {
    let (mut into, mut exprs): (Vec<usize>, Vec<String>) = (Vec::new(), Vec::new());
    let mut add = |c: &ObjectName, value: &AExpr| {
        let i = column(m, &unquote(c))?;
        if into.contains(&i) {
            return fail(format!("multiple assignments to same column \"{}\"", m.columns[i].name));
        }
        if m.columns[i].always && !is_default(value) {
            return fail(format!("column \"{}\" can only be updated to DEFAULT", m.columns[i].name));
        }
        into.push(i);
        exprs.push(if is_default(value) { pgforms::rewrite_expr(m.columns[i].default.as_deref().unwrap_or("NULL")) } else { value.to_string() });
        Ok(())
    };
    for Assignment { target, value } in set {
        match (target, value) {
            (AssignmentTarget::ColumnName(c), v) => add(c, v)?,
            (AssignmentTarget::Tuple(cs), AExpr::Tuple(vs)) if cs.len() == vs.len() => cs.iter().zip(vs).try_for_each(|(c, v)| add(c, v))?,
            _ => return fail("SET (a, b) = (x, y): as many values as columns, not a subquery"),
        }
    }
    Ok((into, exprs))
}

impl SqlEngine {
    /// The unique keys that `ON CONFLICT` is about.
    fn arbiters(&self, m: &Meta, target: Option<&ConflictTarget>, any: bool) -> Res<Vec<usize>> {
        let unique = m.indexes.iter().enumerate().filter(|i| i.1.unique);
        let on = |c: &[String], facts: &[Cond]| -> Res<Vec<usize>> {
            let mut want: Vec<usize> = c.iter().map(|c| column(m, c)).collect::<Res<_>>()?;
            want.sort_unstable();
            let fixed = partial::fixed(facts);
            let fits = |i: &Index| {
                let mut has = i.columns.clone();
                has.sort_unstable();
                has == want && i.is_plain() && i.only.as_ref().is_none_or(|c| partial::implied(c, facts, &fixed))
            };
            Ok(unique.clone().filter(|i| fits(i.1)).map(|i| i.0).collect())
        };
        let found: Vec<usize> = match target {
            None if any => return Ok(unique.map(|i| i.0).collect()),
            None => return fail("ON CONFLICT DO UPDATE requires inference specification or constraint name"),
            Some(ConflictTarget::OnConstraint(n)) => match pgforms::some_rows(&unquote(n)) {
                // `(a, b) WHERE ..`
                Some((cols, cond)) => match partial::read(&self.ctx, &expression(cond)?, m)? {
                    Cond::All(v) => on(&cols, &v)?,
                    c => on(&cols, &[c])?,
                },
                None => {
                    let n = unquote(n);
                    let v: Vec<usize> = unique.filter(|i| i.1.name == n && i.1.only.is_none()).map(|i| i.0).collect();
                    if v.is_empty() {
                        return fail(format!("constraint \"{n}\" for table \"{}\" does not exist", m.name));
                    }
                    v
                }
            },
            Some(ConflictTarget::Columns(c)) => on(&c.iter().map(ident).collect::<Vec<_>>(), &[])?,
        };
        if found.is_empty() { fail("there is no unique or exclusion constraint matching the ON CONFLICT specification") } else { Ok(found) }
    }
}

fn returning_query(table: &str, alias: &str, items: &[SelectItem]) -> Res<String> {
    let list = items.iter().map(|i| i.to_string()).collect::<Vec<_>>().join(", ");
    // (a subquery would see only the changed rows of this table)
    if list.to_ascii_uppercase().contains("SELECT ") {
        return fail("RETURNING: subqueries are not supported");
    }
    let sql = format!("SELECT {list} FROM {} AS {}", quote(table), quote(alias));
    Ok(pgforms::rewrite(&sql).unwrap_or(sql))
}

fn sequence(name: String, max: i64, options: &[SequenceOptions]) -> Result<Seq, String> {
    let number = |e: &AExpr| e.to_string().replace(' ', "").parse::<i64>().map_err(|_| format!("sequence \"{name}\": {e} is not a whole number"));
    let mut s = Seq::new(name.clone(), max);
    let (mut start, mut least, mut most) = (None, None, None);
    for o in options {
        match o {
            SequenceOptions::IncrementBy(e, _) => s.step = number(e)?,
            SequenceOptions::MinValue(e) => least = e.as_ref().map(number).transpose()?,
            SequenceOptions::MaxValue(e) => most = e.as_ref().map(number).transpose()?,
            SequenceOptions::StartWith(e, _) => start = Some(number(e)?),
            SequenceOptions::Cache(_) => {}
            SequenceOptions::Cycle(no) => s.cycle = !no,
        }
    }
    s.min = least.unwrap_or(if s.step < 0 { -max - 1 } else { 1 });
    s.max = most.unwrap_or(if s.step < 0 { -1 } else { max });
    s.start = start.unwrap_or(if s.step < 0 { s.max } else { s.min });
    s.last = s.start;
    if s.step == 0 || !(s.min..=s.max).contains(&s.start) {
        return Err(format!("sequence \"{name}\": INCREMENT must not be 0, and START must be between MINVALUE and MAXVALUE"));
    }
    Ok(s)
}

fn pointer(m: &Meta, to: &Meta, given: Option<String>, k: &ForeignKeyConstraint) -> Result<Pointer, String> {
    let when = k.characteristics.unwrap_or_default();
    if when.enforced == Some(false) {
        return Err(format!("{k}: NOT ENFORCED foreign keys are not supported"));
    }
    let defer = match (when.deferrable, when.initially) {
        (Some(false), Some(DeferrableInitial::Deferred)) => return Err("constraint declared INITIALLY DEFERRED must be DEFERRABLE".into()),
        (_, Some(DeferrableInitial::Deferred)) => Defer::Deferred,
        (Some(true), _) => Defer::Immediate,
        _ => Defer::Never,
    };
    if defer != Defer::Never && [&k.on_delete, &k.on_update].contains(&&Some(ReferentialAction::Restrict)) {
        return Err(format!("{k}: RESTRICT with DEFERRABLE is not supported; NO ACTION waits until COMMIT"));
    }
    if k.match_kind.as_ref().is_some_and(|k| !k.to_string().to_ascii_uppercase().contains("SIMPLE")) {
        return Err(format!("{k}: only MATCH SIMPLE is supported"));
    }
    let columns: Vec<usize> = k.columns.iter().map(|c| column(m, &ident(c)).map_err(|e| e.to_string())).collect::<Result<_, _>>()?;
    let to_columns: Vec<usize> = if k.referred_columns.is_empty() {
        to.indexes.iter().find(|i| i.primary).ok_or_else(|| format!("there is no primary key for referenced table \"{}\"", to.name))?.columns.clone()
    } else {
        k.referred_columns.iter().map(|c| column(to, &ident(c)).map_err(|e| e.to_string())).collect::<Result<_, _>>()?
    };
    if columns.len() != to_columns.len() {
        return Err("number of referencing and referenced columns for foreign key disagree".into());
    }
    let same = |i: &Index| i.unique && i.only.is_none() && i.is_plain() && i.columns.len() == to_columns.len() && to_columns.iter().all(|c| i.columns.contains(c));
    if !to.indexes.iter().any(same) {
        return Err(format!("\u{1}42830\u{1}there is no unique constraint matching given keys for referenced table \"{}\"\u{1}", to.name));
    }
    for (&a, &b) in columns.iter().zip(&to_columns) {
        let (a, b) = (&m.columns[a], &to.columns[b]);
        if a.ty != b.ty && !matches!((a.ty, b.ty), (Type::Int(_), Type::Int(_))) {
            return Err(format!("foreign key: columns \"{}\" and \"{}\" are of incompatible types", a.name, b.name));
        }
    }
    let then = |a: &Option<ReferentialAction>| match a {
        None | Some(ReferentialAction::NoAction | ReferentialAction::Restrict) => Then::Refuse,
        Some(ReferentialAction::Cascade) => Then::Follow,
        Some(ReferentialAction::SetNull) => Then::Null,
        Some(ReferentialAction::SetDefault) => Then::Default,
    };
    let base = format!("{}_{}_fkey", m.name, columns.iter().map(|&c| m.columns[c].name.as_str()).collect::<Vec<_>>().join("_"));
    let name = given.or(k.name.as_ref().map(ident)).unwrap_or_else(|| (0..).map(|i| if i == 0 { base.clone() } else { format!("{base}{i}") }).find(|n| m.pointers.iter().all(|p| p.name != *n)).unwrap());
    Ok(Pointer { name, columns, to: to.number, to_columns, on_delete: then(&k.on_delete), on_update: then(&k.on_update), defer })
}

/// `t_a_b_key`, as PostgreSQL names keys, with a number if that is taken.
fn free_name(m: &Meta, columns: &[usize], what: &str) -> String {
    let base = format!("{}_{}_{what}", m.name, columns.iter().map(|&c| m.columns[c].name.as_str()).collect::<Vec<_>>().join("_"));
    (0..).map(|i| if i == 0 { base.clone() } else { format!("{base}{i}") }).find(|n| m.indexes.iter().all(|x| x.name != *n)).unwrap()
}

pub(super) fn column(m: &Meta, name: &str) -> Res<usize> {
    m.columns.iter().position(|c| c.name == name).ok_or_else(|| RowError::Other(format!("column \"{name}\" of relation \"{}\" does not exist", m.name)))
}

pub(super) fn cast_to(a: &ArrayRef, c: &Column) -> Res<Vec<Value>> {
    to_values(a, c.ty).map_err(|e| RowError::Other(format!("column \"{}\": {e}", c.name)))
}

fn to_rows(cols: Vec<Vec<Value>>, n: usize) -> Vec<Row> {
    let mut cols: Vec<_> = cols.into_iter().map(Vec::into_iter).collect();
    (0..n).map(|_| cols.iter_mut().map(|c| c.next().unwrap_or(Value::Null)).collect::<Vec<_>>().into()).collect()
}

pub fn done(tag: String) -> SqlOutput {
    SqlOutput { schema: Arc::new(Schema::empty()), batches: vec![], fast_path_aggregates: 0, tag, explain: None }
}

#[cfg(test)]
mod tests {
    use super::super::{Role, Session, SqlEngine};
    use datafusion::arrow::util::display::array_value_to_string;

    fn open(dir: &std::path::Path) -> SqlEngine {
        let e = SqlEngine::new(Some(256)).unwrap();
        e.set_rows(crate::rows::Store::open(dir).unwrap()).unwrap();
        e
    }

    /// The rows as text, `a|b;c|d`, or the statement's tag.
    fn text(o: super::SqlOutput) -> String {
        if o.schema.fields().is_empty() {
            return o.tag;
        }
        let cell = |b: &super::RecordBatch, c: usize, r: usize| if b.column(c).is_null(r) { "NULL".into() } else { array_value_to_string(b.column(c), r).unwrap() };
        o.batches.iter().flat_map(|b| (0..b.num_rows()).map(move |r| (0..b.num_columns()).map(|c| cell(b, c, r)).collect::<Vec<_>>().join("|"))).collect::<Vec<_>>().join(";")
    }

    fn run(e: &SqlEngine, s: &mut Session, sql: &str) -> String {
        match e.execute_in(s, sql, Role::Admin) {
            Ok(o) => text(o),
            Err(super::super::SqlError::Failed(m) | super::super::SqlError::Forbidden(m)) => format!("ERROR {m}"),
        }
    }

    #[test]
    fn statements_on_application_tables() {
        let dir = std::env::temp_dir().join(format!("spdb_apptables_{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&dir);
        let e = open(&dir);
        let mut s = Session::default();
        let mut ok = |sql: &str, want: &str| assert_eq!(run(&e, &mut s, sql), want, "{sql}");
        ok("CREATE TABLE cust (id INT PRIMARY KEY, name TEXT NOT NULL, email VARCHAR(50) UNIQUE, credit DECIMAL(10,2) DEFAULT 10.5 CHECK (credit >= 0), at TIMESTAMP DEFAULT now(), ok BOOLEAN DEFAULT true)", "CREATE TABLE");
        ok("CREATE TABLE ord (id BIGINT, line INT, cust INT NOT NULL, qty INT, price DOUBLE PRECISION, PRIMARY KEY (id, line), CONSTRAINT few CHECK (qty < 100))", "CREATE TABLE");
        ok("CREATE INDEX ON ord (cust)", "CREATE INDEX");
        ok("INSERT INTO cust (id, name, email) VALUES (1, 'Ann', 'a@x'), (2, 'Bo', NULL), (3, 'Cy', NULL)", "INSERT 0 3");
        ok("INSERT INTO cust VALUES (4, 'Di', 'd@x', 99.99, '2026-01-02 03:04:05', false)", "INSERT 0 1");
        ok("SELECT id, name, email, credit, at IS NULL, ok FROM cust ORDER BY id", "1|Ann|a@x|10.50|false|true;2|Bo|NULL|10.50|false|true;3|Cy|NULL|10.50|false|true;4|Di|d@x|99.99|false|false");
        ok("SELECT at FROM cust WHERE id = 4", "2026-01-02T03:04:05");
        ok("INSERT INTO ord SELECT 100 + id, 1, id, id * 10, 2.5 FROM cust", "INSERT 0 4");
        ok("INSERT INTO ord VALUES (101, 2, 1, 5, 1.0)", "INSERT 0 1");
        // rules
        ok("INSERT INTO cust (id, name) VALUES (9, 'x'), (1, 'y')", "ERROR duplicate key value violates unique constraint \"cust_pkey\": (id)=(1) already exists");
        ok("INSERT INTO cust (id, name, email) VALUES (9, 'x', 'a@x')", "ERROR duplicate key value violates unique constraint \"cust_email_key\": (email)=(a@x) already exists");
        ok("INSERT INTO cust (id) VALUES (9)", "ERROR null value in column \"name\" of relation \"cust\" violates not-null constraint");
        ok("UPDATE cust SET credit = credit - 11 WHERE id < 3", "ERROR new row for relation \"cust\" violates check constraint \"cust_credit_check\"");
        ok("INSERT INTO ord VALUES (1, 1, 1, 100, 0)", "ERROR new row for relation \"ord\" violates check constraint \"few\"");
        ok("SELECT count(*), sum(credit) FROM cust", "4|131.49");
        // changes with expressions, joins and subqueries
        ok("UPDATE cust SET credit = credit + 1, name = name || '!' WHERE id = 2", "UPDATE 1");
        ok("UPDATE cust c SET credit = c.credit + o.qty FROM ord o WHERE o.cust = c.id AND o.line = 2", "UPDATE 1");
        ok("UPDATE cust SET credit = DEFAULT WHERE id IN (SELECT cust FROM ord WHERE qty = 40)", "UPDATE 1");
        ok("SELECT id, name, credit FROM cust ORDER BY id", "1|Ann|15.50;2|Bo!|11.50;3|Cy|10.50;4|Di|10.50");
        ok("UPDATE cust SET id = id + 1", "UPDATE 4"); // keys clash on the way, not at the end
        ok("UPDATE cust SET id = id - 1", "UPDATE 4");
        ok("SELECT c.name, sum(o.qty * o.price) FROM cust c JOIN ord o ON o.cust = c.id WHERE c.id <= 2 GROUP BY c.name ORDER BY 1", "Ann|30.0;Bo!|50.0");
        ok("SELECT line, qty FROM ord WHERE id = 101 ORDER BY line", "1|10;2|5");
        ok("SELECT qty FROM ord WHERE line = 2 AND 101 = id", "5");
        ok("DELETE FROM ord USING cust WHERE ord.cust = cust.id AND cust.name = 'Cy'", "DELETE 1");
        ok("DELETE FROM ord WHERE id = 102", "DELETE 1");
        ok("SELECT count(*) FROM ord", "3");
        // transactions: own changes seen inside, by others after COMMIT
        let mut other = Session::default();
        let mut s = Session::default();
        let mut ok = |sql: &str, want: &str| assert_eq!(run(&e, &mut s, sql), want, "{sql}");
        ok("BEGIN", "BEGIN");
        ok("INSERT INTO cust (id, name) VALUES (5, 'Ed')", "INSERT 0 1");
        ok("UPDATE cust SET name = 'Eddy' WHERE id = 5", "UPDATE 1");
        ok("DELETE FROM ord", "DELETE 3");
        ok("SELECT name, (SELECT count(*) FROM ord) FROM cust WHERE id = 5", "Eddy|0");
        assert_eq!(run(&e, &mut other, "SELECT count(*) AS c, (SELECT count(*) FROM ord) AS o FROM cust"), "4|3");
        ok("COMMIT", "COMMIT");
        assert_eq!(run(&e, &mut other, "SELECT count(*) AS c, (SELECT count(*) FROM ord) AS o FROM cust"), "5|0");
        ok("BEGIN; DELETE FROM cust; ROLLBACK", "ROLLBACK");
        ok("UPDATE cust SET name = 'y' WHERE id = 5", "UPDATE 1");
        ok("BEGIN; INSERT INTO cust (id, name) VALUES (5, 'again')", "ERROR duplicate key value violates unique constraint \"cust_pkey\": (id)=(5) already exists");
        ok("COMMIT", "ROLLBACK");
        // refused, clearly, and nothing left behind
        for (sql, why) in [
            ("CREATE TABLE f (id INT PRIMARY KEY, c INT REFERENCES cust(name))", "no unique constraint"),
            ("CREATE TABLE f (id INT PRIMARY KEY, c TEXT REFERENCES cust(id))", "incompatible types"),
            ("CREATE TABLE f (id INT PRIMARY KEY, a INT CHECK (nope > 1))", "nope"),
            ("CREATE TABLE f (id INT PRIMARY KEY, at TIMESTAMP) WITH (time = 'at')", "column table"),
            ("CREATE TABLE cust (id INT PRIMARY KEY)", "exists"),
            ("ALTER TABLE cust ADD COLUMN x INT NOT NULL", "contains null values"),
            ("INSERT INTO cust (id, name) VALUES (99999999999, 'x')", "ERROR"),
            ("SELECT * FROM f", "not found"),
        ] {
            let got = run(&e, &mut other, sql);
            assert!(got.starts_with("ERROR") && got.contains(why), "{sql}: {got}");
        }
        // all of it is there after a restart, rules included
        drop(e);
        let e = open(&dir);
        let mut s = Session::default();
        let mut ok = |sql: &str, want: &str| assert_eq!(run(&e, &mut s, sql), want, "{sql}");
        ok("SELECT id, name, credit FROM cust ORDER BY id", "1|Ann|15.50;2|Bo!|11.50;3|Cy|10.50;4|Di|10.50;5|y|10.50");
        ok("INSERT INTO ord VALUES (1, 1, 1, 100, 0)", "ERROR new row for relation \"ord\" violates check constraint \"few\"");
        ok("INSERT INTO ord (id, line, cust) VALUES (1, 1, 1)", "INSERT 0 1");
        ok("DROP TABLE ord", "DROP TABLE");
        ok("CREATE TABLE ord (x TEXT)", "CREATE TABLE");
        ok("INSERT INTO ord VALUES ('a'), ('b')", "INSERT 0 2");
        ok("SELECT x FROM ord ORDER BY x DESC", "b;a");
        drop(e);
        let _ = std::fs::remove_dir_all(&dir);
    }

    /// Two connections at once: waiting, deadlock, isolation, savepoints, FOR UPDATE, SKIP LOCKED.
    #[test]
    fn transactions_side_by_side() {
        use std::sync::mpsc::channel;
        let dir = std::env::temp_dir().join(format!("spdb_apptx_{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&dir);
        let e = open(&dir);
        let (mut a, mut b) = (Session::default(), Session::default());
        let soon = std::time::Duration::from_millis(300);
        assert_eq!(run(&e, &mut a, "CREATE TABLE t (id INT PRIMARY KEY, n INT, u TEXT UNIQUE)"), "CREATE TABLE");
        assert_eq!(run(&e, &mut a, "INSERT INTO t (id, n) VALUES (1, 10), (2, 20), (3, 30)"), "INSERT 0 3");
        // runs `sql` on b while a holds what it needs; it must wait until `then` has run on a
        let waits = |a: &mut Session, b: &mut Session, sql: &str, then: &str| -> (String, String) {
            std::thread::scope(|sc| {
                let (tx, rx) = channel();
                let e = &e;
                sc.spawn(move || tx.send(run(e, b, sql)).unwrap());
                if let Ok(r) = rx.recv_timeout(soon) {
                    panic!("{sql} did not wait: {r}");
                }
                let first = run(e, a, then);
                let said = first.clone();
                (first, rx.recv_timeout(std::time::Duration::from_secs(20)).unwrap_or_else(|_| {
                    // (a panic here would wait for the other thread for ever)
                    eprintln!("{sql}: still waiting after {then}: {said}");
                    std::process::exit(101)
                }))
            })
        };
        let two = |x: &str, y: &str| (x.to_string(), y.to_string());

        // an update waits for the other and then works on its result: nothing is lost
        run(&e, &mut a, "BEGIN; UPDATE t SET n = n + 1 WHERE id = 1");
        assert_eq!(waits(&mut a, &mut b, "UPDATE t SET n = n * 2 WHERE id = 1", "COMMIT"), two("COMMIT", "UPDATE 1"));
        assert_eq!(run(&e, &mut a, "SELECT n FROM t WHERE id = 1"), "22");
        // ... and its condition is tested again
        run(&e, &mut a, "BEGIN; UPDATE t SET n = 0 WHERE id = 1");
        assert_eq!(waits(&mut a, &mut b, "UPDATE t SET n = 5 WHERE n = 22", "COMMIT"), two("COMMIT", "UPDATE 0"));
        run(&e, &mut a, "BEGIN; DELETE FROM t WHERE id = 1");
        assert_eq!(waits(&mut a, &mut b, "UPDATE t SET n = 22 WHERE id = 1", "ROLLBACK"), two("ROLLBACK", "UPDATE 1"));

        // the same new key: the second waits, and fails or works by how the first ends
        for (end, second) in [("ROLLBACK", "INSERT 0 1"), ("COMMIT", "ERROR duplicate key value violates unique constraint \"t_pkey\": (id)=(9) already exists")] {
            run(&e, &mut a, "BEGIN; INSERT INTO t (id) VALUES (9)");
            assert_eq!(waits(&mut a, &mut b, "INSERT INTO t (id) VALUES (9)", end), two(end, second));
            run(&e, &mut a, "DELETE FROM t WHERE id = 9");
        }
        // a key that is being given up
        run(&e, &mut a, "BEGIN; DELETE FROM t WHERE id = 3");
        assert_eq!(waits(&mut a, &mut b, "INSERT INTO t VALUES (3, 33, NULL)", "COMMIT"), two("COMMIT", "INSERT 0 1"));

        // each waits for the other: one is told, and can go on after ROLLBACK
        run(&e, &mut a, "BEGIN; UPDATE t SET n = 1 WHERE id = 1");
        run(&e, &mut b, "BEGIN; UPDATE t SET n = 2 WHERE id = 2");
        let (first, second) = waits(&mut a, &mut b, "UPDATE t SET n = 2 WHERE id = 1", "UPDATE t SET n = 1 WHERE id = 2; COMMIT");
        assert_eq!((first.as_str(), second.as_str()), ("ERROR deadlock detected", "UPDATE 1"));
        assert_eq!(run(&e, &mut a, "SELECT 1"), "ERROR the transaction failed: only ROLLBACK (or COMMIT, which rolls back) runs now");
        assert_eq!(run(&e, &mut a, "ROLLBACK"), "ROLLBACK");
        assert_eq!(run(&e, &mut b, "COMMIT"), "COMMIT");
        assert_eq!(run(&e, &mut a, "SELECT n FROM t ORDER BY id"), "2;2;33");

        // read committed sees what others commit between its statements, repeatable read does not
        for (level, sees, writes) in [("", "7", "UPDATE 1"), (" ISOLATION LEVEL REPEATABLE READ", "2", "ERROR could not serialize access due to concurrent update")] {
            run(&e, &mut b, "UPDATE t SET n = 2 WHERE id = 1");
            assert_eq!(run(&e, &mut a, &format!("BEGIN{level}")), "BEGIN");
            assert_eq!(run(&e, &mut a, "SELECT n FROM t WHERE id = 1"), "2");
            run(&e, &mut b, "UPDATE t SET n = 7 WHERE id = 1");
            assert_eq!(run(&e, &mut a, "SELECT n FROM t WHERE id = 1"), sees, "{level}");
            assert_eq!(run(&e, &mut a, "UPDATE t SET n = n + 1 WHERE id = 1"), writes, "{level}");
            run(&e, &mut a, "ROLLBACK");
        }
        // two that each read what the other changes: together they would break a rule both kept
        let serial = |e: &SqlEngine, a: &mut Session, b: &mut Session, level: &str, look: &str| {
            run(e, a, "DELETE FROM t WHERE id > 100; INSERT INTO t (id, n) VALUES (101, 1), (102, 1)");
            for (s, id) in [(&mut *a, 101), (&mut *b, 102)] {
                assert_eq!(run(e, s, &format!("BEGIN ISOLATION LEVEL {level}; {look}")).split('|').next(), Some("1"));
                assert_eq!(run(e, s, &format!("UPDATE t SET n = 0 WHERE id = {id}")), "UPDATE 1");
            }
            (run(e, a, "COMMIT"), run(e, b, "COMMIT"))
        };
        let clash = "ERROR could not serialize access due to concurrent update";
        for look in ["SELECT min(n) FROM t WHERE id > 100", "SELECT n FROM t WHERE id = 101; SELECT n FROM t WHERE id = 102"] {
            assert_eq!(serial(&e, &mut a, &mut b, "REPEATABLE READ", look), two("COMMIT", "COMMIT"));
            assert_eq!(serial(&e, &mut a, &mut b, "SERIALIZABLE", look), two("COMMIT", clash));
        }
        run(&e, &mut a, "DELETE FROM t WHERE id > 100");
        run(&e, &mut a, "BEGIN READ ONLY");
        assert!(run(&e, &mut a, "DELETE FROM t").contains("read-only"));
        run(&e, &mut a, "ROLLBACK");

        // savepoints, also after an error
        let mut ok = |sql: &str, want: &str| assert_eq!(run(&e, &mut a, sql), want, "{sql}");
        ok("BEGIN; INSERT INTO t (id, n) VALUES (4, 40); SAVEPOINT one; UPDATE t SET n = 0", "UPDATE 4");
        ok("ROLLBACK TO SAVEPOINT one", "ROLLBACK");
        ok("SELECT n FROM t ORDER BY id", "7;2;33;40");
        ok("INSERT INTO t (id) VALUES (4)", "ERROR duplicate key value violates unique constraint \"t_pkey\": (id)=(4) already exists");
        ok("ROLLBACK TO one", "ROLLBACK");
        ok("RELEASE SAVEPOINT one", "RELEASE");
        ok("COMMIT", "COMMIT");
        ok("SELECT n FROM t ORDER BY id", "7;2;33;40");

        // FOR UPDATE holds rows; NOWAIT and SKIP LOCKED do not wait
        run(&e, &mut a, "BEGIN");
        assert_eq!(run(&e, &mut a, "SELECT * FROM t WHERE id = 1 FOR UPDATE"), "1|7|NULL");
        run(&e, &mut b, "BEGIN");
        assert_eq!(run(&e, &mut b, "SELECT id FROM t ORDER BY id LIMIT 2 FOR UPDATE SKIP LOCKED"), "2;3");
        assert_eq!(run(&e, &mut a, "SELECT id FROM t ORDER BY id LIMIT 1 FOR UPDATE SKIP LOCKED"), "1");
        assert_eq!(run(&e, &mut b, "SELECT id FROM t WHERE id = 1 FOR UPDATE NOWAIT"), "ERROR could not obtain lock on row");
        run(&e, &mut b, "ROLLBACK; BEGIN");
        run(&e, &mut a, "UPDATE t SET n = n + 1 WHERE id = 1");
        assert_eq!(waits(&mut a, &mut b, "SELECT x.n FROM t x WHERE x.id = 1 FOR UPDATE", "COMMIT"), two("COMMIT", "8"));
        run(&e, &mut b, "ROLLBACK");
        assert!(e.rows.get().unwrap().idle(), "a lock is left");
        drop(e);
        let _ = std::fs::remove_dir_all(&dir);
    }

    /// Sequences, RETURNING, ON CONFLICT, foreign keys, JSON and UUIDs, as PostgreSQL 16 answers.
    #[test]
    fn what_applications_use() {
        let dir = std::env::temp_dir().join(format!("spdb_apppg_{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&dir);
        let e = open(&dir);
        let mut a = Session::default();
        let mut ok = |sql: &str, want: &str| assert_eq!(run(&e, &mut a, sql), want, "{sql}");
        let dup = "ERROR duplicate key value violates unique constraint ";
        let mut b = Session::default();

        // numbers from sequences
        ok("CREATE TABLE p (id SERIAL PRIMARY KEY, name TEXT NOT NULL UNIQUE, n BIGINT DEFAULT 7)", "CREATE TABLE");
        ok("INSERT INTO p (name) VALUES ('a'), ('b') RETURNING id, name, n + 1 AS m", "1|a|8;2|b|8");
        ok("SELECT currval('p_id_seq'), lastval()", "2|2");
        assert!(run(&e, &mut b, "SELECT currval('p_id_seq')").contains("not yet defined"));
        ok("INSERT INTO p VALUES (DEFAULT, 'c', DEFAULT), (DEFAULT, 'd', 9) RETURNING *", "3|c|7;4|d|9");
        ok("INSERT INTO p (name, n) VALUES ('e', DEFAULT), ('f', 1) RETURNING id, n", "5|7;6|1");
        ok("BEGIN; INSERT INTO p (name) VALUES ('g'); ROLLBACK", "ROLLBACK");
        ok("INSERT INTO p (name) VALUES ('g') RETURNING id", "8");
        ok("CREATE SEQUENCE s START WITH 10 INCREMENT BY 5 MAXVALUE 20", "CREATE SEQUENCE");
        ok("SELECT nextval('s'), nextval('s'::regclass)", "10|15");
        ok("SELECT nextval('s')", "20");
        assert!(run(&e, &mut b, "SELECT nextval('s')").contains("reached maximum value of sequence \"s\" (20)"));
        ok("SELECT setval('s', 10, false)", "10");
        ok("SELECT nextval('s')", "10");
        ok("DROP SEQUENCE s", "DROP SEQUENCE");
        ok("CREATE TABLE i (id BIGINT GENERATED ALWAYS AS IDENTITY (START WITH 100) PRIMARY KEY, x INT)", "CREATE TABLE");
        ok("INSERT INTO i (x) VALUES (1) RETURNING id", "100");
        assert!(run(&e, &mut b, "INSERT INTO i VALUES (5, 5)").contains("GENERATED ALWAYS"));
        ok("INSERT INTO i VALUES (DEFAULT, 5) RETURNING id", "101");

        // RETURNING on the others
        ok("UPDATE p AS q SET n = q.n * 10 WHERE id <= 2 RETURNING q.id, n", "1|70;2|70");
        ok("DELETE FROM p WHERE name = 'f' RETURNING *", "6|f|1");
        ok("DELETE FROM p WHERE name = 'f' RETURNING *", "");

        // ON CONFLICT
        ok("INSERT INTO p (name) VALUES ('a'), ('z'), ('z') ON CONFLICT DO NOTHING RETURNING name", "z");
        ok("INSERT INTO p (name, n) VALUES ('a', 1), ('y', 2) ON CONFLICT (name) DO UPDATE SET n = p.n + excluded.n RETURNING name, n", "a|71;y|2");
        ok("INSERT INTO p (name, n) VALUES ('a', 5) ON CONFLICT (name) DO UPDATE SET n = excluded.n WHERE p.n < excluded.n", "INSERT 0 0");
        ok("INSERT INTO p (name, n) VALUES ('q', 1), ('q', 2) ON CONFLICT (name) DO UPDATE SET n = 0", "ERROR ON CONFLICT DO UPDATE command cannot affect row a second time");
        ok("INSERT INTO p (name) VALUES ('q') ON CONFLICT (n) DO NOTHING", "ERROR there is no unique or exclusion constraint matching the ON CONFLICT specification");
        ok("INSERT INTO p (id, name) VALUES (1, 'new') ON CONFLICT (name) DO NOTHING", &format!("{dup}\"p_pkey\": (id)=(1) already exists"));

        // foreign keys
        ok("CREATE TABLE c (id INT PRIMARY KEY, p INT REFERENCES p, k INT REFERENCES p (id) ON DELETE CASCADE ON UPDATE CASCADE, z INT REFERENCES p ON DELETE SET NULL)", "CREATE TABLE");
        ok("INSERT INTO c VALUES (1, 1, 2, 3), (2, NULL, 2, 3)", "INSERT 0 2");
        ok("INSERT INTO c VALUES (3, 99, 2, 3)", "ERROR insert or update on table \"c\" violates foreign key constraint \"c_p_fkey\"");
        ok("UPDATE c SET p = 99 WHERE id = 1", "ERROR insert or update on table \"c\" violates foreign key constraint \"c_p_fkey\"");
        ok("DELETE FROM p WHERE id = 1", "ERROR update or delete on table \"p\" violates foreign key constraint \"c_p_fkey\" on table \"c\"");
        ok("UPDATE p SET n = 0 WHERE id = 1", "UPDATE 1");
        ok("DELETE FROM p WHERE id = 3", "DELETE 1");
        ok("UPDATE p SET id = 20 WHERE id = 2", "UPDATE 1");
        ok("SELECT * FROM c ORDER BY id", "1|1|20|NULL;2|NULL|20|NULL");
        ok("DELETE FROM p WHERE id = 20", "DELETE 1");
        ok("SELECT count(*) FROM c", "0");
        assert!(run(&e, &mut b, "DROP TABLE p").contains("depend on it"));
        // a table that points to itself, and one statement that keeps the rule only as a whole
        ok("CREATE TABLE tree (id INT PRIMARY KEY, up INT, FOREIGN KEY (up) REFERENCES tree (id))", "CREATE TABLE");
        ok("INSERT INTO tree VALUES (1, 2), (2, 1), (3, 3)", "INSERT 0 3");
        assert!(run(&e, &mut b, "DELETE FROM tree WHERE id = 1").contains("tree_up_fkey"));
        ok("DELETE FROM tree WHERE id < 3", "DELETE 2");
        ok("BEGIN; INSERT INTO p (id, name) VALUES (50, 'fifty'); INSERT INTO c VALUES (9, 50, 50, 50); DELETE FROM c; DELETE FROM p WHERE id = 50; COMMIT", "COMMIT");

        // pointers and the removal of what they point to, side by side
        std::thread::scope(|sc| {
            run(&e, &mut a, "BEGIN; INSERT INTO c VALUES (1, 1, 1, 1)");
            // two may point to the same row at once
            assert_eq!(run(&e, &mut b, "INSERT INTO c VALUES (2, 1, 1, 1)"), "INSERT 0 1");
            assert_eq!(run(&e, &mut b, "DELETE FROM c WHERE id = 2"), "DELETE 1");
            let h = sc.spawn(|| run(&e, &mut b, "DELETE FROM p WHERE id = 1"));
            std::thread::sleep(std::time::Duration::from_millis(300));
            let waited = !h.is_finished();
            run(&e, &mut a, "COMMIT");
            assert!(waited);
            assert_eq!(h.join().unwrap(), "ERROR update or delete on table \"p\" violates foreign key constraint \"c_p_fkey\" on table \"c\"");
        });
        let mut ok = |sql: &str, want: &str| assert_eq!(run(&e, &mut a, sql), want, "{sql}");

        // JSON
        ok("CREATE TABLE j (id UUID PRIMARY KEY DEFAULT gen_random_uuid(), d JSONB NOT NULL DEFAULT '{}')", "CREATE TABLE");
        ok(r#"INSERT INTO j VALUES ('A0EEBC99-9C0B-4EF8-BB6D-6BB9BD380A11', '{"b": [1,{"c":"x"}],"a":null, "n":1.50}') RETURNING *"#, r#"a0eebc99-9c0b-4ef8-bb6d-6bb9bd380a11|{"a": null, "b": [1, {"c": "x"}], "n": 1.50}"#);
        ok(r#"SELECT d->'b'->1->>'c', d->>'a', d#>>'{b,0}', (d->>'n')::DECIMAL(9,2) + 1 FROM j"#, "x|NULL|1|2.50");
        ok(r#"SELECT count(*) FROM j WHERE d @> '{"b":[{"c":"x"}]}' AND d ? 'a' AND NOT d ? 'zz' AND id = 'A0EEBC99-9C0B-4EF8-BB6D-6BB9BD380A11'"#, "1");
        ok(r#"UPDATE j SET d = jsonb_set(d, '{b,0}', '5') || '{"new":true}'::jsonb RETURNING d->'b'->0, d->'new'"#, "5|true");
        ok("SELECT jsonb_build_object('id', 1, 'l', jsonb_build_array(true, NULL, 'x'), 'd', d->'n') FROM j", r#"{"d": 1.50, "l": [true, null, "x"], "id": 1}"#);
        ok("SELECT jsonb_agg(d->'n') FROM j", "[1.50]");
        ok("SELECT jsonb_typeof(d), jsonb_array_length(d->'b') FROM j", "object|2");
        assert!(run(&e, &mut b, "INSERT INTO j (d) VALUES ('{bad')").contains("invalid input syntax for type json"));
        assert_eq!(run(&e, &mut b, "INSERT INTO j (d) VALUES ('1'), ('2')"), "INSERT 0 2");
        assert!(run(&e, &mut b, "INSERT INTO j (id) VALUES ('123')").contains("invalid input syntax for type uuid"));

        // all of it after a restart, from the log and from a checkpoint
        for how in ["log", "checkpoint"] {
            if how == "checkpoint" {
                e.rows.get().unwrap().checkpoint().unwrap();
            }
            let copy = dir.with_extension(how);
            let _ = std::fs::remove_dir_all(&copy);
            copy_dir(&dir, &copy);
            let (e, mut a) = (open(&copy), Session::default());
            let id: i64 = run(&e, &mut a, "INSERT INTO p (name) VALUES ('later') RETURNING id").parse().unwrap();
            assert!((9..100).contains(&id), "{how}: {id}");
            assert!(run(&e, &mut a, "DELETE FROM p WHERE id = 1").contains("c_p_fkey"), "{how}");
            assert_eq!(run(&e, &mut a, "SELECT count(*) FROM j"), "3");
            assert_eq!(run(&e, &mut a, "DROP TABLE c; DROP TABLE p"), "DROP TABLE");
            assert!(run(&e, &mut a, "SELECT nextval('p_id_seq')").contains("does not exist"));
            drop(e);
            let _ = std::fs::remove_dir_all(&copy);
        }
        assert!(e.rows.get().unwrap().idle(), "a lock is left");
        drop(e);
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn tables_change_in_transactions() {
        let dir = std::env::temp_dir().join(format!("spdb_appddl_{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&dir);
        let e = open(&dir);
        let (mut a, mut b) = (Session::default(), Session::default());
        macro_rules! ok {
            ($s:expr, $q:expr, $w:expr) => { assert_eq!(run(&e, &mut $s, $q), $w, "{}", $q) };
        }
        macro_rules! no {
            ($s:expr, $q:expr, $w:expr) => { let r = run(&e, &mut $s, $q); assert!(r.starts_with("ERROR") && r.contains($w), "{}: {r}", $q) };
        }
        ok!(a, "SELECT 1, 1, count(*), count(*) FROM (VALUES (1), (2)) t(x)", "1|1|2|2");
        // a rollback takes tables, indexes and sequences back; others never see them
        ok!(a, "BEGIN; CREATE TABLE t (id SERIAL PRIMARY KEY, name TEXT NOT NULL); INSERT INTO t (name) VALUES ('x') RETURNING id", "1");
        ok!(a, "SELECT id, name FROM t", "1|x");
        no!(b, "SELECT * FROM t", "not found");
        ok!(a, "ROLLBACK", "ROLLBACK");
        no!(a, "SELECT * FROM t", "not found");
        ok!(a, "BEGIN; CREATE TABLE t (id SERIAL PRIMARY KEY, name TEXT NOT NULL); CREATE INDEX t_name ON t (name); INSERT INTO t (name) VALUES ('x'), ('y'); COMMIT", "COMMIT");
        ok!(b, "INSERT INTO t (name) VALUES ('z') RETURNING id", "3");
        no!(a, "CREATE TABLE u (id INT PRIMARY KEY, t_name INT, CONSTRAINT t_name UNIQUE (t_name))", "already exists");
        // columns
        ok!(a, "ALTER TABLE t ADD COLUMN n BIGINT NOT NULL DEFAULT 5, ADD COLUMN note TEXT", "ALTER TABLE");
        ok!(b, "SELECT * FROM t ORDER BY id", "1|x|5|NULL;2|y|5|NULL;3|z|5|NULL");
        no!(a, "ALTER TABLE t ADD COLUMN bad INT NOT NULL", "contains null values");
        ok!(a, "ALTER TABLE t RENAME COLUMN n TO amount", "ALTER TABLE");
        ok!(a, "ALTER TABLE t ADD CONSTRAINT few CHECK (amount < 100)", "ALTER TABLE");
        no!(a, "ALTER TABLE t ADD CONSTRAINT less CHECK (amount < 5)", "violated by some row");
        ok!(a, "ALTER TABLE t RENAME COLUMN amount TO total", "ALTER TABLE");
        no!(a, "UPDATE t SET total = 200 WHERE id = 1", "few");
        ok!(a, "ALTER TABLE t ALTER COLUMN total TYPE TEXT USING 'n' || (total + id)", "ALTER TABLE");
        ok!(a, "ALTER TABLE t DROP CONSTRAINT few", "ALTER TABLE");
        ok!(b, "SELECT id, total FROM t ORDER BY id", "1|n6;2|n7;3|n8");
        ok!(a, "ALTER TABLE t ALTER total DROP NOT NULL, ALTER total SET DEFAULT 'q', DROP COLUMN note", "ALTER TABLE");
        ok!(a, "INSERT INTO t (name) VALUES ('w') RETURNING *", "4|w|q");
        no!(a, "ALTER TABLE t ADD CONSTRAINT one UNIQUE (total), ADD CONSTRAINT two UNIQUE (name, nothing)", "nothing");
        // a waiting writer goes on with the new form
        ok!(a, "BEGIN; ALTER TABLE t ADD COLUMN k INT DEFAULT 1", "ALTER TABLE");
        std::thread::scope(|s| {
            let h = s.spawn(|| run(&e, &mut b, "INSERT INTO t (name) VALUES ('late') RETURNING *"));
            std::thread::sleep(std::time::Duration::from_millis(150));
            assert!(!h.is_finished(), "it must wait");
            assert_eq!(run(&e, &mut a, "COMMIT"), "COMMIT");
            assert_eq!(h.join().unwrap(), "5|late|q|1");
        });
        // foreign keys follow renames and moved columns
        ok!(a, "CREATE TABLE c (id INT PRIMARY KEY, t_id INT)", "CREATE TABLE");
        ok!(a, "INSERT INTO c VALUES (1, 1), (2, 99)", "INSERT 0 2");
        no!(a, "ALTER TABLE c ADD CONSTRAINT c_t FOREIGN KEY (t_id) REFERENCES t (id)", "c_t");
        ok!(a, "DELETE FROM c WHERE id = 2", "DELETE 1");
        ok!(a, "ALTER TABLE c ADD CONSTRAINT c_t FOREIGN KEY (t_id) REFERENCES t (id) ON DELETE CASCADE", "ALTER TABLE");
        ok!(a, "ALTER TABLE t RENAME TO people", "ALTER TABLE");
        no!(b, "INSERT INTO c VALUES (3, 77)", "c_t");
        no!(a, "DROP TABLE people", "depend");
        no!(a, "TRUNCATE people", "referenced");
        ok!(a, "SAVEPOINT s", "ERROR SAVEPOINT can only be used in transaction blocks");
        ok!(a, "BEGIN; SAVEPOINT s; DROP TABLE people CASCADE; ROLLBACK TO s; DELETE FROM people WHERE id = 1; COMMIT", "COMMIT");
        ok!(b, "SELECT count(*) FROM c", "0");
        drop(e);
        // from the log, and from a checkpoint
        for _ in 0..2 {
            let e = open(&dir);
            let mut a = Session::default();
            assert_eq!(run(&e, &mut a, "SELECT * FROM people ORDER BY id"), "2|y|n7|1;3|z|n8|1;4|w|q|1;5|late|q|1");
            assert!(run(&e, &mut a, "INSERT INTO c VALUES (3, 77)").contains("c_t"));
            assert!(run(&e, &mut a, "INSERT INTO people (id, name) VALUES (2, 'k')").contains("t_pkey"));
            e.rows.get().unwrap().checkpoint().unwrap();
        }
        let e = open(&dir);
        let mut a = Session::default();
        assert_eq!(run(&e, &mut a, "TRUNCATE people RESTART IDENTITY CASCADE; INSERT INTO people (name) VALUES ('n') RETURNING id"), "1");
        assert_eq!(run(&e, &mut a, "DROP TABLE people, c"), "DROP TABLE");
        assert!(run(&e, &mut a, "SELECT nextval('t_id_seq')").starts_with("ERROR"));
        assert!(e.rows.get().unwrap().idle(), "a lock is left");
        drop(e);
        let _ = std::fs::remove_dir_all(&dir);
    }

    fn copy_dir(from: &std::path::Path, to: &std::path::Path) {
        std::fs::create_dir_all(to).unwrap();
        for f in std::fs::read_dir(from).unwrap().flatten() {
            if f.path().is_dir() { copy_dir(&f.path(), &to.join(f.file_name())) } else { drop(std::fs::copy(f.path(), to.join(f.file_name())).unwrap()) }
        }
    }
}

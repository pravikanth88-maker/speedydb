//! Runs functions, procedures, DO blocks and triggers (`crate::plpg`).
//!
//! They run inside the transaction of the statement that calls them, with its user's rights. An
//! expression becomes a physical expression over one row of variables, made once per statement;
//! what reads or changes tables runs as SQL with the variables' values put in as constants (in the
//! parsed statement, so names of columns and texts are never touched).
//!
//! A query that calls functions gets each of them as a function of DataFusion for as long as it
//! runs, and lends them its transaction.

use std::cell::Cell;
use std::collections::{HashMap, HashSet};
use std::future::Future;
use std::ops::ControlFlow;
use std::pin::Pin;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, Mutex};

use datafusion::arrow::datatypes::{DataType, Field, Schema, SchemaRef, TimeUnit};
use datafusion::arrow::record_batch::{RecordBatch, RecordBatchOptions};
use datafusion::common::{DFSchema, ScalarValue};
use datafusion::physical_plan::PhysicalExpr;
use datafusion::sql::sqlparser::ast::{self, Expr as AExpr, SetExpr, Statement, Value as AValue};

use super::apptables::{self, Change, VIEW, ident, schema_of, scalars_of, unquote, values_of};
use super::pgforms::{self, JSONB, MARK, UUID};
use super::{Role, Session, SqlEngine, SqlError, SqlOutput};
use crate::plpg::parser::{self, Block, Declared, Frag, Into, Rows, Stmt, Target, condition};
use crate::plpg::{self, CodeOp, Func, ON_DELETE, ON_INSERT, ON_UPDATE, Param, Trigger};
use crate::rows::value::Row;
use crate::rows::{Meta, RowError, Table, Txn, json};

type Res<T> = Result<T, RowError>;
/// (Functions call statements that call functions.)
type Later<'a, T> = Pin<Box<dyn Future<Output = Res<T>> + 'a>>;

/// Calls inside calls, triggers included.
const DEEPEST: usize = 64;

/// For whom a statement runs, and what its functions share.
#[derive(Clone)]
pub struct Who {
    pub user: Option<String>,
    pub role: Role,
    pub session: u64,
    /// RAISE NOTICE and the like: level and text.
    pub notes: Arc<Mutex<Vec<(String, String)>>>,
    depth: usize,
    /// Set when nobody waits for the statement any more.
    stop: Arc<Stop>,
    ready: Arc<Mutex<HashMap<usize, Arc<Ready>>>>,
}

/// The user of the running statement; None: a token, or the server itself.
pub fn user_now() -> Option<String> {
    WHO.try_with(|w| w.user.clone()).ok().flatten()
}

/// Tells functions, also those a query runs on other threads, to end.
#[derive(Default)]
struct Stop {
    on: AtomicBool,
    told: tokio::sync::Notify,
}

impl Stop {
    fn now(&self) {
        self.on.store(true, Ordering::SeqCst);
        self.told.notify_waiters();
    }

    async fn wait(&self) {
        let n = self.told.notified();
        futures::pin_mut!(n);
        n.as_mut().enable(); // (from here no call of `now` is missed)
        if !self.on.load(Ordering::SeqCst) {
            n.await;
        }
    }
}

impl Who {
    pub fn new(user: Option<String>, role: Role, session: u64) -> Who {
        Who { user, role, session, notes: Default::default(), depth: 0, stop: Default::default(), ready: Default::default() }
    }
}

tokio::task_local! {
    pub static WHO: Who;
    /// The functions the statement being run calls.
    static CALLS: Option<Arc<Calls>>;
}

fn who() -> Who {
    WHO.try_with(Who::clone).unwrap_or_else(|_| Who::new(None, Role::Reader, 0))
}

fn raised<T>(code: &str, text: impl std::fmt::Display) -> Res<T> {
    Err(RowError::Raised { code: code.into(), text: text.to_string() })
}

fn other(e: impl std::fmt::Display) -> RowError {
    from_text(e.to_string())
}

/// An error that came as text: a function's own code is in it (`RowError`'s Display).
fn from_text(m: String) -> RowError {
    match told(&m) {
        Some((code, text)) => RowError::Raised { code, text },
        None if m.contains("could not serialize access") => RowError::Conflict,
        None if m.contains("deadlock detected") => RowError::Deadlock,
        None => RowError::Other(crate::pgwire::worded(&m)),
    }
}

/// The SQLSTATE and the text of an error a function raised.
pub fn told(m: &str) -> Option<(String, String)> {
    let mut p = m.split('\u{1}').skip(1);
    match (p.next(), p.next()) {
        (Some(c), Some(t)) => Some((c.to_string(), t.to_string())),
        // (the planner's own words name its parts, not what was asked for)
        _ if m.contains("does not support logical expression OuterReferenceColumn") => Some(("0A000".into(), "a subquery or unnest(..) in FROM that reads a column of another table in this way is not supported; for arrays: SELECT id, unnest(list) FROM ..".into())),
        _ => None,
    }
}

fn code_of(e: &RowError) -> String {
    match e {
        RowError::Other(m) => crate::pgwire::sqlstate(m).to_string(),
        e => e.sqlstate().to_string(),
    }
}

/// A piece of SQL made ready to run.
struct Ready {
    st: Statement,
    /// Names of columns of the tables it reads: a variable of the same name is ambiguous.
    columns: HashSet<String>,
    /// Of an expression without tables: what is computed, the variables it needs, their types.
    plain: Mutex<Option<Arc<Plain>>>,
    can_be_plain: bool,
}

struct Plain {
    vars: Vec<Used>,
    schema: SchemaRef,
    run: Arc<dyn PhysicalExpr>,
}

#[derive(Clone, PartialEq, Debug)]
enum Used {
    Var(String),
    Field(String, String),
    Arg(usize),
}

#[derive(Clone, Debug)]
struct Rec {
    fields: SchemaRef,
    /// None: nothing assigned yet.
    vals: Option<Vec<ScalarValue>>,
    /// NEW and rows of a table: its columns stay.
    fixed: bool,
}

#[derive(Clone, Debug)]
enum Slot {
    One { field: Arc<Field>, val: ScalarValue, constant: bool, not_null: bool },
    Rec(Rec),
}

/// What an expression gives.
enum Got {
    One(ScalarValue, Arc<Field>),
    Rec(Rec),
}

struct Frame {
    /// The function's name, for `f.param`.
    name: String,
    args: Vec<String>,
    scopes: Vec<(Option<String>, HashMap<String, Slot>)>,
    found: bool,
    count: u64,
    /// The error being handled.
    error: Option<(String, String)>,
    who: Who,
    trigger: bool,
}

impl Frame {
    fn slot(&self, n: &str) -> Option<&Slot> {
        self.scopes.iter().rev().find_map(|s| s.1.get(n))
    }

    fn slot_mut(&mut self, n: &str) -> Option<&mut Slot> {
        self.scopes.iter_mut().rev().find_map(|s| s.1.get_mut(n))
    }

    fn put(&mut self, n: &str, s: Slot) {
        self.scopes.last_mut().expect("a scope").1.insert(n.into(), s);
    }

    fn text(&mut self, n: &str, v: impl std::convert::Into<String>) {
        self.put(n, one(Field::new(n, DataType::Utf8, true), ScalarValue::from(v.into())));
    }

    /// The variable an identifier means.
    fn meant(&self, parts: &[String]) -> Res<Option<Used>> {
        Ok(match parts {
            [n] if n == "found" => Some(Used::Var(n.clone())),
            [n] if self.error.is_some() && (n == "sqlstate" || n == "sqlerrm") => Some(Used::Var(n.clone())),
            [n] => self.slot(n).map(|_| Used::Var(n.clone())),
            [r, f] => match self.slot(r) {
                Some(Slot::Rec(rec)) => {
                    if rec.vals.is_none() && !rec.fixed {
                        return raised("55000", format!("record \"{r}\" is not assigned yet"));
                    }
                    if rec.fields.index_of(f).is_err() {
                        return raised("42703", format!("record \"{r}\" has no field \"{f}\""));
                    }
                    Some(Used::Field(r.clone(), f.clone()))
                }
                _ if *r == self.name || self.scopes.iter().any(|s| s.0.as_ref() == Some(r)) => self.slot(f).map(|_| Used::Var(f.clone())),
                _ => None,
            },
            _ => None,
        })
    }

    fn value(&self, u: &Used) -> Res<Option<(ScalarValue, Arc<Field>)>> {
        let text = |t: &str| Some((ScalarValue::from(t), Arc::new(Field::new("t", DataType::Utf8, true))));
        Ok(match u {
            Used::Arg(i) => match self.args.get(*i).and_then(|n| self.slot(n)) {
                Some(Slot::One { field, val, .. }) => Some((val.clone(), field.clone())),
                _ => return raised("42P02", format!("there is no parameter ${}", i + 1)),
            },
            Used::Var(n) if n == "found" && self.slot(n).is_none() => Some((ScalarValue::from(self.found), Arc::new(Field::new("found", DataType::Boolean, true)))),
            Used::Var(n) if n == "sqlstate" && self.slot(n).is_none() => text(&self.error.as_ref().expect("in a handler").0),
            Used::Var(n) if n == "sqlerrm" && self.slot(n).is_none() => text(&self.error.as_ref().expect("in a handler").1),
            Used::Var(n) => match self.slot(n) {
                Some(Slot::One { field, val, .. }) => Some((val.clone(), field.clone())),
                _ => None, // a whole record
            },
            Used::Field(r, f) => {
                let Some(Slot::Rec(rec)) = self.slot(r) else { return Ok(None) };
                let i = rec.fields.index_of(f).map_err(other)?;
                let field = rec.fields.fields()[i].clone();
                Some((match &rec.vals {
                    Some(v) => v[i].clone(),
                    None => ScalarValue::try_from(field.data_type()).map_err(other)?,
                }, field))
            }
        })
    }
}

fn one(field: Field, val: ScalarValue) -> Slot {
    Slot::One { field: Arc::new(field.with_nullable(true)), val, constant: false, not_null: false }
}

enum Flow {
    On,
    Leave { again: bool, label: Option<String> },
    Return(Got),
}

fn mark(f: &Field) -> Option<&str> {
    f.metadata().get(MARK).map(|s| s.as_str())
}

/// `v` as a value of the variable's or column's type; rounds to whole numbers as PostgreSQL does.
fn fit(v: &ScalarValue, to: &Field) -> Res<ScalarValue> {
    if v.is_null() {
        return ScalarValue::try_from(to.data_type()).map_err(other);
    }
    let whole = to.data_type().is_integer();
    let v = match v {
        ScalarValue::Float64(Some(x)) if whole => ScalarValue::from(x.round_ties_even()),
        ScalarValue::Float32(Some(x)) if whole => ScalarValue::from(x.round_ties_even()),
        ScalarValue::Decimal128(Some(x), p, s) if whole && *s > 0 => {
            let one = 10i128.pow(*s as u32);
            ScalarValue::Decimal128(Some((x + x.signum() * (one / 2)) / one * one), *p, *s)
        }
        v => v.clone(),
    };
    let bad = |e: String| RowError::Raised { code: if e.contains("overflow") || e.contains("Can't cast value") { "22003" } else { "22P02" }.into(), text: format!("invalid input syntax for type {}: \"{}\" ({e})", type_text(to), show(&v)) };
    match mark(to) {
        Some(JSONB) => return Ok(ScalarValue::from(json::parse(&show(&v)).map_err(bad)?.to_string())),
        Some(UUID) => return Ok(ScalarValue::from(json::uuid(&show(&v)).map_err(bad)?)),
        _ => {}
    }
    if *to.data_type() == DataType::Utf8 && !matches!(v, ScalarValue::Utf8(_)) {
        return Ok(ScalarValue::from(show(&v)));
    }
    let v = match to.data_type() {
        DataType::Decimal128(..) => match apptables::as_written(&v.to_array().map_err(other)?) {
            Some(a) => ScalarValue::try_from_array(&a, 0).map_err(other)?,
            None => v.clone(),
        },
        _ => v.clone(),
    };
    v.cast_to(to.data_type()).map_err(|e| bad(e.to_string()))
}

/// The types PostgreSQL's names stand for here.
fn known_type(name: &str) -> Option<Field> {
    let f = |t| Some(Field::new("t", t, true));
    let l = name.trim();
    if let Some(of) = l.strip_suffix("[]") {
        return f(DataType::List(Arc::new(known_type(of)?.with_name("item"))));
    }
    let (base, args) = match (l.find('('), l.rfind(')')) {
        (Some(a), Some(b)) if a < b => (format!("{}{}", l[..a].trim_end(), &l[b + 1..]), l[a + 1..b].split(',').map(|n| n.trim().parse::<i32>().ok()).collect::<Option<Vec<_>>>()?),
        _ => (l.to_string(), vec![]),
    };
    let t = match base.split_whitespace().collect::<Vec<_>>().join(" ").as_str() {
        "text" | "varchar" | "character varying" | "char" | "character" | "bpchar" | "name" | "string" => DataType::Utf8,
        "json" | "jsonb" => return f(DataType::Utf8).map(|f| pgforms::marked(f, JSONB)),
        "uuid" => return f(DataType::Utf8).map(|f| pgforms::marked(f, UUID)),
        "int" | "integer" | "int4" => DataType::Int32,
        "bigint" | "int8" => DataType::Int64,
        "smallint" | "int2" => DataType::Int16,
        "bool" | "boolean" => DataType::Boolean,
        "real" | "float4" => DataType::Float32,
        "double precision" | "double" | "float8" | "float" => DataType::Float64,
        "date" => DataType::Date32,
        "timestamp" | "timestamp without time zone" => DataType::Timestamp(TimeUnit::Microsecond, None),
        "timestamptz" | "timestamp with time zone" => DataType::Timestamp(TimeUnit::Microsecond, Some("+00:00".into())),
        "bytea" => DataType::Binary,
        "numeric" | "decimal" => match args.as_slice() {
            [] => DataType::Decimal128(38, 10),
            [p] if (1..=38).contains(p) => DataType::Decimal128(*p as u8, 0),
            [p, s] if (1..=38).contains(p) && (0..=*p).contains(s) => DataType::Decimal128(*p as u8, *s as i8),
            _ => return None,
        },
        _ => return None,
    };
    f(t)
}

fn type_text(f: &Field) -> String {
    match (mark(f), f.data_type()) {
        (Some(JSONB), _) => "jsonb".into(),
        (Some(UUID), _) => "uuid".into(),
        (_, DataType::Int16) => "SMALLINT".into(),
        (_, DataType::Int32) => "INTEGER".into(),
        (_, DataType::Int64) => "BIGINT".into(),
        (_, DataType::Float32) => "REAL".into(),
        (_, DataType::Float64) => "DOUBLE PRECISION".into(),
        (_, DataType::Boolean) => "BOOLEAN".into(),
        (_, DataType::Date32) => "DATE".into(),
        (_, DataType::Decimal128(p, s)) => format!("DECIMAL({p}, {s})"),
        (_, DataType::Timestamp(_, None)) => "TIMESTAMP".into(),
        (_, DataType::Timestamp(_, Some(_))) => "TIMESTAMPTZ".into(),
        (_, DataType::Utf8 | DataType::Utf8View | DataType::LargeUtf8) => "TEXT".into(),
        (_, t) => t.to_string(),
    }
}

/// A value's text, as PostgreSQL writes it.
fn show(v: &ScalarValue) -> String {
    match v {
        ScalarValue::Utf8(Some(s)) | ScalarValue::LargeUtf8(Some(s)) | ScalarValue::Utf8View(Some(s)) => s.clone(),
        ScalarValue::Boolean(Some(b)) => b.to_string(),
        v if v.is_null() => String::new(),
        v => {
            let t = v.to_array().ok().and_then(|a| datafusion::arrow::util::display::array_value_to_string(&a, 0).ok()).unwrap_or_else(|| v.to_string());
            match v.data_type() {
                DataType::Timestamp(_, z) => t.replacen('T', " ", 1).trim_end_matches('Z').to_string() + if z.is_some() { "+00" } else { "" },
                _ => t,
            }
        }
    }
}

/// A value as a constant of a statement.
fn constant(v: &ScalarValue, f: &Field) -> Res<AExpr> {
    let text = |s: String| AExpr::Value(AValue::SingleQuotedString(s).into());
    let number = |s: String| AExpr::Value(AValue::Number(s, false).into());
    let cast = |e: AExpr, t: &DataType| pgforms::call("arrow_cast", vec![e, text(match t {
        DataType::Timestamp(_, z) => format!("Timestamp(Microsecond, {})", if z.is_some() { "Some(\"+00:00\")" } else { "None" }),
        t => t.to_string(),
    })]);
    let null = AExpr::Value(AValue::Null.into());
    let e = match v {
        v if v.is_null() => cast(null, f.data_type()),
        ScalarValue::Int16(_) | ScalarValue::Int32(_) | ScalarValue::Int64(_) => {
            let s = v.to_string();
            match s.strip_prefix('-') {
                // (the smallest number has no positive of its kind)
                Some(_) if s == i64::MIN.to_string() => cast(text(s), &DataType::Int64),
                Some(p) => AExpr::Nested(Box::new(AExpr::UnaryOp { op: ast::UnaryOperator::Minus, expr: Box::new(number(p.into())) })),
                None => number(s),
            }
        }
        ScalarValue::Boolean(Some(b)) => AExpr::Value(AValue::Boolean(*b).into()),
        ScalarValue::Binary(Some(b)) => pgforms::call("decode", vec![text(b.iter().map(|x| format!("{x:02x}")).collect()), text("hex".into())]),
        ScalarValue::Utf8(Some(s)) => text(s.clone()),
        ScalarValue::Float64(Some(x)) => cast(text(format!("{x:?}")), f.data_type()),
        ScalarValue::Float32(Some(x)) => cast(text(format!("{x:?}")), f.data_type()),
        ScalarValue::Decimal128(..) | ScalarValue::Date32(_) | ScalarValue::TimestampMicrosecond(..) => cast(text(show(v).trim_end_matches("+00").to_string()), f.data_type()),
        ScalarValue::TimestampNanosecond(..) | ScalarValue::TimestampMillisecond(..) | ScalarValue::TimestampSecond(..) | ScalarValue::Utf8View(_) | ScalarValue::LargeUtf8(_) => {
            let t = match f.data_type() { DataType::Timestamp(_, z) => DataType::Timestamp(TimeUnit::Microsecond, z.clone()), _ => DataType::Utf8 };
            let v = v.cast_to(&t).map_err(other)?;
            return constant(&v, &f.clone().with_data_type(t));
        }
        ScalarValue::List(l) => {
            let DataType::List(of) = f.data_type() else { return raised("0A000", "a list of an unknown type") };
            let items = l.value(0);
            let elem = (0..datafusion::arrow::array::Array::len(&items)).map(|i| constant(&ScalarValue::try_from_array(&items, i).map_err(other)?, of)).collect::<Res<Vec<_>>>()?;
            AExpr::Array(ast::Array { elem, named: true })
        }
        v => cast(text(show(v)), f.data_type()),
    };
    Ok(match mark(f) {
        Some(JSONB) => pgforms::call("pg_json", vec![e]),
        Some(UUID) => pgforms::call("pg_uuid", vec![e]),
        _ => e,
    })
}

fn parse_one(sql: &str) -> Result<Statement, String> {
    let mut v = super::pgforms::parsed_plain(sql).map_err(|e| e.to_string())?;
    if v.len() != 1 { Err(format!("one statement expected: {sql}")) } else { Ok(v.remove(0)) }
}

fn parts(e: &AExpr) -> Option<Vec<String>> {
    match e {
        AExpr::Identifier(i) => Some(vec![ident(i)]),
        AExpr::CompoundIdentifier(v) => Some(v.iter().map(ident).collect()),
        _ => None,
    }
}

fn argument(e: &AExpr) -> Option<usize> {
    match e {
        AExpr::Value(v) => match &v.value {
            AValue::Placeholder(p) => p.strip_prefix('$')?.parse::<usize>().ok()?.checked_sub(1),
            _ => None,
        },
        _ => None,
    }
}

fn function_name(f: &ast::Function) -> String {
    match f.name.0.as_slice() {
        [s, _] if !s.to_string().trim_matches('"').eq_ignore_ascii_case("public") => String::new(),
        _ => unquote(&f.name),
    }
}

/// Whether the statement is or may be one for functions: a CALL, or it calls a function of ours.
pub fn calls_functions(st: &Statement, code: &plpg::Code) -> bool {
    if matches!(st, Statement::Call(_)) {
        return true;
    }
    if code.funcs.is_empty() || !matches!(st, Statement::Query(_) | Statement::Insert(_) | Statement::Update(_) | Statement::Delete(_)) {
        return false;
    }
    ast::visit_expressions(st, |e| match e {
        AExpr::Function(f) if code.funcs.contains_key(&function_name(f)) => ControlFlow::Break(()),
        _ => ControlFlow::Continue(()),
    })
    .is_break()
}

/// The functions a statement calls, known to DataFusion under names of their own until dropped.
pub struct Calls {
    ctx: datafusion::prelude::SessionContext,
    names: Vec<String>,
    txn: Arc<Mutex<Option<Txn>>>,
}

impl Drop for Calls {
    fn drop(&mut self) {
        self.names.iter().for_each(|n| drop(self.ctx.deregister_udf(n)));
    }
}

/// Gives the functions of a query its transaction for as long as this lives.
struct Lent<'a> {
    calls: Arc<Calls>,
    from: &'a mut Txn,
}

impl<'a> Lent<'a> {
    fn new(calls: Arc<Calls>, x: &'a mut Txn) -> Lent<'a> {
        let stand_in = x.store().begin();
        *calls.txn.lock().unwrap_or_else(|e| e.into_inner()) = Some(std::mem::replace(x, stand_in));
        Lent { calls, from: x }
    }
}

impl Drop for Lent<'_> {
    fn drop(&mut self) {
        // (waits for a function that still runs; it ends soon once nobody waits for it)
        if let Some(x) = self.calls.txn.lock().unwrap_or_else(|e| e.into_inner()).take() {
            *self.from = x;
        }
    }
}

/// Runs `f` with the transaction lent to the functions the current statement calls.
pub async fn lending<T>(x: &mut Txn, f: impl Future<Output = T>) -> T {
    match CALLS.try_with(Clone::clone).ok().flatten() {
        Some(c) => {
            let _lent = Lent::new(c, x);
            f.await
        }
        None => f.await,
    }
}

/// Polls with room on the stack: functions, triggers and their statements nest.
struct Roomy<F>(F);

impl<F: Future + Unpin> Future for Roomy<F> {
    type Output = F::Output;
    fn poll(mut self: Pin<&mut Self>, cx: &mut std::task::Context<'_>) -> std::task::Poll<F::Output> {
        stacker::maybe_grow(1 << 20, 8 << 20, || Pin::new(&mut self.0).poll(cx))
    }
}

impl SqlEngine {
    /// Replaces the calls of our functions in `st`.
    fn bind_calls(&self, st: &mut Statement, code: &Arc<plpg::Code>) -> Res<Option<Arc<Calls>>> {
        if code.funcs.is_empty() {
            return Ok(None);
        }
        let txn: Arc<Mutex<Option<Txn>>> = Default::default();
        let mut calls = Calls { ctx: self.ctx.clone(), names: vec![], txn: txn.clone() };
        let mut known: HashMap<String, String> = HashMap::new();
        let bad = ast::visit_expressions_mut(st, |e| {
            let AExpr::Function(f) = e else { return ControlFlow::Continue(()) };
            let name = function_name(f);
            let Some(func) = code.funcs.get(&name) else { return ControlFlow::Continue(()) };
            let own = match known.get(&name) {
                Some(n) => n.clone(),
                None => match self.register_call(func, &txn) {
                    Ok(n) => {
                        calls.names.push(n.clone());
                        known.insert(name.clone(), n.clone());
                        n
                    }
                    Err(e) => return ControlFlow::Break(e),
                },
            };
            f.name = ast::ObjectName::from(vec![ast::Ident::new(own)]);
            ControlFlow::Continue(())
        });
        match bad {
            ControlFlow::Break(e) => Err(e),
            ControlFlow::Continue(()) => Ok((!calls.names.is_empty()).then(|| Arc::new(calls))),
        }
    }

    fn register_call(&self, func: &Arc<Func>, txn: &Arc<Mutex<Option<Txn>>>) -> Res<String> {
        static NEXT: AtomicU64 = AtomicU64::new(1);
        if func.returns == "trigger" {
            return raised("0A000", "trigger functions can only be called as triggers");
        }
        if func.procedure {
            return raised("42809", format!("{} is a procedure: to call a procedure, use CALL", func.name));
        }
        let gives = self.type_of(&func.returns, None)?;
        let name = format!("user_fn_{}", NEXT.fetch_add(1, Ordering::Relaxed));
        let (me, func, txn, who) = (self.me.get().cloned().unwrap_or_default(), func.clone(), txn.clone(), who());
        let handle = self.rt.handle().clone();
        let mark = mark(&gives).map(|m| if m == JSONB { JSONB } else { UUID });
        let to = gives.clone();
        let run = move |a: &[ScalarValue], f: &[Arc<Field>]| -> Result<ScalarValue, String> {
            let e = me.upgrade().ok_or("functions in queries need the server")?;
            let mut x = txn.lock().unwrap_or_else(|e| e.into_inner());
            let x = x.as_mut().ok_or("a function of the database cannot be used here")?;
            let args = a.iter().cloned().zip(f.iter().cloned()).collect();
            let run = async {
                x.refresh();
                match e.call(&func, args, x).await? {
                    Got::One(v, _) => fit(&v, &to),
                    Got::Rec(_) => raised("0A000", "a function that returns a record: not supported"),
                }
            };
            let run = pgforms::SESSION.scope(who.session, WHO.scope(who.clone(), run));
            let either = async {
                match futures::future::select(Box::pin(run), Box::pin(who.stop.wait())).await {
                    futures::future::Either::Left((r, _)) => r,
                    _ => raised("57014", super::CANCELLED),
                }
            };
            tokio::task::block_in_place(|| handle.block_on(either)).map_err(|e| e.to_string())
        };
        self.ctx.register_udf(pgforms::function(name.clone(), gives.data_type().clone(), mark, Arc::new(run)));
        Ok(name)
    }

    /// The field of a type's name: SQL's, `t.c%TYPE`. `x`: to find tables.
    fn type_of(&self, ty: &str, x: Option<&Txn>) -> Res<Arc<Field>> {
        let l = ty.trim().to_ascii_lowercase();
        if let Some(c) = l.strip_suffix("%type") {
            let mut p = c.trim().rsplit('.');
            let (col, table) = (p.next().unwrap_or(""), p.next().unwrap_or(""));
            let s = self.columns_of(table, x).ok_or_else(|| RowError::Raised { code: "42P01".into(), text: format!("relation \"{table}\" does not exist") })?;
            return Ok(s.field_with_name(col).map_err(|_| RowError::Raised { code: "42703".into(), text: format!("column \"{col}\" of relation \"{table}\" does not exist") })?.clone().into());
        }
        if l == "void" {
            return Ok(Arc::new(Field::new("void", DataType::Utf8, true)));
        }
        static KNOWN: Mutex<Option<HashMap<String, Arc<Field>>>> = Mutex::new(None);
        if let Some(f) = KNOWN.lock().unwrap().get_or_insert_default().get(&l) {
            return Ok(f.clone());
        }
        let bad = |e: String| RowError::Raised { code: "42704".into(), text: format!("type \"{ty}\" is not known or not supported here: {e}") };
        let f = match known_type(&l) {
            Some(f) => f,
            None => {
                let sql = pgforms::rewrite_expr(&format!("CAST(NULL AS {l})"));
                let e = self.ctx.state().create_logical_expr(&sql, &DFSchema::empty()).map_err(|e| bad(e.to_string()))?;
                let f = datafusion::logical_expr::ExprSchemable::to_field(&e, &DFSchema::empty()).map_err(|e| bad(e.to_string()))?.1;
                f.as_ref().clone()
            }
        };
        let f = Arc::new(f.with_nullable(true));
        KNOWN.lock().unwrap().get_or_insert_default().insert(l, f.clone());
        Ok(f)
    }

    /// A table's columns, application or column table.
    fn columns_of(&self, table: &str, x: Option<&Txn>) -> Option<SchemaRef> {
        if let Some(t) = x.and_then(|x| x.table(table)) {
            return Some(schema_of(&t.meta(), false));
        }
        let c = self.ctx.state().config_options().catalog.clone();
        let s = self.ctx.catalog(&c.default_catalog)?.schema(&c.default_schema)?;
        // (known at once: no table of ours is looked up elsewhere)
        futures::executor::block_on(s.table(table)).ok().flatten().map(|p| p.schema())
    }

    /// Runs a function; `args` in the caller's types.
    fn call<'a>(&'a self, func: &'a Arc<Func>, mut args: Vec<(ScalarValue, Arc<Field>)>, x: &'a mut Txn) -> Later<'a, Got> {
        Box::pin(Roomy(Box::pin(async move {
            let mut who = who();
            who.depth += 1;
            if who.depth > DEEPEST {
                return raised("54001", format!("stack depth limit exceeded: more than {DEEPEST} calls inside each other (a trigger or function that calls itself?)"));
            }
            let least = func.params.iter().take_while(|p| p.default.is_none()).count();
            if args.len() > func.params.len() || args.len() < least {
                return raised("42883", format!("function {}: {} arguments expected, {} given", func.name, func.params.len(), args.len()));
            }
            let mut f = Frame { name: func.name.clone(), args: vec![], scopes: vec![(None, HashMap::new())], found: false, count: 0, error: None, who: who.clone(), trigger: false };
            for p in &func.params[args.len()..] {
                let e = Frag::new(p.default.clone().unwrap_or("NULL".into()));
                args.push(match self.eval(&mut f, &e, x).await? {
                    Got::One(v, t) => (v, t),
                    Got::Rec(_) => return raised("42804", "a record as a default"),
                });
            }
            let to = self.type_of(&func.returns, Some(x))?;
            if func.strict && args.iter().any(|a| a.0.is_null()) {
                return Ok(Got::One(ScalarValue::try_from(to.data_type()).map_err(other)?, to));
            }
            for (i, (p, (v, _))) in func.params.iter().zip(&args).enumerate() {
                let field = self.type_of(&p.ty, Some(x))?;
                let n = if p.name.is_empty() { format!("${}", i + 1) } else { p.name.clone() };
                f.put(&n, Slot::One { val: fit(v, &field)?, field, constant: false, not_null: false });
                f.args.push(n);
            }
            let code = func.code()?;
            let void = func.returns == "void" || func.procedure;
            let r = if func.sql { self.sql_body(&code, &mut f, x, void).await } else { WHO.scope(who, self.run_block(&code, &mut f, x)).await };
            match r.map_err(|e| self.placed(e, func))? {
                Flow::Return(Got::One(v, t)) if !void => Ok(Got::One(fit(&v, &to)?, if v.is_null() { to } else { let _ = t; to })),
                Flow::Return(g @ Got::Rec(_)) if !void => Ok(g),
                _ if void => Ok(Got::One(ScalarValue::from(""), to)),
                _ => raised("2F005", format!("control reached end of function {} without RETURN", func.name)),
            }
        })))
    }

    fn placed(&self, e: RowError, f: &Func) -> RowError {
        match e {
            // errors of ours and DataFusion's do not say where
            RowError::Other(m) if !m.contains("(function ") => RowError::Other(format!("{m} (function {})", f.name)),
            e => e,
        }
    }

    /// `LANGUAGE sql`: the first value of the last statement.
    async fn sql_body(&self, b: &Block, f: &mut Frame, x: &mut Txn, void: bool) -> Res<Flow> {
        let mut last = None;
        for s in &b.body {
            let Stmt::Sql(q, _) = s else { continue };
            let who = f.who.clone();
            last = Some(WHO.scope(who, self.run_piece(f, q, x)).await?);
        }
        let o = last.expect("a statement");
        if void {
            return Ok(Flow::On);
        }
        if o.schema.fields().is_empty() {
            return raised("42P13", format!("function {}: the last statement must give the result", f.name));
        }
        let field = o.schema.fields()[0].clone();
        let v = match o.batches.iter().find(|b| b.num_rows() > 0) {
            Some(b) => ScalarValue::try_from_array(b.column(0), 0).map_err(other)?,
            None => ScalarValue::try_from(field.data_type()).map_err(other)?,
        };
        Ok(Flow::Return(Got::One(v, field)))
    }

    fn run_block<'a>(&'a self, b: &'a Block, f: &'a mut Frame, x: &'a mut Txn) -> Later<'a, Flow> {
        Box::pin(Roomy(Box::pin(async move {
            f.scopes.push((b.label.clone(), HashMap::new()));
            let n = f.scopes.len();
            let r = self.block_inside(b, f, x).await;
            f.scopes.truncate(n - 1);
            Ok(match r? {
                Flow::Leave { again: false, label: Some(l) } if b.label.as_ref() == Some(&l) => Flow::On,
                r => r,
            })
        })))
    }

    async fn block_inside(&self, b: &Block, f: &mut Frame, x: &mut Txn) -> Res<Flow> {
        let depth = f.scopes.len();
        for v in &b.vars {
            let s = self.declared(v, f, x).await?;
            f.put(&v.name, s);
        }
        if b.handlers.is_empty() {
            return self.run_stmts(&b.body, f, x).await;
        }
        // an error takes back what the block did
        let m = x.mark();
        let e = match self.run_stmts(&b.body, f, x).await {
            Err(e) => e,
            r => return r,
        };
        let code = code_of(&e);
        // (a conflict starts the whole statement again; a cancelled one is not for OTHERS to catch)
        let own = |c: &str| condition(c).unwrap_or(c) == code || (condition(c).unwrap_or(c).ends_with("000") && condition(c).unwrap_or(c)[..2] == code[..2]);
        let Some(h) = b.handlers.iter().find(|h| h.0.iter().any(|c| own(c) || (c == "others" && !["57014", "P0004"].contains(&code.as_str())))).filter(|_| e != RowError::Conflict) else { return Err(e) };
        x.back_to(&m);
        f.scopes.truncate(depth);
        let text = match e {
            RowError::Raised { text, .. } => text,
            e => e.to_string(),
        };
        let before = f.error.replace((code, text));
        let r = self.run_stmts(&h.1, f, x).await;
        f.error = before;
        r
    }

    async fn declared(&self, v: &Declared, f: &mut Frame, x: &mut Txn) -> Res<Slot> {
        let l = v.ty.to_ascii_lowercase();
        let table = l.strip_suffix("%rowtype").map(str::trim);
        let row = match table {
            Some(t) => Some(self.columns_of(t, Some(x)).ok_or_else(|| RowError::Raised { code: "42P01".into(), text: format!("relation \"{t}\" does not exist") })?),
            None if known_type(&l).is_none() && !l.contains('%') => self.columns_of(&l, Some(x)),
            None => None,
        };
        let mut s = match (l.as_str(), row) {
            ("record", _) => Slot::Rec(Rec { fields: Arc::new(Schema::empty()), vals: None, fixed: false }),
            (_, Some(fields)) => Slot::Rec(Rec { fields, vals: None, fixed: true }),
            _ => {
                let field = self.type_of(&v.ty, Some(x))?;
                Slot::One { val: ScalarValue::try_from(field.data_type()).map_err(other)?, field, constant: false, not_null: v.not_null }
            }
        };
        if let Some(e) = &v.init {
            let g = self.eval(f, e, x).await?;
            give(&mut s, g, &v.name)?;
        } else if v.not_null {
            return raised("22004", format!("variable \"{}\" must have a default value, since it's declared NOT NULL", v.name));
        }
        if let Slot::One { constant, .. } = &mut s {
            *constant = v.constant;
        }
        Ok(s)
    }

    async fn step(&self, f: &Frame) -> Res<()> {
        thread_local!(static STEPS: Cell<u32> = const { Cell::new(0) });
        let n = STEPS.with(|s| s.replace(s.get().wrapping_add(1)));
        if n % 64 == 0 {
            if f.who.stop.on.load(Ordering::Relaxed) {
                return raised("57014", super::CANCELLED);
            }
            tokio::task::yield_now().await;
        }
        Ok(())
    }

    fn run_stmts<'a>(&'a self, b: &'a [Stmt], f: &'a mut Frame, x: &'a mut Txn) -> Later<'a, Flow> {
        Box::pin(async move {
            for s in b {
                self.step(f).await?;
                match self.run_stmt(s, f, x).await? {
                    Flow::On => {}
                    r => return Ok(r),
                }
            }
            Ok(Flow::On)
        })
    }

    async fn truth(&self, f: &mut Frame, e: &Arc<Frag>, x: &mut Txn) -> Res<bool> {
        match self.eval(f, e, x).await? {
            Got::One(ScalarValue::Boolean(b), _) => Ok(b == Some(true)),
            Got::One(v, _) if v.is_null() => Ok(false),
            Got::One(v, _) => Ok(fit(&v, &Field::new("c", DataType::Boolean, true))? == ScalarValue::from(true)),
            Got::Rec(_) => raised("42804", format!("not a condition: {}", e.sql)),
        }
    }

    async fn scalar(&self, f: &mut Frame, e: &Arc<Frag>, x: &mut Txn) -> Res<(ScalarValue, Arc<Field>)> {
        match self.eval(f, e, x).await? {
            Got::One(v, t) => Ok((v, t)),
            Got::Rec(_) => raised("42804", format!("a single value expected: {}", e.sql)),
        }
    }

    async fn bound(&self, f: &mut Frame, e: &Arc<Frag>, x: &mut Txn, what: &str) -> Res<i64> {
        let (v, _) = self.scalar(f, e, x).await?;
        match fit(&v, &Field::new("i", DataType::Int64, true))? {
            ScalarValue::Int64(Some(i)) => Ok(i),
            _ => raised("22004", format!("{what} of FOR loop cannot be null")),
        }
    }

    async fn run_stmt(&self, s: &Stmt, f: &mut Frame, x: &mut Txn) -> Res<Flow> {
        // what a loop does with how its body ended: Some = the loop ends with this
        fn after(r: Flow, label: &Option<String>) -> Option<Flow> {
            match r {
                Flow::On | Flow::Leave { again: true, label: None } => None,
                Flow::Leave { again: true, label: l } if l == *label => None,
                Flow::Leave { again: false, label: None } => Some(Flow::On),
                Flow::Leave { again: false, label: l } if l == *label => Some(Flow::On),
                r => Some(r),
            }
        }
        match s {
            Stmt::Null => {}
            Stmt::Block(b) => return self.run_block(b, f, x).await,
            Stmt::Assign(to, e) => {
                let g = self.eval(f, e, x).await?;
                assign(f, to, g)?;
            }
            Stmt::If(branches, rest) => {
                for (c, b) in branches {
                    if self.truth(f, c, x).await? {
                        return self.run_stmts(b, f, x).await;
                    }
                }
                return self.run_stmts(rest, f, x).await;
            }
            Stmt::Case(of, branches, rest) => {
                let of = match of {
                    Some(e) => Some(self.scalar(f, e, x).await?),
                    None => None,
                };
                for (vals, b) in branches {
                    for v in vals {
                        let yes = match &of {
                            None => self.truth(f, v, x).await?,
                            Some((a, t)) => {
                                let (v, vt) = self.scalar(f, v, x).await?;
                                // in the wider of both types
                                let wide = datafusion::logical_expr::type_coercion::binary::comparison_coercion(t.data_type(), vt.data_type()).unwrap_or(DataType::Utf8);
                                !a.is_null() && !v.is_null() && a.cast_to(&wide).map_err(other)? == v.cast_to(&wide).map_err(other)?
                            }
                        };
                        if yes {
                            return self.run_stmts(b, f, x).await;
                        }
                    }
                }
                return match rest {
                    Some(b) => self.run_stmts(b, f, x).await,
                    None => raised("20000", "case not found: no WHEN met and there is no ELSE"),
                };
            }
            Stmt::Loop(label, b) => loop {
                self.step(f).await?;
                if let Some(r) = after(self.run_stmts(b, f, x).await?, label) {
                    return Ok(r);
                }
            },
            Stmt::While(label, c, b) => {
                while self.truth(f, c, x).await? {
                    self.step(f).await?;
                    if let Some(r) = after(self.run_stmts(b, f, x).await?, label) {
                        return Ok(r);
                    }
                }
            }
            Stmt::For { label, var, reverse, from, to, by, body } => {
                let mut i = self.bound(f, from, x, "lower bound").await?;
                let last = self.bound(f, to, x, "upper bound").await?;
                let by = match by {
                    Some(e) => self.bound(f, e, x, "BY value").await?,
                    None => 1,
                };
                if by <= 0 {
                    return raised("22023", "BY value of FOR loop must be greater than zero");
                }
                let mut any = false;
                f.scopes.push((label.clone(), HashMap::new()));
                let n = f.scopes.len();
                let r = loop {
                    if if *reverse { i < last } else { i > last } {
                        break Ok(Flow::On);
                    }
                    any = true;
                    let v = i32::try_from(i).map_or((DataType::Int64, ScalarValue::from(i)), |i| (DataType::Int32, ScalarValue::from(i)));
                    f.put(var, one(Field::new(var, v.0, true), v.1));
                    if let Err(e) = self.step(f).await {
                        break Err(e);
                    }
                    match self.run_stmts(body, f, x).await.map(|r| after(r, label)) {
                        Ok(None) => {}
                        Ok(Some(r)) => break Ok(r),
                        Err(e) => break Err(e),
                    }
                    match if *reverse { i.checked_sub(by) } else { i.checked_add(by) } {
                        Some(n) => i = n,
                        None => break Ok(Flow::On),
                    }
                };
                f.scopes.truncate(n - 1);
                if matches!(r, Ok(Flow::On)) {
                    f.found = any;
                }
                return r;
            }
            Stmt::ForRows { label, to, rows, body } => {
                let o = match rows {
                    Rows::Query(q) => self.run_piece(f, q, x).await?,
                    Rows::Execute(q, args) => self.run_text(f, q, args, x).await?,
                };
                if o.schema.fields().is_empty() {
                    return raised("42601", "FOR .. IN: the statement gives no rows");
                }
                let mut any = false;
                for b in &o.batches {
                    for i in 0..b.num_rows() {
                        any = true;
                        self.step(f).await?;
                        put_row(f, to, &o.schema, Some((b, i)))?;
                        if let Some(r) = after(self.run_stmts(body, f, x).await?, label) {
                            f.found = true;
                            return Ok(r);
                        }
                    }
                }
                f.found = any;
            }
            Stmt::ForEach { label, to, list, body } => {
                let (v, t) = self.scalar(f, list, x).await?;
                let (ScalarValue::List(l), DataType::List(of)) = (&v, t.data_type()) else { return raised("42804", "FOREACH expression must yield an array, not NULL or a single value") };
                if v.is_null() {
                    return raised("22004", "FOREACH expression must not be null");
                }
                let items = l.value(0);
                let n = datafusion::arrow::array::Array::len(&items);
                for i in 0..n {
                    self.step(f).await?;
                    assign(f, to, Got::One(ScalarValue::try_from_array(&items, i).map_err(other)?, of.clone()))?;
                    if let Some(r) = after(self.run_stmts(body, f, x).await?, label) {
                        return Ok(r);
                    }
                }
                f.found = n > 0;
            }
            Stmt::Leave(again, label, cond) => {
                let yes = match cond {
                    Some(c) => self.truth(f, c, x).await?,
                    None => true,
                };
                if yes {
                    return Ok(Flow::Leave { again: *again, label: label.clone() });
                }
            }
            Stmt::Return(None) => return Ok(Flow::Return(Got::One(ScalarValue::Null, Arc::new(Field::new("r", DataType::Null, true))))),
            Stmt::Return(Some(e)) => return Ok(Flow::Return(self.eval(f, e, x).await?)),
            Stmt::Sql(q, into) => {
                let o = self.run_piece(f, q, x).await?;
                self.after(f, o, into.as_ref(), true)?;
            }
            Stmt::Perform(q) => {
                let o = self.run_piece(f, q, x).await?;
                self.after(f, o, None, false)?;
            }
            Stmt::Execute(q, args, into) => {
                let found = f.found;
                let o = self.run_text(f, q, args, x).await?;
                self.after(f, o, into.as_ref(), false)?;
                f.found = found; // (as in PostgreSQL)
            }
            Stmt::Raise { level, code, format, args, options } => {
                let mut code = code.clone();
                let mut text = String::new();
                if let Some(t) = format {
                    let mut vals = Vec::new();
                    for a in args {
                        let (v, _) = self.scalar(f, a, x).await?;
                        vals.push(match v {
                            _ if v.is_null() => "<NULL>".to_string(),
                            ScalarValue::Boolean(Some(b)) => if b { "t" } else { "f" }.to_string(),
                            v => show(&v),
                        });
                    }
                    let mut vals = vals.into_iter();
                    let mut it = t.chars().peekable();
                    while let Some(c) = it.next() {
                        match c {
                            '%' if it.next_if_eq(&'%').is_some() => text.push('%'),
                            '%' => text += &vals.next().unwrap_or_default(),
                            c => text.push(c),
                        }
                    }
                }
                let mut more = String::new();
                for (n, e) in options {
                    let v = show(&self.scalar(f, e, x).await?.0);
                    match n.as_str() {
                        "errcode" => code = Some(condition(&v).map_or(v, String::from)),
                        "message" => text = v,
                        n => more += &format!("\n{}:  {v}", n.to_uppercase()),
                    }
                }
                let code = code.unwrap_or("P0001".into());
                if code.len() != 5 || !code.bytes().all(|b| b.is_ascii_uppercase() || b.is_ascii_digit()) {
                    return raised("42704", format!("unrecognized exception condition \"{code}\""));
                }
                if text.is_empty() {
                    text = code.clone();
                }
                text = text.replace('\u{1}', " ") + &more;
                if level == "exception" {
                    return raised(&code, text);
                }
                let mut n = f.who.notes.lock().unwrap();
                if n.len() < 10_000 {
                    n.push((level.clone(), text));
                }
            }
            Stmt::Again => {
                return match &f.error {
                    Some((c, t)) => raised(c, t),
                    None => raised("0Z002", "RAISE without parameters cannot be used outside an exception handler"),
                };
            }
            Stmt::Assert(c, m) => {
                if !self.truth(f, c, x).await? {
                    let m = match m {
                        Some(m) => show(&self.scalar(f, m, x).await?.0),
                        None => "assertion failed".into(),
                    };
                    return raised("P0004", m);
                }
            }
            Stmt::Diagnostics(items) => {
                for (to, what) in items {
                    let e = f.error.clone();
                    let v = match (what.as_str(), e) {
                        ("row_count", _) => ScalarValue::from(f.count as i64),
                        ("message_text", Some(e)) => ScalarValue::from(e.1),
                        (_, Some(e)) => ScalarValue::from(e.0),
                        _ => return raised("0Z002", "GET STACKED DIAGNOSTICS cannot be used outside an exception handler"),
                    };
                    let t = Arc::new(Field::new("d", v.data_type(), true));
                    assign(f, to, Got::One(v, t))?;
                }
            }
        }
        Ok(Flow::On)
    }

    /// Notes what a statement did, and gives its first row to INTO.
    fn after(&self, f: &mut Frame, o: SqlOutput, into: Option<&Into>, must: bool) -> Res<()> {
        let rows: usize = o.batches.iter().map(|b| b.num_rows()).sum();
        let query = o.tag.is_empty() || o.tag.starts_with("SELECT");
        let changed = o.tag.split_whitespace().last().and_then(|n| n.parse().ok()).unwrap_or(0);
        f.count = if query { rows as u64 } else { changed };
        f.found = f.count > 0;
        let Some(into) = into else {
            if must && !o.schema.fields().is_empty() {
                return raised("42601", "query has no destination for result data: use INTO, or PERFORM to drop it");
            }
            return Ok(());
        };
        if into.strict && rows == 0 {
            return raised("P0002", "query returned no rows");
        }
        if rows > 1 && (into.strict || !query) {
            return raised("P0003", "query returned more than one row");
        }
        let first = o.batches.iter().find(|b| b.num_rows() > 0).map(|b| (b, 0));
        if query && first.is_some() {
            f.count = 1;
        }
        put_row(f, &into.to, &o.schema, first)
    }

    /// A piece of SQL ready to run; made once per statement of the client.
    fn ready(&self, f: &Frame, q: &Frag, expr: bool, x: &Txn) -> Res<Arc<Ready>> {
        if let Some(r) = f.who.ready.lock().unwrap().get(&q.id) {
            return Ok(r.clone());
        }
        let sql = if expr { format!("SELECT {}", q.sql) } else { q.sql.clone() };
        let sql = plpg::plain(&sql).unwrap_or(sql);
        let sql = pgforms::rewrite(&sql).unwrap_or(sql);
        #[cfg(feature = "vortex")]
        let sql = super::decimals::exact_text(&sql).unwrap_or(sql);
        let st = parse_one(&sql).map_err(|e| RowError::Raised { code: "42601".into(), text: format!("{e} (in: {})", q.sql) })?;
        let mut columns = HashSet::new();
        let _ = ast::visit_relations(&st, |r| {
            if let Some(s) = self.columns_of(&unquote(r), Some(x)) {
                columns.extend(s.fields().iter().map(|f| f.name().clone()));
            }
            ControlFlow::<()>::Continue(())
        });
        let code = x.code();
        let can_be_plain = expr && !calls_functions(&st, &code) && match &st {
            Statement::Query(q) => match q.body.as_ref() {
                SetExpr::Select(s) => s.from.is_empty() && s.selection.is_none() && s.projection.len() == 1 && q.order_by.is_none() && q.limit_clause.is_none() && q.with.is_none() && ast::visit_expressions(&st, |e| if matches!(e, AExpr::Subquery(_) | AExpr::Exists { .. } | AExpr::InSubquery { .. } | AExpr::AnyOp { .. } | AExpr::AllOp { .. }) { ControlFlow::Break(()) } else { ControlFlow::Continue(()) }).is_continue(),
                _ => false,
            },
            _ => false,
        };
        let r = Arc::new(Ready { st, columns, plain: Mutex::new(None), can_be_plain });
        f.who.ready.lock().unwrap().insert(q.id, r.clone());
        Ok(r)
    }

    /// An expression's value.
    fn eval<'a>(&'a self, f: &'a mut Frame, q: &'a Arc<Frag>, x: &'a mut Txn) -> Later<'a, Got> {
        Box::pin(async move {
            let r = self.ready(f, q, true, x)?;
            // a variable alone, or a whole record
            let item = match &r.st {
                Statement::Query(q) => match q.body.as_ref() {
                    SetExpr::Select(s) if s.projection.len() == 1 && s.from.is_empty() => match &s.projection[0] {
                        ast::SelectItem::UnnamedExpr(e) => Some(e),
                        _ => None,
                    },
                    _ => None,
                },
                _ => None,
            };
            if let Some(p) = item.and_then(parts)
                && let Some(u) = f.meant(&p)?
            {
                return Ok(match (f.value(&u)?, &u) {
                    (Some((v, t)), _) => Got::One(v, t),
                    (None, Used::Var(n)) => match f.slot(n) {
                        Some(Slot::Rec(r)) => Got::Rec(r.clone()),
                        _ => return raised("42703", format!("unknown variable {n}")),
                    },
                    _ => return raised("42703", "unknown variable"),
                });
            }
            if r.can_be_plain
                && let Some(g) = self.plain(f, &r)?
            {
                return Ok(g);
            }
            let o = self.run_ready(f, &r, x).await?;
            if o.schema.fields().len() != 1 {
                return raised("42601", format!("query \"{}\" returned {} columns", q.sql, o.schema.fields().len()));
            }
            let field = o.schema.fields()[0].clone();
            let mut rows = o.batches.iter().filter(|b| b.num_rows() > 0);
            let v = match rows.next() {
                None => ScalarValue::try_from(field.data_type()).map_err(other)?,
                Some(b) if b.num_rows() > 1 || rows.next().is_some() => return raised("21000", format!("query \"{}\" returned more than one row", q.sql)),
                Some(b) => ScalarValue::try_from_array(b.column(0), 0).map_err(other)?,
            };
            Ok(Got::One(v, field))
        })
    }

    /// Computes an expression over the variables. None: it has a record in it as a whole.
    fn plain(&self, f: &Frame, r: &Ready) -> Res<Option<Got>> {
        let known = r.plain.lock().unwrap().clone();
        let row = |p: &[Used]| -> Res<Option<(Vec<ScalarValue>, Vec<Arc<Field>>)>> {
            let (mut v, mut t) = (Vec::with_capacity(p.len()), Vec::with_capacity(p.len()));
            for u in p {
                let Some((a, b)) = f.value(u)? else { return Ok(None) };
                v.push(a);
                t.push(b);
            }
            Ok(Some((v, t)))
        };
        let same = |s: &SchemaRef, t: &[Arc<Field>]| s.fields().iter().zip(t).all(|(a, b)| a.data_type() == b.data_type() && a.metadata() == b.metadata());
        let p = 'p: {
            if let Some(p) = known {
                // (a block within may have a variable of the same name and another type)
                if let Some((_, t)) = row(&p.vars)? && same(&p.schema, &t) {
                    break 'p p;
                }
            }
            let mut st = r.st.clone();
            let mut vars: Vec<Used> = Vec::new();
            let mut whole = false;
            let bad = ast::visit_expressions_mut(&mut st, |e| {
                let u = match argument(e) {
                    Some(i) => Some(Used::Arg(i)),
                    None if matches!(e, AExpr::QualifiedWildcard(..)) => { whole = true; None }
                    None => match parts(e).map(|p| f.meant(&p)) {
                        Some(Err(e)) => return ControlFlow::Break(e),
                        Some(Ok(u)) => u,
                        None => None,
                    },
                };
                if let Some(u) = u {
                    if let Used::Var(n) = &u && matches!(f.slot(n), Some(Slot::Rec(_))) {
                        whole = true;
                    }
                    let i = vars.iter().position(|v| *v == u).unwrap_or_else(|| { vars.push(u); vars.len() - 1 });
                    *e = AExpr::Identifier(ast::Ident::with_quote('"', format!("__v{i}")));
                }
                ControlFlow::Continue(())
            });
            if let ControlFlow::Break(e) = bad {
                return Err(e);
            }
            if whole {
                return Ok(None);
            }
            let Some((_, t)) = row(&vars)? else { return Ok(None) };
            let schema: SchemaRef = Arc::new(Schema::new(t.iter().enumerate().map(|(i, t)| t.as_ref().clone().with_name(format!("__v{i}")).with_nullable(true)).collect::<Vec<_>>()));
            let text = st.to_string();
            let run = self.physical(&text["SELECT ".len()..], &DFSchema::try_from(schema.as_ref().clone()).map_err(other)?).map_err(other)?;
            let p = Arc::new(Plain { vars, schema, run });
            *r.plain.lock().unwrap() = Some(p.clone());
            p
        };
        let Some((v, _)) = row(&p.vars)? else { return Ok(None) };
        let cols = v.iter().map(|v| v.to_array()).collect::<Result<Vec<_>, _>>().map_err(other)?;
        let b = RecordBatch::try_new_with_options(p.schema.clone(), cols, &RecordBatchOptions::new().with_row_count(Some(1))).map_err(other)?;
        let field = p.run.return_field(&p.schema).map_err(other)?;
        let v = match p.run.evaluate(&b).map_err(other)? {
            datafusion::logical_expr::ColumnarValue::Scalar(s) => s,
            datafusion::logical_expr::ColumnarValue::Array(a) => ScalarValue::try_from_array(&a, 0).map_err(other)?,
        };
        Ok(Some(Got::One(v, field)))
    }

    /// The statement with the values of the variables in it.
    fn filled(&self, f: &Frame, r: &Ready) -> Res<Statement> {
        let mut st = r.st.clone();
        spread(f, &mut st);
        let record = |e: &AExpr| -> Option<Rec> {
            let n = match e {
                AExpr::Identifier(i) => ident(i),
                AExpr::QualifiedWildcard(o, _) => unquote(o),
                AExpr::Nested(e) => match e.as_ref() { AExpr::Identifier(i) => ident(i), _ => return None },
                _ => return None,
            };
            match f.slot(&n) {
                Some(Slot::Rec(r)) => Some(r.clone()),
                _ => None,
            }
        };
        let put = |e: &mut AExpr| -> Res<()> {
            if let AExpr::IsDistinctFrom(a, b) | AExpr::IsNotDistinctFrom(a, b) = &*e
                && let (Some(l), Some(r)) = (record(a), record(b))
            {
                let differ = l.vals != r.vals;
                *e = AExpr::Value(AValue::Boolean(differ == matches!(e, AExpr::IsDistinctFrom(..))).into());
                return Ok(());
            }
            if let AExpr::IsNull(a) | AExpr::IsNotNull(a) = &*e
                && let Some(r) = record(a)
            {
                let mut v = r.vals.iter().flatten();
                let yes = if matches!(e, AExpr::IsNull(_)) { v.all(|v| v.is_null()) } else { r.vals.is_some() && v.all(|v| !v.is_null()) };
                *e = AExpr::Value(AValue::Boolean(yes).into());
                return Ok(());
            }
            if let AExpr::Function(c) = &*e
                && matches!(function_name(c).as_str(), "to_json" | "to_jsonb" | "row_to_json")
                && let ast::FunctionArguments::List(l) = &c.args
                && let [ast::FunctionArg::Unnamed(ast::FunctionArgExpr::Expr(a))] = l.args.as_slice()
                && let Some(r) = record(a)
            {
                *e = match &r.vals {
                    None => pgforms::call("pg_json", vec![AExpr::Value(AValue::Null.into())]),
                    Some(v) => {
                        let mut o = Vec::new();
                        for (t, v) in r.fields.fields().iter().zip(v) {
                            o.push(format!("{}:{}", json::Json::Text(t.name().clone()), pgforms::to_json(v, Some(t))?));
                        }
                        pgforms::call("pg_json", vec![AExpr::Value(AValue::SingleQuotedString(format!("{{{}}}", o.join(","))).into())])
                    }
                };
                return Ok(());
            }
            let u = match argument(e) {
                Some(i) => Used::Arg(i),
                None => {
                    let Some(p) = parts(e) else { return Ok(()) };
                    let Some(u) = f.meant(&p)? else { return Ok(()) };
                    if p.len() == 1 && r.columns.contains(&p[0]) {
                        return raised("42702", format!("column reference \"{}\" is ambiguous: it is a variable and a column of a table (write {}.{} for the variable, or table.{} for the column)", p[0], f.name, p[0], p[0]));
                    }
                    u
                }
            };
            if let Some((v, t)) = f.value(&u)? {
                *e = constant(&v, &t)?;
            }
            Ok(())
        };
        // (forms that take a record as a whole come before their parts)
        struct Fill<P>(P);
        impl<P: FnMut(&mut AExpr) -> Res<()>> ast::VisitorMut for Fill<P> {
            type Break = RowError;
            fn pre_visit_expr(&mut self, e: &mut AExpr) -> ControlFlow<RowError> {
                match (self.0)(e) {
                    Ok(()) => ControlFlow::Continue(()),
                    Err(e) => ControlFlow::Break(e),
                }
            }
        }
        match ast::VisitMut::visit(&mut st, &mut Fill(put)) {
            ControlFlow::Break(e) => Err(e),
            ControlFlow::Continue(()) => Ok(st),
        }
    }

    async fn run_piece(&self, f: &mut Frame, q: &Arc<Frag>, x: &mut Txn) -> Res<SqlOutput> {
        let r = self.ready(f, q, false, x)?;
        self.run_ready(f, &r, x).await
    }

    async fn run_ready(&self, f: &mut Frame, r: &Ready, x: &mut Txn) -> Res<SqlOutput> {
        let st = self.filled(f, r)?;
        if f.trigger && !matches!(st, Statement::Query(_) | Statement::Insert(_) | Statement::Update(_) | Statement::Delete(_) | Statement::Call(_)) {
            return raised("0A000", "a trigger function cannot change tables themselves (CREATE, ALTER, DROP, TRUNCATE)");
        }
        WHO.scope(f.who.clone(), self.run_in(st, x)).await
    }

    /// EXECUTE: the statement is a text; `$1` are the values of USING.
    async fn run_text(&self, f: &mut Frame, q: &Arc<Frag>, args: &[Arc<Frag>], x: &mut Txn) -> Res<SqlOutput> {
        let (v, _) = self.scalar(f, q, x).await?;
        if v.is_null() {
            return raised("22004", "query string argument of EXECUTE is null");
        }
        let mut g = Frame { name: String::new(), args: vec![], scopes: vec![(None, HashMap::new())], found: false, count: 0, error: None, who: f.who.clone(), trigger: f.trigger };
        for (i, a) in args.iter().enumerate() {
            let (val, field) = self.scalar(f, a, x).await?;
            let n = format!("${}", i + 1);
            g.put(&n, Slot::One { field, val, constant: true, not_null: false });
            g.args.push(n);
        }
        // (not kept: each text is another one)
        let q = Frag::new(show(&v));
        let r = self.ready(&g, &q, false, x)?;
        f.who.ready.lock().unwrap().remove(&q.id);
        self.run_ready(&mut g, &r, x).await
    }

    /// Runs one statement inside a transaction, functions and triggers included.
    pub fn run_in<'a>(&'a self, mut st: Statement, x: &'a mut Txn) -> Later<'a, SqlOutput> {
        Box::pin(Roomy(Box::pin(async move {
            let who = who();
            self.may_statement(&who, &st, x)?;
            x.refresh();
            if let Statement::Call(c) = &st {
                return self.run_call(c.clone(), x).await;
            }
            let (role, _) = super::statement_role(&st).or_else(|e| if matches!(st, Statement::Query(_)) { Ok((Role::Writer, super::Kind::Query)) } else { Err(e) })?;
            let role = if matches!(st, Statement::Query(_)) && pgforms::changes_sequence(&st.to_string()) { Role::Writer } else { role };
            who.role.check(role).map_err(|text| RowError::Raised { code: "42501".into(), text })?;
            let calls = self.bind_calls(&mut st, &x.code())?;
            match &st {
                Statement::Query(q) => {
                    let (view, sql) = CALLS.scope(calls.clone(), async {
                        Ok::<_, RowError>(if q.locks.is_empty() { (x.view(), st.to_string()) } else { self.lock_query(q, x).await? })
                    }).await?;
                    let run = async {
                        let df = self.ctx.sql(&sql).await?;
                        let schema: SchemaRef = Arc::new(df.schema().as_arrow().clone());
                        Ok::<_, datafusion::error::DataFusionError>((schema, df.collect().await?))
                    };
                    let (schema, batches) = CALLS.scope(calls, lending(x, VIEW.scope(view, run))).await.map_err(other)?;
                    let n: usize = batches.iter().map(|b| b.num_rows()).sum();
                    Ok(SqlOutput { schema, batches, fast_path_aggregates: 0, tag: format!("SELECT {n}"), explain: None })
                }
                Statement::Insert(_) | Statement::Update(_) | Statement::Delete(_) => {
                    if !self.changes_rows(&st, Some(x)) {
                        return raised("0A000", "functions, triggers and statements that call functions change application tables only; column tables can be read");
                    }
                    CALLS.scope(calls, self.rows_dml(&st, x)).await
                }
                _ => match CALLS.scope(None, self.rows_ddl_in(&st, x)).await? {
                    Some(o) => {
                        who.ready.lock().unwrap().clear();
                        Ok(o)
                    }
                    None => raised("0A000", format!("not possible in a function: {st}")),
                },
            }
        })))
    }

    async fn run_call(&self, c: ast::Function, x: &mut Txn) -> Res<SqlOutput> {
        let name = function_name(&c);
        let list = match &c.args {
            ast::FunctionArguments::List(l) => l.args.clone(),
            _ => vec![],
        };
        let mut given = Vec::new();
        for a in list {
            let ast::FunctionArg::Unnamed(ast::FunctionArgExpr::Expr(e)) = a else { return raised("0A000", "CALL: arguments by place only") };
            given.push(e);
        }
        let who = who();
        if name == plpg::DO {
            let Some(AExpr::Value(v)) = given.first() else { return raised("42601", "DO: a block is needed") };
            let AValue::SingleQuotedString(body) = &v.value else { return raised("42601", "DO: a block is needed") };
            let b = parser::parse(body).map_err(|text| RowError::Raised { code: "42601".into(), text })?;
            let mut f = Frame { name: "do".into(), args: vec![], scopes: vec![(None, HashMap::new())], found: false, count: 0, error: None, who: who.clone(), trigger: false };
            f.who.depth += 1;
            let deeper = f.who.clone();
            WHO.scope(deeper, self.run_block(&b, &mut f, x)).await?;
            return Ok(apptables::done("DO".into()));
        }
        let code = x.code();
        let Some(func) = code.funcs.get(&name) else { return raised("42883", format!("procedure {name} does not exist")) };
        if !func.procedure {
            return raised("42809", format!("{name} is not a procedure: to call a function, use SELECT"));
        }
        let mut f = Frame { name: String::new(), args: vec![], scopes: vec![(None, HashMap::new())], found: false, count: 0, error: None, who, trigger: false };
        let mut args = Vec::new();
        for e in given {
            args.push(self.scalar(&mut f, &Frag::new(e.to_string()), x).await?);
        }
        self.call(func, args, x).await?;
        Ok(apptables::done("CALL".into()))
    }

    /// The user's rights on the tables of a statement in a function.
    fn may_statement(&self, who: &Who, st: &Statement, x: &Txn) -> Res<()> {
        let Some(user) = &who.user else { return Ok(()) };
        let there = |n: &str| x.table(n).is_some() || self.ctx.table_exist(n).unwrap_or(true);
        super::auth_sql::check_privileges(&x.acl(), user, &there, &|n| x.tables().iter().find(|t| t.meta().indexes.iter().any(|i| i.name == n)).map(|t| t.meta().name.clone()), st).map_err(|e| match e {
            SqlError::Forbidden(text) => RowError::Raised { code: "42501".into(), text },
            SqlError::Failed(m) => RowError::Other(m),
        })
    }

    /// Runs a statement that calls functions, in the session's transaction or one of its own.
    pub(super) fn run_coded(&self, session: &mut Session, st: &Statement) -> Result<SqlOutput, SqlError> {
        let me = who();
        let names = pgforms::names(&st.to_string());
        let run = async {
            let x = match session.rows.as_mut() {
                Some(x) => return self.run_in(st.clone(), x).await,
                None if session.txn.is_some() => return Err(RowError::Other("the transaction began before application tables were open".into())),
                None => self.rows.get().ok_or_else(|| RowError::Other("functions need application tables (--data-dir)".into()))?,
            };
            loop {
                let mut t = x.begin();
                me.notes.lock().unwrap().clear();
                me.ready.lock().unwrap().clear();
                let again = match self.run_in(st.clone(), &mut t).await {
                    Err(RowError::Conflict) => true,
                    Err(e) => return Err(e),
                    Ok(o) => {
                        let ddl = t.changes_tables();
                        match tokio::task::spawn_blocking(move || t.commit()).await.map_err(other)? {
                            Err(RowError::Conflict) => true,
                            Err(e) => return Err(e),
                            Ok(()) => {
                                if ddl {
                                    self.clear_plan_cache();
                                }
                                return Ok(o);
                            }
                        }
                    }
                };
                if again {
                    let s = x.clone();
                    tokio::task::spawn_blocking(move || s.catch_up()).await.map_err(other)?;
                }
            }
        };
        // (watched from beside: this thread may be inside a function that a query calls)
        let (stop, most, asked) = (me.stop.clone(), self.query_timeout, super::CANCEL.with(|c| c.borrow().clone()));
        let why = Arc::new(Mutex::new(None));
        let told = why.clone();
        let watch = self.rt.spawn(async move {
            let limit = async {
                match most {
                    Some(d) => {
                        tokio::time::sleep(d).await;
                        format!("query cancelled after {} ms (SPEEDYDB_QUERY_TIMEOUT_MS)", d.as_millis())
                    }
                    None => std::future::pending().await,
                }
            };
            let asked = async {
                match asked {
                    Some(c) => c.notified().await,
                    None => std::future::pending().await,
                }
                super::CANCELLED.to_string()
            };
            let text = futures::future::select(Box::pin(limit), Box::pin(asked)).await.factor_first().0;
            *told.lock().unwrap() = Some(text);
            stop.now();
        });
        let out = self.rt.block_on(async {
            match futures::future::select(Box::pin(run), Box::pin(me.stop.wait())).await {
                futures::future::Either::Left((r, _)) => r,
                _ => raised("57014", super::CANCELLED),
            }
        });
        watch.abort();
        let out = match (out, why.lock().unwrap().take()) {
            (Err(e), Some(text)) if code_of(&e) == "57014" => raised("57014", text),
            (r, _) => r,
        };
        let mut o = out.map_err(|e| SqlError::Failed(e.to_string()))?;
        if let Some(n) = names.filter(|n| n.len() == o.schema.fields().len()) {
            o.schema = Arc::new(Schema::new(o.schema.fields().iter().zip(n).map(|(f, n)| f.as_ref().clone().with_name(n)).collect::<Vec<_>>()));
            let s = o.schema.clone();
            o.batches = o.batches.into_iter().map(|b| RecordBatch::try_new_with_options(s.clone(), b.columns().to_vec(), &RecordBatchOptions::new().with_row_count(Some(b.num_rows())))).collect::<Result<_, _>>().map_err(|e| SqlError::Failed(e.to_string()))?;
        }
        Ok(o)
    }

    /// The statement with its functions known, to see its columns.
    pub(super) fn bound_calls(&self, st: &Statement, code: &Arc<plpg::Code>) -> Result<(String, Option<Arc<Calls>>), SqlError> {
        let mut st = st.clone();
        let c = self.bind_calls(&mut st, code).map_err(|e| SqlError::Failed(e.to_string()))?;
        Ok((st.to_string(), c))
    }

    /// CREATE and DROP of functions, procedures and triggers. None: another statement.
    pub(super) fn code_ddl(&self, st: &Statement, x: &mut Txn) -> Res<Option<SqlOutput>> {
        let no = |t: &str| raised::<Option<SqlOutput>>("0A000", format!("{t}: not supported"));
        let cascade = |d: &Option<ast::DropBehavior>| matches!(d, Some(ast::DropBehavior::Cascade));
        match st {
            Statement::CreateFunction(c) => {
                if c.temporary || c.if_not_exists || c.or_alter || c.using.is_some() || !c.set_params.is_empty() {
                    return no("CREATE FUNCTION: SET, TEMPORARY, IF NOT EXISTS");
                }
                if matches!(c.security, Some(ast::FunctionSecurity::Definer)) {
                    return no("SECURITY DEFINER (functions run with their caller's rights)");
                }
                let name = unquote(&c.name);
                let returns = match &c.return_type {
                    Some(ast::FunctionReturnType::DataType(t)) => t.to_string().to_lowercase(),
                    Some(ast::FunctionReturnType::SetOf(_)) => return no("RETURNS SETOF"),
                    None => return raised("42P13", "function result type must be specified"),
                };
                let procedure = returns == "speedydb_procedure";
                let returns = if procedure { "void".to_string() } else { returns };
                let sql = match c.language.as_ref().map(|l| l.value.to_lowercase()).as_deref() {
                    Some("sql") => true,
                    Some("plpgsql") => false,
                    Some(l) => return raised("42704", format!("language \"{l}\" does not exist (sql and plpgsql do)")),
                    None => return raised("42P13", "no language specified"),
                };
                let mut params = Vec::new();
                for a in c.args.iter().flatten() {
                    if !matches!(a.mode, None | Some(ast::ArgMode::In)) {
                        return no("OUT and INOUT parameters");
                    }
                    let p = Param { name: a.name.as_ref().map(ident).unwrap_or_default(), ty: a.data_type.to_string(), default: a.default_expr.as_ref().map(|e| e.to_string()) };
                    if p.default.is_none() && params.last().is_some_and(|l: &Param| l.default.is_some()) {
                        return raised("42P13", "input parameters after one with a default value must also have defaults");
                    }
                    if !p.name.is_empty() && params.iter().any(|q: &Param| q.name == p.name) {
                        return raised("42P13", format!("parameter name \"{}\" used more than once", p.name));
                    }
                    self.type_of(&p.ty, Some(x))?;
                    params.push(p);
                }
                if returns == "trigger" {
                    if sql {
                        return raised("42P13", "SQL functions cannot return type trigger");
                    }
                    if !params.is_empty() {
                        return raised("42P13", "trigger functions cannot have declared arguments");
                    }
                } else {
                    self.type_of(&returns, Some(x))?;
                }
                let body = match &c.function_body {
                    Some(ast::CreateFunctionBody::AsBeforeOptions { body: AExpr::Value(v), link_symbol: None }) => match &v.value {
                        AValue::DollarQuotedString(d) => d.value.clone(),
                        AValue::SingleQuotedString(s) => s.clone(),
                        _ => return no("this form of a function's body"),
                    },
                    _ => return no("this form of a function's body (AS $$ .. $$ is taken)"),
                };
                let strict = matches!(c.called_on_null, Some(ast::FunctionCalledOnNull::Strict | ast::FunctionCalledOnNull::ReturnsNullOnNullInput));
                let f = Arc::new(Func::new(name.clone(), params, returns, sql, body, strict, procedure));
                // mistakes in it are found now, not when it runs
                let wrong = |text: String| RowError::Raised { code: "42601".into(), text };
                let b = f.code().map_err(wrong)?;
                parser::block_pieces(&b, &mut |q, expr| {
                    let s = if expr { format!("SELECT {}", q.sql) } else { q.sql.clone() };
                    let s = plpg::plain(&s).unwrap_or(s);
                    parse_one(&pgforms::spaced(&s).unwrap_or(s)).map(|_| ()).map_err(|e| format!("{e} (in: {})", q.sql))
                }).map_err(wrong)?;
                let code = x.code();
                if let Some(old) = code.funcs.get(&name) {
                    if !c.or_replace {
                        return raised("42723", format!("function \"{name}\" already exists (one function per name: other parameter types do not make another)"));
                    }
                    if old.returns != f.returns || old.procedure != f.procedure || old.params.len() != f.params.len() {
                        return raised("42P13", format!("cannot change return type or parameters of existing function \"{name}\": use DROP FUNCTION first"));
                    }
                }
                if self.ctx.state().scalar_functions().contains_key(&name) || self.ctx.state().aggregate_functions().contains_key(&name) || self.ctx.state().window_functions().contains_key(&name) || name == plpg::DO {
                    return raised("42723", format!("function \"{name}\" exists already in the database itself"));
                }
                x.change_code(CodeOp::Func(f))?;
                Ok(Some(apptables::done(if procedure { "CREATE PROCEDURE" } else { "CREATE FUNCTION" }.into())))
            }
            Statement::DropFunction(ast::DropFunction { if_exists, func_desc, drop_behavior }) | Statement::DropProcedure { if_exists, proc_desc: func_desc, drop_behavior } => {
                for d in func_desc {
                    let name = unquote(&d.name);
                    let code = x.code();
                    if !code.funcs.contains_key(&name) {
                        if *if_exists {
                            continue;
                        }
                        return raised("42883", format!("function {name} does not exist"));
                    }
                    for t in code.triggers.values().filter(|t| t.func == name) {
                        if !cascade(drop_behavior) {
                            return raised("2BP01", format!("cannot drop function {name} because trigger {} depends on it", t.name));
                        }
                        x.change_code(CodeOp::DropTrigger(t.table, t.name.clone()))?;
                    }
                    x.change_code(CodeOp::DropFunc(name))?;
                }
                Ok(Some(apptables::done(if matches!(st, Statement::DropFunction(_)) { "DROP FUNCTION" } else { "DROP PROCEDURE" }.into())))
            }
            Statement::CreateTrigger(c) => {
                if c.temporary || c.is_constraint || c.or_alter || c.characteristics.is_some() || c.referenced_table_name.is_some() {
                    return no("CONSTRAINT and TEMPORARY triggers");
                }
                if !c.referencing.is_empty() {
                    return no("REFERENCING (transition tables)");
                }
                let before = match c.period {
                    Some(ast::TriggerPeriod::Before) => true,
                    Some(ast::TriggerPeriod::After) => false,
                    _ => return no("INSTEAD OF triggers"),
                };
                let table = unquote(&c.table_name);
                let Some(t) = x.table(&table) else { return raised("42P01", format!("relation \"{table}\" does not exist or is a column table: triggers are for application tables")) };
                let m = t.meta();
                let (mut events, mut columns) = (0, vec![]);
                for e in &c.events {
                    events |= match e {
                        ast::TriggerEvent::Insert => ON_INSERT,
                        ast::TriggerEvent::Delete => ON_DELETE,
                        ast::TriggerEvent::Update(v) => {
                            for n in v.iter().map(ident) {
                                apptables::column(&m, &n)?;
                                columns.push(n);
                            }
                            ON_UPDATE
                        }
                        ast::TriggerEvent::Truncate => return no("TRUNCATE triggers"),
                    };
                }
                let row = match &c.trigger_object {
                    None => false,
                    Some(ast::TriggerObjectKind::For(o) | ast::TriggerObjectKind::ForEach(o)) => matches!(o, ast::TriggerObject::Row),
                };
                let Some(b) = &c.exec_body else { return no("a trigger without EXECUTE FUNCTION") };
                if b.func_desc.args.as_ref().is_some_and(|a| !a.is_empty()) {
                    return no("arguments of trigger functions");
                }
                let func = unquote(&b.func_desc.name);
                let code = x.code();
                match code.funcs.get(&func) {
                    None => return raised("42883", format!("function {func}() does not exist")),
                    Some(f) if f.returns != "trigger" => return raised("42P17", format!("function {func} must return type trigger")),
                    _ => {}
                }
                let name = unquote(&c.name);
                if !c.or_replace && code.triggers.contains_key(&(m.number, name.clone())) {
                    return raised("42710", format!("trigger \"{name}\" for relation \"{table}\" already exists"));
                }
                let when = c.condition.as_ref().map(|e| e.to_string());
                if when.is_some() && !row {
                    return no("WHEN on a statement trigger");
                }
                if let Some(w) = &c.condition {
                    let bad = ast::visit_expressions(w, |e| match parts(e).as_deref() {
                        Some([r, _]) if (r == "new" && events & ON_DELETE != 0) || (r == "old" && events & ON_INSERT != 0) => ControlFlow::Break(r.clone()),
                        _ => ControlFlow::Continue(()),
                    });
                    if let ControlFlow::Break(r) = bad {
                        return raised("42P17", format!("trigger's WHEN condition cannot reference {} values for one of its events", r.to_uppercase()));
                    }
                }
                x.change_code(CodeOp::Trigger(Arc::new(Trigger { name, table: m.number, before, row, events, columns, when, func, cond: Default::default() })))?;
                Ok(Some(apptables::done("CREATE TRIGGER".into())))
            }
            Statement::DropTrigger(d) => {
                let name = unquote(&d.trigger_name);
                let Some(table) = d.table_name.as_ref().map(unquote) else { return raised("42601", "DROP TRIGGER name ON table") };
                let number = x.table(&table).map(|t| t.meta().number);
                match number.filter(|n| x.code().triggers.contains_key(&(*n, name.clone()))) {
                    Some(n) => x.change_code(CodeOp::DropTrigger(n, name))?,
                    None if d.if_exists => {}
                    None => return raised("42704", format!("trigger \"{name}\" for table \"{table}\" does not exist")),
                }
                Ok(Some(apptables::done("DROP TRIGGER".into())))
            }
            _ => Ok(None),
        }
    }

    /// Runs a table's row triggers over changes that are about to be made (`before`: they may
    /// change the new rows or leave some out) or were made. `set`: the columns UPDATE names.
    pub(super) fn fire_rows<'a>(&'a self, t: &'a Arc<Table>, before: bool, changes: Vec<Change>, set: &'a [usize], x: &'a mut Txn) -> Later<'a, Vec<Change>> {
        Box::pin(async move {
            let (m, code) = (t.meta(), x.code());
            let all: Vec<Arc<Trigger>> = code.of_table(m.number).filter(|t| t.row && t.before == before).cloned().collect();
            if all.is_empty() || changes.is_empty() {
                return Ok(changes);
            }
            let schema = schema_of(&m, false);
            let rec = |r: &Row| -> Res<Rec> { Ok(Rec { fields: schema.clone(), vals: Some(scalars_of(&m, r)?), fixed: true }) };
            let mut out = Vec::with_capacity(changes.len());
            'rows: for (id, old, mut new) in changes {
                let event = match (&old, &new) {
                    (None, _) => ON_INSERT,
                    (_, None) => ON_DELETE,
                    _ => ON_UPDATE,
                };
                let old_rec = old.as_ref().map(rec).transpose()?;
                for g in all.iter().filter(|g| concerns(g, event, &m, set)) {
                    let new_rec = new.as_ref().map(rec).transpose()?;
                    let Some(r) = self.fire(g, &code, &m, event, old_rec.clone(), new_rec, x).await? else { continue }; // WHEN said no
                    if !before {
                        continue;
                    }
                    match r {
                        Got::Rec(r) => {
                            let Some(v) = r.vals else { continue 'rows };
                            if event != ON_DELETE {
                                if r.fields.fields().len() != m.columns.len() {
                                    return raised("42804", "returned row structure does not match the structure of the triggering table");
                                }
                                new = Some(values_of(&m, &v)?);
                            }
                        }
                        Got::One(v, _) if v.is_null() => continue 'rows,
                        Got::One(..) => return raised("42804", format!("function {} must return a row (NEW or OLD) or NULL", g.func)),
                    }
                }
                if before && let (Some(id), Some(o)) = (old.as_ref().map(|_| id), &old)
                    && x.get(t, id).as_ref() != Some(o)
                {
                    return raised("27000", format!("a row of \"{}\" to be changed was already modified by a trigger of the same command", m.name));
                }
                out.push((id, old, new));
            }
            Ok(out)
        })
    }

    pub(super) fn fire_statement<'a>(&'a self, t: &'a Arc<Table>, before: bool, event: u8, set: &'a [usize], x: &'a mut Txn) -> Later<'a, ()> {
        Box::pin(async move {
            let (m, code) = (t.meta(), x.code());
            for g in code.of_table(m.number).filter(|t| !t.row && t.before == before && concerns(t, event, &m, set)) {
                self.fire(g, &code, &m, event, None, None, x).await?;
            }
            Ok(())
        })
    }

    #[allow(clippy::too_many_arguments)]
    async fn fire(&self, g: &Arc<Trigger>, code: &plpg::Code, m: &Meta, event: u8, old: Option<Rec>, new: Option<Rec>, x: &mut Txn) -> Res<Option<Got>> {
        let mut who = who();
        who.depth += 1;
        if who.depth > DEEPEST {
            return raised("54001", format!("stack depth limit exceeded: more than {DEEPEST} calls inside each other (a trigger or function that calls itself?)"));
        }
        let func = code.funcs.get(&g.func).ok_or_else(|| RowError::Other(format!("trigger {}: function {} is gone", g.name, g.func)))?;
        let mut f = Frame { name: g.func.clone(), args: vec![], scopes: vec![(None, HashMap::new())], found: false, count: 0, error: None, who: who.clone(), trigger: true };
        let none = || Rec { fields: schema_of(m, false), vals: None, fixed: true };
        f.put("new", Slot::Rec(new.unwrap_or_else(none)));
        f.put("old", Slot::Rec(old.unwrap_or_else(none)));
        if let Some(w) = &g.when {
            let c = g.cond.get_or_init(|| Frag::new(w.clone())).clone();
            if !self.truth(&mut f, &c, x).await? {
                return Ok(None);
            }
        }
        f.text("tg_op", match event { ON_INSERT => "INSERT", ON_UPDATE => "UPDATE", _ => "DELETE" });
        f.text("tg_name", g.name.as_str());
        f.text("tg_when", if g.before { "BEFORE" } else { "AFTER" });
        f.text("tg_level", if g.row { "ROW" } else { "STATEMENT" });
        f.text("tg_table_name", m.name.as_str());
        f.text("tg_relname", m.name.as_str());
        f.text("tg_table_schema", "public");
        f.put("tg_nargs", one(Field::new("tg_nargs", DataType::Int32, true), ScalarValue::from(0i32)));
        x.refresh();
        let b = func.code()?;
        // (a query that runs now reads the functions of its own statements, not the outer one's)
        let r = CALLS.scope(None, WHO.scope(who, self.run_block(&b, &mut f, x))).await.map_err(|e| self.placed(e, func))?;
        match r {
            Flow::Return(r) => Ok(Some(r)),
            _ => raised("2F005", format!("control reached end of trigger function {} without RETURN", g.func)),
        }
    }
}

fn concerns(g: &Trigger, event: u8, m: &Meta, set: &[usize]) -> bool {
    g.events & event != 0 && (event != ON_UPDATE || g.columns.is_empty() || set.iter().any(|&i| g.columns.contains(&m.columns[i].name)))
}

/// `VALUES (NEW.*)` and `SELECT NEW.*`: the record's fields one by one.
fn spread(f: &Frame, st: &mut Statement) {
    let fields = |n: &str| match f.slot(n) {
        Some(Slot::Rec(r)) => Some(r.fields.fields().iter().map(|c| AExpr::CompoundIdentifier(vec![ast::Ident::with_quote('"', n), ast::Ident::with_quote('"', c.name())])).collect::<Vec<_>>()),
        _ => None,
    };
    let body = match st {
        Statement::Query(q) => &mut q.body,
        Statement::Insert(i) => match &mut i.source {
            Some(q) => &mut q.body,
            None => return,
        },
        _ => return,
    };
    match body.as_mut() {
        SetExpr::Values(v) => {
            for r in v.rows.iter_mut() {
                let mut out = Vec::new();
                for e in r.drain(..) {
                    match &e {
                        AExpr::QualifiedWildcard(o, _) => match fields(&unquote(o)) {
                            Some(v) => out.extend(v),
                            None => out.push(e),
                        },
                        _ => out.push(e),
                    }
                }
                r.extend(out);
            }
        }
        SetExpr::Select(s) => {
            let mut out = Vec::new();
            for p in s.projection.drain(..) {
                let n = match &p {
                    ast::SelectItem::QualifiedWildcard(ast::SelectItemQualifiedWildcardKind::ObjectName(o), _) => Some(unquote(o)),
                    _ => None,
                };
                match n.and_then(|n| fields(&n)) {
                    Some(v) => out.extend(v.into_iter().map(ast::SelectItem::UnnamedExpr)),
                    None => out.push(p),
                }
            }
            s.projection = out;
        }
        _ => {}
    }
}

fn give(s: &mut Slot, g: Got, name: &str) -> Res<()> {
    match (s, g) {
        (Slot::One { constant: true, .. }, _) => raised("22005", format!("variable \"{name}\" is declared CONSTANT")),
        (Slot::One { field, val, not_null, .. }, Got::One(v, _)) => {
            if *not_null && v.is_null() {
                return raised("22004", format!("null value cannot be assigned to variable \"{name}\" declared NOT NULL"));
            }
            *val = fit(&v, field)?;
            Ok(())
        }
        (Slot::Rec(r), Got::Rec(g)) => {
            if !r.fixed {
                *r = Rec { fixed: false, ..g };
            } else {
                r.vals = match g.vals {
                    None => None,
                    Some(v) if v.len() == r.fields.fields().len() => Some(v.iter().zip(r.fields.fields()).map(|(v, f)| fit(v, f)).collect::<Res<_>>()?),
                    Some(_) => return raised("42804", format!("the record given to \"{name}\" has another number of fields")),
                };
            }
            Ok(())
        }
        (Slot::Rec(r), Got::One(v, _)) if v.is_null() => {
            r.vals = None;
            Ok(())
        }
        _ => raised("42804", format!("cannot assign a {} to \"{name}\"", "value of another kind (record or single value)")),
    }
}

fn assign(f: &mut Frame, to: &Target, g: Got) -> Res<()> {
    let (name, field) = to;
    let label = f.name == *name || f.scopes.iter().any(|s| s.0.as_ref() == Some(name));
    let (name, field) = match field {
        // `f.x`: the function's or block's variable x
        Some(x) if label && !matches!(f.slot(name), Some(Slot::Rec(_))) => (x, &None),
        _ => (name, field),
    };
    let Some(s) = f.slot_mut(name) else { return raised("42601", format!("\"{name}\" is not a known variable")) };
    match (s, field) {
        (s, None) => give(s, g, name),
        (Slot::Rec(r), Some(c)) => {
            let Ok(i) = r.fields.index_of(c) else { return raised("42703", format!("record \"{name}\" has no field \"{c}\"")) };
            let Got::One(v, _) = g else { return raised("42804", "a single value expected") };
            let v = fit(&v, &r.fields.fields()[i])?;
            if r.vals.is_none() {
                r.vals = Some(r.fields.fields().iter().map(|f| ScalarValue::try_from(f.data_type())).collect::<Result<_, _>>().map_err(other)?);
            }
            r.vals.as_mut().expect("just made")[i] = v;
            Ok(())
        }
        _ => raised("42804", format!("\"{name}\" is not a record")),
    }
}

/// Gives a row (None: NULLs) to a record or to variables one by one.
fn put_row(f: &mut Frame, to: &[Target], schema: &SchemaRef, row: Option<(&RecordBatch, usize)>) -> Res<()> {
    let vals = match row {
        Some((b, i)) => Some(b.columns().iter().map(|c| ScalarValue::try_from_array(c, i)).collect::<Result<Vec<_>, _>>().map_err(other)?),
        None => None,
    };
    if let [(n, None)] = to
        && matches!(f.slot(n), Some(Slot::Rec(_)))
    {
        // (a record keeps the names of the query's columns)
        let names = Schema::new(schema.fields().iter().map(|c| { let n = c.name().rsplit('.').next().unwrap_or(c.name()).to_string(); c.as_ref().clone().with_name(n).with_nullable(true) }).collect::<Vec<_>>());
        return assign(f, &to[0], Got::Rec(Rec { fields: Arc::new(names), vals: Some(match vals {
            Some(v) => v,
            None => schema.fields().iter().map(|f| ScalarValue::try_from(f.data_type())).collect::<Result<_, _>>().map_err(other)?,
        }), fixed: false }));
    }
    for (i, t) in to.iter().enumerate() {
        let v = vals.as_ref().and_then(|v| v.get(i).cloned()).unwrap_or(ScalarValue::Null);
        let field = schema.fields().get(i).cloned().unwrap_or_else(|| Arc::new(Field::new("n", DataType::Null, true)));
        assign(f, t, Got::One(v, field))?;
    }
    Ok(())
}

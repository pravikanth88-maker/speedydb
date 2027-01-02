//! Queries that an index of one application table answers, without the general planner.
//!
//! `SELECT any expressions FROM t WHERE key = .. [AND anything] [ORDER BY ..] [LIMIT ..]`, totals
//! over such rows, and rows of constants: the
//! planner took ten times longer than the reading. Expressions are typed, checked and simplified
//! by the same code as everywhere else; only the choice of a plan is left out, because there is
//! one. Whatever is not of this shape, or does not plan here, goes to the planner (None), which
//! also words the errors.

use super::apptables::{self, ROWIDS, VIEW};
use super::{partial, SqlEngine, SqlOutput, functions, pgforms, prepared};
use crate::rows::Meta;
use datafusion::arrow::array::{Array, ArrayRef, BooleanArray, RecordBatch, RecordBatchOptions, UInt32Array};
use datafusion::arrow::compute::{SortColumn, SortOptions, filter_record_batch, lexsort_to_indices, take};
use datafusion::arrow::datatypes::{DataType, Field, Schema, SchemaRef};
use datafusion::common::tree_node::{Transformed, TreeNode, TreeNodeRecursion};
use datafusion::common::{Column, DFSchema, ScalarValue};
use datafusion::logical_expr::sqlparser::ast::{self, Expr as AExpr, GroupByExpr, OrderByKind, Query, SelectItem, SetExpr, Statement, TableFactor, Value};
use datafusion::logical_expr::{ColumnarValue, Expr, ExprSchemable, Operator, Volatility};
use datafusion::physical_expr::aggregate::AggregateFunctionExpr;
use datafusion::physical_plan::PhysicalExpr;
use std::collections::BTreeSet;
use std::ops::ControlFlow;
use std::sync::Arc;

/// More rows than this are read by the planner's streams.
const MOST: usize = 8192;

/// Rows without a table: each row's expressions, and the columns they make.
pub(super) struct Constant {
    rows: Vec<Vec<Arc<dyn PhysicalExpr>>>,
    schema: SchemaRef,
}

/// What a query of this shape comes to.
pub(super) enum Kept {
    Rows(Direct),
    Join(DirectJoin),
    Constant(Constant),
}

impl Kept {
    pub(super) fn schema(&self) -> SchemaRef {
        match self {
            Kept::Rows(d) => d.schema.clone(),
            Kept::Join(j) => j.schema.clone(),
            Kept::Constant(c) => c.schema.clone(),
        }
    }
}

/// W1: direct 2-table INNER JOIN by indexed keys, bypassing DataFusion's planner.
pub(super) struct DirectJoin {
    t1: Arc<crate::rows::Table>,
    m1: Arc<Meta>,
    t2: Arc<crate::rows::Table>,
    m2: Arc<Meta>,
    /// Lookup key(s) on t1 from WHERE (col index in m1, constant PhysicalExpr).
    k1: Vec<(usize, Arc<dyn PhysicalExpr>)>,
    /// Join columns: row1[j1] == row2[j2], where m2 has a plain index starting with j2.
    j1: usize,
    j2: usize,
    /// Optional residual WHERE filter evaluated over the combined (t1 ++ t2) schema.
    filter: Arc<dyn PhysicalExpr>,
    /// Combined column indices into (row1 ++ row2) that `filter` / `out` read.
    read: SchemaRef,
    n1: usize,
    out: Vec<Arc<dyn PhysicalExpr>>,
    schema: SchemaRef,
    limit: Option<Many>,
}

/// A sort key: a column of the answer, or an expression over the table.
enum By {
    Out(usize),
    In(Arc<dyn PhysicalExpr>),
}

pub(super) struct Direct {
    meta: Arc<Meta>,
    /// Columns that are compared with `=`, and what with (nothing of the table's in it).
    keys: Vec<(usize, Arc<dyn PhysicalExpr>)>,
    /// What the filter says about the rows whatever the values given (for indexes of some rows).
    facts: Vec<crate::rows::cond::Cond>,
    /// Totals over all the rows found (`sum(x)`), and the row they make, over which `out` works.
    totals: Option<(Vec<Arc<AggregateFunctionExpr>>, SchemaRef)>,
    table: Arc<crate::rows::Table>,
    with_ids: bool,
    /// The columns read, as the expressions number them.
    cols: Vec<usize>,
    read: SchemaRef,
    filter: Arc<dyn PhysicalExpr>,
    out: Vec<Arc<dyn PhysicalExpr>>,
    schema: SchemaRef,
    order: Vec<(By, SortOptions)>,
    offset: Many,
    limit: Option<Many>,
}

/// How many rows LIMIT or OFFSET says: a number, or a prepared statement's value of this place.
#[derive(Clone, Copy, PartialEq)]
enum Many {
    Is(usize),
    Given(usize),
}

impl Many {
    fn of(e: &AExpr) -> Option<Many> {
        match e {
            AExpr::Value(v) => match &v.value {
                Value::Placeholder(p) if prepared::running() => Some(Many::Given(p.strip_prefix('$')?.parse::<usize>().ok()?.checked_sub(1)?)),
                _ => whole(e).map(Many::Is),
            },
            _ => None,
        }
    }

    /// The number, `none` for NULL. None: not one to count with, which the whole text says better.
    fn now(self, none: Option<usize>) -> Option<Option<usize>> {
        match self {
            Many::Is(n) => Some(Some(n)),
            Many::Given(at) => match prepared::given(at)? {
                v if v.is_null() => Some(none),
                ScalarValue::Int64(Some(n)) => usize::try_from(n).ok().map(Some),
                _ => None,
            },
        }
    }
}

fn whole(e: &AExpr) -> Option<usize> {
    match e {
        AExpr::Value(v) => match &v.value {
            Value::Number(n, _) => n.parse().ok(),
            _ => None,
        },
        _ => None,
    }
}

/// Nothing in it needs a plan of its own, or gives another value each time.
fn plain(e: &Expr, totals: bool) -> bool {
    let mut ok = true;
    let _ = e.apply(|e| {
        ok &= match e {
            // (now() becomes a constant when it is planned: not in a plan that is kept)
            Expr::ScalarFunction(f) if prepared::running() => prepared::is_place(&f.func) || f.func.signature().volatility == Volatility::Immutable,
            Expr::ScalarFunction(f) => f.func.signature().volatility != Volatility::Volatile,
            Expr::AggregateFunction(f) => totals && !f.params.distinct && f.params.filter.is_none() && f.params.order_by.is_empty() && f.params.null_treatment.is_none(),
            Expr::WindowFunction(_) | Expr::Exists(_) | Expr::InSubquery(_) | Expr::ScalarSubquery(_) | Expr::GroupingSet(_) | Expr::Placeholder(_) | Expr::OuterReferenceColumn(..) | Expr::Unnest(_) => false,
            #[allow(deprecated)]
            Expr::Wildcard { .. } => false,
            Expr::Column(_) | Expr::Literal(..) | Expr::Alias(_) | Expr::BinaryExpr(_) | Expr::Like(_) | Expr::SimilarTo(_) | Expr::Not(_) | Expr::IsNotNull(_) | Expr::IsNull(_) | Expr::IsTrue(_) | Expr::IsFalse(_) | Expr::IsUnknown(_) | Expr::IsNotTrue(_) | Expr::IsNotFalse(_) | Expr::IsNotUnknown(_) | Expr::Negative(_) | Expr::Between(_) | Expr::Case(_) | Expr::Cast(_) | Expr::TryCast(_) | Expr::InList(_) => true,
            _ => false,
        };
        Ok(if ok { TreeNodeRecursion::Continue } else { TreeNodeRecursion::Stop })
    });
    ok
}

/// A SELECT with nothing but its list, FROM and WHERE.
fn only_items(s: &ast::Select) -> bool {
    matches!(&s.group_by, GroupByExpr::Expressions(e, m) if e.is_empty() && m.is_empty())
        && s.distinct.is_none() && s.top.is_none() && s.into.is_none() && s.lateral_views.is_empty() && s.prewhere.is_none()
        && s.having.is_none() && s.qualify.is_none() && s.named_window.is_empty() && s.cluster_by.is_empty() && s.distribute_by.is_empty() && s.sort_by.is_empty()
        && s.connect_by.is_empty() && s.value_table_mode.is_none() && s.exclude.is_none() && s.optimizer_hints.is_empty() && s.select_modifiers.is_none()
}

/// An expression as the planner reads it; None: it needs the planner.
fn logical(state: &datafusion::execution::SessionState, e: &AExpr, df: &DFSchema, totals: bool) -> Option<Expr> {
    // constants of more digits than a double holds are the planner's (decimals.rs)
    let long = ast::visit_expressions(e, |e| match e {
        AExpr::Value(v) if matches!(&v.value, Value::Number(n, _) if n.len() > 15) => ControlFlow::Break(()),
        AExpr::Subquery(_) | AExpr::Exists { .. } | AExpr::InSubquery { .. } => ControlFlow::Break(()),
        _ => ControlFlow::Continue(()),
    });
    if long.is_break() {
        return None;
    }
    let mut e = e.clone();
    pgforms::own_forms(&mut e);
    let e = state.create_logical_expr_from_sql_expr(ast::ExprWithAlias { expr: e, alias: None }, df).ok();
    // `$1`: the place of a prepared statement's value
    let e = e.and_then(|e| {
        e.transform(|e| match &e {
            Expr::Placeholder(p) => match prepared::place(&p.id) {
                Some(x) => Ok(Transformed::yes(x)),
                None => datafusion::common::plan_err!("no value"),
            },
            _ => Ok(Transformed::no(e)),
        }).ok()
    });
    e.map(|e| e.data).filter(|e| plain(e, totals))
}

impl SqlEngine {
    /// The plan of a query of this shape; None: not one. `any`: it is only to be described, so no
    /// index is needed (RETURNING, whose rows are given).
    fn direct(&self, q: &Query, any: bool) -> Option<Direct> {
        let store = self.rows.get()?;
        if q.with.is_some() || q.fetch.is_some() || !q.locks.is_empty() || q.for_clause.is_some() || q.settings.is_some() || q.format_clause.is_some() || !q.pipe_operators.is_empty() {
            return None;
        }
        let SetExpr::Select(s) = q.body.as_ref() else { return None };
        let [from] = s.from.as_slice() else { return None };
        let bare = from.joins.is_empty() && only_items(s);
        if !bare {
            return None;
        }
        let TableFactor::Table { name, alias, args: None, with_hints, version: None, with_ordinality: false, partitions, json_path: None, sample: None, index_hints } = &from.relation else { return None };
        if !with_hints.is_empty() || !partitions.is_empty() || !index_hints.is_empty() || alias.as_ref().is_some_and(|a| !a.columns.is_empty()) {
            return None;
        }
        let part = |i: usize| name.0.get(i).and_then(|p| p.as_ident()).map(apptables::ident);
        let (with_ids, table) = match name.0.len() {
            1 => (false, part(0)?),
            2 if part(0)? == "public" => (false, part(1)?),
            2 if part(0)? == ROWIDS => (true, part(1)?),
            _ => return None,
        };
        let t = VIEW.try_with(|v| v.find(store, &table)).unwrap_or_else(|_| store.table(&table))?;
        let m = t.meta();
        // before anything is planned: is a first column of an index compared with `=`?
        // (rows that are given, those of FOR UPDATE and RETURNING, need no index)
        let mut named = any || !with_ids && VIEW.try_with(|v| v.only.as_ref().is_some_and(|o| o.contains_key(&t.id))).unwrap_or(false);
        let _ = ast::visit_expressions(&s.selection, |e| {
            let sides = match e {
                AExpr::BinaryOp { left, op: ast::BinaryOperator::Eq, right } => vec![left, right],
                AExpr::InList { expr, negated: false, .. } => vec![expr],
                _ => vec![],
            };
            {
                for x in sides {
                    let n = match x.as_ref() {
                        AExpr::Identifier(i) => apptables::ident(i),
                        AExpr::CompoundIdentifier(v) => v.last().map(apptables::ident).unwrap_or_default(),
                        _ => continue,
                    };
                    named |= m.indexes.iter().any(|x| x.columns.first().is_some_and(|&c| m.columns[c].name == n));
                }
            }
            if named { ControlFlow::Break(()) } else { ControlFlow::Continue(()) }
        });
        if !named {
            return None;
        }
        let alias = alias.as_ref().map_or(table, |a| apptables::ident(&a.name));
        let full = apptables::schema_of(&m, with_ids);
        let df = DFSchema::try_from_qualified_schema(alias.as_str(), &full).ok()?;
        let state = self.ctx.state_ref();
        let state = state.read();
        let logical = |e: &AExpr| logical(&state, e, &df, false);
        let item = |e: &AExpr| self::logical(&state, e, &df, true);
        let mut items: Vec<(String, Expr)> = Vec::new();
        let mut called: Vec<Option<String>> = Vec::new();
        for i in &s.projection {
            match i {
                SelectItem::UnnamedExpr(e) => {
                    let e = item(e)?;
                    items.push((e.to_field(&df).ok()?.1.name().clone(), e));
                    called.push(None);
                }
                SelectItem::ExprWithAlias { expr, alias } => {
                    let n = apptables::ident(alias);
                    items.push((n.clone(), item(expr)?));
                    called.push(Some(n));
                }
                SelectItem::Wildcard(o) if !with_ids && *o == ast::WildcardAdditionalOptions::default() => {
                    for c in &m.columns {
                        items.push((c.name.clone(), Expr::Column(Column::new(Some(alias.as_str()), &c.name))));
                        called.push(None);
                    }
                }
                _ => return None,
            }
        }
        let filter = match &s.selection {
            Some(c) => logical(c)?,
            None => Expr::Literal(ScalarValue::Boolean(Some(true)), None),
        };
        let mut keys: Vec<(Result<usize, Expr>, SortOptions)> = Vec::new();
        if let Some(o) = &q.order_by {
            let (OrderByKind::Expressions(v), None) = (&o.kind, &o.interpolate) else { return None };
            for k in v {
                if k.with_fill.is_some() || matches!(k.options.sort, Some(ast::OrderBySort::Using(_))) {
                    return None;
                }
                let descending = matches!(k.options.sort, Some(ast::OrderBySort::Desc));
                let how = SortOptions { descending, nulls_first: k.options.nulls_first.unwrap_or(descending) };
                let place = match &k.expr {
                    AExpr::Value(_) => Some(whole(&k.expr).filter(|n| (1..=items.len()).contains(n))? - 1),
                    AExpr::Identifier(i) => called.iter().position(|c| c.as_deref() == Some(apptables::ident(i).as_str())),
                    _ => None,
                };
                keys.push((match place {
                    Some(p) => Ok(p),
                    None => Err(logical(&k.expr)?),
                }, how));
            }
        }
        let (mut offset, mut limit) = (Many::Is(0), None);
        match &q.limit_clause {
            None => {}
            Some(ast::LimitClause::LimitOffset { limit: l, offset: o, limit_by }) if limit_by.is_empty() => {
                if let Some(l) = l {
                    limit = Some(Many::of(l)?);
                }
                if let Some(o) = o {
                    offset = Many::of(&o.value)?;
                }
            }
            _ => return None,
        }
        let order_free = keys.is_empty() && offset == Many::Is(0) && limit.is_none();
        // only the columns that are used
        let mut used = BTreeSet::new();
        for e in items.iter().map(|x| &x.1).chain([&filter]).chain(keys.iter().filter_map(|k| k.0.as_ref().err())) {
            for c in e.column_refs() {
                used.insert(full.index_of(&c.name).ok()?);
            }
        }
        let cols: Vec<usize> = used.into_iter().collect();
        let read = Arc::new(full.project(&cols).ok()?);
        let df = DFSchema::try_from_qualified_schema(alias.as_str(), &read).ok()?;
        let ready = |e: Expr| super::apptables::ready(&state, e, &df).ok();
        let filter = ready(filter)?;
        // totals are computed first; the list is computed over the row they make
        let sums = items.iter().any(|x| x.1.exists(|e| Ok(matches!(e, Expr::AggregateFunction(_)))).unwrap_or(true));
        if sums && (!order_free || with_ids) {
            return None;
        }
        let mut totals = Vec::new();
        let mut ready_items = Vec::new();
        for (n, e) in items {
            // (marks of JSON and UUID columns stay)
            let marks = e.to_field(&df).ok()?.1.metadata().clone();
            let e = ready(e)?;
            let e = if !sums { e } else {
                e.transform_down(|e| Ok(match e {
                    Expr::AggregateFunction(_) => {
                        #[allow(deprecated)]
                        let (f, _, _) = datafusion::physical_planner::create_aggregate_expr_and_maybe_filter(&e, &df, &read, state.execution_props())?;
                        totals.push(f);
                        Transformed::new(Expr::Column(Column::new_unqualified(format!("total {}", totals.len()))), true, TreeNodeRecursion::Jump)
                    }
                    e => Transformed::no(e),
                })).ok()?.data
            };
            ready_items.push((n, e, marks));
        }
        let totals = sums.then(|| {
            let f: Vec<Field> = totals.iter().enumerate().map(|(i, t)| t.field().as_ref().clone().with_name(format!("total {}", i + 1)).with_nullable(true)).collect();
            (totals, Arc::new(Schema::new(f)))
        });
        let over = totals.as_ref().map_or(read.clone(), |t| t.1.clone());
        let over_df = if totals.is_some() { DFSchema::try_from(over.as_ref().clone()).ok()? } else { df.clone() };
        let mut out = Vec::new();
        let mut fields = Vec::new();
        for (n, e, marks) in ready_items {
            let p = state.create_physical_expr(e, &over_df).ok()?;
            fields.push(Field::new(n, p.data_type(&over).ok()?, p.nullable(&over).ok()?).with_metadata(marks));
            out.push(p);
        }
        let order = keys.into_iter().map(|(k, how)| {
            Some((match k {
                Ok(p) => By::Out(p),
                Err(e) => By::In(state.create_physical_expr(ready(e)?, &df).ok()?),
            }, how))
        }).collect::<Option<Vec<_>>>()?;
        let mut keys = Vec::new();
        for f in datafusion::logical_expr::utils::split_conjunction(&filter) {
            let Expr::BinaryExpr(b) = f else { continue };
            if b.op != Operator::Eq {
                continue;
            }
            for (x, v) in [(&b.left, &b.right), (&b.right, &b.left)] {
                // (a whole number made wider keeps its value)
                let x = match x.as_ref() {
                    Expr::Cast(c) if *c.field.data_type() == DataType::Int64 && matches!(c.expr.get_type(&df), Ok(DataType::Int16 | DataType::Int32)) => c.expr.as_ref(),
                    x => x,
                };
                if let (Expr::Column(x), true) = (x, v.column_refs().is_empty()) {
                    keys.push((full.index_of(&x.name).ok()?, state.create_physical_expr(v.as_ref().clone(), &df).ok()?));
                    break;
                }
            }
        }
        let facts = partial::facts(&filter, &m);
        Some(Direct { meta: m, keys, facts, totals, table: t, with_ids, cols, filter: state.create_physical_expr(filter, &df).ok()?, read, out, schema: Arc::new(Schema::new(fields)), order, offset, limit })
    }

    /// `VALUES (..), (..)` and `SELECT ..` without a table: a few rows of constants. None: not
    /// that, or for the planner.
    fn constant(&self, q: &Query) -> Option<Constant> {
        self.rows.get()?;
        if q.with.is_some() || q.order_by.is_some() || q.limit_clause.is_some() || q.fetch.is_some() || !q.locks.is_empty() || q.for_clause.is_some() || q.settings.is_some() || q.format_clause.is_some() || !q.pipe_operators.is_empty() {
            return None;
        }
        let mut names = Vec::new();
        let rows: Vec<Vec<&AExpr>> = match q.body.as_ref() {
            SetExpr::Values(v) if v.rows.len() <= 100 && v.rows.iter().all(|r| r.len() == v.rows[0].len()) => {
                names.extend((1..=v.rows.first()?.len()).map(|i| Some(format!("column{i}"))));
                v.rows.iter().map(|r| r.iter().collect()).collect()
            }
            SetExpr::Select(s) if s.from.is_empty() && s.selection.is_none() && only_items(s) => {
                let mut row = Vec::new();
                for i in &s.projection {
                    match i {
                        SelectItem::UnnamedExpr(e) => {
                            names.push(None);
                            row.push(e);
                        }
                        SelectItem::ExprWithAlias { expr, alias } => {
                            names.push(Some(apptables::ident(alias)));
                            row.push(expr);
                        }
                        _ => return None,
                    }
                }
                vec![row]
            }
            _ => return None,
        };
        let df = DFSchema::empty();
        let none = Schema::empty();
        let state = self.ctx.state_ref();
        let state = state.read();
        let mut made = Vec::with_capacity(rows.len());
        let mut fields: Vec<Option<Field>> = vec![None; names.len()];
        for r in &rows {
            let mut row = Vec::with_capacity(r.len());
            for (i, e) in r.iter().enumerate() {
                let e = logical(&state, e, &df, false)?;
                let told = e.to_field(&df).ok()?.1;
                let e = state.create_physical_expr(apptables::ready(&state, e, &df).ok()?, &df).ok()?;
                // (a column of several types is the planner's to settle)
                let f = Field::new(names[i].clone().unwrap_or_else(|| told.name().clone()), e.data_type(&none).ok()?, true).with_metadata(told.metadata().clone());
                match &fields[i] {
                    None => fields[i] = Some(f),
                    Some(b) if b.data_type() == f.data_type() && b.metadata() == f.metadata() => {}
                    _ => return None,
                }
                row.push(e);
            }
            made.push(row);
        }
        Some(Constant { rows: made, schema: Arc::new(Schema::new(fields.into_iter().collect::<Option<Vec<_>>>()?)) })
    }

    pub(super) fn direct_kept(&self, q: &Query, any: bool) -> Option<Kept> {
        self.constant(q)
            .map(Kept::Constant)
            .or_else(|| self.direct(q, any).map(Kept::Rows))
            .or_else(|| (!any).then(|| self.direct_join(q)).flatten().map(Kept::Join))
    }

    /// The columns of such a query's answer.
    pub(super) fn direct_schema(&self, st: &Statement, any: bool) -> Option<SchemaRef> {
        let Statement::Query(q) = st else { return None };
        self.direct_kept(q, any).map(|k| k.schema())
    }

    /// Answers a query's text as the current view sees the table; a prepared statement's by its
    /// kept plan. None: for the planner.
    pub(super) fn direct_text(&self, sql: &str) -> Option<Result<RecordBatch, String>> {
        if prepared::running() {
            // (its values are not in the text: the planner could not do it)
            return Some(self.kept(sql, false).and_then(|k| self.run_kept(&k)).unwrap_or_else(|| Err(prepared::NEEDS_TEXT.into())));
        }
        match pgforms::parsed_plain(sql).as_deref() {
            Ok([st]) => self.direct_batch(st),
            _ => None,
        }
    }

    /// Answers such a query as the current view sees the table.
    pub(super) fn direct_batch(&self, st: &Statement) -> Option<Result<RecordBatch, String>> {
        let Statement::Query(q) = st else { return None };
        self.run_kept(&self.direct_kept(q, false)?)
    }

    pub(super) fn run_kept(&self, k: &Kept) -> Option<Result<RecordBatch, String>> {
        let d = match k {
            Kept::Constant(c) => return Some(c.compute().map_err(|e| e.to_string())),
            Kept::Join(j) => return self.run_join(j),
            Kept::Rows(d) => d,
        };
        let store = self.rows.get()?;
        let view = VIEW.try_with(Clone::clone).unwrap_or_else(|_| store.view());
        let nothing = RecordBatch::new_empty(d.read.clone());
        let mut fixed = partial::fixed(&d.facts);
        for (i, e) in &d.keys {
            let v = match e.evaluate(&nothing).ok()? {
                ColumnarValue::Scalar(v) => v,
                ColumnarValue::Array(_) => return None,
            };
            if let Some(v) = apptables::key_value(&v, d.meta.columns[*i].ty) {
                fixed.push((*i, v));
            }
        }
        let rows = apptables::found(&view, &d.table, &d.meta, &fixed, &d.facts, d.with_ids, false)?;
        if rows.len() > MOST {
            return None;
        }
        let offset = d.offset.now(Some(0))?.unwrap_or(0);
        let limit = match d.limit {
            Some(l) => l.now(None)?,
            None => None,
        };
        Some(d.compute(&rows, offset, limit).map_err(|e| e.to_string()))
    }

    /// W1: `SELECT <exprs> FROM <t1> [AS a1] [INNER] JOIN <t2> [AS a2] ON a1.<j1> = a2.<j2> WHERE a1.<k1> = <val> [AND ...]`
    /// where both `t1` (on `k1`) and `t2` (on `j2`) are application tables with plain indexes.
    fn direct_join(&self, q: &Query) -> Option<DirectJoin> {
        let store = self.rows.get()?;
        if q.with.is_some() || q.order_by.is_some() || q.fetch.is_some() || !q.locks.is_empty() || q.for_clause.is_some() || q.settings.is_some() || q.format_clause.is_some() || !q.pipe_operators.is_empty() {
            return None;
        }
        let SetExpr::Select(s) = q.body.as_ref() else { return None };
        let [from] = s.from.as_slice() else { return None };
        if from.joins.len() != 1 || !only_items(s) {
            return None;
        }
        let j = &from.joins[0];
        let ast::JoinConstraint::On(on_expr) = (match &j.join_operator {
            ast::JoinOperator::Inner(c) | ast::JoinOperator::Join(c) => c,
            _ => return None,
        }) else {
            return None;
        };
        let tbl_of = |tf: &TableFactor| -> Option<(String, String)> {
            let TableFactor::Table { name, alias, args: None, with_hints, version: None, with_ordinality: false, partitions, json_path: None, sample: None, index_hints } = tf else { return None };
            if !with_hints.is_empty() || !partitions.is_empty() || !index_hints.is_empty() || alias.as_ref().is_some_and(|a| !a.columns.is_empty()) {
                return None;
            }
            let part = |i: usize| name.0.get(i).and_then(|p| p.as_ident()).map(apptables::ident);
            let tname = match name.0.len() {
                1 => part(0)?,
                2 if part(0)? == "public" => part(1)?,
                _ => return None,
            };
            let aname = alias.as_ref().map_or_else(|| tname.clone(), |a| apptables::ident(&a.name));
            Some((tname, aname))
        };
        let (n1_name, a1) = tbl_of(&from.relation)?;
        let (n2_name, a2) = tbl_of(&j.relation)?;
        if a1 == a2 {
            return None;
        }
        let find_t = |n: &str| VIEW.try_with(|v| v.find(store, n)).unwrap_or_else(|_| store.table(n));
        let (t1, t2) = (find_t(&n1_name)?, find_t(&n2_name)?);
        let (m1, m2) = (t1.meta(), t2.meta());

        // Parse simple equi-join `ON a1.col1 = a2.col2` (either side order).
        let AExpr::BinaryOp { left, op: ast::BinaryOperator::Eq, right } = on_expr else { return None };
        let qual_col = |e: &AExpr| -> Option<(String, String)> {
            let AExpr::CompoundIdentifier(parts) = e else { return None };
            if parts.len() == 2 { Some((apptables::ident(&parts[0]), apptables::ident(&parts[1]))) } else { None }
        };
        let ((la, lc), (ra, rc)) = (qual_col(left)?, qual_col(right)?);
        let (j1_name, j2_name) = if la == a1 && ra == a2 {
            (lc, rc)
        } else if la == a2 && ra == a1 {
            (rc, lc)
        } else {
            return None;
        };
        let j1 = m1.columns.iter().position(|c| c.name == j1_name)?;
        let j2 = m2.columns.iter().position(|c| c.name == j2_name)?;
        // t1's value is looked up in t2's index as it is: only when both columns keep the same
        // value the same way (a NUMERIC's digits are at its column's scale; INTEGER is not NUMERIC)
        use crate::rows::value::Type;
        let same_kind = match (m1.columns[j1].ty, m2.columns[j2].ty) {
            (Type::Int(_), Type::Int(_)) => true,
            (Type::Dec(_, a), Type::Dec(_, b)) => a == b,
            (a, b) => a == b,
        };
        if !same_kind {
            return None;
        }
        let t2_indexed = m2.indexes.iter().any(|ix| ix.is_plain() && ix.only.is_none() && ix.columns.first() == Some(&j2));
        if !t2_indexed {
            return None;
        }

        // Build combined DFSchema (t1 columns qualified with a1, t2 columns qualified with a2).
        let s1 = apptables::schema_of(&m1, false);
        let s2 = apptables::schema_of(&m2, false);
        let n1 = s1.fields().len();
        let mut qfields = Vec::with_capacity(n1 + s2.fields().len());
        let mut raw_fields = Vec::with_capacity(n1 + s2.fields().len());
        for f in s1.fields() {
            qfields.push((Some(datafusion::common::TableReference::bare(a1.as_str())), f.clone()));
            raw_fields.push(f.clone());
        }
        for f in s2.fields() {
            qfields.push((Some(datafusion::common::TableReference::bare(a2.as_str())), f.clone()));
            raw_fields.push(f.clone());
        }
        let read: SchemaRef = Arc::new(Schema::new(raw_fields));
        let df = DFSchema::new_with_metadata(qfields, std::collections::HashMap::new()).ok()?;
        let state = self.ctx.state_ref();
        let state = state.read();
        let log_e = |e: &AExpr| logical(&state, e, &df, false);

        // Parse WHERE filter and require at least one indexed equality lookup on t1.
        let filter = match &s.selection {
            Some(c) => log_e(c)?,
            None => return None,
        };
        let mut k1 = Vec::new();
        for f in datafusion::logical_expr::utils::split_conjunction(&filter) {
            let Expr::BinaryExpr(b) = f else { continue };
            if b.op != Operator::Eq {
                continue;
            }
            for (x, v) in [(&b.left, &b.right), (&b.right, &b.left)] {
                let x = match x.as_ref() {
                    Expr::Cast(c) if *c.field.data_type() == DataType::Int64 && matches!(c.expr.get_type(&df), Ok(DataType::Int16 | DataType::Int32)) => c.expr.as_ref(),
                    x => x,
                };
                if let (Expr::Column(col), true) = (x, v.column_refs().is_empty())
                    && col.relation.as_ref().is_none_or(|r| r.table() == a1)
                    && let Some(pos) = m1.columns.iter().position(|c| c.name == col.name)
                {
                    k1.push((pos, state.create_physical_expr(v.as_ref().clone(), &df).ok()?));
                    break;
                }
            }
        }
        let t1_indexed = k1.iter().any(|(c, _)| m1.indexes.iter().any(|ix| ix.is_plain() && ix.only.is_none() && ix.columns.first() == Some(c)));
        if !t1_indexed {
            return None;
        }

        // Parse SELECT projection items (no aggregates).
        let mut out = Vec::new();
        let mut out_fields = Vec::new();
        for i in &s.projection {
            let (name, e) = match i {
                SelectItem::UnnamedExpr(e) => {
                    let le = log_e(e)?;
                    (le.to_field(&df).ok()?.1.name().clone(), le)
                }
                SelectItem::ExprWithAlias { expr, alias } => (apptables::ident(alias), log_e(expr)?),
                _ => return None,
            };
            let marks = e.to_field(&df).ok()?.1.metadata().clone();
            let re = apptables::ready(&state, e, &df).ok()?;
            let pe = state.create_physical_expr(re, &df).ok()?;
            out_fields.push(Field::new(name, pe.data_type(&read).ok()?, pe.nullable(&read).ok()?).with_metadata(marks));
            out.push(pe);
        }
        let limit = match &q.limit_clause {
            None => None,
            Some(ast::LimitClause::LimitOffset { limit: Some(l), offset: None, limit_by }) if limit_by.is_empty() => Some(Many::of(l)?),
            _ => return None,
        };
        let rf = state.create_physical_expr(apptables::ready(&state, filter, &df).ok()?, &df).ok()?;
        Some(DirectJoin {
            t1, m1, t2, m2, k1, j1, j2, filter: rf, read, n1, out, schema: Arc::new(Schema::new(out_fields)), limit,
        })
    }

    fn run_join(&self, j: &DirectJoin) -> Option<Result<RecordBatch, String>> {
        let store = self.rows.get()?;
        let view = VIEW.try_with(Clone::clone).unwrap_or_else(|_| store.view());
        let nothing = RecordBatch::new_empty(j.read.clone());
        let mut fixed1 = Vec::with_capacity(j.k1.len());
        for (i, e) in &j.k1 {
            let v = match e.evaluate(&nothing).ok()? {
                ColumnarValue::Scalar(v) => v,
                ColumnarValue::Array(_) => return None,
            };
            if let Some(v) = apptables::key_value(&v, j.m1.columns[*i].ty) {
                fixed1.push((*i, v));
            }
        }
        let rows1 = apptables::found(&view, &j.t1, &j.m1, &fixed1, &[], false, false)?;
        if rows1.len() > MOST {
            return None;
        }
        let mut joined: Vec<(u64, crate::rows::value::Row)> = Vec::new();
        for (id1, r1) in rows1 {
            let jv = r1[j.j1].clone();
            if jv.is_null() {
                continue;
            }
            let rows2 = apptables::found(&view, &j.t2, &j.m2, &[(j.j2, jv)], &[], false, false)?;
            for (_, r2) in rows2 {
                let mut combined = Vec::with_capacity(j.n1 + r2.len());
                combined.extend(r1.iter().cloned());
                combined.extend(r2.iter().cloned());
                joined.push((id1, combined.into()));
                if joined.len() > MOST {
                    return None;
                }
            }
        }
        let cols: Vec<usize> = (0..j.read.fields().len()).collect();
        let b = apptables::to_batch(&j.read, &cols, &joined).map_err(|e| e.to_string());
        let b = match b { Ok(b) => b, Err(e) => return Some(Err(e)) };
        let keep = match j.filter.evaluate(&b).and_then(|v| v.into_array(b.num_rows())) { Ok(k) => k, Err(e) => return Some(Err(e.to_string())) };
        let b = match keep.as_any().downcast_ref::<BooleanArray>() {
            Some(k) if k.true_count() == b.num_rows() => b,
            Some(k) => match filter_record_batch(&b, k) { Ok(fb) => fb, Err(e) => return Some(Err(e.to_string())) },
            None => b.slice(0, 0),
        };
        let lim = match j.limit {
            Some(l) => l.now(None)?,
            None => None,
        };
        let b = match lim {
            Some(n) if n < b.num_rows() => b.slice(0, n),
            _ => b,
        };
        let mut out_cols = Vec::with_capacity(j.out.len());
        for e in &j.out {
            let arr = if b.num_rows() == 0 {
                datafusion::arrow::array::new_empty_array(&e.data_type(&j.read).unwrap_or(DataType::Null))
            } else {
                match e.evaluate(&b).and_then(|v| v.into_array(b.num_rows())) { Ok(a) => a, Err(e) => return Some(Err(e.to_string())) }
            };
            out_cols.push(arr);
        }
        let n = b.num_rows();
        Some(RecordBatch::try_new_with_options(j.schema.clone(), out_cols, &RecordBatchOptions::new().with_row_count(Some(n))).map_err(|e| e.to_string()))
    }

    pub(super) fn direct_run(&self, st: &Statement) -> Option<Result<SqlOutput, String>> {
        Some(self.direct_batch(st)?.map(|b| {
            let n = b.num_rows();
            SqlOutput { schema: b.schema(), batches: vec![b], fast_path_aggregates: 0, tag: format!("SELECT {n}"), explain: None }
        }))
    }
}

impl Constant {
    fn compute(&self) -> datafusion::common::Result<RecordBatch> {
        let one = RecordBatch::try_new_with_options(Arc::new(Schema::empty()), vec![], &RecordBatchOptions::new().with_row_count(Some(1)))?;
        let mut cols: Vec<Vec<ScalarValue>> = vec![Vec::with_capacity(self.rows.len()); self.schema.fields().len()];
        for r in &self.rows {
            for (c, e) in cols.iter_mut().zip(r) {
                c.push(match e.evaluate(&one)? {
                    ColumnarValue::Scalar(v) => v,
                    ColumnarValue::Array(a) => ScalarValue::try_from_array(&a, 0)?,
                });
            }
        }
        let cols = cols.into_iter().map(ScalarValue::iter_to_array).collect::<Result<Vec<_>, _>>()?;
        Ok(RecordBatch::try_new_with_options(self.schema.clone(), cols, &RecordBatchOptions::new().with_row_count(Some(self.rows.len())))?)
    }
}

impl DirectJoin {
    /// The two tables and their definitions when this was made.
    pub(super) fn made_for(&self) -> [(&Arc<crate::rows::Table>, &Arc<Meta>); 2] {
        [(&self.t1, &self.m1), (&self.t2, &self.m2)]
    }
}

impl Direct {
    /// The table and its definition when this was made.
    pub(super) fn made_for(&self) -> (&Arc<crate::rows::Table>, &Arc<Meta>) {
        (&self.table, &self.meta)
    }

    fn compute(&self, rows: &[(u64, crate::rows::value::Row)], offset: usize, limit: Option<usize>) -> datafusion::common::Result<RecordBatch> {
        let b = apptables::to_batch(&self.read, &self.cols, rows)?;
        let keep = self.filter.evaluate(&b)?.into_array(b.num_rows())?;
        let b = match keep.as_any().downcast_ref::<BooleanArray>() {
            Some(k) if k.true_count() == b.num_rows() => b,
            Some(k) => filter_record_batch(&b, k)?,
            None if ScalarValue::try_from_array(&keep, 0).is_ok_and(|v| v.is_null()) => b.slice(0, 0),
            None => return datafusion::common::exec_err!("argument of WHERE must be type boolean"),
        };
        if let Some((totals, row)) = &self.totals {
            let mut cols = Vec::new();
            for t in totals {
                let mut a = t.create_accumulator()?;
                if b.num_rows() > 0 {
                    let args = t.expressions().iter().map(|e| e.evaluate(&b)?.into_array(b.num_rows())).collect::<datafusion::common::Result<Vec<_>>>()?;
                    a.update_batch(&args)?;
                }
                cols.push(a.evaluate()?.to_array()?);
            }
            let one = RecordBatch::try_new(row.clone(), cols)?;
            let out = self.out.iter().map(|e| e.evaluate(&one)?.into_array(1)).collect::<datafusion::common::Result<Vec<_>>>()?;
            return Ok(RecordBatch::try_new(self.schema.clone(), out)?);
        }
        let n = b.num_rows();
        let of = |e: &Arc<dyn PhysicalExpr>, b: &RecordBatch| -> datafusion::common::Result<ArrayRef> {
            // (a constant that fails, fails only where there is a row)
            if b.num_rows() == 0 { Ok(datafusion::arrow::array::new_empty_array(&e.data_type(&self.read)?)) } else { e.evaluate(b)?.into_array(b.num_rows()) }
        };
        let mut out: Vec<ArrayRef> = Vec::new();
        let picked = if self.order.is_empty() {
            let from = offset.min(n);
            let len = limit.unwrap_or(n).min(n - from);
            let b = b.slice(from, len);
            for e in &self.out {
                out.push(of(e, &b)?);
            }
            len
        } else {
            for e in &self.out {
                out.push(of(e, &b)?);
            }
            let keys = self.order.iter().map(|(by, how)| {
                let values = match by {
                    By::Out(i) => out[*i].clone(),
                    By::In(e) => of(e, &b)?,
                };
                Ok(SortColumn { values, options: Some(*how) })
            }).collect::<datafusion::common::Result<Vec<_>>>()?;
            let ids = lexsort_to_indices(&keys, limit.map(|l| l.saturating_add(offset).min(n)))?;
            let from = offset.min(ids.len());
            let ids: UInt32Array = ids.slice(from, ids.len() - from);
            out = out.iter().map(|a| take(a, &ids, None)).collect::<Result<_, _>>()?;
            ids.len()
        };
        Ok(RecordBatch::try_new_with_options(self.schema.clone(), out, &RecordBatchOptions::new().with_row_count(Some(picked)))?)
    }
}

/// Whether the statement calls the user's functions (those run elsewhere).
pub(super) fn calls_own(e: &SqlEngine, st: &Statement, x: Option<&crate::rows::Txn>) -> bool {
    e.rows.get().is_some_and(|s| functions::calls_functions(st, &x.map_or_else(|| s.code(), |x| x.code())))
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::catalog::Role;
    use std::time::Instant;

    #[test]
    fn w1_direct_join_matches_planner_and_profiles_w2() {
        let dir = std::env::temp_dir().join(format!("speedydb-w1w2-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&dir);
        std::fs::create_dir_all(&dir).unwrap();
        let store = crate::rows::Store::open(&dir).unwrap();
        let e = SqlEngine::new(Some(128)).unwrap();
        e.set_rows(store).unwrap();
        e.execute("CREATE TABLE cust (id INT PRIMARY KEY, name TEXT)", Role::Admin).unwrap();
        e.execute("CREATE TABLE ord (oid INT PRIMARY KEY, cid INT, amt INT)", Role::Admin).unwrap();
        e.execute("CREATE INDEX ord_cid_idx ON ord (cid)", Role::Admin).unwrap();
        e.execute("CREATE TABLE hist (cid INT, note TEXT)", Role::Admin).unwrap();
        for i in 1..=200 {
            e.execute(&format!("INSERT INTO cust VALUES ({i}, 'c{i}')"), Role::Admin).unwrap();
            e.execute(&format!("INSERT INTO ord VALUES ({i}, {i}, {})", i * 10), Role::Admin).unwrap();
        }
        let q = "SELECT c.name, o.amt FROM cust c JOIN ord o ON c.id = o.cid WHERE c.id = 42";
        // DirectJoin path
        let st = &pgforms::parsed_plain(q).unwrap()[0];
        let dj = e.direct_batch(st).expect("DirectJoin must match").unwrap();
        assert_eq!(dj.num_rows(), 1);
        let t0 = Instant::now();
        for _ in 0..200 {
            let b = e.direct_batch(st).unwrap().unwrap();
            assert_eq!(b.num_rows(), 1);
        }
        let direct_us = t0.elapsed().as_secs_f64() * 1e6 / 200.0;

        // General planner path (forcing DataFusion planner via fast_path = false)
        let mut ep = e;
        ep.fast_path = false;
        let t1 = Instant::now();
        for _ in 0..50 {
            let out = ep.execute(q, Role::Admin).unwrap();
            assert_eq!(out.row_count(), 1);
        }
        let plan_us = t1.elapsed().as_secs_f64() * 1e6 / 50.0;

        // Verify exact match
        let out_p = ep.execute(q, Role::Admin).unwrap();
        let dj_out = SqlOutput { schema: dj.schema(), batches: vec![dj], fast_path_aggregates: 0, tag: "SELECT 1".into(), explain: None };
        assert_eq!(crate::sql::text_rows(&dj_out).unwrap(), crate::sql::text_rows(&out_p).unwrap());
        let e = ep;

        // W2 microprofile: unkeyed INSERT INTO hist vs keyed INSERT INTO ord
        let ti = Instant::now();
        for i in 0..100 {
            e.execute(&format!("INSERT INTO hist VALUES ({i}, 'n{i}')"), Role::Admin).unwrap();
        }
        let hist_us = ti.elapsed().as_secs_f64() * 1e6 / 100.0;

        let to = Instant::now();
        for i in 1000..1100 {
            e.execute(&format!("INSERT INTO ord VALUES ({i}, 1, 99)"), Role::Admin).unwrap();
        }
        let ord_us = to.elapsed().as_secs_f64() * 1e6 / 100.0;

        // W2 microprofile: SELECT ... FOR UPDATE (autocommit)
        let tf = Instant::now();
        for _ in 0..100 {
            let out = e.execute("SELECT name FROM cust WHERE id = 42 FOR UPDATE", Role::Admin).unwrap();
            assert_eq!(out.row_count(), 1);
        }
        let fu_us = tf.elapsed().as_secs_f64() * 1e6 / 100.0;

        println!("W1_W2_PROFILE direct_join_us={direct_us:.1} planner_join_us={plan_us:.1} speedup={:.2}x hist_insert_us={hist_us:.1} keyed_insert_us={ord_us:.1} for_update_us={fu_us:.1}", plan_us / direct_us);
        drop(e);
        let _ = std::fs::remove_dir_all(&dir);
    }
}

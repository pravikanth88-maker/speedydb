//! Prepared statements that keep their plan.
//!
//! A client that prepares `SELECT .. WHERE id = $1` runs the same text again and again with other
//! values. Its values were written into the text, which was then read, typed and planned anew each
//! time, twice (to describe the answer, and to run). Here the text is read once, its direct plans
//! (direct.rs) are kept per types of the values, and an expression reads a value from its place
//! when it runs.
//!
//! What this does not take (the planner's queries, triggers, ON CONFLICT, values of rarer types)
//! says so before anything is changed, and runs as before, with the values in its text. A plan is
//! used only while the table's definition is the very object it was made for.

use super::direct::Kept;
use super::{DFStatement, Role, Session, SqlEngine, SqlError, SqlOutput, SqlStatement, apptables, direct, pgforms, statement_role};
use crate::rows::Meta;
use datafusion::arrow::datatypes::{DataType, SchemaRef};
use datafusion::common::{Result as DFResult, ScalarValue, exec_err};
use datafusion::logical_expr::sqlparser::ast::Statement;
use datafusion::logical_expr::{ColumnarValue, Expr, ScalarFunctionArgs, ScalarUDF, ScalarUDFImpl, Signature, Volatility};
use std::cell::RefCell;
use std::collections::VecDeque;
use std::rc::Rc;
use std::sync::atomic::{AtomicU32, Ordering};
use std::sync::{Arc, Mutex, OnceLock};

/// Told by a step that needs the values in the text.
pub const NEEDS_TEXT: &str = "\u{2}this statement runs with its values written out";

/// Plans a statement keeps at most (types of values, and steps).
const MOST: usize = 32;

/// A plan: of which text, whether made only to describe it, for which types of values.
struct Plan {
    text: String,
    any: bool,
    kinds: Vec<DataType>,
    kept: Arc<Kept>,
}

/// A statement as the client prepared it, `$1` and all.
pub struct Template {
    statement: DFStatement,
    plans: Mutex<Vec<Plan>>,
    names: OnceLock<Option<Vec<String>>>,
    text: String,
    /// Runs to leave out before it is tried again, and how many times it could not be used.
    rest: AtomicU32,
    misses: AtomicU32,
}

impl Template {
    /// None: not a statement whose plans can be kept.
    pub fn new(sql: &str) -> Option<Template> {
        let text = sql.trim().trim_end_matches(';').trim_end();
        if text.len() > 16 << 10 || pgforms::spaced(text).is_some() || crate::plpg::plain(text).is_some() {
            return None;
        }
        let mut all = pgforms::parsed(text).ok()?;
        let one = all.pop_front().filter(|_| all.is_empty())?;
        let DFStatement::Statement(s) = &one else { return None };
        if !matches!(s.as_ref(), Statement::Query(_) | Statement::Insert(_) | Statement::Update(_) | Statement::Delete(_)) || super::pgcat::answers(s) {
            return None;
        }
        let mut one = one;
        if let DFStatement::Statement(s) = &mut one
            && !matches!(s.as_ref(), Statement::Query(_))
        {
            super::pgcat::without_public(s);
        }
        Some(Template { statement: one, plans: Default::default(), names: OnceLock::new(), text: text.to_string(), rest: AtomicU32::new(0), misses: AtomicU32::new(0) })
    }

    /// The names of its columns, as PostgreSQL gives them.
    pub fn names(&self) -> Option<&Vec<String>> {
        self.names.get_or_init(|| pgforms::names(&self.text)).as_ref()
    }

    fn inner(&self) -> &Statement {
        match &self.statement {
            DFStatement::Statement(s) => s,
            _ => unreachable!("only plain statements are kept"),
        }
    }

    /// Whether to try: what could not be used is tried ever more rarely.
    fn turn(&self) -> bool {
        self.rest.fetch_update(Ordering::Relaxed, Ordering::Relaxed, |n| n.checked_sub(1)).is_err()
    }
    fn missed(&self) {
        let n = self.misses.fetch_add(1, Ordering::Relaxed).min(10);
        self.rest.store(1 << n, Ordering::Relaxed);
    }
}

/// A prepared statement and the values it is to run with.
#[derive(Clone)]
pub struct Given {
    pub template: Arc<Template>,
    pub values: Vec<ScalarValue>,
}

thread_local!(static NOW: RefCell<Option<Rc<Given>>> = const { RefCell::new(None) });

/// Sets the values for what runs in `f` on this thread.
fn with<T>(g: Option<Rc<Given>>, f: impl FnOnce() -> T) -> T {
    struct Back(Option<Rc<Given>>);
    impl Drop for Back {
        fn drop(&mut self) {
            NOW.with(|n| *n.borrow_mut() = self.0.take());
        }
    }
    let _back = Back(NOW.with(|n| n.replace(g)));
    f()
}

/// Whether a prepared statement runs now with its values apart.
pub(super) fn running() -> bool {
    NOW.with(|n| n.borrow().is_some())
}

/// The place of a value in an expression.
#[derive(Debug, PartialEq, Eq, Hash)]
struct Place {
    at: usize,
    gives: DataType,
    signature: Signature,
}

impl ScalarUDFImpl for Place {
    fn name(&self) -> &str {
        "pg_value"
    }
    fn signature(&self) -> &Signature {
        &self.signature
    }
    fn return_type(&self, _: &[DataType]) -> DFResult<DataType> {
        Ok(self.gives.clone())
    }
    fn invoke_with_args(&self, _: ScalarFunctionArgs) -> DFResult<ColumnarValue> {
        match NOW.with(|n| n.borrow().as_ref().and_then(|g| g.values.get(self.at).cloned())) {
            Some(v) if v.data_type() == self.gives => Ok(ColumnarValue::Scalar(v)),
            _ => exec_err!("a prepared statement's value ${} is not there", self.at + 1),
        }
    }
}

/// `$n` as an expression; None: there is no such value.
pub(super) fn place(id: &str) -> Option<Expr> {
    let at = id.strip_prefix('$')?.parse::<usize>().ok()?.checked_sub(1)?;
    let gives = NOW.with(|n| n.borrow().as_ref().and_then(|g| g.values.get(at).map(|v| v.data_type())))?;
    if gives == DataType::Null {
        return Some(Expr::Literal(ScalarValue::Null, None));
    }
    // (volatile: it must not be computed while the plan is made)
    let f = ScalarUDF::new_from_impl(Place { at, gives, signature: Signature::nullary(Volatility::Volatile) });
    Some(Expr::ScalarFunction(datafusion::logical_expr::expr::ScalarFunction::new_udf(Arc::new(f), vec![])))
}

/// The value of a place, while a prepared statement runs.
pub(super) fn given(at: usize) -> Option<ScalarValue> {
    NOW.with(|n| n.borrow().as_ref().and_then(|g| g.values.get(at).cloned()))
}

/// The place of a double.
pub(super) fn double_place(f: &ScalarUDF) -> bool {
    f.inner().downcast_ref::<Place>().is_some_and(|p| p.gives == DataType::Float64)
}

pub(super) fn is_place(f: &ScalarUDF) -> bool {
    f.name() == "pg_value"
}

impl SqlEngine {
    /// The kept plan of a query's text, made if there is none. None: it needs the planner.
    pub(super) fn kept(&self, text: &str, any: bool) -> Option<Arc<Kept>> {
        let g = NOW.with(|n| n.borrow().clone())?;
        let mut plans = g.template.plans.lock().unwrap();
        let same = |p: &Plan| p.any == any && p.text == text && p.kinds.len() == g.values.len() && p.kinds.iter().zip(&g.values).all(|(k, v)| *k == v.data_type());
        if let Some(i) = plans.iter().position(same) {
            if self.still(&plans[i].kept) {
                return Some(plans[i].kept.clone());
            }
            plans.remove(i);
        }
        let parsed = pgforms::parsed_plain(text).ok()?;
        let [Statement::Query(q)] = parsed.as_slice() else { return None };
        let kept = Arc::new(self.direct_kept(q, any)?);
        if plans.len() >= MOST {
            plans.remove(0);
        }
        plans.push(Plan { text: text.to_string(), any, kinds: g.values.iter().map(|v| v.data_type()).collect(), kept: kept.clone() });
        Some(kept)
    }

    /// Runs a prepared statement by its kept plans. None: it must run with its values written out;
    /// nothing has happened.
    pub(super) fn run_given(&self, session: &mut Session, g: &Given, role: Role) -> Option<Result<SqlOutput, SqlError>> {
        let store = self.rows.get()?;
        let st = g.template.inner();
        if session.failed || session.txn.is_some() != session.rows.is_some() || self.repl.is_standby() || direct::calls_own(self, st, session.rows.as_ref()) || !g.template.turn() {
            return None;
        }
        if let Err(e) = self.may(session, &VecDeque::from([g.template.statement.clone()])) {
            return Some(Err(e));
        }
        let (needed, _) = statement_role(st).ok()?;
        if let Err(m) = role.check(needed) {
            return Some(Err(SqlError::Forbidden(m)));
        }
        let given = Some(Rc::new(g.clone()));
        let r = with(given, || match st {
            Statement::Query(q) if !q.locks.is_empty() => {
                let x = session.rows.as_mut().filter(|_| session.txn.is_some() && !session.read_only)?;
                if role.check(Role::Writer).is_err() {
                    return None;
                }
                x.refresh();
                match self.rt.block_on(self.lock_query(q, x)) {
                    Err(e) => self.given_error(e.to_string()),
                    Ok((view, sql)) => apptables::VIEW.sync_scope(view, || self.kept_run(&sql)),
                }
            }
            Statement::Query(_) => match &mut session.rows {
                Some(x) => {
                    x.refresh();
                    apptables::VIEW.sync_scope(x.view(), || self.kept_run(&g.template.text))
                }
                None => self.kept_run(&g.template.text),
            },
            st => {
                if session.read_only || matches!(st, SqlStatement::Insert(i) if i.on.is_some()) {
                    return None;
                }
                // (a trigger's own statements come between)
                let number = match &session.rows {
                    Some(x) => apptables::VIEW.sync_scope(x.view(), || self.changed_rows(st)),
                    None => self.changed_rows(st),
                }?.meta().number;
                let code = session.rows.as_ref().map_or_else(|| store.code(), |x| x.code());
                if code.triggers.keys().any(|k| k.0 == number) {
                    return None;
                }
                // what it returns must have a plan before anything is changed
                if self.returned_by(st).is_some_and(|q| q.is_err() || q.is_ok_and(|q| self.kept(&q, true).is_none())) {
                    return None;
                }
                match (&session.txn, &mut session.rows) {
                    (Some(_), Some(x)) => {
                        let mark = x.mark();
                        x.refresh();
                        match self.rt.block_on(self.rows_dml(st, x)) {
                            Ok(o) => Some(Ok(o)),
                            Err(e) => {
                                let e = self.given_error(e.to_string());
                                if e.is_none() {
                                    x.back_to(&mark);
                                }
                                e
                            }
                        }
                    }
                    (None, _) => match self.rt.block_on(self.rows_statement(st)) {
                        Ok(o) => Some(Ok(o?)),
                        Err(e) => self.given_error(e),
                    },
                    _ => None,
                }
            }
        });
        match &r {
            None => g.template.missed(),
            Some(_) => g.template.misses.store(0, Ordering::Relaxed),
        }
        r
    }

    fn given_error(&self, m: String) -> Option<Result<SqlOutput, SqlError>> {
        if m.contains(NEEDS_TEXT) { None } else { Some(Err(SqlError::Failed(m))) }
    }

    fn kept_run(&self, text: &str) -> Option<Result<SqlOutput, SqlError>> {
        let k = self.kept(text, false)?;
        let b = match self.run_kept(&k)? {
            Ok(b) => b,
            Err(e) => return Some(Err(SqlError::Failed(e))),
        };
        let n = b.num_rows();
        Some(Ok(SqlOutput { schema: b.schema(), batches: vec![b], fast_path_aggregates: 0, tag: format!("SELECT {n}"), explain: None }))
    }

    /// The columns of a prepared statement's answer. None: to be asked with its values written out.
    pub fn describe_given(&self, session: &Session, g: &Given) -> Option<SchemaRef> {
        let st = g.template.inner();
        if session.failed || direct::calls_own(self, st, session.rows.as_ref()) || g.template.rest.load(Ordering::Relaxed) > 0 {
            return None;
        }
        self.may(session, &VecDeque::from([g.template.statement.clone()])).ok()?;
        with(Some(Rc::new(g.clone())), || {
            let look = || match st {
                Statement::Query(q) if q.locks.is_empty() => self.kept(&g.template.text, false).map(|k| k.schema()),
                Statement::Query(q) => {
                    let mut q = q.clone();
                    q.locks.clear();
                    self.kept(&q.to_string(), true).map(|k| k.schema())
                }
                st => self.kept(&self.returned_by(st)?.ok()?, true).map(|k| k.schema()),
            };
            match &session.rows {
                Some(x) => apptables::VIEW.sync_scope(x.view(), look),
                None => look(),
            }
        })
    }

    /// Whether a plan's table is still what it was.
    fn still(&self, k: &Kept) -> bool {
        let Some(store) = self.rows.get() else { return false };
        // every table the plan reads must be the same table, with the same definition, as then
        let same = |table: &Arc<crate::rows::Table>, meta: &Arc<Meta>| {
            let now = apptables::VIEW.try_with(|v| v.find(store, &meta.name)).unwrap_or_else(|_| store.table(&meta.name));
            now.is_some_and(|t| Arc::ptr_eq(&t, table) && Arc::ptr_eq(&t.meta(), meta))
        };
        match k {
            Kept::Rows(d) => {
                let (table, meta) = d.made_for();
                same(table, meta)
            }
            Kept::Join(j) => j.made_for().into_iter().all(|(table, meta)| same(table, meta)),
            Kept::Constant(_) => true,
        }
    }
}

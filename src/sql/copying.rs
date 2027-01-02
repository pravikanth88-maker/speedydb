//! `COPY t FROM STDIN` on the engine's side: rows that come as columns of text (or typed, from the
//! binary form) go into a table in pieces, all in one transaction.

use std::cell::RefCell;
use std::sync::Arc;

use datafusion::arrow::array::{Array, ArrayRef, AsArray, RecordBatch};
use datafusion::arrow::compute::{CastOptions, cast_with_options};
use datafusion::arrow::datatypes::{DataType, Field, Schema};
use datafusion::sql::sqlparser::ast::{Ident, ObjectName, Statement, TableFactor};

use super::apptables::{self, cast_to, ident, schema_of};
use super::{Role, Session, SqlEngine, SqlError, SqlOutput, functions, pgforms};
use crate::gtable::GTable;
use crate::rows::{Meta, Table};

tokio::task_local! {
    /// The rows of the INSERT that runs, if they do not come from its text.
    pub(super) static GIVEN: RefCell<Option<Vec<ArrayRef>>>;
}

enum To {
    Rows(Arc<Table>, Arc<Meta>),
    Columns(Arc<GTable>),
}

/// A COPY into a table, begun.
pub struct Load {
    to: To,
    /// The same as an INSERT: for rights, the audit log and application tables.
    sql: String,
    insert: Statement,
    /// The columns given, in order.
    pub fields: Vec<Field>,
    /// Rules look at all rows together (triggers, rows that point to each other).
    pub whole: bool,
    own: bool,
    rows: u64,
    from: std::time::Instant,
}

impl SqlEngine {
    /// Begins a COPY into `table`; a transaction of its own if none is open.
    pub fn copy_begin(&self, session: &mut Session, table: &ObjectName, columns: &[Ident], role: Role) -> Result<Load, SqlError> {
        let mut name = table.0.clone();
        if name.len() == 2 && name[0].as_ident().is_some_and(|i| ident(i) == "public") {
            name.remove(0);
        }
        let [n] = name.as_slice() else { return Err(SqlError::Failed(format!("\u{1}42P01\u{1}relation \"{table}\" does not exist\u{1}"))) };
        let name = n.as_ident().map(ident).unwrap_or_default();
        let list = columns.iter().map(|c| apptables::quote(&ident(c))).collect::<Vec<_>>().join(", ");
        // (only its table and columns matter)
        let sql = if list.is_empty() {
            format!("INSERT INTO {} VALUES (NULL)", apptables::quote(&name))
        } else {
            format!("INSERT INTO {} ({list}) VALUES ({})", apptables::quote(&name), vec!["NULL"; columns.len()].join(", "))
        };
        let t0 = std::time::Instant::now();
        let own = session.txn.is_none();
        let out = self.copy_open(session, &name, columns, &sql, role);
        out.map(|(to, insert, fields, whole)| Load { to, sql: sql.clone(), insert, fields, whole, own, rows: 0, from: t0 }).map_err(|e| {
            if own && session.txn.is_some() {
                let _ = self.execute_in(session, "ROLLBACK", role);
            }
            let e = coded(session, e);
            self.copy_told(session, role, &sql, t0, Err(e)).err().unwrap_or(SqlError::Failed("COPY failed".into()))
        })
    }

    /// The audit log's line.
    fn copy_told(&self, session: &Session, role: Role, sql: &str, t0: std::time::Instant, out: Result<SqlOutput, SqlError>) -> Result<SqlOutput, SqlError> {
        self.audited(session.user.as_deref().unwrap_or(role.name()), &session.addr, sql, t0, out)
    }

    fn copy_open(&self, session: &mut Session, name: &str, columns: &[Ident], sql: &str, role: Role) -> Result<(To, Statement, Vec<Field>, bool), SqlError> {
        let fail = |m: String| Err(SqlError::Failed(m));
        if session.failed {
            return fail("the transaction failed: only ROLLBACK (or COMMIT, which rolls back) runs now".into());
        }
        if self.repl.is_standby() {
            return fail(super::STANDBY.into());
        }
        if session.read_only {
            return fail("cannot change rows in a read-only transaction".into());
        }
        role.check(Role::Writer).map_err(SqlError::Forbidden)?;
        self.may_run(session, sql)?;
        let insert = pgforms::parsed_plain(sql).map_err(|e| SqlError::Failed(e.to_string()))?.remove(0);
        if session.txn.is_none() {
            self.execute_in(session, "BEGIN", role)?;
        }
        let rows = match session.rows.as_mut() {
            Some(x) => {
                x.refresh();
                apptables::VIEW.sync_scope(x.view(), || self.changed_rows(&insert)).map(|t| (x.code().of_table(t.meta().number).next().is_some(), t))
            }
            None => None,
        };
        let (to, all, whole) = match rows {
            Some((triggers, t)) => {
                let m = t.meta();
                let whole = triggers || m.pointers.iter().any(|p| p.to == m.number);
                (To::Rows(t, m.clone()), schema_of(&m, false), whole)
            }
            None => {
                let rel = TableFactor::Table { name: ObjectName::from(vec![Ident::with_quote('"', name)]), alias: None, args: None, with_hints: vec![], version: None, with_ordinality: false, partitions: vec![], json_path: None, sample: None, index_hints: vec![] };
                let Some(t) = self.rt.block_on(self.gtable_named(&rel)) else {
                    return fail(if self.ctx.table_exist(name).unwrap_or(false) { format!("COPY: table \"{name}\" cannot be written to") } else { format!("\u{1}42P01\u{1}relation \"{name}\" does not exist\u{1}") });
                };
                let s = t.schema.clone();
                (To::Columns(t), s, false)
            }
        };
        let mut fields: Vec<Field> = Vec::new();
        for c in columns.iter().map(ident) {
            let Ok(f) = all.field_with_name(&c) else { return fail(format!("\u{1}42703\u{1}column \"{c}\" of relation \"{name}\" does not exist\u{1}")) };
            if fields.iter().any(|f| *f.name() == c) {
                return fail(format!("\u{1}42701\u{1}column \"{c}\" specified more than once\u{1}"));
            }
            fields.push(f.clone());
        }
        if columns.is_empty() {
            fields = all.fields().iter().map(|f| f.as_ref().clone()).collect();
        }
        Ok((to, insert, fields, whole))
    }

    /// Puts rows in; `lines`: where each came from. After an error: `copy_end` with it.
    pub fn copy_put(&self, session: &mut Session, load: &mut Load, cols: Vec<ArrayRef>, lines: &[u64], role: Role) -> Result<(), SqlError> {
        let n = cols.first().map_or(0, |c| c.len());
        if n == 0 {
            return Ok(());
        }
        let r = match &load.to {
            To::Rows(..) => {
                let Some(x) = session.rows.as_mut() else { return Err(SqlError::Failed("the transaction is gone".into())) };
                x.refresh();
                let who = functions::Who::new(session.user.clone(), role, session.id.0);
                let notes = who.notes.clone();
                let given = RefCell::new(Some(cols.clone()));
                let r = functions::WHO.sync_scope(who, || pgforms::SESSION.sync_scope(session.id.0, || self.rt.block_on(GIVEN.scope(given, self.rows_dml(&load.insert, x))))).map(|_| ()).map_err(|e| e.to_string());
                session.notes.append(&mut notes.lock().unwrap());
                r
            }
            To::Columns(t) => strict(&cols, &load.fields).and_then(|c| {
                let fields: Vec<Field> = load.fields.iter().zip(&c).map(|(f, c)| Field::new(f.name(), c.data_type().clone(), true)).collect();
                let b = t.conform(RecordBatch::try_new(Arc::new(Schema::new(fields)), c).map_err(|e| e.to_string())?)?;
                session.txn.as_mut().ok_or("the transaction is gone")?.push((t.clone(), b));
                Ok(())
            }),
        };
        load.rows += n as u64;
        r.map_err(|e| SqlError::Failed(match first_wrong(&load.to, &load.fields, &cols) {
            Some((r, column, code, e)) => format!("\u{1}{code}\u{1}{e} (COPY, line {}, column \"{column}\")\u{1}", lines.get(r).copied().unwrap_or(0)),
            None => e,
        }))
    }

    /// Ends a COPY: keeps the rows, or takes them back and gives the error.
    pub fn copy_end(&self, session: &mut Session, load: Load, r: Result<(), SqlError>, role: Role) -> Result<u64, SqlError> {
        let r = match (r, load.own) {
            (Ok(()), true) => self.execute_in(session, "COMMIT", role).map(|_| ()),
            (Err(e), true) => {
                let _ = self.execute_in(session, "ROLLBACK", role);
                Err(e)
            }
            (r, false) => r,
        };
        let r = r.map_err(|e| coded(session, e));
        let out = r.map(|_| apptables::done(format!("INSERT 0 {}", load.rows)));
        self.copy_told(session, role, &load.sql, load.from, out).map(|_| load.rows)
    }
}

/// Takes an error's SQLSTATE, if it names one, out of its text.
fn coded(session: &mut Session, e: SqlError) -> SqlError {
    session.code = None;
    match e {
        SqlError::Failed(m) => match functions::told(&m) {
            Some((code, text)) if code == "42501" => SqlError::Forbidden(text),
            Some((code, text)) => {
                session.code = Some(code);
                SqlError::Failed(text)
            }
            None => SqlError::Failed(m),
        },
        e => e,
    }
}

/// Values of a column table's types; what does not fit is an error, never NULL.
fn strict(cols: &[ArrayRef], fields: &[Field]) -> Result<Vec<ArrayRef>, String> {
    cols.iter().zip(fields).map(|(c, f)| cast_with_options(c, f.data_type(), &CastOptions { safe: false, ..Default::default() }).map_err(|e| e.to_string())).collect()
}

/// The first value that is none of its column's type: row, column, SQLSTATE, and what is wrong.
fn first_wrong(to: &To, fields: &[Field], cols: &[ArrayRef]) -> Option<(usize, String, &'static str, String)> {
    let ok = |i: usize, a: &ArrayRef| match to {
        To::Rows(_, m) => {
            let c = m.columns.iter().find(|c| c.name == *fields[i].name()).ok_or("no such column")?;
            cast_to(a, c).map(|_| ()).map_err(|e| e.to_string())
        }
        To::Columns(_) => strict(std::slice::from_ref(a), &fields[i..=i]).map(|_| ()),
    };
    (0..cols.len()).filter(|&i| ok(i, &cols[i]).is_err()).find_map(|i| {
        // halves, until one row is left
        let (mut from, mut n) = (0, cols[i].len());
        while n > 1 {
            let half = n / 2;
            if ok(i, &cols[i].slice(from, half)).is_err() {
                n = half;
            } else {
                (from, n) = (from + half, n - half);
            }
        }
        let e = ok(i, &cols[i].slice(from, 1)).err()?;
        let text = cols[i].as_string_opt::<i32>().map(|c| c.value(from));
        let plain = |t: &str| t.chars().all(|c| c.is_ascii_digit() || "+-:. T".contains(c));
        let (code, e) = match (fields[i].data_type(), text) {
            (t, Some(x)) if t.is_integer() && x.trim().parse::<i128>().is_ok() => ("22003", format!("value \"{x}\" is out of range for type {t}")),
            (t, Some(x)) if t.is_temporal() && plain(x) => ("22008", format!("date/time field value out of range: \"{x}\"")),
            (t, Some(x)) if t.is_temporal() => ("22007", format!("invalid input syntax for type {t}: \"{x}\"")),
            (t, Some(x)) if t.is_numeric() || *t == DataType::Boolean => ("22P02", format!("invalid input syntax for type {t}: \"{x}\"")),
            _ => ("22P02", e),
        };
        Some((from, fields[i].name().clone(), code, e))
    })
}

// SpeedyDB SQL layer: Apache DataFusion for parsing, planning, joins, expressions and
// execution; general tables are DataFusion TableProviders whose dashboard-shaped aggregates
// are answered from their index (src/gtable/sql.rs).
//
// Security model (used by pgwire and the HTTP server):
//   * exactly one statement per request; the role it needs is derived from the parsed
//     statement (SELECT/SHOW/EXPLAIN -> reader, INSERT/UPDATE/DELETE -> writer, else admin);
//   * CREATE EXTERNAL TABLE and COPY are refused (no file access through SQL);
//   * SET and other session statements are refused (shared session);
//   * a memory limit bounds every query.

pub mod apptables;
pub mod checked;
mod direct;
pub mod partial;
mod arrays;
pub mod copying;
pub mod prepared;
pub mod functions;
pub mod latemat;
pub mod pgforms;
pub mod auth_sql;
pub mod pgcat;
mod pgshape;
#[cfg(feature = "vortex")]
pub mod codes;
pub mod distinct;
pub mod intgroup;
#[cfg(feature = "vortex")]
mod decimals;
#[cfg(feature = "vortex")]
pub mod files;
#[cfg(feature = "probe")]
pub mod probe;
#[cfg(feature = "probe")]
pub mod probe_text;
pub mod sample_by;
pub mod ch_funcs;
pub mod trading;
pub mod latest_on;
mod radix_probe;
pub mod scanpick;
pub mod spread;
#[cfg(feature = "vortex")]
pub mod transfer;

/// Whether a measured speed-up is on: always, unless its own switch `name` says off (for
/// comparisons; docs/PLAN_MIGRATION.md has what each gave).
pub fn switched_on(name: &str) -> bool {
    !matches!(std::env::var(name).as_deref(), Ok("off") | Ok("0"))
}

/// The join changes of 31 December 2026, for comparisons: SPEEDYDB_JOINS2=ac turns on only
/// a and c of a to d, `off` none (docs/PLAN_MIGRATION.md, second round).
pub fn joins2(which: char) -> bool {
    static ON: std::sync::OnceLock<Option<String>> = std::sync::OnceLock::new();
    match ON.get_or_init(|| std::env::var("SPEEDYDB_JOINS2").ok()).as_deref() {
        None => true,
        Some("off") => false,
        Some(s) => s.contains(which),
    }
}

use crate::catalog::Role;
use datafusion::arrow::array::{Array, RecordBatch};
use datafusion::arrow::datatypes::{DataType, SchemaRef};
use datafusion::arrow::util::display::{ArrayFormatter, FormatOptions};
use datafusion::execution::runtime_env::RuntimeEnvBuilder;
use datafusion::prelude::{DataFrame, SQLOptions, SessionConfig, SessionContext};
use datafusion::sql::parser::{Statement as DFStatement};
use datafusion::sql::sqlparser::ast::Statement as SqlStatement;
use std::collections::{HashMap, VecDeque};
use std::sync::{Arc, Mutex};
use std::sync::atomic::{AtomicU64, Ordering};

#[derive(Debug)]
pub enum SqlError {
    /// The statement is valid but the caller's role may not run it.
    Forbidden(String),
    /// Parse, planning or execution error.
    Failed(String),
}

impl std::fmt::Display for SqlError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            SqlError::Forbidden(m) | SqlError::Failed(m) => f.write_str(m),
        }
    }
}

pub struct SqlOutput {
    pub schema: SchemaRef,
    pub batches: Vec<RecordBatch>,
    /// Aggregates answered from a general table's index instead of DataFusion operators.
    pub fast_path_aggregates: usize,
    /// Postgres command tag (e.g. "SELECT 3", "INSERT 0 2", "CREATE TABLE").
    pub tag: String,
    /// With `execute_explain`: how the statement ran, as a JSON object (see `run`).
    pub explain: Option<String>,
}

impl SqlOutput {
    pub fn row_count(&self) -> usize {
        self.batches.iter().map(|b| b.num_rows()).sum()
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Kind {
    Query,
    Insert,
    Other,
}

const PLAN_CACHE_CAP: usize = 256;

type CachedEntry = datafusion::logical_expr::LogicalPlan;

struct PlanCache {
    cap: usize,
    map: HashMap<String, CachedEntry>,
    order: VecDeque<String>,
}

impl PlanCache {
    fn new(cap: usize) -> Self {
        Self {
            cap: cap.max(1),
            map: HashMap::new(),
            order: VecDeque::new(),
        }
    }

    fn get(&mut self, key: &str) -> Option<CachedEntry> {
        let entry = self.map.get(key)?.clone();
        self.order.retain(|k| k != key);
        self.order.push_back(key.to_string());
        Some(entry)
    }

    fn insert(&mut self, key: String, entry: CachedEntry) {
        if self.map.contains_key(&key) {
            self.order.retain(|k| k != &key);
        } else if self.map.len() >= self.cap {
            if let Some(old) = self.order.pop_front() {
                self.map.remove(&old);
            }
        }
        self.order.push_back(key.clone());
        self.map.insert(key, entry);
    }

    fn clear(&mut self) {
        self.map.clear();
        self.order.clear();
    }
}

fn plan_is_cacheable(plan: &datafusion::logical_expr::LogicalPlan) -> bool {
    use datafusion::common::tree_node::{TreeNode, TreeNodeRecursion};
    use datafusion::logical_expr::{Expr, Volatility};
    let mut cacheable = true;
    let _ = plan.apply(|node| {
        let _ = node.apply_expressions(|expr| {
            let _ = expr.apply(|e| {
                if let Expr::ScalarFunction(sf) = e {
                    if sf.func.signature().volatility != Volatility::Immutable {
                        cacheable = false;
                        return Ok(TreeNodeRecursion::Stop);
                    }
                }
                Ok(TreeNodeRecursion::Continue)
            });
            Ok(if cacheable { TreeNodeRecursion::Continue } else { TreeNodeRecursion::Stop })
        });
        Ok(if cacheable { TreeNodeRecursion::Continue } else { TreeNodeRecursion::Stop })
    });
    cacheable
}

fn extract_view_name(sql: &str, is_create: bool) -> Option<String> {
    let toks: Vec<&str> = sql.split_whitespace().collect();
    let mut i = if is_create {
        if toks.len() >= 4 && toks[1].eq_ignore_ascii_case("OR") && toks[2].eq_ignore_ascii_case("REPLACE") { 4 } else { 2 }
    } else {
        if toks.len() >= 4 && toks[2].eq_ignore_ascii_case("IF") && toks[3].eq_ignore_ascii_case("EXISTS") { 4 } else { 2 }
    };
    while i < toks.len() && toks[i].eq_ignore_ascii_case("VIEW") {
        i += 1;
    }
    let raw = toks.get(i)?.trim_end_matches(';').trim_matches('"').trim_matches('`');
    let name = raw.rsplit('.').next().unwrap_or(raw).trim_matches('"').trim_matches('`');
    (!name.is_empty()).then(|| name.to_string())
}

pub struct SqlEngine {
    ctx: SessionContext,
    rt: tokio::runtime::Runtime,
    /// Set false to force every query through DataFusion (used by tests and benchmarks).
    pub fast_path: bool,
    plan_cache: Mutex<PlanCache>,
    generation: AtomicU64,
    pub cache_hits: AtomicU64,
    pub cache_misses: AtomicU64,
    /// Two-phase top-k for file tables (`latemat.rs`); false runs such queries as planned.
    pub late_materialize: bool,
    /// GROUP BY integer keys (src/sql/intgroup.rs) settings.
    pub intgroup: intgroup::Settings,
    /// Queries answered by the two-phase top-k.
    pub late_materialized: AtomicU64,
    /// A query running longer than this is cancelled (SPEEDYDB_QUERY_TIMEOUT_MS; 0 = none).
    pub query_timeout: Option<std::time::Duration>,
    /// Queries DataFusion executes (not answered by a fast path) run at most this many at a
    /// time (SPEEDYDB_MAX_HEAVY_QUERIES); the rest wait, inside their timeout. Index-answered
    /// dashboard queries never wait for them.
    heavy: tokio::sync::Semaphore,
    pub heavy_limit: usize,
    pub heavy_waited: AtomicU64,
    pub timeouts: AtomicU64,
    /// Where `CREATE TABLE` / `DROP TABLE` make and remove durable tables (the server's general
    /// tables, with `--data-dir`). Unset: DataFusion's in-memory tables, as before.
    catalog: std::sync::OnceLock<Arc<dyn DurableCatalog>>,
    /// The application tables (`apptables.rs`), with `--data-dir`.
    rows: std::sync::OnceLock<Arc<crate::rows::Store>>,
    /// Replication state (A6): standby flag, epoch, lag, sync waiter.
    pub repl: Arc<crate::repl::ReplState>,
    /// Itself, for functions that queries call (`share`).
    me: std::sync::OnceLock<std::sync::Weak<SqlEngine>>,
}

/// Durable tables for SQL DDL (implemented by the general tables, `gtable::http::SqlCatalog`).
pub trait DurableCatalog: Send + Sync {
    /// Creates table `name` with `schema` and `WITH (..)` options, and registers it with `engine`.
    fn create(&self, engine: &SqlEngine, name: &str, schema: SchemaRef, options: &[(String, String)]) -> Result<(), String>;
    /// Whether `name` is one of its tables.
    fn has(&self, name: &str) -> bool;
    /// Adds columns to table `name`, NULL in the rows it has.
    fn add_columns(&self, engine: &SqlEngine, name: &str, fields: &[datafusion::arrow::datatypes::Field]) -> Result<(), String>;
    /// Counts the starts and ends of table changes: odd while a table is being changed
    /// (statements wait: for a moment it is not registered).
    fn changes(&self) -> u64;
    /// Removes table `name` and its files (`engine`: to deregister it).
    fn drop_table(&self, engine: &SqlEngine, name: &str) -> Result<(), String>;
    /// The general tables behind it (materialized views), if any.
    fn tables(&self) -> Option<Arc<crate::gtable::Tables>> {
        None
    }
}

/// Rules and locks SpeedyDB does not keep are refused: accepted and ignored, they let through the
/// very rows or races they are there to stop.
fn refuse_unkept(s: &SqlStatement) -> Result<(), String> {
    use datafusion::sql::sqlparser::ast::ColumnOption;
    match s {
        SqlStatement::Query(q) if !q.locks.is_empty() => Err("SELECT .. FOR UPDATE / FOR SHARE: row locks work inside a transaction (BEGIN) and on application tables".into()),
        SqlStatement::CreateTable(ct) => {
            if let Some(c) = ct.constraints.first() {
                return Err(format!("CREATE TABLE: {c}: not enforced yet, so not accepted. WITH (primary_key = 'col') refuses rows equal on the time column and col"));
            }
            for c in &ct.columns {
                for o in &c.options {
                    // temporary tables are DataFusion's, which fills defaults in
                    if !matches!(o.option, ColumnOption::Null | ColumnOption::NotNull | ColumnOption::Comment(_)) && !(ct.temporary && matches!(o.option, ColumnOption::Default(_))) {
                        return Err(format!("CREATE TABLE: column {}: {}: not enforced yet, so not accepted", c.name, o.option));
                    }
                }
            }
            Ok(())
        }
        _ => Ok(()),
    }
}

fn statement_role(s: &SqlStatement) -> Result<(Role, Kind), String> {
    if let SqlStatement::Query(_) = s {
        refuse_unkept(s)?;
    }
    Ok(match s {
        SqlStatement::Query(_) => (Role::Reader, Kind::Query),
        SqlStatement::ShowTables { .. } | SqlStatement::ShowColumns { .. } => (Role::Reader, Kind::Query),
        SqlStatement::Insert(_) => (Role::Writer, Kind::Insert),
        SqlStatement::Delete(_) | SqlStatement::Update { .. } | SqlStatement::Lock(_) => (Role::Writer, Kind::Other),
        SqlStatement::Explain { statement, .. } => (statement_role(statement)?.0, Kind::Query),
        // (each statement in it is tested on its own)
        SqlStatement::Call(_) => (Role::Reader, Kind::Other),
        SqlStatement::Copy { .. } => return Err("COPY is disabled in SpeedyDB".into()),
        _ => (Role::Admin, Kind::Other),
    })
}

fn df_statement_role(s: &DFStatement) -> Result<(Role, Kind), String> {
    match s {
        DFStatement::Statement(inner) => statement_role(inner),
        DFStatement::Explain(e) => Ok((df_statement_role(&e.statement)?.0, Kind::Query)),
        DFStatement::CreateExternalTable(_) => {
            Err("CREATE EXTERNAL TABLE is disabled in SpeedyDB (no file access through SQL)".into())
        }
        DFStatement::CopyTo(_) => Err("COPY is disabled in SpeedyDB".into()),
        #[allow(unreachable_patterns)]
        _ => Err("unsupported statement".into()),
    }
}

/// Role needed to run `sql`. Errors for invalid, multiple or disabled statements.
#[allow(dead_code)] // used by tests; servers go through SqlEngine::execute
pub fn required_role(sql: &str) -> Result<Role, String> {
    classify(sql).map(|(r, _)| r)
}

/// An expression over one table's columns, without table qualifiers (to evaluate it over the
/// table's files). Subqueries are refused.
fn plain_expr(e: datafusion::prelude::Expr) -> Result<datafusion::prelude::Expr, String> {
    use datafusion::common::tree_node::{Transformed, TreeNode};
    use datafusion::prelude::Expr;
    let mut sub = false;
    let e = e
        .transform(|e| {
            Ok(match e {
                Expr::Column(c) => Transformed::yes(Expr::Column(datafusion::common::Column::new_unqualified(c.name))),
                Expr::ScalarSubquery(_) | Expr::InSubquery(_) | Expr::Exists(_) => {
                    sub = true;
                    Transformed::no(e)
                }
                e => Transformed::no(e),
            })
        })
        .map_err(|e| e.to_string())?
        .data;
    if sub {
        return Err("subqueries are not supported in DELETE or UPDATE on a durable table".into());
    }
    Ok(e)
}

/// What the audit log says about an answer.
trait Told {
    fn rows(&self) -> Option<u64>;
}

impl Told for SqlOutput {
    fn rows(&self) -> Option<u64> {
        self.tag.split_whitespace().last().and_then(|w| w.parse().ok())
    }
}

/// (rows still to be read, or columns only: not counted)
impl<T> Told for Option<T> {
    fn rows(&self) -> Option<u64> {
        None
    }
}

/// A connection's transaction (`SqlEngine::execute_in`).
#[derive(Default)]
pub struct Session {
    /// Inside BEGIN .. COMMIT: the rows to commit, per table.
    txn: Option<Vec<(Arc<crate::gtable::GTable>, RecordBatch)>>,
    /// The same transaction's changes to application tables.
    rows: Option<crate::rows::Txn>,
    /// Savepoints: name, INSERTs into column tables so far, changes to application tables so far.
    saves: Vec<(String, usize, Option<crate::rows::Mark>)>,
    /// BEGIN READ ONLY.
    read_only: bool,
    /// Transactions read one moment unless they say otherwise (SET SESSION CHARACTERISTICS ..).
    pub repeatable: bool,
    pub serializable: bool,
    /// A statement in the transaction failed: COMMIT rolls back.
    failed: bool,
    pub id: pgforms::SessionId,
    /// Authenticated user name (set for SCRAM-SHA-256 users; enforces per-table ACLs).
    pub user: Option<String>,
    /// Client address for audit logging.
    pub addr: String,
    /// What functions said (RAISE NOTICE): level and text.
    pub notes: Vec<(String, String)>,
    /// The SQLSTATE of the last error, if a function gave it.
    pub code: Option<String>,
    /// The statement that comes next, as it was prepared, and its values. If it cannot run so, its
    /// error is `prepared::NEEDS_TEXT`, and nothing has happened.
    pub given: Option<prepared::Given>,
    /// Session `statement_timeout` override (None: server default `SPEEDYDB_QUERY_TIMEOUT_MS`; Some(ZERO): disabled).
    pub stmt_timeout: Option<std::time::Duration>,
    /// Session `lock_timeout` (None: wait until granted or deadlock).
    pub lock_timeout: Option<std::time::Duration>,
    /// `(statement_timeout, lock_timeout)` as they were before this transaction's first
    /// `SET LOCAL` of either: put back when it ends.
    pub local_timeouts: Option<(Option<std::time::Duration>, Option<std::time::Duration>)>,
}

impl Session {
    /// Before `SET LOCAL statement_timeout / lock_timeout`: keeps the values to put back at the
    /// transaction's end. Outside a transaction `SET LOCAL` does nothing (false), as in PostgreSQL.
    pub fn before_local_timeout(&mut self) -> bool {
        if self.txn.is_none() {
            return false;
        }
        if self.local_timeouts.is_none() {
            self.local_timeouts = Some((self.stmt_timeout, self.lock_timeout));
        }
        true
    }

    /// The transaction ended: `SET LOCAL` timeouts end with it.
    fn end_local_timeouts(&mut self) {
        if let Some((s, l)) = self.local_timeouts.take() {
            (self.stmt_timeout, self.lock_timeout) = (s, l);
        }
    }

    /// `RESET statement_timeout`, `RESET lock_timeout`, `RESET ALL`, `DISCARD ALL` (`None`: both).
    pub fn reset_timeouts(&mut self, which: Option<&str>) {
        if matches!(which, None | Some("statement_timeout")) {
            self.stmt_timeout = None;
        }
        if matches!(which, None | Some("lock_timeout")) {
            self.lock_timeout = None;
        }
        if which.is_none() {
            self.local_timeouts = None;
        }
    }
    /// `SET CONSTRAINTS`; outside a transaction it says nothing about anything, as in PostgreSQL.
    pub fn set_constraints(&mut self, names: &[String], deferred: bool) -> Result<(), SqlError> {
        match &mut self.rows {
            Some(x) if !self.failed => x.set_constraints(names, deferred).map_err(|e| SqlError::Failed(e.to_string())),
            _ => Ok(()),
        }
    }

    /// `SET TRANSACTION ISOLATION LEVEL ..`, for the open transaction or (`later`) those to come.
    pub fn set_isolation(&mut self, level: &str, later: bool) -> Result<(), String> {
        let l = level.trim().to_ascii_uppercase();
        let repeatable = match () {
            _ if l.starts_with("SERIALIZABLE") => {
                if later {
                    (self.repeatable, self.serializable) = (true, true);
                } else if let Some(x) = &mut self.rows {
                    x.set_serializable()?;
                }
                return Ok(());
            }
            _ if l.starts_with("REPEATABLE READ") => true,
            _ if l.starts_with("READ ") || l == "DEFAULT" => false,
            _ => return Err(format!("unknown isolation level {level}")),
        };
        if later {
            (self.repeatable, self.serializable) = (repeatable, false);
        } else if let Some(x) = &mut self.rows {
            x.set_repeatable(repeatable)?;
        }
        Ok(())
    }

    pub fn in_transaction(&self) -> bool {
        self.txn.is_some()
    }

    /// Whether a statement of the open transaction failed: only ROLLBACK runs now.
    pub fn failed(&self) -> bool {
        self.txn.is_some() && self.failed
    }

    /// The client's statement failed before it reached the engine.
    pub fn fail(&mut self) {
        self.failed = self.txn.is_some();
    }
}

const STANDBY: &str = "cannot execute this statement in a read-only transaction (standby)";

/// Never shown: `run` starts such a query again.
const MOVED: &str = "tables moved on while the query was planned";

fn is_write_sql(sql: &str) -> bool {
    let w = sql.split_whitespace().next().unwrap_or("").to_ascii_uppercase();
    matches!(w.as_str(), "INSERT" | "UPDATE" | "DELETE" | "MERGE" | "CREATE" | "ALTER" | "DROP" | "TRUNCATE" | "GRANT" | "REVOKE" | "COMMENT")
}

fn audit_kind_of(sql: &str) -> &'static str {
    let first = sql.split_whitespace().next().unwrap_or("").to_ascii_uppercase();
    if matches!(first.as_str(), "GRANT" | "REVOKE") {
        return "auth";
    }
    // (of several statements the one that changes most; one behind a comment or a WITH counts too)
    let mut kind = match first.as_str() {
        "CREATE" | "ALTER" | "DROP" | "TRUNCATE" | "COMMENT" => 2,
        "INSERT" | "UPDATE" | "DELETE" | "MERGE" | "CALL" | "DO" => 1,
        _ => 0,
    };
    for s in pgforms::parsed(sql).into_iter().flatten().filter(|s| !is_txn_control(s)) {
        kind = kind.max(match df_statement_role(&s) {
            _ if matches!(&s, DFStatement::Statement(s) if matches!(s.as_ref(), SqlStatement::Call(_))) => 1,
            Ok((Role::Reader, _)) | Err(_) => 0,
            Ok((Role::Writer, _)) => 1,
            Ok((Role::Admin, _)) => if matches!(&s, DFStatement::Statement(s) if matches!(s.as_ref(), SqlStatement::Set(_))) { 0 } else { 2 },
        });
    }
    ["read", "write", "ddl"][kind]
}

fn is_txn_control(s: &DFStatement) -> bool {
    matches!(s, DFStatement::Statement(st) if matches!(st.as_ref(), SqlStatement::StartTransaction { .. } | SqlStatement::Commit { .. } | SqlStatement::Rollback { .. } | SqlStatement::Savepoint { .. } | SqlStatement::ReleaseSavepoint { .. }))
}

fn classify(sql: &str) -> Result<(Role, Kind), String> {
    let stmts = pgforms::parsed(sql).map_err(|e| e.to_string())?;
    if stmts.len() != 1 {
        return Err("exactly one SQL statement per request".into());
    }
    df_statement_role(&stmts[0])
}

/// Default heavy-query concurrency: half the cores (at least 1).
fn heavy_limit() -> usize {
    std::env::var("SPEEDYDB_MAX_HEAVY_QUERIES")
        .ok()
        .and_then(|v| v.parse::<usize>().ok())
        .filter(|&n| n > 0)
        .unwrap_or_else(|| std::thread::available_parallelism().map_or(2, |n| (n.get() / 2).max(1)))
}

thread_local! {
    /// What cancels the query this thread waits for (a Postgres client's cancel request).
    pub static CANCEL: std::cell::RefCell<Option<Arc<tokio::sync::Notify>>> = const { std::cell::RefCell::new(None) };
    /// Optional per-session `statement_timeout` override for the current statement.
    pub static STMT_TIMEOUT: std::cell::RefCell<Option<std::time::Duration>> = const { std::cell::RefCell::new(None) };
}

pub const CANCELLED: &str = "canceling statement due to user request";

/// `f`, unless this thread's query is cancelled first. (Call it on the thread that waits.)
async fn or_cancelled<T>(f: impl std::future::Future<Output = Result<T, String>>) -> Result<T, String> {
    let Some(c) = CANCEL.with(|c| c.borrow().clone()) else { return f.await };
    match futures::future::select(Box::pin(f), Box::pin(c.notified())).await {
        futures::future::Either::Left((r, _)) => r,
        futures::future::Either::Right(_) => Err(CANCELLED.into()),
    }
}

/// A query's rows as they come, for a client that asks for some at a time.
pub struct Rows {
    pub schema: SchemaRef,
    stream: datafusion::execution::SendableRecordBatchStream,
}

impl SqlEngine {
    /// The columns `sql` will have, without running it (None: it gives no rows).
    /// The engine as many threads use it.
    pub fn share(self) -> Arc<SqlEngine> {
        let e = Arc::new(self);
        let _ = e.me.set(Arc::downgrade(&e));
        e
    }

    /// The statement `sql` is, if it calls functions of the database.
    fn coded(&self, session: &Session, sql: &str) -> Option<(SqlStatement, Arc<crate::plpg::Code>)> {
        let code = match &session.rows {
            Some(x) => x.code(),
            None => self.rows.get()?.code(),
        };
        if code.funcs.is_empty() && !sql.to_ascii_uppercase().contains("CALL") {
            return None;
        }
        let mut st = pgforms::parsed_plain(sql).ok()?;
        (st.len() == 1 && functions::calls_functions(&st[0], &code)).then(|| (st.remove(0), code))
    }

    pub fn describe(&self, session: &Session, sql: &str, role: Role) -> Result<Option<SchemaRef>, SqlError> {
        if let Err(e) = self.may_run(session, sql) {
            return self.audited(session.user.as_deref().unwrap_or(role.name()), &session.addr, sql, std::time::Instant::now(), Err(e));
        }
        if let Ok([st]) = pgforms::parsed_plain(sql).as_deref()
            && !direct::calls_own(self, st, session.rows.as_ref())
        {
            let view = session.rows.as_ref().map(|x| x.view());
            let s = match view {
                Some(v) => apptables::VIEW.sync_scope(v, || self.direct_schema(st, false)),
                None => self.direct_schema(st, false),
            };
            if s.is_some() {
                return Ok(s);
            }
        }
        let own = crate::plpg::plain(sql).or_else(|| pgforms::rewrite(sql));
        let mut bound = None;
        if let Some((st, code)) = self.coded(session, own.as_deref().unwrap_or(sql)) {
            if matches!(st, SqlStatement::Call(_)) {
                return Ok(None);
            }
            bound = Some(self.bound_calls(&st, &code)?);
        }
        let sql = bound.as_ref().map_or(sql, |b| b.0.as_str());
        match &session.rows {
            Some(x) => apptables::VIEW.sync_scope(x.view(), || self.describe_as_seen(sql, role)),
            None => self.describe_as_seen(sql, role),
        }
    }

    fn describe_as_seen(&self, sql: &str, role: Role) -> Result<Option<SchemaRef>, SqlError> {
        let own = pgforms::rewrite(sql);
        let sql = own.as_deref().unwrap_or(sql);
        if let Ok([st]) = pgforms::parsed_plain(sql).as_deref()
            && let Some(q) = self.returned_by(st)
        {
            let q = q.map_err(SqlError::Failed)?;
            if let Ok([st]) = pgforms::parsed_plain(&q).as_deref()
                && let Some(s) = self.direct_schema(st, true)
            {
                return Ok(Some(s));
            }
            let df = self.rt.block_on(self.ctx.sql(&q)).map_err(|e| SqlError::Failed(e.to_string()))?;
            return Ok(Some(Arc::new(df.schema().as_arrow().clone())));
        }
        // (FOR UPDATE: the columns are the same without it)
        let unlocked = match pgforms::parsed_plain(sql).ok().and_then(|mut v| (v.len() == 1).then(|| v.remove(0))) {
            Some(SqlStatement::Query(mut q)) if !q.locks.is_empty() => {
                q.locks.clear();
                Some(q.to_string())
            }
            _ => None,
        };
        let sql = unlocked.as_deref().unwrap_or(sql);
        // (the time-series forms DataFusion cannot parse are run to see)
        let latest = latest_on::rewrite(sql, |t| self.time_column_of(t).map(|x| x.0)).map_err(SqlError::Failed)?;
        let sql = latest.as_deref().unwrap_or(sql);
        let chf = ch_funcs::rewrite(sql);
        let sql = chf.as_deref().unwrap_or(sql);
        let fin = ch_funcs::strip_final(sql, |t| self.is_replacing_table(t)).map_err(SqlError::Failed)?;
        let sql = fin.as_deref().unwrap_or(sql);
        if sample_by::rewrite(sql, |t| self.time_column_of(t)).map_err(SqlError::Failed)?.is_some() {
            return Ok(Some(self.execute(sql, role)?.schema));
        }
        if classify(sql).map_err(SqlError::Failed)?.1 != Kind::Query {
            return Ok(None);
        }
        #[cfg(feature = "vortex")]
        let exact = decimals::exact_text(sql);
        #[cfg(feature = "vortex")]
        let sql = exact.as_deref().unwrap_or(sql);
        let df = self.rt.block_on(self.ctx.sql(sql)).map_err(|e| SqlError::Failed(e.to_string()))?;
        Ok(Some(Arc::new(df.schema().as_arrow().clone())))
    }

    /// Starts a plain query whose rows are fetched with `more`. None: not such a query.
    pub fn open_rows(&self, session: &mut Session, sql: &str, role: Role) -> Result<Option<Rows>, SqlError> {
        let t0 = std::time::Instant::now();
        match self.open_rows_of(session, sql, role) {
            // (it runs in another way, which writes it to the audit log)
            Ok(None) => Ok(None),
            out => self.audited(session.user.as_deref().unwrap_or(role.name()), &session.addr, sql, t0, out),
        }
    }

    fn open_rows_of(&self, session: &mut Session, sql: &str, role: Role) -> Result<Option<Rows>, SqlError> {
        self.may_run(session, sql)?;
        let own = pgforms::rewrite(sql);
        let sql = own.as_deref().unwrap_or(sql);
        if self.coded(session, sql).is_some() {
            return Ok(None);
        }
        let Ok((needed, Kind::Query)) = classify(sql) else { return Ok(None) };
        role.check(needed).map_err(SqlError::Forbidden)?;
        if pgforms::changes_sequence(sql) {
            return Ok(None);
        }
        // one moment for the whole answer: the transaction's, or now
        let view = match &mut session.rows {
            Some(x) => {
                x.refresh();
                Some(x.view())
            }
            None => self.rows.get().map(|s| s.view()),
        };
        #[cfg(feature = "vortex")]
        let exact = decimals::exact_text(sql);
        #[cfg(feature = "vortex")]
        let sql = exact.as_deref().unwrap_or(sql);
        let run = or_cancelled(async {
            let opts = SQLOptions::new().with_allow_ddl(false).with_allow_dml(false).with_allow_statements(false);
            let df = self.ctx.sql_with_options(sql, opts).await.map_err(|e| e.to_string())?;
            df.execute_stream().await.map_err(|e| e.to_string())
        });
        let stream = match view {
            Some(v) => self.rt.block_on(apptables::VIEW.scope(v, run)),
            None => self.rt.block_on(run),
        };
        let stream = stream.map_err(SqlError::Failed)?;
        Ok(Some(Rows { schema: stream.schema(), stream }))
    }

    /// The next rows (None: that was all).
    pub fn more(&self, r: &mut Rows) -> Result<Option<RecordBatch>, SqlError> {
        use futures::StreamExt;
        let next = async { r.stream.next().await.transpose().map_err(|e| e.to_string()) };
        self.rt.block_on(or_cancelled(next)).map_err(SqlError::Failed)
    }

    async fn run_limited(&self, sql: &str, kind: Kind, explain: bool) -> Result<SqlOutput, String> {
        // (a write is never stopped halfway)
        if kind == Kind::Query { or_cancelled(self.run_timed(sql, kind, explain)).await } else { self.run_timed(sql, kind, explain).await }
    }

    async fn run_timed(&self, sql: &str, kind: Kind, explain: bool) -> Result<SqlOutput, String> {
        let _reading = (kind == Kind::Query).then(crate::gtable::QueryGuard::new);
        // (a write is never stopped halfway: dropping it could leave part of it done, or finish it
        // after its client was told it failed)
        let eff = match STMT_TIMEOUT.with(|t| *t.borrow()) {
            _ if kind != Kind::Query => None,
            Some(d) if d.is_zero() => None,
            Some(d) => Some((d, true)),
            None => self.query_timeout.map(|d| (d, false)),
        };
        match eff {
            Some((d, is_stmt)) => match tokio::time::timeout(d, self.run(sql, kind, explain)).await {
                Ok(r) => r,
                Err(_) => {
                    self.timeouts.fetch_add(1, Ordering::Relaxed);
                    if is_stmt {
                        Err("canceling statement due to statement timeout".into())
                    } else {
                        Err(format!("query cancelled after {} ms (SPEEDYDB_QUERY_TIMEOUT_MS)", d.as_millis()))
                    }
                }
            },
            None => self.run(sql, kind, explain).await,
        }
    }

    /// A permit to run a heavy query (waits while `heavy_limit` others run).
    async fn heavy_permit(&self) -> Result<tokio::sync::SemaphorePermit<'_>, String> {
        if let Ok(p) = self.heavy.try_acquire() {
            return Ok(p);
        }
        self.heavy_waited.fetch_add(1, Ordering::Relaxed);
        self.heavy.acquire().await.map_err(|e| e.to_string())
    }

    /// `memory_limit_mb`: the most query operators may hold (None: the process memory budget,
    /// `gtable::budget`). Either way every byte is also taken from that budget, which folds,
    /// merges and the index block cache share, so queries and background work together stay
    /// under one cap.
    pub fn new(memory_limit_mb: Option<usize>) -> Result<Self, String> {
        let rt = tokio::runtime::Builder::new_multi_thread()
            .enable_all()
            .thread_name("speedydb-sql")
            .build()
            .map_err(|e| e.to_string())?;
        let limit = memory_limit_mb.map_or(crate::gtable::budget::budget().cap(), |mb| mb << 20);
        let rtb = RuntimeEnvBuilder::new().with_memory_pool(crate::gtable::budget::BudgetPool::for_queries(limit));
        let runtime = rtb.build_arc().map_err(|e| e.to_string())?;
        // DataFusion's own settings from `DATAFUSION_*` variables (e.g.
        // DATAFUSION_EXECUTION_BATCH_SIZE), for operators and experiments; defaults otherwise.
        let config = SessionConfig::from_env().map_err(|e| format!("DATAFUSION_* settings: {e}"))?.with_information_schema(true);
        // `speedydb tune` may have found fewer threads faster; an explicit variable wins
        let config = match crate::tune::settings().threads {
            Some(n) if std::env::var("DATAFUSION_EXECUTION_TARGET_PARTITIONS").is_err() => config.with_target_partitions(n),
            _ => config,
        };
        #[cfg(feature = "vortex")]
        let ctx = SessionContext::new_with_state(files::session_state(config, runtime));
        #[cfg(not(feature = "vortex"))]
        let ctx = SessionContext::new_with_config_rt(config, runtime);
        ctx.register_udtf("asof_join", Arc::new(crate::gtable::sql::AsofJoin::new(&ctx)));
        trading::register(&ctx);
        ch_funcs::register(&ctx);
        ctx.register_udtf("window_join", Arc::new(crate::gtable::window_join::WindowJoin::new(&ctx)));
        Ok(Self {
            ctx,
            rt,
            fast_path: true,
            plan_cache: Mutex::new(PlanCache::new(PLAN_CACHE_CAP)),
            generation: AtomicU64::new(0),
            cache_hits: AtomicU64::new(0),
            cache_misses: AtomicU64::new(0),
            intgroup: intgroup::Settings::default(),
            late_materialize: std::env::var("SPEEDYDB_LATE_MATERIALIZE").map_or(true, |v| v != "0"),
            late_materialized: AtomicU64::new(0),
            query_timeout: match std::env::var("SPEEDYDB_QUERY_TIMEOUT_MS").ok().and_then(|v| v.parse::<u64>().ok()) {
                Some(0) => None,
                Some(ms) => Some(std::time::Duration::from_millis(ms)),
                None => Some(std::time::Duration::from_secs(300)),
            },
            heavy: tokio::sync::Semaphore::new(heavy_limit()),
            heavy_limit: heavy_limit(),
            heavy_waited: AtomicU64::new(0),
            timeouts: AtomicU64::new(0),
            catalog: std::sync::OnceLock::new(),
            rows: std::sync::OnceLock::new(),
            me: Default::default(),
            repl: crate::repl::ReplState::new(1, false),
        })
    }

    /// Threads each query uses from now on (`speedydb tune`).
    pub fn set_threads(&self, n: usize) {
        self.ctx.state_ref().write().config_mut().options_mut().execution.target_partitions = n.max(1);
        self.clear_plan_cache();
    }

    /// Persists a `CREATE [OR REPLACE] VIEW` or removes a `DROP VIEW` from `<data_dir>/views.json`.
    fn persist_view_ddl(&self, sql: &str, is_create: bool) {
        let Some(dir) = self.data_dir() else { return };
        let path = dir.join("views.json");
        let name = extract_view_name(sql, is_create);
        let Some(name) = name else { return };
        let key = name.to_ascii_lowercase();
        let mut map: std::collections::BTreeMap<String, String> = std::fs::read_to_string(&path)
            .ok()
            .and_then(|s| serde_json::from_str(&s).ok())
            .unwrap_or_default();
        if is_create {
            map.insert(key, sql.trim().trim_end_matches(';').to_string());
        } else {
            map.remove(&key);
        }
        if let Ok(json) = serde_json::to_string_pretty(&map) {
            let tmp = dir.join(".views.json.tmp");
            if std::fs::write(&tmp, json).is_ok() {
                let _ = std::fs::rename(&tmp, &path);
            }
        }
    }

    /// Replays durable SQL views saved in `<data_dir>/views.json` on server startup.
    pub fn load_saved_views(&self) -> usize {
        let Some(dir) = self.data_dir() else { return 0 };
        let path = dir.join("views.json");
        let Ok(raw) = std::fs::read_to_string(&path) else { return 0 };
        let Ok(map) = serde_json::from_str::<std::collections::BTreeMap<String, String>>(&raw) else { return 0 };
        let mut loaded = 0usize;
        for (name, sql) in map {
            // Re-execute directly without re-persisting.
            let q = ch_funcs::rewrite(&sql).unwrap_or(sql);
            let opts = SQLOptions::new().with_allow_ddl(true).with_allow_dml(false).with_allow_statements(false);
            let ok = self.rt.block_on(async {
                match self.ctx.sql_with_options(&q, opts).await {
                    Ok(df) => df.collect().await.is_ok(),
                    Err(_) => false,
                }
            });
            if ok {
                loaded += 1;
            } else {
                eprintln!("warning: could not restore saved view {name}");
            }
        }
        loaded
    }

    /// Makes `CREATE TABLE` / `DROP TABLE` create and drop durable tables in `c`.
    pub fn set_catalog(&self, c: Arc<dyn DurableCatalog>) {
        let _ = self.catalog.set(c);
    }

    /// Drops durable table `name` through the catalog (materialized views' tables).
    pub fn drop_durable(&self, name: &str) -> Result<(), String> {
        let c = self.catalog.get().ok_or("no durable catalog")?;
        c.drop_table(self, name)
    }

    /// At startup, after the tables are open: attaches the materialized views again.
    pub fn renew_views(&self) -> Result<usize, String> {
        let Some(tables) = self.catalog.get().and_then(|c| c.tables()) else { return Ok(0) };
        let n = self.rt.block_on(crate::gtable::matview::renew_all(&self.ctx, self, &tables))?;
        self.clear_plan_cache();
        Ok(n)
    }

    /// Removes table `name` from SQL (the catalog deletes its files).
    pub fn deregister(&self, name: &str) -> Result<(), String> {
        self.ctx.deregister_table(name).map_err(|e| e.to_string())?;
        self.clear_plan_cache();
        Ok(())
    }

    /// `CREATE [TEMPORARY] TABLE` and `DROP TABLE` against the durable catalog; None: not such
    /// a statement (or a temporary table), DataFusion runs it.
    async fn durable_ddl(&self, c: &Arc<dyn DurableCatalog>, sql: &str) -> Result<Option<SqlOutput>, String> {
        use datafusion::sql::sqlparser::ast::{CreateTableOptions, ObjectType, SqlOption};
        let mut stmts = pgforms::parsed(sql).map_err(|e| e.to_string())?;
        let Some(DFStatement::Statement(st)) = stmts.pop_front() else { return Ok(None) };
        let ok = |tag: &str| SqlOutput { schema: Arc::new(datafusion::arrow::datatypes::Schema::empty()), batches: vec![], fast_path_aggregates: 0, tag: tag.to_string(), explain: None };
        // unquoted names fold to lower case, as DataFusion's
        let ident = |n: &datafusion::sql::sqlparser::ast::ObjectName| {
            let t = n.to_string();
            match t.strip_prefix('"').and_then(|x| x.strip_suffix('"')) {
                Some(q) => q.to_string(),
                None => t.to_lowercase(),
            }
        };
        // materialized views (gtable/matview.rs)
        if let Some((name, if_not_exists, select)) = crate::gtable::matview::parse_create(sql) {
            let tables = c.tables().ok_or("materialized views need durable tables")?;
            if self.ctx.table_exist(name.as_str()).unwrap_or(false) || c.has(&name) {
                return if if_not_exists { Ok(Some(ok("CREATE MATERIALIZED VIEW"))) } else { Err(format!("{name} exists")) };
            }
            crate::gtable::matview::create(&self.ctx, self, &tables, &name, &select, sql.trim(), true).await?;
            self.clear_plan_cache();
            return Ok(Some(ok("CREATE MATERIALIZED VIEW")));
        }
        if let Some((name, if_exists)) = crate::gtable::matview::parse_drop(sql) {
            let tables = c.tables().ok_or("materialized views need durable tables")?;
            if !crate::gtable::matview::drop(&self.ctx, self, &tables, &name)? && !if_exists {
                return Err(format!("no materialized view {name}"));
            }
            self.clear_plan_cache();
            return Ok(Some(ok("DROP MATERIALIZED VIEW")));
        }
        match *st {
            SqlStatement::CreateTable(mut ct) if ct.temporary => {
                // in memory for this server's life: DataFusion's own table (it rejects the keyword)
                ct.temporary = false;
                let plan = self.ctx.state().statement_to_plan(DFStatement::Statement(Box::new(SqlStatement::CreateTable(ct)))).await.map_err(|e| e.to_string())?;
                self.ctx.execute_logical_plan(plan).await.map_err(|e| e.to_string())?.collect().await.map_err(|e| e.to_string())?;
                self.clear_plan_cache();
                Ok(Some(ok("CREATE TABLE")))
            }
            SqlStatement::CreateTable(mut ct) => {
                let name = ident(&ct.name);
                if ct.or_replace {
                    return Err("CREATE OR REPLACE TABLE: drop the table first".into());
                }
                if c.has(&name) || self.ctx.table_exist(name.as_str()).unwrap_or(false) {
                    return if ct.if_not_exists { Ok(Some(ok("CREATE TABLE"))) } else { Err(format!("table {name} exists")) };
                }
                let options: Vec<(String, String)> = match std::mem::take(&mut ct.table_options) {
                    CreateTableOptions::None => vec![],
                    CreateTableOptions::With(v) => v
                        .into_iter()
                        .map(|o| match o {
                            SqlOption::KeyValue { key, value } => Ok((key.value.to_lowercase(), value.to_string().trim_matches('\'').to_string())),
                            o => Err(format!("table option {o}: expected key = 'value'")),
                        })
                        .collect::<Result<_, _>>()?,
                    o => return Err(format!("table options {o}: use WITH (time = 'col', value = 'a,b', group = 'g')")),
                };
                // DataFusion turns the column list (or the query) into a schema
                let plan = self.ctx.state().statement_to_plan(DFStatement::Statement(Box::new(SqlStatement::CreateTable(ct)))).await.map_err(|e| e.to_string())?;
                let datafusion::logical_expr::LogicalPlan::Ddl(datafusion::logical_expr::DdlStatement::CreateMemoryTable(cmt)) = plan else {
                    return Ok(None);
                };
                let schema: SchemaRef = Arc::new(cmt.input.schema().as_arrow().clone());
                let has_rows = !matches!(cmt.input.as_ref(), datafusion::logical_expr::LogicalPlan::EmptyRelation(e) if !e.produce_one_row);
                c.create(self, &name, schema, &options)?;
                if let (Some(u), Some(store)) = (functions::user_now(), self.rows.get()) {
                    store.apply_auth(vec![crate::rows::auth::AuthOp::SetOwner { table: name.clone(), owner: u }])?;
                }
                self.clear_plan_cache();
                if has_rows {
                    // CREATE TABLE .. AS SELECT: the rows in one commit
                    let df = DataFrame::new(self.ctx.state(), cmt.input.as_ref().clone());
                    if let Err(e) = df.write_table(&name, datafusion::dataframe::DataFrameWriteOptions::new()).await {
                        // all or nothing: no table without its rows
                        let _ = c.drop_table(self, &name);
                        return Err(e.to_string());
                    }
                }
                Ok(Some(ok("CREATE TABLE")))
            }
            SqlStatement::AlterTable(a) => {
                use datafusion::sql::sqlparser::ast::{AlterTableOperation, ColumnOption};
                let name = ident(&a.name);
                if !c.has(&name) {
                    return if a.if_exists { Ok(Some(ok("ALTER TABLE"))) } else { Err(format!("no durable table {name}")) };
                }
                if let ([AlterTableOperation::OwnerTo { new_owner }], Some(store)) = (a.operations.as_slice(), self.rows.get()) {
                    let owner = auth_sql::new_owner(&store.acl(), new_owner)?;
                    store.apply_auth(vec![crate::rows::auth::AuthOp::SetOwner { table: name, owner }])?;
                    return Ok(Some(ok("ALTER TABLE")));
                }
                // the column definitions as DataFusion's CREATE TABLE reads them
                let mut defs = Vec::new();
                for op in a.operations {
                    let AlterTableOperation::AddColumn { if_not_exists, column_def, column_position: None, .. } = op else {
                        return Err(format!("ALTER TABLE .. {op}: only ADD COLUMN is supported"));
                    };
                    if let Some(o) = column_def.options.iter().find(|o| !matches!(o.option, ColumnOption::Null)) {
                        return Err(format!("ADD COLUMN {}: {} is not supported; rows there are get NULL", column_def.name, o.option));
                    }
                    defs.push((if_not_exists, column_def));
                }
                let list = defs.iter().map(|d| d.1.to_string()).collect::<Vec<_>>().join(", ");
                let mut made = pgforms::parsed(&format!("CREATE TABLE added ({list})")).map_err(|e| e.to_string())?;
                let plan = self.ctx.state().statement_to_plan(made.pop_front().ok_or("no statement")?).await.map_err(|e| e.to_string())?;
                let datafusion::logical_expr::LogicalPlan::Ddl(datafusion::logical_expr::DdlStatement::CreateMemoryTable(cmt)) = plan else {
                    return Err("ALTER TABLE: column definitions expected".into());
                };
                let has = self.ctx.table_provider(name.as_str()).await.map_err(|e| e.to_string())?.schema();
                let fields: Vec<_> = cmt
                    .input
                    .schema()
                    .fields()
                    .iter()
                    .zip(&defs)
                    .filter(|(f, d)| !(d.0 && has.index_of(f.name()).is_ok()))
                    .map(|(f, _)| f.as_ref().clone().with_nullable(true))
                    .collect();
                drop(has);
                if !fields.is_empty() {
                    c.add_columns(self, &name, &fields)?;
                    self.clear_plan_cache();
                }
                Ok(Some(ok("ALTER TABLE")))
            }
            SqlStatement::Drop { object_type: ObjectType::Table, if_exists, names, temporary: false, .. } if names.len() == 1 => {
                let name = ident(&names[0]);
                if !c.has(&name) {
                    if if_exists && !self.ctx.table_exist(name.as_str()).unwrap_or(false) {
                        return Ok(Some(ok("DROP TABLE")));
                    }
                    return Ok(None); // an in-memory table: DataFusion drops it
                }
                c.drop_table(self, &name)?;
                // (a later table of this name starts without rights)
                if let Some(store) = self.rows.get().filter(|s| s.acl().knows(&name)) {
                    store.apply_auth(vec![crate::rows::auth::AuthOp::DropTableAcl(name)])?;
                }
                Ok(Some(ok("DROP TABLE")))
            }
            _ => Ok(None),
        }
    }

    /// DELETE and UPDATE on a general (durable) table: `DELETE FROM t [WHERE ..]` and
    /// `UPDATE t SET c = e, .. [WHERE ..]`, each atomic and durable (`GTable::delete_where`,
    /// `update_where`). `DELETE .. WHERE <time> < x` (or `<=`) drops old rows by whole parts
    /// (`GTable::drop_before`). None: not a statement on a general table.
    async fn gtable_dml(&self, sql: &str) -> Result<Option<SqlOutput>, String> {
        use datafusion::sql::sqlparser::ast::{AssignmentTarget, BinaryOperator, Expr as AExpr, FromTable, TableFactor};
        let Ok(mut stmts) = pgforms::parsed(sql) else { return Ok(None) };
        let Some(DFStatement::Statement(st)) = stmts.pop_front() else { return Ok(None) };
        let unquote = |t: String| match t.strip_prefix('"').and_then(|x| x.strip_suffix('"')) {
            Some(q) => q.to_string(),
            None => t.to_lowercase(),
        };
        let (twj, selection, update) = match *st {
            SqlStatement::Delete(d) => {
                let (FromTable::WithFromKeyword(from) | FromTable::WithoutKeyword(from)) = &d.from;
                let [twj] = from.as_slice() else { return Ok(None) };
                if !d.tables.is_empty() || d.using.is_some() || d.returning.is_some() || d.limit.is_some() || !d.order_by.is_empty() || !twj.joins.is_empty() {
                    if self.gtable_named(&twj.relation).await.is_some() {
                        return Err("DELETE: only DELETE FROM t [WHERE ..] is supported (no USING, RETURNING, ORDER BY or LIMIT)".into());
                    }
                    return Ok(None);
                }
                (twj.clone(), d.selection.clone(), None)
            }
            SqlStatement::Update(u) => {
                if u.from.is_some() || u.returning.is_some() || u.limit.is_some() || !u.order_by.is_empty() || !u.table.joins.is_empty() || u.or.is_some() || u.output.is_some() {
                    if self.gtable_named(&u.table.relation).await.is_some() {
                        return Err("UPDATE: only UPDATE t SET c = e, .. [WHERE ..] is supported (no FROM, RETURNING or LIMIT)".into());
                    }
                    return Ok(None);
                }
                (u.table.clone(), u.selection.clone(), Some(u.assignments.clone()))
            }
            _ => return Ok(None),
        };
        let TableFactor::Table { name, .. } = &twj.relation else { return Ok(None) };
        let tname = unquote(name.to_string());
        let Some(t) = self.gtable_named(&twj.relation).await else { return Ok(None) };
        let tcol = t.schema.field(t.time_col).name().clone();
        let quoted = format!("\"{}\"", tname.replace('"', "\"\""));
        let done = |tag: String| Ok(Some(SqlOutput { schema: Arc::new(datafusion::arrow::datatypes::Schema::empty()), batches: vec![], fast_path_aggregates: 0, tag, explain: None }));

        // DELETE .. WHERE time < x: whole parts
        if update.is_none() {
            if let Some(AExpr::BinaryOp { left, op, right }) = &selection {
                let is_time = |i: &datafusion::sql::sqlparser::ast::Ident| if i.quote_style.is_some() { i.value == tcol } else { i.value.eq_ignore_ascii_case(&tcol) };
                let names_time = match left.as_ref() {
                    AExpr::Identifier(i) => is_time(i),
                    AExpr::CompoundIdentifier(v) => v.last().is_some_and(is_time),
                    _ => false,
                };
                let inclusive = match op {
                    BinaryOperator::Lt => Some(false),
                    BinaryOperator::LtEq => Some(true),
                    _ => None,
                };
                if let (true, Some(inclusive)) = (names_time, inclusive) {
                    let ty = t.schema.field(t.time_col).data_type().clone();
                    let batches = self.ctx.sql(&format!("SELECT {right}")).await.map_err(|e| e.to_string())?.collect().await.map_err(|e| e.to_string())?;
                    if let Some(v) = batches.first().filter(|b| b.num_rows() == 1).map(|b| b.column(0).clone()) {
                        let v = datafusion::arrow::compute::cast(&v, &ty).map_err(|e| format!("DELETE: {right} as {ty}: {e}"))?;
                        if v.null_count() > 0 {
                            return Err(format!("DELETE: {right} is not a {ty}"));
                        }
                        let cut = crate::gtable::time_values(&v)?[0];
                        let cut = if inclusive { cut.saturating_add(1) } else { cut };
                        let n = tokio::task::spawn_blocking(move || t.drop_before(cut)).await.map_err(|e| e.to_string())??;
                        return done(format!("DELETE {n}"));
                    }
                }
            }
        }

        // the predicate (and SET expressions) as DataFusion expressions over the table's columns
        let pred = match &selection {
            None => datafusion::prelude::lit(true),
            Some(sel) => {
                let df = self.ctx.sql(&format!("SELECT * FROM {quoted} WHERE {sel}")).await.map_err(|e| e.to_string())?;
                let mut found = None;
                let mut p = df.logical_plan();
                loop {
                    match p {
                        datafusion::logical_expr::LogicalPlan::Filter(f) => {
                            found = Some(f.predicate.clone());
                            break;
                        }
                        other => match other.inputs().first() {
                            Some(i) => p = i,
                            None => break,
                        },
                    }
                }
                plain_expr(found.ok_or("WHERE: no predicate")?)?
            }
        };
        let Some(assignments) = update else {
            let n = tokio::task::spawn_blocking(move || t.delete_where(pred)).await.map_err(|e| e.to_string())??;
            return done(format!("DELETE {n}"));
        };
        let mut cols = Vec::new();
        let mut exprs = Vec::new();
        for a in &assignments {
            let AssignmentTarget::ColumnName(c) = &a.target else { return Err("UPDATE: SET (a, b) = .. is not supported".into()) };
            let c = unquote(c.0.last().map(|x| x.to_string()).unwrap_or_default());
            let i = t.schema.index_of(&c).map_err(|_| format!("UPDATE: no column {c:?} in {tname}"))?;
            if i == t.time_col {
                return Err(format!("UPDATE: the time column {c:?} cannot be set (delete and insert the rows instead)"));
            }
            if t.spec.dedup.as_ref().is_some_and(|d| d.iter().any(|k| *k == c)) {
                return Err(format!("UPDATE: {c:?} is a dedup key and cannot be set"));
            }
            if cols.contains(&i) {
                return Err(format!("UPDATE: {c:?} is set twice"));
            }
            cols.push(i);
            exprs.push(a.value.to_string());
        }
        let df = self.ctx.sql(&format!("SELECT {} FROM {quoted}", exprs.join(", "))).await.map_err(|e| e.to_string())?;
        let mut p = df.logical_plan();
        let proj = loop {
            match p {
                datafusion::logical_expr::LogicalPlan::Projection(pr) => break pr.expr.clone(),
                other => match other.inputs().first() {
                    Some(i) => p = i,
                    None => return Err("UPDATE: SET expressions not understood".into()),
                },
            }
        };
        if proj.len() != cols.len() {
            return Err("UPDATE: SET expressions not understood".into());
        }
        let set = cols.into_iter().zip(proj).map(|(c, e)| Ok((c, plain_expr(e.unalias())?))).collect::<Result<Vec<_>, String>>()?;
        let n = tokio::task::spawn_blocking(move || t.update_where(pred, set)).await.map_err(|e| e.to_string())??;
        done(format!("UPDATE {n}"))
    }

    /// The general table a FROM item names, if it is one.
    async fn gtable_named(&self, rel: &datafusion::sql::sqlparser::ast::TableFactor) -> Option<Arc<crate::gtable::GTable>> {
        let datafusion::sql::sqlparser::ast::TableFactor::Table { name, .. } = rel else { return None };
        let t = name.to_string();
        let t = match t.strip_prefix('"').and_then(|x| x.strip_suffix('"')) {
            Some(q) => q.to_string(),
            None => t.to_lowercase(),
        };
        let p = self.ctx.table_provider(t.as_str()).await.ok()?;
        p.downcast_ref::<crate::gtable::sql::GTableProvider>().map(|g| g.table.clone())
    }

    pub fn rows_store(&self) -> Option<&Arc<crate::rows::Store>> {
        self.rows.get()
    }

    pub fn data_dir(&self) -> Option<std::path::PathBuf> {
        self.rows.get().and_then(|s| s.dir().parent().map(|p| p.to_path_buf()))
    }

    pub fn clear_plan_cache(&self) {
        let mut cache = self.plan_cache.lock().unwrap();
        self.generation.fetch_add(1, Ordering::SeqCst);
        cache.clear();
    }

    /// Registers any table provider (general tables) under `name`.
    pub fn register_provider(&self, name: &str, p: Arc<dyn datafusion::catalog::TableProvider>) -> Result<(), String> {
        let _ = self.ctx.deregister_table(name);
        self.ctx.register_table(name, p).map_err(|e| e.to_string())?;
        self.clear_plan_cache();
        Ok(())
    }

    /// Register a general-schema table: a `.vortex` file or directory of parts, or Parquet/CSV.
    /// Operator-only (CLI flags); SQL itself still cannot name a file.
    #[cfg(feature = "vortex")]
    pub fn register_files(&self, name: &str, path: &std::path::Path) -> Result<files::FileKind, String> {
        self.clear_plan_cache();
        self.rt.block_on(files::register(&self.ctx, name, path))
    }

    /// Runs statements as `role` on a connection (`session`): one statement, or several
    /// separated by `;` (run in order; the first error stops them). `BEGIN` (or `START
    /// TRANSACTION`) starts a transaction: INSERTs into durable tables are held until `COMMIT`,
    /// which commits all of them at once, across tables (`gtable::txn`); `ROLLBACK` drops them,
    /// as does `COMMIT` after an error in the transaction. Queries inside a transaction see
    /// committed data (read committed: not yet the transaction's own rows); DELETE, UPDATE and
    /// DDL run on their own, outside transactions. Returns the last statement's output.
    pub fn execute_in(&self, session: &mut Session, sql: &str, role: Role) -> Result<SqlOutput, SqlError> {
        let t0 = std::time::Instant::now();
        let trimmed = sql.trim();
        // (tables changed by the main server: plans made before are of no use)
        if self.repl.changed.swap(false, Ordering::SeqCst) {
            self.clear_plan_cache();
        }
        if session.txn.is_some() && auth_sql::is_dcl(trimmed) {
            return Err(SqlError::Failed("users and rights are changed on their own, not inside a transaction (a ROLLBACK would not take it back)".into()));
        }
        if self.repl.is_standby() && is_write_sql(trimmed) {
            return Err(SqlError::Failed(STANDBY.into()));
        }
        if let Some(store) = self.rows.get()
            && auth_sql::is_dcl(trimmed)
        {
            let is_admin = role == Role::Admin || session.user.as_deref().is_some_and(|u| store.acl().is_superuser(u));
            if let Some(res) = auth_sql::try_execute(store, trimmed, is_admin, session.user.as_deref(), &|| self.all_tables()) {
                let level = crate::audit::AuditLevel::from_env();
                let u = session.user.as_deref().unwrap_or(role.name());
                if let Err(SqlError::Forbidden(ref m)) = res {
                    crate::audit::always_log(self.data_dir().as_deref(), u, &session.addr, "denied", &[], m);
                } else if level.records("auth")
                    && let Some(dd) = self.data_dir()
                {
                    let result = if res.is_ok() { "ok" } else { "error" };
                    crate::audit::write_event(
                        &dd,
                        &crate::audit::AuditEvent { user: u, addr: &session.addr, kind: "auth", tables: &[], rows: None, result, ms: t0.elapsed().as_secs_f64() * 1e3 },
                    )
                    .map_err(SqlError::Failed)?;
                }
                return res;
            }
        }
        let plain = crate::plpg::plain(sql);
        let sql = plain.as_deref().unwrap_or(sql);
        let apart = pgforms::spaced(sql);
        let sql = apart.as_deref().unwrap_or(sql);
        let arr_upd = pgforms::rewrite_update_array_elem(sql);
        let sql = arr_upd.as_deref().unwrap_or(sql);
        let from_un = pgforms::rewrite_from_unnest(sql);
        let sql = from_un.as_deref().unwrap_or(sql);
        let ordered = pgforms::in_order(sql);
        let who = functions::Who::new(session.user.clone(), role, session.id.0);
        let notes = who.notes.clone();
        session.code = None;
        let given = session.given.take();
        if let Some(ref mut tx) = session.rows {
            tx.lock_timeout = session.lock_timeout;
        }
        let prev_to = STMT_TIMEOUT.with(|t| t.replace(session.stmt_timeout));
        let mut out = functions::WHO.sync_scope(who, || pgforms::SESSION.sync_scope(session.id.0, || {
            if let Some(g) = given {
                return match self.run_given(session, &g, role) {
                    Some(r) => self.after_one(session, r),
                    None => Err(SqlError::Failed(prepared::NEEDS_TEXT.into())),
                };
            }
            self.execute_for(session, ordered.as_deref().unwrap_or(sql), role)
        }));
        STMT_TIMEOUT.with(|t| { let _ = t.replace(prev_to); });
        session.notes.append(&mut notes.lock().unwrap());
        // (nothing has run: the caller comes again with the whole text)
        if matches!(&out, Err(SqlError::Failed(m)) if m == prepared::NEEDS_TEXT) {
            return out;
        }
        if let Err(SqlError::Failed(m)) = &out
            && let Some((code, text)) = functions::told(m)
        {
            session.code = Some(code.clone());
            out = Err(if code == "42501" { SqlError::Forbidden(text) } else { SqlError::Failed(text) });
        }
        self.audited(session.user.as_deref().unwrap_or(role.name()), &session.addr, sql, t0, out)
    }

    /// Writes a statement to the audit log, if it is kept; what was refused always. A statement
    /// that cannot be written there fails.
    fn audited<T: Told>(&self, user: &str, addr: &str, sql: &str, t0: std::time::Instant, out: Result<T, SqlError>) -> Result<T, SqlError> {
        if let Err(SqlError::Forbidden(m)) = &out {
            crate::audit::always_log(self.data_dir().as_deref(), user, addr, "denied", &[], m);
            return out;
        }
        let level = crate::audit::AuditLevel::from_env();
        if level == crate::audit::AuditLevel::Off {
            return out;
        }
        let kind = audit_kind_of(sql);
        if !level.records(kind) {
            return out;
        }
        let Some(dir) = self.data_dir() else { return out };
        let of = |s: DFStatement| match s {
            DFStatement::Statement(inner) => auth_sql::referenced_tables(&inner),
            _ => vec![],
        };
        let tables: Vec<String> = pgforms::parsed(sql).ok().into_iter().flatten().flat_map(of).map(|(t, _)| t).collect();
        let rows = out.as_ref().ok().and_then(|o| o.rows());
        let result = if out.is_ok() { "ok" } else { "error" };
        crate::audit::write_event(&dir, &crate::audit::AuditEvent { user, addr, kind, tables: &tables, rows, result, ms: t0.elapsed().as_secs_f64() * 1e3 }).map_err(SqlError::Failed)?;
        out
    }

    /// One statement from somewhere that is no connection (`from`: what the audit log calls it).
    pub fn execute_from(&self, from: &str, sql: &str, role: Role) -> Result<SqlOutput, SqlError> {
        let t0 = std::time::Instant::now();
        let out = self.execute(sql, role);
        self.audited(role.name(), from, sql, t0, out)
    }

    /// Whether the session's user may run these statements. Every way a statement can come in goes
    /// through here: run, described, or read in pieces.
    fn may(&self, session: &Session, stmts: &std::collections::VecDeque<DFStatement>) -> Result<(), SqlError> {
        let (Some(store), Some(user)) = (self.rows.get(), session.user.as_deref()) else { return Ok(()) };
        let there = |n: &str| store.table(n).is_some() || self.ctx.table_exist(n).unwrap_or(true) || session.rows.as_ref().is_some_and(|x| x.table(n).is_some());
        let acl = session.rows.as_ref().map_or_else(|| store.acl(), |x| x.acl());
        let indexed = |n: &str| {
            let of = |t: &Arc<crate::rows::Table>| t.meta().indexes.iter().any(|i| i.name == n).then(|| t.meta().name.clone());
            match &session.rows {
                Some(x) => x.tables().iter().find_map(of),
                None => store.begin().tables().iter().find_map(of),
            }
        };
        for st in stmts {
            let mut st = st;
            while let DFStatement::Explain(e) = st {
                st = &e.statement;
            }
            match st {
                DFStatement::Statement(s) => auth_sql::check_privileges(&acl, user, &there, &indexed, s)?,
                _ => return Err(SqlError::Forbidden("permission denied for this kind of statement".into())),
            }
        }
        Ok(())
    }

    /// The role a statement runs as: what a user does to tables of their own is an admin's work,
    /// tested before (`may`).
    fn role_for(&self, session: &Session, st: &DFStatement, role: Role) -> Role {
        match st {
            DFStatement::Statement(s) if session.user.is_some() && role == Role::Writer && auth_sql::owners_change(s) => Role::Admin,
            _ => role,
        }
    }

    /// The names of all tables and views, of every kind.
    fn all_tables(&self) -> Vec<String> {
        let mut all: Vec<String> = self.rows.get().map(|r| r.names()).unwrap_or_default();
        let options = self.ctx.copied_config();
        if let Some(s) = self.ctx.catalog(&options.options().catalog.default_catalog).and_then(|c| c.schema("public")) {
            all.extend(s.table_names().into_iter().filter(|n| !n.starts_with("__")));
        }
        all.sort();
        all.dedup();
        all
    }

    fn may_run(&self, session: &Session, sql: &str) -> Result<(), SqlError> {
        if session.user.is_none() {
            return Ok(());
        }
        let apart = pgforms::spaced(sql);
        match pgforms::parsed(apart.as_deref().unwrap_or(sql)) {
            Ok(s) => self.may(session, &s),
            Err(_) => self.may_unread(session),
        }
    }

    /// The time-series forms the parser does not know: their tables cannot be told, so only users
    /// who may read everything run them.
    fn may_unread(&self, session: &Session) -> Result<(), SqlError> {
        match (self.rows.get(), session.user.as_deref()) {
            (Some(store), Some(user)) if !store.acl().is_superuser(user) => Err(SqlError::Forbidden("permission denied: this statement has forms (or a mistake) whose tables cannot be checked; only a superuser may run it".into())),
            _ => Ok(()),
        }
    }

    /// An error inside a transaction ends it.
    fn after_one(&self, session: &mut Session, r: Result<SqlOutput, SqlError>) -> Result<SqlOutput, SqlError> {
        if r.is_err() && session.txn.is_some() {
            session.failed = true;
            // nothing of it can be saved any more: others need not wait for its ROLLBACK
            if session.saves.is_empty() {
                session.rows = None;
            }
        }
        r
    }

    fn execute_for(&self, session: &mut Session, sql: &str, role: Role) -> Result<SqlOutput, SqlError> {
        let stmts = match pgforms::parsed(sql) {
            Ok(s) => s,
            // (SAMPLE BY and LATEST ON are not the parser's; `execute` takes them, or says what is wrong)
            Err(_) if session.txn.is_none() => {
                self.may_unread(session)?;
                return self.execute(sql, role);
            }
            Err(e) => return Err(SqlError::Failed(e.to_string())),
        };
        self.may(session, &stmts)?;
        // (a user sees the tables they have a right on)
        if let (Some(user), Some(DFStatement::Statement(st)), 1) = (session.user.as_deref(), stmts.front(), stmts.len())
            && matches!(st.as_ref(), SqlStatement::ShowTables { .. })
            && self.rows.get().is_some_and(|s| !s.acl().is_superuser(user))
        {
            let all = pgforms::parsed_plain("SELECT table_catalog, table_schema, table_name, table_type FROM information_schema.tables WHERE table_schema NOT IN ('pg_catalog', 'information_schema') ORDER BY 2, 3").map_err(|e| SqlError::Failed(e.to_string()))?;
            return self.system_query(session, &all[0], user);
        }
        if self.repl.is_standby() {
            for st in stmts.iter().filter(|s| !is_txn_control(s)) {
                if !matches!(df_statement_role(st), Ok((Role::Reader, _))) {
                    return Err(SqlError::Failed(STANDBY.into()));
                }
            }
        }
        if stmts.len() == 1
            && session.txn.is_none()
            && let Some(DFStatement::Statement(st)) = stmts.front()
            && self.rows.get().is_some_and(|s| functions::calls_functions(st, &s.code()))
        {
            return self.run_coded(session, st);
        }
        if stmts.len() == 1
            && session.txn.is_none()
            && let Some(DFStatement::Statement(st)) = stmts.front()
            && let Some(r) = self.direct_run(st)
        {
            return r.map_err(SqlError::Failed);
        }
        // row locks outside a transaction: one of its own, over when the rows are read
        if stmts.len() == 1
            && session.txn.is_none()
            && self.rows.get().is_some()
            && matches!(stmts.front(), Some(DFStatement::Statement(st)) if matches!(st.as_ref(), SqlStatement::Query(q) if !q.locks.is_empty()))
        {
            let begin = pgforms::parsed("BEGIN").map_err(|e| SqlError::Failed(e.to_string()))?;
            self.execute_one_in(session, &begin[0], role)?;
            let r = self.execute_one_in(session, &stmts[0], role);
            (session.txn, session.rows, session.failed) = (None, None, false);
            return r;
        }
        if stmts.len() <= 1 && session.txn.is_none() && !stmts.front().is_some_and(is_txn_control) {
            let role = stmts.front().map_or(role, |s| self.role_for(session, s, role));
            return self.execute(sql, role);
        }
        let mut last = None;
        for st in stmts {
            // (those before it may have made or renamed tables)
            let one = std::collections::VecDeque::from([st]);
            let r = self.may(session, &one).and_then(|_| self.execute_one_in(session, &one[0], self.role_for(session, &one[0], role)));
            last = Some(self.after_one(session, r)?);
        }
        last.ok_or_else(|| SqlError::Failed("no statement".into()))
    }

    /// `execute_in` for a request without a connection (HTTP `/sql`): one statement, or a whole
    /// `BEGIN; ..; COMMIT` block (a transaction left open is rolled back, an error).
    pub fn execute_script(&self, sql: &str, role: Role) -> Result<SqlOutput, SqlError> {
        let mut s = Session::default();
        let out = self.execute_in(&mut s, sql, role);
        if s.txn.is_some() {
            return Err(SqlError::Failed("BEGIN without COMMIT: the transaction was rolled back".into()));
        }
        out
    }

    fn execute_one_in(&self, session: &mut Session, st: &DFStatement, role: Role) -> Result<SqlOutput, SqlError> {
        use datafusion::sql::sqlparser::ast::{SetExpr, TableObject};
        let done = |tag: &str| Ok(SqlOutput { schema: Arc::new(datafusion::arrow::datatypes::Schema::empty()), batches: vec![], fast_path_aggregates: 0, tag: tag.to_string(), explain: None });
        let fail = |m: String| Err(SqlError::Failed(m));
        let DFStatement::Statement(inner) = st else { return self.execute(&st.to_string(), role) };
        if !session.failed
            && self.rows.get().is_some_and(|s| functions::calls_functions(inner, &session.rows.as_ref().map_or_else(|| s.code(), |x| x.code())))
        {
            if session.read_only && !matches!(inner.as_ref(), SqlStatement::Query(_)) {
                return fail("cannot change rows in a read-only transaction".into());
            }
            return self.run_coded(session, inner);
        }
        if let (SqlStatement::Query(_), false, Some(x)) = (inner.as_ref(), session.failed, session.rows.as_mut()) {
            x.refresh();
            if let Some(r) = apptables::VIEW.sync_scope(x.view(), || self.direct_run(inner)) {
                return r.map_err(SqlError::Failed);
            }
        }
        if let (Some(_), Some(x)) = (&session.txn, pgforms::rewrite(&st.to_string())) {
            let mut s = pgforms::parsed(&x).map_err(|e| SqlError::Failed(e.to_string()))?;
            if pgforms::changes_sequence(&x) {
                role.check(Role::Writer).map_err(SqlError::Forbidden)?;
            }
            if let Some(s) = s.pop_front().filter(|s| s != st) {
                return self.execute_one_in(session, &s, role);
            }
        }
        // (a transaction's INSERT runs its VALUES alone, so its long constants are kept here)
        #[cfg(feature = "vortex")]
        if let (SqlStatement::Insert(_), Some(_)) = (inner.as_ref(), &session.txn)
            && let Some(x) = decimals::exact_text(&st.to_string())
            && let Ok(mut s) = pgforms::parsed(&x)
            && let Some(s) = s.pop_front()
            && s != *st
        {
            return self.execute_one_in(session, &s, role);
        }
        match inner.as_ref() {
            SqlStatement::StartTransaction { modes, .. } => {
                if session.txn.is_some() {
                    return fail("a transaction is already open".into());
                }
                use datafusion::sql::sqlparser::ast::{TransactionAccessMode as A, TransactionIsolationLevel as L, TransactionMode as M};
                let (mut repeatable, mut read_only, mut serial) = (session.repeatable, false, session.serializable);
                for m in modes {
                    match m {
                        M::IsolationLevel(L::Serializable) => (repeatable, serial) = (true, true),
                        M::IsolationLevel(l) => (serial, repeatable) = (false, matches!(l, L::RepeatableRead | L::Snapshot)),
                        M::AccessMode(a) => read_only = matches!(a, A::ReadOnly),
                    }
                }
                session.txn = Some(Vec::new());
                session.rows = self.rows.get().map(|s| if serial { s.begin_serializable() } else { s.begin_as(repeatable) });
                (session.saves, session.read_only) = (Vec::new(), read_only);
                session.failed = false;
                done("BEGIN")
            }
            SqlStatement::Commit { .. } => {
                session.end_local_timeouts();
                let rows = session.rows.take();
                let Some(writes) = session.txn.take() else { return done("COMMIT") };
                if std::mem::take(&mut session.failed) {
                    return done("ROLLBACK");
                }
                if let Some(x) = rows.filter(|x| !x.is_empty()) {
                    role.check(Role::Writer).map_err(SqlError::Forbidden)?;
                    let columns = !writes.is_empty() || x.changes_tables();
                    self.rt.block_on(async { tokio::task::spawn_blocking(move || if !writes.is_empty() { crate::gtable::txn::commit_both(writes, x).map(|_| ()) } else { x.commit() }).await.map_err(|e| e.to_string()) }).map_err(SqlError::Failed)?.map_err(|e| SqlError::Failed(e.to_string()))?;
                    if columns {
                        self.clear_plan_cache();
                    }
                    return done("COMMIT");
                }
                role.check(if writes.is_empty() { Role::Reader } else { Role::Writer }).map_err(SqlError::Forbidden)?;
                let n = self.rt.block_on(async { tokio::task::spawn_blocking(move || crate::gtable::txn::commit(writes)).await.map_err(|e| e.to_string()) }).map_err(SqlError::Failed)?.map_err(SqlError::Failed)?;
                let _ = n;
                self.clear_plan_cache();
                done("COMMIT")
            }
            SqlStatement::Savepoint { name } => {
                let Some(w) = &session.txn else { return fail("SAVEPOINT can only be used in transaction blocks".into()) };
                if session.failed {
                    return fail("the transaction failed: only ROLLBACK (or ROLLBACK TO a savepoint) runs now".into());
                }
                session.saves.push((name.value.to_lowercase(), w.len(), session.rows.as_ref().map(|x| x.mark())));
                done("SAVEPOINT")
            }
            SqlStatement::ReleaseSavepoint { name } => {
                let Some(i) = session.saves.iter().rposition(|s| s.0 == name.value.to_lowercase()) else { return fail(format!("savepoint \"{name}\" does not exist")) };
                session.saves.truncate(i);
                done("RELEASE")
            }
            SqlStatement::Rollback { savepoint: Some(name), .. } => {
                let Some(i) = session.saves.iter().rposition(|s| s.0 == name.value.to_lowercase()) else { return fail(format!("savepoint \"{name}\" does not exist")) };
                session.saves.truncate(i + 1);
                let (_, n, m) = &session.saves[i];
                if let Some(w) = &mut session.txn {
                    w.truncate(*n);
                }
                if let (Some(x), Some(m)) = (&mut session.rows, m) {
                    x.back_to(m);
                }
                session.failed = false;
                done("ROLLBACK")
            }
            SqlStatement::Rollback { .. } => {
                session.end_local_timeouts();
                session.txn = None;
                session.rows = None;
                session.failed = false;
                done("ROLLBACK")
            }
            _ if session.txn.is_none() => self.execute(&st.to_string(), role),
            _ if session.failed => fail("the transaction failed: only ROLLBACK (or COMMIT, which rolls back) runs now".into()),
            SqlStatement::Insert(_) | SqlStatement::Update { .. } | SqlStatement::Delete(_) if session.read_only => fail("cannot change rows in a read-only transaction".into()),
            st if self.changes_rows(st, session.rows.as_ref()) => {
                role.check(Role::Writer).map_err(SqlError::Forbidden)?;
                let Some(x) = session.rows.as_mut() else { return fail("the transaction began before application tables were open".into()) };
                x.refresh();
                self.rt.block_on(self.rows_dml(st, x)).map_err(|e| SqlError::Failed(e.to_string()))
            }
            SqlStatement::Insert(ins) => {
                role.check(Role::Writer).map_err(SqlError::Forbidden)?;
                let TableObject::TableName(name) = &ins.table else { return fail("INSERT in a transaction: a table name is needed".into()) };
                let tname = {
                    let t = name.to_string();
                    match t.strip_prefix('"').and_then(|x| x.strip_suffix('"')) {
                        Some(q) => q.to_string(),
                        None => t.to_lowercase(),
                    }
                };
                let rel = datafusion::sql::sqlparser::ast::TableFactor::Table { name: name.clone(), alias: None, args: None, with_hints: vec![], version: None, with_ordinality: false, partitions: vec![], json_path: None, sample: None, index_hints: vec![] };
                let Some(t) = self.rt.block_on(self.gtable_named(&rel)) else { return fail(format!("INSERT in a transaction: {tname} is not a durable table")) };
                let Some(src) = &ins.source else { return fail("INSERT in a transaction: VALUES or SELECT is needed".into()) };
                if !ins.assignments.is_empty() || ins.on.is_some() || ins.returning.is_some() || ins.overwrite {
                    return fail("INSERT in a transaction: only INSERT INTO t [(cols)] VALUES .. / SELECT ..".into());
                }
                let _ = matches!(src.body.as_ref(), SetExpr::Values(_));
                let batches = self.rt.block_on(async { self.ctx.sql(&src.to_string()).await?.collect().await }).map_err(|e| SqlError::Failed(e.to_string()))?;
                let names: Vec<String> = if ins.columns.is_empty() {
                    t.schema.fields().iter().map(|f| f.name().clone()).collect()
                } else {
                    ins.columns
                        .iter()
                        .map(|c| {
                            let c = c.to_string();
                            match c.strip_prefix('"').and_then(|x| x.strip_suffix('"')) {
                                Some(q) => q.to_string(),
                                None => c.to_lowercase(),
                            }
                        })
                        .collect()
                };
                let mut rows = 0;
                for b in batches {
                    if b.num_columns() > names.len() {
                        return fail(format!("INSERT has more expressions ({}) than target columns ({})", b.num_columns(), names.len()));
                    }
                    let fields: Vec<datafusion::arrow::datatypes::Field> = b.schema().fields().iter().zip(&names).map(|(f, n)| f.as_ref().clone().with_name(n.clone())).collect();
                    let b = RecordBatch::try_new(Arc::new(datafusion::arrow::datatypes::Schema::new(fields)), b.columns().to_vec()).map_err(|e| SqlError::Failed(e.to_string()))?;
                    let b = t.conform(b).map_err(SqlError::Failed)?;
                    rows += b.num_rows();
                    session.txn.as_mut().unwrap().push((t.clone(), b));
                }
                done(&format!("INSERT 0 {rows}"))
            }
            SqlStatement::Query(_) | SqlStatement::ShowTables { .. } | SqlStatement::ShowColumns { .. } => match &mut session.rows {
                Some(x) if matches!(st, DFStatement::Statement(s) if matches!(s.as_ref(), SqlStatement::Query(q) if !q.locks.is_empty())) => {
                    role.check(Role::Writer).map_err(SqlError::Forbidden)?;
                    let SqlStatement::Query(q) = inner.as_ref() else { return fail("not a query".into()) };
                    x.refresh();
                    let (view, sql) = self.rt.block_on(self.lock_query(q, x)).map_err(|e| SqlError::Failed(e.to_string()))?;
                    apptables::VIEW.sync_scope(view, || {
                        if let Ok([st]) = pgforms::parsed_plain(&sql).as_deref()
                            && let Some(r) = self.direct_run(st)
                        {
                            return r.map_err(SqlError::Failed);
                        }
                        self.execute(&sql, role)
                    })
                }
                // reads what the transaction reads, its own changes included
                Some(x) => {
                    x.refresh();
                    apptables::VIEW.sync_scope(x.view(), || self.execute(&st.to_string(), role))
                }
                None => self.execute(&st.to_string(), role),
            },
            st => {
                if session.read_only {
                    return fail("cannot change tables in a read-only transaction".into());
                }
                if let Some(x) = session.rows.as_mut() {
                    role.check(statement_role(st).map_err(SqlError::Failed)?.0).map_err(SqlError::Forbidden)?;
                    x.refresh();
                    if let Some(out) = self.rt.block_on(self.rows_ddl_in(st, x)).map_err(|e| SqlError::Failed(e.to_string()))? {
                        return Ok(out);
                    }
                }
                fail("inside a transaction, column tables take INSERT and queries; their DELETE, UPDATE and DDL run on their own".into())
            }
        }
    }

    /// Run one statement as `role`.
    pub fn execute(&self, sql: &str, role: Role) -> Result<SqlOutput, SqlError> {
        self.execute_with(sql, role, false)
    }

    /// `execute`, also returning how the statement ran (`SqlOutput::explain`).
    pub fn execute_explain(&self, sql: &str, role: Role) -> Result<SqlOutput, SqlError> {
        self.execute_with(sql, role, true)
    }

    fn execute_with(&self, sql: &str, role: Role, explain: bool) -> Result<SqlOutput, SqlError> {
        // (without a connection: triggers still need to know the role)
        if functions::WHO.try_with(|_| ()).is_err() {
            return functions::WHO.sync_scope(functions::Who::new(None, role, 0), || self.execute_with(sql, role, explain));
        }
        if self.repl.is_standby() && is_write_sql(sql) {
            return Err(SqlError::Failed(STANDBY.into()));
        }
        if let Some(store) = self.rows.get()
            && let Some(res) = auth_sql::try_execute(store, sql, role == Role::Admin, None, &|| self.all_tables())
        {
            return res;
        }
        // JSON, UUIDs and sequences (pgforms.rs)
        let own = pgforms::rewrite(sql);
        let sql = own.as_deref().unwrap_or(sql);
        if own.is_some() && pgforms::changes_sequence(sql) {
            role.check(Role::Writer).map_err(SqlError::Forbidden)?;
        }
        // constants of more digits than a double holds (decimals.rs)
        #[cfg(feature = "vortex")]
        let exact = decimals::exact_text(sql);
        #[cfg(feature = "vortex")]
        let sql = exact.as_deref().unwrap_or(sql);
        // QuestDB's LATEST ON .. PARTITION BY / LATEST BY (latest_on.rs)
        let latest = latest_on::rewrite(sql, |t| self.time_column_of(t).map(|x| x.0)).map_err(SqlError::Failed)?;
        let sql = latest.as_deref().unwrap_or(sql);
        let chf = ch_funcs::rewrite(sql);
        let sql = chf.as_deref().unwrap_or(sql);
        let fin = ch_funcs::strip_final(sql, |t| self.is_replacing_table(t)).map_err(SqlError::Failed)?;
        let sql = fin.as_deref().unwrap_or(sql);
        // QuestDB-style SAMPLE BY on a table with a designated time column (sample_by.rs)
        if let Some(s) = sample_by::rewrite(sql, |t| self.time_column_of(t)).map_err(SqlError::Failed)? {
            let inner = if s.fill.is_some() { &s.sql_no_tail } else { &s.sql };
            let (needed, kind) = classify(inner).map_err(SqlError::Failed)?;
            role.check(needed).map_err(SqlError::Forbidden)?;
            let out = self.rt.block_on(self.run_limited(inner, kind, explain)).map_err(SqlError::Failed)?;
            let out = sample_by::fill(out, &s).map_err(SqlError::Failed)?;
            if s.fill.is_none() || s.tail.is_empty() {
                return Ok(out);
            }
            // ORDER BY / LIMIT over the filled rows
            return self.rt.block_on(async {
                let ctx = SessionContext::new();
                let mt = datafusion::datasource::MemTable::try_new(out.schema.clone(), vec![out.batches]).map_err(|e| e.to_string())?;
                ctx.register_table("__sampled", Arc::new(mt)).map_err(|e| e.to_string())?;
                let df = ctx.sql(&format!("SELECT * FROM __sampled {}", s.tail)).await.map_err(|e| e.to_string())?;
                let schema: SchemaRef = Arc::new(df.schema().as_arrow().clone());
                let batches = df.collect().await.map_err(|e| e.to_string())?;
                let rows: usize = batches.iter().map(|b| b.num_rows()).sum();
                Ok(SqlOutput { schema, batches, fast_path_aggregates: out.fast_path_aggregates, tag: format!("SELECT {rows}"), explain: out.explain })
            })
            .map_err(SqlError::Failed);
        }
        // W3: autocommit `SELECT .. FOR UPDATE / FOR SHARE` outside BEGIN runs inside a short-lived Txn.
        if let Some(store) = self.rows.get()
            && sql.to_ascii_lowercase().contains(" for ")
            && let Ok(stmts) = pgforms::parsed(sql)
            && stmts.len() == 1
            && let DFStatement::Statement(st) = &stmts[0]
            && let SqlStatement::Query(q) = st.as_ref()
            && !q.locks.is_empty()
        {
            // locking rows is for writers, as in a transaction (PostgreSQL: the UPDATE right)
            role.check(Role::Writer).map_err(SqlError::Forbidden)?;
            let mut x = store.begin();
            let (view, plain_sql) = self.rt.block_on(self.lock_query(q, &mut x)).map_err(|e| SqlError::Failed(e.to_string()))?;
            let out = apptables::VIEW.sync_scope(view.clone(), || {
                if let Some(r) = self.direct_text(&plain_sql) {
                    return r.map(|b| {
                        let n = b.num_rows();
                        SqlOutput { schema: b.schema(), batches: vec![b], fast_path_aggregates: 0, tag: format!("SELECT {n}"), explain: None }
                    });
                }
                self.rt.block_on(apptables::VIEW.scope(view, self.run_limited(&plain_sql, Kind::Query, explain)))
            });
            drop(x);
            return out.map_err(SqlError::Failed);
        }
        let (needed, kind) = classify(sql).map_err(SqlError::Failed)?;
        role.check(needed).map_err(SqlError::Forbidden)?;
        self.rt.block_on(self.run_limited(sql, kind, explain)).map_err(SqlError::Failed)
    }

    /// The designated time column of a general table, and its type.
    fn is_replacing_table(&self, table: &str) -> bool {
        let Ok(p) = self.rt.block_on(self.ctx.table_provider(table)) else { return false };
        p.downcast_ref::<crate::gtable::sql::GTableProvider>().is_some_and(|g| g.table.is_replacing())
    }

    fn time_column_of(&self, table: &str) -> Option<(String, DataType)> {
        let p = self.rt.block_on(self.ctx.table_provider(table)).ok()?;
        let g = p.downcast_ref::<crate::gtable::sql::GTableProvider>()?;
        let f = g.table.schema.field(g.table.time_col);
        Some((f.name().clone(), f.data_type().clone()))
    }

    /// `explain`: also return how it ran (`SqlOutput::explain`): the aggregates the index
    /// answered, and the physical plan with DataFusion's per-operator metrics (rows, time, bytes
    /// scanned), plus `.dash` bytes read and block-cache hits during the statement (process-wide
    /// counters: other queries running at the same time are counted too).
    async fn run(&self, sql: &str, kind: Kind, explain: bool) -> Result<SqlOutput, String> {
        let changes = || self.catalog.get().map_or(0, |c| c.changes());
        let mut moved = 0;
        loop {
            while changes() % 2 == 1 {
                tokio::time::sleep(std::time::Duration::from_millis(5)).await;
            }
            let before = changes();
            let both = crate::gtable::txn::both(); // read before the moment below is taken
            // (such transactions one after the other would keep it planning for ever: from the third
            // time on they wait for it)
            let held = if moved >= 2 { Some(crate::gtable::txn::gate().read().await) } else { None };
            let once = self.run_once(sql, kind, explain, both, held);
            let r = match self.rows.get() {
                Some(s) if apptables::VIEW.try_with(|_| ()).is_err() => apptables::VIEW.scope(s.view(), once).await,
                _ => once.await,
            };
            match r {
                // planned just as ALTER TABLE had its table closed: nothing has run, so again
                Err(e) if e.contains("not found") && changes() != before => {}
                // a transaction over both kinds of table was shown while this was planned
                Err(e) if e == MOVED => moved += 1,
                r => return r,
            }
        }
    }

    async fn run_once(&self, sql: &str, kind: Kind, explain: bool, both: u64, held: Option<tokio::sync::RwLockReadGuard<'_, ()>>) -> Result<SqlOutput, String> {
        // Non-query statements (DDL, INSERT, UPDATE, DELETE) invalidate the plan cache.
        if kind != Kind::Query {
            if self.rows.get().is_some()
                && let Ok(mut st) = pgforms::parsed(sql)
                && let Some(DFStatement::Statement(st)) = st.pop_front()
            {
                // (rows of application tables are not part of any plan: the plan cache stays)
                if let Some(out) = self.rows_statement(&st).await? {
                    return Ok(out);
                }
                if let Some(out) = self.rows_ddl(&st).await? {
                    self.clear_plan_cache();
                    return Ok(out);
                }
            }
            self.clear_plan_cache();
            if let Ok(st) = pgforms::parsed(sql)
                && let Some(DFStatement::Statement(st)) = st.front()
            {
                refuse_unkept(st)?;
            }
            if let Some(out) = self.gtable_dml(sql).await? {
                self.clear_plan_cache();
                return Ok(out);
            }
            if let Some(c) = self.catalog.get().cloned() {
                if let Some(out) = self.durable_ddl(&c, sql).await? {
                    return Ok(out);
                }
            }
            let opts = SQLOptions::new().with_allow_ddl(true).with_allow_dml(true).with_allow_statements(false);
            let df = self.ctx.sql_with_options(sql, opts).await.map_err(|e| e.to_string())?;
            let schema: SchemaRef = Arc::new(df.schema().as_arrow().clone());
            let batches = df.collect().await.map_err(|e| e.to_string())?;
            self.clear_plan_cache();
            let rows: usize = batches.iter().map(|b| b.num_rows()).sum();
            let tag = match kind {
                Kind::Insert => format!("INSERT 0 {}", first_count(&batches).unwrap_or(rows as u64)),
                _ => {
                    // (as PostgreSQL: CREATE VIEW, DROP VIEW)
                    let w: Vec<String> = sql.split_whitespace().take(4).map(str::to_ascii_uppercase).collect();
                    let i = if w.len() == 4 && w[1] == "OR" && w[2] == "REPLACE" { 3 } else { 1 };
                    match w.get(i) {
                        Some(x) if x == "VIEW" => {
                            let tag = format!("{} VIEW", w[0]);
                            if w[0] == "CREATE" || w[0] == "DROP" {
                                self.persist_view_ddl(sql, w[0] == "CREATE");
                            }
                            tag
                        }
                        _ => "OK".to_string(),
                    }
                }
            };
            return Ok(SqlOutput { schema, batches, fast_path_aggregates: 0, tag, explain: None });
        }

        let trace = trace_phases();
        let t_start = std::time::Instant::now();
        // Snapshot generation BEFORE lookup/planning so concurrent DDL/register invalidates safely.
        let gen_before = self.generation.load(Ordering::SeqCst);
        // (a transaction's own tables are nobody else's business)
        let own_tables = apptables::VIEW.try_with(|v| v.has_own_tables()).unwrap_or(false) || self.rows.get().is_some_and(|s| s.forms_differ());
        let cached = if own_tables { None } else { self.plan_cache.lock().unwrap().get(sql) };
        let plan = match cached {
            Some(p) => {
                self.cache_hits.fetch_add(1, Ordering::Relaxed);
                p
            }
            _ => {
                self.cache_misses.fetch_add(1, Ordering::Relaxed);
                let opts = SQLOptions::new().with_allow_ddl(true).with_allow_dml(true).with_allow_statements(false);
                let df = self.ctx.sql_with_options(sql, opts).await.map_err(|e| e.to_string())?;
                // Top-k over a file table: run it in two phases (late materialization). The
                // threshold depends on the data, so such plans are never cached.
                // A sort by a coded text with a sort order goes to the codes rewrite instead (ranks).
                // (what runs parts of the query while planning waits its turn for that, which must not be
                // done with the gate held)
                let topk = if held.is_none() && self.late_materialize && !codes::sorts_by_text(df.logical_plan()) { latemat::match_topk(df.logical_plan()) } else { None };
                let volatile_or_ddl = !plan_is_cacheable(df.logical_plan());
                // texts by their codes where the table has them (codes.rs). Such a plan can hold
                // what a LIKE matched, so it is never kept; any failure runs the plan as it is.
                let coded = if topk.is_none() { codes::rewrite(&self.ctx, df.logical_plan()) } else { Ok(None) };
                if trace && let Err(e) = &coded {
                    eprintln!("text codes: {e}");
                }
                let (df, coded) = match coded {
                    Ok(Some(p)) => (DataFrame::new(self.ctx.state(), p), true),
                    _ => (df, false),
                };
                if let Some(tk) = &topk {
                    let _permit = self.heavy_permit().await?;
                    // Over Vortex files: the best rows' positions first, then the query over
                    // those rows only. Any failure falls back to the two phases below.
                    let r = latemat::by_row_ids(&self.ctx, tk, df.logical_plan()).await;
                    if std::env::var("SPEEDYDB_LATEMAT_DEBUG").is_ok() {
                        eprintln!("row ids: {}", match &r { Ok(Some(_)) => "used".to_string(), Ok(None) => "declined".to_string(), Err(e) => format!("error: {e}") });
                    }
                    if let Ok(Some(batches)) = r {
                        let schema: SchemaRef = Arc::new(df.schema().as_arrow().clone());
                        let rows: usize = batches.iter().map(|b| b.num_rows()).sum();
                        self.late_materialized.fetch_add(1, Ordering::Relaxed);
                        return Ok(SqlOutput { schema, batches, fast_path_aggregates: 0, tag: format!("SELECT {rows}"), explain: explain.then(|| "{\"path\":\"top-k by row ids (late materialization)\"}".to_string()) });
                    }
                    // Over SPB files the same by row places; any failure falls back too.
                    let placed = latemat::by_places(&self.ctx, tk).await.unwrap_or(None);
                    let by_places = placed.is_some();
                    let p2 = match placed {
                        Some(p) => Some(p),
                        None => latemat::rewrite(&self.ctx, tk).await.map_err(|e| e.to_string())?,
                    };
                    if let Some(p2) = p2 {
                        let df2 = DataFrame::new(self.ctx.state(), p2);
                        let schema: SchemaRef = Arc::new(df2.schema().as_arrow().clone());
                        let batches = df2.collect().await.map_err(|e| e.to_string())?;
                        let rows: usize = batches.iter().map(|b| b.num_rows()).sum();
                        self.late_materialized.fetch_add(1, Ordering::Relaxed);
                        return Ok(SqlOutput { schema, batches, fast_path_aggregates: 0, tag: format!("SELECT {rows}"), explain: explain.then(|| format!("{{\"path\":\"top-k {} (late materialization)\"}}", if by_places { "by row places" } else { "in two phases" })) });
                    }
                }
                // COUNT(DISTINCT x) [GROUP BY ..]: parallel partitioned sets (src/sql/distinct.rs).
                // Its result is data, so such plans are never cached; any failure (memory cap
                // included) runs the plan as it is.
                if held.is_none() && topk.is_none() && distinct::enabled() {
                    let _permit = self.heavy_permit().await?;
                    if let Ok(Some(p2)) = distinct::rewrite(&self.ctx, df.logical_plan()).await {
                        // a mixed aggregate was split: its other half may group here too
                        let p2 = match intgroup::enabled() {
                            true => match intgroup::rewrite(&self.ctx, &p2, &self.intgroup).await {
                                Ok(Some(p3)) => p3,
                                _ => p2,
                            },
                            false => p2,
                        };
                        let df2 = DataFrame::new(self.ctx.state(), p2);
                        let schema: SchemaRef = Arc::new(df2.schema().as_arrow().clone());
                        let batches = df2.collect().await.map_err(|e| e.to_string())?;
                        let rows: usize = batches.iter().map(|b| b.num_rows()).sum();
                        return Ok(SqlOutput { schema, batches, fast_path_aggregates: 0, tag: format!("SELECT {rows}"), explain: explain.then(|| "{\"path\":\"COUNT(DISTINCT) in partitioned sets\"}".to_string()) });
                    }
                }
                // GROUP BY integer keys: parallel partitioned maps (src/sql/intgroup.rs). Same
                // rules as above: never cached, any failure runs the plan as it is.
                if held.is_none() && topk.is_none() && intgroup::enabled() {
                    let _permit = self.heavy_permit().await?;
                    if let Ok(Some(p2)) = intgroup::rewrite(&self.ctx, df.logical_plan(), &self.intgroup).await {
                        let t = std::time::Instant::now();
                        let df2 = DataFrame::new(self.ctx.state(), p2);
                        let schema: SchemaRef = Arc::new(df2.schema().as_arrow().clone());
                        let batches = df2.collect().await.map_err(|e| e.to_string())?;
                        if std::env::var("SPEEDYDB_INTGROUP_DEBUG").is_ok() {
                            eprintln!("intgroup: rest of the plan {:.0} ms", t.elapsed().as_secs_f64() * 1e3);
                        }
                        let rows: usize = batches.iter().map(|b| b.num_rows()).sum();
                        return Ok(SqlOutput { schema, batches, fast_path_aggregates: 0, tag: format!("SELECT {rows}"), explain: explain.then(|| "{\"path\":\"GROUP BY integer keys in partitioned maps\"}".to_string()) });
                    }
                }
                // Check volatility on the UNOPTIMIZED plan before DataFusion folds now()/current_date().
                let cacheable = !own_tables && topk.is_none() && !coded && !volatile_or_ddl;
                let opt_plan = df.into_optimized_plan().map_err(|e| e.to_string())?;
                if cacheable {
                    let entry = opt_plan.clone();
                    let mut guard = self.plan_cache.lock().unwrap();
                    if self.generation.load(Ordering::SeqCst) == gen_before {
                        guard.insert(sql.to_string(), entry);
                    }
                }
                opt_plan
            }
        };

        let t_plan = std::time::Instant::now();
        let ms_logical = t_start.elapsed().as_secs_f64() * 1e3;
        let (dash0, (hits0, miss0, _)) = (crate::gtable::index::dash_bytes_read(), crate::gtable::index::block_cache_stats());
        let skip0 = crate::gtable::sql::GRANULES_SKIPPED.load(Ordering::Relaxed);
        // tables are snapshotted from here to the physical plan: under the commit gate, so a
        // multi-table transaction is seen in all of its tables or none (`gtable::txn`)
        let kept = held.is_some();
        let gate = match held {
            Some(g) => g,
            None => crate::gtable::txn::gate().read().await,
        };
        if !kept && self.rows.get().is_some() && crate::gtable::txn::both() != both && !apptables::VIEW.try_with(|v| v.fixed).unwrap_or(false) {
            return Err(MOVED.into());
        }
        let (plan, used, index_answers) = if self.fast_path {
            crate::gtable::sql::rewrite_plan_explained(plan).map_err(|e| e.to_string())?
        } else {
            (plan, 0, Vec::new())
        };
        // Plans that are only literal rows (answered by a fast path) skip the heavy-query queue.
        use datafusion::common::tree_node::TreeNode as _;
        use datafusion::logical_expr::LogicalPlan as LP;
        let light = matches!(&plan, LP::Values(_)) || plan.exists(|n| Ok(matches!(n, LP::TableScan(_)))).map_or(false, |x| !x);
        let df = DataFrame::new(self.ctx.state(), plan);
        let schema: SchemaRef = Arc::new(df.schema().as_arrow().clone());
        let t0 = std::time::Instant::now();
        let physical = df.create_physical_plan().await.map_err(|e| e.to_string())?;
        drop(gate);
        let _permit = if light { None } else { Some(self.heavy_permit().await?) };
        let (batches, explain) = if explain {
            let ms_rewrite = t_plan.elapsed().as_secs_f64() * 1e3;
            let t_exec = std::time::Instant::now();
            let batches = datafusion::physical_plan::collect(physical.clone(), self.ctx.task_ctx()).await.map_err(|e| e.to_string())?;
            let ms_exec = t_exec.elapsed().as_secs_f64() * 1e3;
            let text = datafusion::physical_plan::display::DisplayableExecutionPlan::with_metrics(physical.as_ref()).indent(true).to_string();
            let (hits1, miss1, _) = crate::gtable::index::block_cache_stats();
            let j = format!(
                "{{\"path\":\"{}\",\"index_answers\":[{}],\"ms_plan_and_index\":{ms_rewrite:.3},\"ms_execute\":{ms_exec:.3},\"dash_bytes_read\":{},\"block_cache_hits\":{},\"block_cache_misses\":{},\"granules_skipped\":{},\"physical_plan\":\"{}\"}}",
                if light { "answered without scanning" } else { "DataFusion" },
                index_answers.join(","),
                crate::gtable::index::dash_bytes_read() - dash0,
                hits1 - hits0,
                miss1 - miss0,
                crate::gtable::sql::GRANULES_SKIPPED.load(Ordering::Relaxed) - skip0,
                json_escape(&text)
            );
            (batches, Some(j))
        } else if trace {
            let t1 = std::time::Instant::now();
            let b = datafusion::physical_plan::collect(physical, self.ctx.task_ctx()).await.map_err(|e| e.to_string())?;
            eprintln!(
                "phases: logical (parse, plan, optimize; cached {}) {ms_logical:.3} ms, index rewrite {:.3}, physical plan {:.3}, execute {:.3}",
                self.cache_hits.load(Ordering::Relaxed),
                (t0 - t_plan).as_secs_f64() * 1e3,
                (t1 - t0).as_secs_f64() * 1e3,
                t1.elapsed().as_secs_f64() * 1e3
            );
            (b, None)
        } else {
            (datafusion::physical_plan::collect(physical, self.ctx.task_ctx()).await.map_err(|e| e.to_string())?, None)
        };
        let rows: usize = batches.iter().map(|b| b.num_rows()).sum();
        let tag = format!("SELECT {rows}");
        Ok(SqlOutput { schema, batches, fast_path_aggregates: used, tag, explain })
    }
}

/// SPEEDYDB_TRACE_PHASES=1: print where each query's time goes (stderr).
fn trace_phases() -> bool {
    static ON: std::sync::OnceLock<bool> = std::sync::OnceLock::new();
    *ON.get_or_init(|| std::env::var("SPEEDYDB_TRACE_PHASES").is_ok_and(|v| v == "1"))
}

/// DataFusion DML returns one row with a `count` column.
fn first_count(batches: &[RecordBatch]) -> Option<u64> {
    let b = batches.first()?;
    if b.num_rows() == 0 || b.num_columns() == 0 {
        return None;
    }
    let f = ArrayFormatter::try_new(b.column(0).as_ref(), &FormatOptions::default()).ok()?;
    f.value(0).to_string().parse().ok()
}

pub fn json_escape(s: &str) -> String {
    let mut o = String::with_capacity(s.len() + 2);
    for c in s.chars() {
        match c {
            '"' => o.push_str("\\\""),
            '\\' => o.push_str("\\\\"),
            '\n' => o.push_str("\\n"),
            '\r' => o.push_str("\\r"),
            '\t' => o.push_str("\\t"),
            c if (c as u32) < 0x20 => o.push_str(&format!("\\u{:04x}", c as u32)),
            c => o.push(c),
        }
    }
    o
}

fn is_numeric(dt: &DataType) -> bool {
    dt.is_integer() || dt.is_floating() || matches!(dt, DataType::Decimal128(..) | DataType::Decimal256(..))
}

/// Text form of every cell (None = NULL), row by row. Used by pgwire and JSON output.
pub fn text_rows(out: &SqlOutput) -> Result<Vec<Vec<Option<String>>>, String> {
    let opts = FormatOptions::default();
    let mut rows = Vec::with_capacity(out.row_count());
    for b in &out.batches {
        let fmts: Vec<ArrayFormatter> = b
            .columns()
            .iter()
            .map(|c| ArrayFormatter::try_new(c.as_ref(), &opts))
            .collect::<Result<_, _>>()
            .map_err(|e| e.to_string())?;
        for r in 0..b.num_rows() {
            let row = b
                .columns()
                .iter()
                .zip(&fmts)
                .map(|(c, f)| if c.is_null(r) || *c.data_type() == DataType::Null { None } else { Some(f.value(r).to_string()) })
                .collect();
            rows.push(row);
        }
    }
    Ok(rows)
}

/// `{"columns":[...],"rows":[[...]],"fast_path_aggregates":n,"tag":"..."}`.
/// Numbers are emitted as JSON numbers; non-finite floats and everything else as strings.
pub fn to_json(out: &SqlOutput) -> Result<String, String> {
    let fields = out.schema.fields();
    let cols: Vec<String> = fields.iter().map(|f| format!("\"{}\"", json_escape(f.name()))).collect();
    let mut rows_json = Vec::new();
    for row in text_rows(out)? {
        let cells: Vec<String> = row
            .iter()
            .zip(fields.iter())
            .map(|(cell, f)| match cell {
                None => "null".to_string(),
                Some(s) if *f.data_type() == DataType::Boolean => s.clone(),
                Some(s) if is_numeric(f.data_type()) && s.parse::<f64>().map(|v| v.is_finite()).unwrap_or(false) => {
                    s.clone()
                }
                Some(s) => format!("\"{}\"", json_escape(s)),
            })
            .collect();
        rows_json.push(format!("[{}]", cells.join(",")));
    }
    Ok(format!(
        "{{\"columns\":[{}],\"rows\":[{}],\"fast_path_aggregates\":{},\"tag\":\"{}\"{}}}",
        cols.join(","),
        rows_json.join(","),
        out.fast_path_aggregates,
        json_escape(&out.tag),
        out.explain.as_ref().map_or(String::new(), |e| format!(",\"explain\":{e}"))
    ))
}

/// Postgres type modifier for a column: a decimal's digits and scale, -1 for the rest.
pub fn pg_type_mod(dt: &DataType) -> i32 {
    match dt {
        DataType::Decimal128(p, s) | DataType::Decimal256(p, s) if *s >= 0 => ((*p as i32) << 16 | *s as i32) + 4,
        _ => -1,
    }
}

/// Postgres type OID for a column (text for anything without a close match).
pub fn pg_type_oid(dt: &DataType) -> i32 {
    match dt {
        DataType::Boolean => 16,
        DataType::Int8 | DataType::Int16 | DataType::UInt8 => 21,
        DataType::Int32 | DataType::UInt16 => 23,
        DataType::Int64 | DataType::UInt32 => 20,
        // (past a bigint)
        DataType::UInt64 => 1700,
        DataType::Float16 | DataType::Float32 => 700,
        DataType::Float64 => 701,
        DataType::Decimal128(..) | DataType::Decimal256(..) => 1700,
        DataType::Date32 | DataType::Date64 => 1082,
        DataType::Timestamp(_, None) => 1114,
        DataType::Timestamp(..) => 1184,
        DataType::Time32(_) | DataType::Time64(_) => 1083,
        DataType::Binary | DataType::LargeBinary | DataType::BinaryView => 17,
        _ => 25,
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use datafusion::arrow::array::{Float32Array, UInt32Array};
    use datafusion::arrow::datatypes::{Field, Schema};

    /// A plain in-memory table `t(ts, series_id, region_id, val)`.
    fn engine(n: usize) -> SqlEngine {
        let mut x: u64 = 12345;
        let (mut ts, mut ser, mut reg, mut val) = (Vec::new(), Vec::new(), Vec::new(), Vec::new());
        for i in 0..n {
            x = x.wrapping_mul(6364136223846793005).wrapping_add(1442695040888963407);
            ts.push(10_000 + (i / 37) as u32);
            ser.push((x >> 40) as u32 % 500);
            reg.push((x >> 20) as u32 % 64);
            val.push(((x >> 33) % 20_000) as f32 / 7.0 - 1_000.0);
        }
        let schema = Arc::new(Schema::new(vec![
            Field::new("ts", DataType::UInt32, false),
            Field::new("series_id", DataType::UInt32, false),
            Field::new("region_id", DataType::UInt32, false),
            Field::new("val", DataType::Float32, false),
        ]));
        let b = RecordBatch::try_new(
            schema.clone(),
            vec![Arc::new(UInt32Array::from(ts)), Arc::new(UInt32Array::from(ser)), Arc::new(UInt32Array::from(reg)), Arc::new(Float32Array::from(val))],
        )
        .unwrap();
        let e = SqlEngine::new(Some(1024)).unwrap();
        e.register_provider("t", Arc::new(datafusion::datasource::MemTable::try_new(schema, vec![vec![b]]).unwrap())).unwrap();
        e
    }

    /// LATEST ON .. PARTITION BY after a WHERE filter: per series, a row with the greatest time
    /// among the rows that pass the filter (equal to MAX(ts) .. GROUP BY), and that row exists;
    /// ORDER BY / LIMIT after it apply to the latest rows.
    #[test]
    fn latest_on_partition_by_after_filter() {
        let e = engine(20_000);
        let rows = |sql: &str| -> Vec<Vec<i64>> {
            let out = e.execute(sql, Role::Admin).unwrap();
            let mut v = Vec::new();
            for b in &out.batches {
                let cols: Vec<_> = b.columns().iter().map(|c| datafusion::arrow::compute::cast(c, &DataType::Int64).unwrap()).collect();
                for i in 0..b.num_rows() {
                    v.push(cols.iter().map(|c| c.as_any().downcast_ref::<datafusion::arrow::array::Int64Array>().unwrap().value(i)).collect());
                }
            }
            v
        };
        let mut got = rows("SELECT series_id, ts, CAST(val * 1000 AS BIGINT) FROM t WHERE val > 0 LATEST ON ts PARTITION BY series_id");
        got.sort();
        let mut want = rows("SELECT series_id, MAX(ts) FROM t WHERE val > 0 GROUP BY series_id");
        want.sort();
        assert_eq!(got.len(), want.len());
        assert!(got.len() > 400);
        for (g, w) in got.iter().zip(&want) {
            assert_eq!(&g[..2], &w[..], "series {}", w[0]);
            assert!(g[2] > 0);
            let n = rows(&format!("SELECT COUNT(*) FROM t WHERE series_id = {} AND ts = {} AND CAST(val * 1000 AS BIGINT) = {}", g[0], g[1], g[2]));
            assert!(n[0][0] >= 1, "row {g:?} exists");
        }
        let top = rows("SELECT series_id, ts FROM t WHERE val > 0 LATEST ON ts PARTITION BY series_id ORDER BY ts, series_id LIMIT 3");
        let mut by_ts = want.clone();
        by_ts.sort_by_key(|w| (w[1], w[0]));
        assert_eq!(top, by_ts[..3].to_vec());
    }

    /// COUNT(DISTINCT) through the partitioned sets equals DataFusion's own answer, for the
    /// shapes it takes (with and without one integer group, under filters, NULL values, dates),
    /// and shapes it leaves alone (NULL groups, strings, two groups, other aggregates) still answer.
    #[test]
    fn count_distinct_in_partitioned_sets_equals_datafusion() {
        use datafusion::arrow::array::{Date32Array, Int64Array, StringArray};
        let n = 300_000usize;
        let mut x: u64 = 777;
        let (mut u, mut r, mut rn, mut d, mut s) = (Vec::new(), Vec::new(), Vec::new(), Vec::new(), Vec::new());
        for i in 0..n {
            x = x.wrapping_mul(6364136223846793005).wrapping_add(1442695040888963407);
            u.push(if i % 101 == 0 { None } else { Some((x >> 20) as i64 % 90_000 - 45_000) });
            r.push((x >> 50) as u32 % 300);
            rn.push(if i % 997 == 0 { None } else { Some((x >> 45) as u32 % 50) });
            d.push(19_000 + (x >> 40) as i32 % 30);
            s.push(format!("s{}", (x >> 30) % 700));
        }
        let schema = Arc::new(Schema::new(vec![
            Field::new("u", DataType::Int64, true),
            Field::new("r", DataType::UInt32, false),
            Field::new("rn", DataType::UInt32, true),
            Field::new("d", DataType::Date32, false),
            Field::new("s", DataType::Utf8, false),
        ]));
        let batches: Vec<RecordBatch> = (0..n)
            .step_by(40_000)
            .map(|a| {
                let b = (a + 40_000).min(n);
                RecordBatch::try_new(
                    schema.clone(),
                    vec![
                        Arc::new(Int64Array::from(u[a..b].to_vec())),
                        Arc::new(UInt32Array::from(r[a..b].to_vec())),
                        Arc::new(UInt32Array::from(rn[a..b].to_vec())),
                        Arc::new(Date32Array::from(d[a..b].to_vec())),
                        Arc::new(StringArray::from(s[a..b].to_vec())),
                    ],
                )
                .unwrap()
            })
            .collect();
        let e = SqlEngine::new(Some(1024)).unwrap();
        // 4 partitions, so several inputs fill sets that are then merged
        let mt = datafusion::datasource::MemTable::try_new(schema.clone(), batches.chunks(2).map(|c| c.to_vec()).collect()).unwrap();
        e.register_provider("h", Arc::new(mt)).unwrap();
        let plain = SessionContext::new();
        plain.register_table("h", Arc::new(datafusion::datasource::MemTable::try_new(schema, vec![batches]).unwrap())).unwrap();
        let rt = tokio::runtime::Builder::new_multi_thread().enable_all().build().unwrap();
        let rows = |out: &[RecordBatch]| -> Vec<String> {
            let mut v: Vec<String> = Vec::new();
            for b in out {
                let f: Vec<_> = b.columns().iter().map(|c| ArrayFormatter::try_new(c.as_ref(), &FormatOptions::default()).unwrap()).collect();
                for i in 0..b.num_rows() {
                    v.push(f.iter().map(|x| x.value(i).to_string()).collect::<Vec<_>>().join("|"));
                }
            }
            v
        };
        for (q, ours) in [
            ("SELECT COUNT(DISTINCT u) FROM h", true),
            ("SELECT COUNT(DISTINCT u) AS n FROM h WHERE r < 10", true),
            ("SELECT COUNT(DISTINCT u) FROM h WHERE r > 100000", true),
            ("SELECT r, COUNT(DISTINCT u) AS n FROM h GROUP BY r ORDER BY n DESC, r LIMIT 10", true),
            ("SELECT r, COUNT(DISTINCT u) FROM h WHERE u > 0 GROUP BY r ORDER BY r", true),
            ("SELECT d, COUNT(DISTINCT r) FROM h GROUP BY d ORDER BY d", true),
            ("SELECT r % 7 AS k, COUNT(DISTINCT u) FROM h GROUP BY r % 7 ORDER BY k", true),
            ("SELECT r, COUNT(DISTINCT u) FROM h WHERE r > 100000 GROUP BY r", true),
            ("SELECT rn, COUNT(DISTINCT u) FROM h GROUP BY rn ORDER BY rn", false),
            ("SELECT COUNT(DISTINCT s) FROM h", false),
            // two group columns, packed in 64 bits (r UInt32, d Date32; negative keys too)
            ("SELECT r, d, COUNT(DISTINCT u) FROM h GROUP BY r, d ORDER BY r, d LIMIT 20", true),
            ("SELECT d, CAST(CAST(r AS INT) - 150 AS INT) AS k, COUNT(DISTINCT u) AS n FROM h GROUP BY d, CAST(CAST(r AS INT) - 150 AS INT) ORDER BY n DESC, d, k LIMIT 20", true),
            ("SELECT COUNT(*), SUM(n) FROM (SELECT u, r, COUNT(DISTINCT d) AS n FROM h WHERE u IS NOT NULL GROUP BY u, r) t", false),
            // mixed with other aggregates: split in two, joined on the keys
            ("SELECT r, COUNT(*), COUNT(DISTINCT u) FROM h GROUP BY r ORDER BY r LIMIT 5", true),
            ("SELECT r, SUM(r) AS s, COUNT(*) AS c, AVG(u), COUNT(DISTINCT u) AS du FROM h GROUP BY r ORDER BY c DESC, r LIMIT 10", true),
            ("SELECT d, MIN(u), COUNT(DISTINCT r) AS n, MAX(u) FROM h WHERE r < 200 GROUP BY d ORDER BY d", true),
        ] {
            let before = distinct::ANSWERED.load(Ordering::Relaxed);
            let got = rows(&e.execute(q, Role::Reader).unwrap().batches);
            let want = rt.block_on(async { rows(&plain.sql(q).await.unwrap().collect().await.unwrap()) });
            let sorted = |mut v: Vec<String>| {
                if !q.contains("ORDER BY") {
                    v.sort();
                }
                v
            };
            assert_eq!(sorted(got), sorted(want), "{q}");
            assert_eq!(distinct::ANSWERED.load(Ordering::Relaxed) > before, ours, "answered by the partitioned sets: {q}");
        }
    }

    /// GROUP BY integer keys through the partitioned maps equals DataFusion's own answer: one
    /// and two keys, derived group expressions, every aggregate it takes, NULL values, unsigned
    /// and float arguments, filters, empty input; shapes it leaves alone still answer.
    #[test]
    fn int_group_by_in_partitioned_maps_equals_datafusion() {
        let _alone = intgroup::TESTING.lock().unwrap_or_else(|e| e.into_inner());
        use datafusion::arrow::array::{Date32Array, Float64Array, Int32Array, Int64Array, StringArray, StringViewArray};
        let n = 300_000usize;
        let mut x: u64 = 4242;
        let (mut u, mut r, mut rn, mut d, mut s, mut f, mut w) = (Vec::new(), Vec::new(), Vec::new(), Vec::new(), Vec::new(), Vec::new(), Vec::new());
        let (mut sv, mut sn, mut t) = (Vec::new(), Vec::new(), Vec::new());
        for i in 0..n {
            x = x.wrapping_mul(6364136223846793005).wrapping_add(1442695040888963407);
            u.push((x >> 20) as i64 % 90_000 - 45_000);
            r.push((x >> 50) as u32 % 300);
            rn.push(if i % 997 == 0 { None } else { Some((x >> 45) as u32 % 50) });
            d.push(19_000 + (x >> 40) as i32 % 30);
            s.push(format!("s{}", (x >> 30) % 700));
            f.push(if i % 13 == 0 { None } else { Some(((x >> 33) % 10_000) as f64 / 8.0) });
            w.push(if i % 7 == 0 { None } else { Some(((x >> 25) % 4000) as i32 - 2000) });
            // strings: empty ones, long ones (past a view's 12 inline bytes), runs of equal ones
            sv.push(match (x >> 35) % 5 {
                0 | 1 => String::new(),
                2 => format!("a fairly long search phrase number {}", (x >> 40) % 300),
                _ => format!("q{}", (i / 3) % 900),
            });
            sn.push(if i % 101 == 0 { None } else { Some(format!("n{}", (x >> 28) % 40)) });
            t.push(1_372_000_000 + (x >> 33) as i64 % 86_400);
        }
        let schema = Arc::new(Schema::new(vec![
            Field::new("u", DataType::Int64, false),
            Field::new("r", DataType::UInt32, false),
            Field::new("rn", DataType::UInt32, true),
            Field::new("d", DataType::Date32, false),
            Field::new("s", DataType::Utf8, false),
            Field::new("f", DataType::Float64, true),
            Field::new("w", DataType::Int32, true),
            Field::new("sv", DataType::Utf8View, false),
            Field::new("sn", DataType::Utf8, true),
            Field::new("t", DataType::Int64, false),
        ]));
        let batches: Vec<RecordBatch> = (0..n)
            .step_by(40_000)
            .map(|a| {
                let b = (a + 40_000).min(n);
                RecordBatch::try_new(
                    schema.clone(),
                    vec![
                        Arc::new(Int64Array::from(u[a..b].to_vec())),
                        Arc::new(UInt32Array::from(r[a..b].to_vec())),
                        Arc::new(UInt32Array::from(rn[a..b].to_vec())),
                        Arc::new(Date32Array::from(d[a..b].to_vec())),
                        Arc::new(StringArray::from(s[a..b].to_vec())),
                        Arc::new(Float64Array::from(f[a..b].to_vec())),
                        Arc::new(Int32Array::from(w[a..b].to_vec())),
                        Arc::new(StringViewArray::from(sv[a..b].iter().map(|x| x.as_str()).collect::<Vec<_>>())),
                        Arc::new(StringArray::from(sn[a..b].to_vec())),
                        Arc::new(Int64Array::from(t[a..b].to_vec())),
                    ],
                )
                .unwrap()
            })
            .collect();
        let e = SqlEngine::new(Some(1024)).unwrap();
        e.intgroup.two_keys.store(true, Ordering::Relaxed);
        e.intgroup.min_rows.store(0, Ordering::Relaxed);
        e.intgroup.min_text_entries.store(0, Ordering::Relaxed);
        let mt = datafusion::datasource::MemTable::try_new(schema.clone(), batches.chunks(2).map(|c| c.to_vec()).collect()).unwrap();
        e.register_provider("h", Arc::new(mt)).unwrap();
        let plain = SessionContext::new();
        plain.register_table("h", Arc::new(datafusion::datasource::MemTable::try_new(schema, vec![batches]).unwrap())).unwrap();
        let rt = tokio::runtime::Builder::new_multi_thread().enable_all().build().unwrap();
        // floats to 9 significant digits (sums are added in another order)
        let rows = |out: &[RecordBatch]| -> Vec<String> {
            let mut v: Vec<String> = Vec::new();
            for b in out {
                for i in 0..b.num_rows() {
                    let mut cells = Vec::new();
                    for c in b.columns() {
                        if let Some(fa) = c.as_any().downcast_ref::<Float64Array>() {
                            cells.push(if fa.is_null(i) { "NULL".into() } else { format!("{:.9e}", fa.value(i)) });
                        } else {
                            cells.push(ArrayFormatter::try_new(c.as_ref(), &FormatOptions::default()).unwrap().value(i).to_string());
                        }
                    }
                    v.push(cells.join("|"));
                }
            }
            v
        };
        for (q, ours) in [
            ("SELECT u, COUNT(*) AS c FROM h GROUP BY u ORDER BY c DESC, u LIMIT 10", true),
            ("SELECT r, COUNT(*), SUM(w), AVG(w), MIN(w), MAX(w), COUNT(w), SUM(f), AVG(f), COUNT(f) FROM h GROUP BY r ORDER BY r", true),
            ("SELECT r, SUM(r), MIN(r), MAX(u) FROM h GROUP BY r ORDER BY r", true),
            ("SELECT u, r, COUNT(*) FROM h GROUP BY u, r ORDER BY 3 DESC, 1, 2 LIMIT 20", true),
            ("SELECT r, r - 1, r * 2 + 1 AS k, COUNT(*) AS c FROM h GROUP BY r, r - 1, r * 2 + 1 ORDER BY c DESC, r LIMIT 15", true),
            ("SELECT w, COUNT(*) FROM h WHERE w IS NOT NULL AND u > 0 GROUP BY w ORDER BY w LIMIT 30", true),
            ("SELECT r, COUNT(*) FROM h WHERE u > 10000000 GROUP BY r", true),
            ("SELECT r, SUM(u * 3), AVG(f * 2) FROM h WHERE r < 20 GROUP BY r ORDER BY r", true),
            ("SELECT COUNT(*) FROM (SELECT u FROM h GROUP BY u) t", true),
            ("SELECT r, u % 3, COUNT(*) FROM h GROUP BY r, u % 3 ORDER BY 1, 2 LIMIT 9", true),
            ("SELECT u % 1000 AS b, COUNT(*) AS c FROM h GROUP BY u % 1000 ORDER BY c DESC, b LIMIT 7", true),
            // string keys (bytes path): Utf8 and Utf8View, alone, with integers, with expressions
            ("SELECT s, COUNT(*) FROM h GROUP BY s ORDER BY s LIMIT 5", true),
            ("SELECT sv, COUNT(*) AS c FROM h GROUP BY sv ORDER BY c DESC, sv LIMIT 12", true),
            ("SELECT r, sv, COUNT(*) AS c, SUM(w), AVG(f), MIN(u), MAX(w) FROM h GROUP BY r, sv ORDER BY c DESC, r, sv LIMIT 25", true),
            ("SELECT COUNT(*), SUM(c) FROM (SELECT u, sv, COUNT(*) AS c FROM h GROUP BY u, sv) x", true),
            ("SELECT u, (t / 60) % 60 AS m, sv, COUNT(*) AS c FROM h GROUP BY u, m, sv ORDER BY c DESC, u, m, sv LIMIT 10", true),
            ("SELECT sv, s, r, COUNT(*) AS c FROM h WHERE sv <> '' GROUP BY sv, s, r ORDER BY c DESC, sv, s, r LIMIT 10", true),
            ("SELECT 1, sv, COUNT(*) AS c FROM h GROUP BY 1, sv ORDER BY c DESC, sv LIMIT 5", true),
            ("SELECT upper(s) AS k, COUNT(*) FROM h GROUP BY upper(s) ORDER BY k LIMIT 6", true),
            // left alone: NULL keys, dates, float MIN/MAX, DISTINCT, no GROUP BY
            ("SELECT rn, COUNT(*) FROM h GROUP BY rn ORDER BY rn", false),
            ("SELECT w, COUNT(*) FROM h GROUP BY w ORDER BY w LIMIT 10", false),
            ("SELECT sn, COUNT(*) FROM h GROUP BY sn ORDER BY sn", false),
            ("SELECT r, sn, COUNT(*) FROM h GROUP BY r, sn ORDER BY 1, 2 LIMIT 9", false),
            ("SELECT d, COUNT(*) FROM h GROUP BY d ORDER BY d", false),
            ("SELECT r, MIN(f) FROM h GROUP BY r ORDER BY r LIMIT 5", false),
            ("SELECT COUNT(*), SUM(u) FROM h", false),
            ("SELECT s, COUNT(DISTINCT u) FROM h GROUP BY s ORDER BY s LIMIT 5", false),
        ] {
            let before = intgroup::ANSWERED.load(Ordering::Relaxed);
            let got = rows(&e.execute(q, Role::Reader).unwrap_or_else(|err| panic!("{q}: {err:?}")).batches);
            let want = rt.block_on(async { rows(&plain.sql(q).await.unwrap().collect().await.unwrap()) });
            let sorted = |mut v: Vec<String>| {
                if !q.contains("ORDER BY") {
                    v.sort();
                }
                v
            };
            assert_eq!(sorted(got), sorted(want), "{q}");
            assert_eq!(intgroup::ANSWERED.load(Ordering::Relaxed) > before, ours, "answered by the partitioned maps: {q}");
        }
        // result types are DataFusion's
        let out = e.execute("SELECT r, SUM(r), COUNT(*), AVG(w), MIN(w) FROM h GROUP BY r", Role::Reader).unwrap();
        let want = rt.block_on(async { plain.sql("SELECT r, SUM(r), COUNT(*), AVG(w), MIN(w) FROM h GROUP BY r").await.unwrap().collect().await.unwrap() });
        let types = |s: &SchemaRef| s.fields().iter().map(|f| f.data_type().clone()).collect::<Vec<_>>();
        assert_eq!(types(&out.schema), types(&want[0].schema()));
    }

    /// The fixed-entry integer path: top-k per partition (`ORDER BY` one count, a `LIMIT`),
    /// 8-byte states (arguments declared NOT NULL) and 16-byte ones (NULLs possible), two keys,
    /// partitions split into pieces, against DataFusion. The top counts are all different, so
    /// the answers are exact.
    #[test]
    fn int_group_by_top_k_and_narrow_states_equal_datafusion() {
        let _alone = intgroup::TESTING.lock().unwrap_or_else(|e| e.into_inner());
        use datafusion::arrow::array::{Float64Array, Int32Array, Int64Array};
        // key k < 600 appears k + 2 times (counts all different); 60,000 keys once each
        let (mut u, mut w, mut x, mut big, mut f) = (Vec::new(), Vec::new(), Vec::new(), Vec::new(), Vec::new());
        let mut add = |k: i64, i: usize| {
            u.push(k);
            w.push((i as i32 * 7919) % 5000 - 2500);
            x.push(if i % 5 == 0 { None } else { Some((i % 300) as i32) });
            big.push(i as i64 * 1_000_003);
            f.push((i % 1000) as f64 / 4.0);
        };
        let mut i = 0;
        for k in 0..600i64 {
            for _ in 0..k + 2 {
                add(k * 7, i);
                i += 1;
            }
        }
        for k in 0..60_000i64 {
            add(1_000_000 + k, i);
            i += 1;
        }
        let n = u.len();
        let schema = Arc::new(Schema::new(vec![
            Field::new("u", DataType::Int64, false),
            Field::new("r", DataType::Int32, false),
            Field::new("w", DataType::Int32, false),
            Field::new("x", DataType::Int32, true),
            Field::new("big", DataType::Int64, false),
            Field::new("f", DataType::Float64, false),
        ]));
        let r: Vec<i32> = u.iter().map(|&k| (k % 3) as i32).collect();
        let batches: Vec<RecordBatch> = (0..n)
            .step_by(8192)
            .map(|a| {
                let b = (a + 8192).min(n);
                RecordBatch::try_new(
                    schema.clone(),
                    vec![
                        Arc::new(Int64Array::from(u[a..b].to_vec())),
                        Arc::new(Int32Array::from(r[a..b].to_vec())),
                        Arc::new(Int32Array::from(w[a..b].to_vec())),
                        Arc::new(Int32Array::from(x[a..b].to_vec())),
                        Arc::new(Int64Array::from(big[a..b].to_vec())),
                        Arc::new(Float64Array::from(f[a..b].to_vec())),
                    ],
                )
                .unwrap()
            })
            .collect();
        let plain = SessionContext::new();
        plain.register_table("h", Arc::new(datafusion::datasource::MemTable::try_new(schema.clone(), vec![batches.clone()]).unwrap())).unwrap();
        let rt = tokio::runtime::Builder::new_multi_thread().enable_all().build().unwrap();
        let rows = |out: &[RecordBatch]| -> Vec<String> {
            let mut v = Vec::new();
            for b in out {
                for i in 0..b.num_rows() {
                    let cells: Vec<String> = b.columns().iter().map(|c| match c.as_any().downcast_ref::<Float64Array>() {
                        Some(fa) => format!("{:.9e}", fa.value(i)),
                        None => ArrayFormatter::try_new(c.as_ref(), &FormatOptions::default()).unwrap().value(i).to_string(),
                    }).collect();
                    v.push(cells.join("|"));
                }
            }
            v
        };
        // 512 partitions (no piece splits), then 2 (each partition split into pieces)
        for parts in [512, 2] {
            let e = SqlEngine::new(Some(1024)).unwrap();
            e.intgroup.min_rows.store(0, Ordering::Relaxed);
            e.intgroup.partitions.store(parts, Ordering::Relaxed);
            let mt = datafusion::datasource::MemTable::try_new(schema.clone(), batches.chunks(3).map(|c| c.to_vec()).collect()).unwrap();
            e.register_provider("h", Arc::new(mt)).unwrap();
            for q in [
                "SELECT u, COUNT(*) AS c FROM h GROUP BY u ORDER BY c DESC LIMIT 10",
                "SELECT u, r, COUNT(*) AS c, SUM(w), AVG(w), MIN(w), MAX(w), SUM(f) FROM h GROUP BY u, r ORDER BY c DESC LIMIT 5",
                "SELECT u, COUNT(x) AS c, SUM(x), MAX(x), AVG(x) FROM h GROUP BY u ORDER BY c DESC LIMIT 2",
                "SELECT c FROM (SELECT u, COUNT(*) AS c FROM h GROUP BY u ORDER BY c LIMIT 3) t",
                "SELECT COUNT(*), SUM(c), SUM(s), MIN(m) FROM (SELECT u, COUNT(*) AS c, SUM(big) AS s, MIN(w) AS m FROM h GROUP BY u) t",
                "SELECT COUNT(*), SUM(c) FROM (SELECT u, r, COUNT(*) AS c FROM h WHERE w > 0 GROUP BY u, r) t",
            ] {
                let before = intgroup::ANSWERED.load(Ordering::Relaxed);
                let got = rows(&e.execute(q, Role::Reader).unwrap_or_else(|err| panic!("{q}: {err:?}")).batches);
                let want = rt.block_on(async { rows(&plain.sql(q).await.unwrap().collect().await.unwrap()) });
                assert_eq!(got, want, "{q}, {parts} partitions");
                assert!(intgroup::ANSWERED.load(Ordering::Relaxed) > before, "answered by the partitioned maps: {q}");
            }
            // LIMIT without ORDER BY: any 7 groups, each with its exact aggregates
            let q = "SELECT u, r, COUNT(*), SUM(w), MAX(x) FROM h GROUP BY u, r LIMIT 7";
            let before = intgroup::ANSWERED.load(Ordering::Relaxed);
            let got = rows(&e.execute(q, Role::Reader).unwrap().batches);
            let all = rt.block_on(async { rows(&plain.sql("SELECT u, r, COUNT(*), SUM(w), MAX(x) FROM h GROUP BY u, r").await.unwrap().collect().await.unwrap()) });
            assert_eq!(got.len(), 7, "{q}");
            assert!(got.iter().all(|g| all.contains(g)), "{q}: {got:?}");
            assert!(intgroup::ANSWERED.load(Ordering::Relaxed) > before, "answered by the partitioned maps: {q}");
        }
    }

    /// Text keys over SPB and Vortex files: a sample decides, before any work, by the entries left after
    /// the query's own filter.
    #[cfg(feature = "vortex")]
    #[test]
    fn group_by_text_is_chosen_from_a_sample() {
        text_groups_from_a_sample(files::FileKind::Spb);
        text_groups_from_a_sample(files::FileKind::Vortex);
    }

    #[cfg(feature = "vortex")]
    fn text_groups_from_a_sample(kind: files::FileKind) {
        let _alone = intgroup::TESTING.lock().unwrap_or_else(|e| e.into_inner());
        let dir = std::env::temp_dir().join(format!("speedydb-sample-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&dir);
        std::fs::create_dir_all(&dir).unwrap();
        // 400,000 rows: `u` differs in every row, `r` repeats 100 times in a row
        let n = 400_000i64;
        let mut csv = String::from("u,r,q\n");
        (0..n).for_each(|i| csv += &format!("key {i},run {},{}\n", i / 100, (i * 7919) % 4));
        std::fs::write(dir.join("in.csv"), csv).unwrap();
        let e = SqlEngine::new(Some(1024)).unwrap();
        e.rt.block_on(files::import_as(&dir.join("in.csv"), &dir.join("vx"), None, 16, true, Some(kind))).unwrap();
        e.register_files("h", &dir.join("vx")).unwrap();
        e.intgroup.min_rows.store(0, Ordering::Relaxed);
        for (q, entries, groups) in [
            ("SELECT u, COUNT(*) AS c FROM h GROUP BY u", 400_000, 400_000),
            ("SELECT u, COUNT(*) AS c FROM h WHERE q = 1 GROUP BY u", 100_000, 100_000),
            ("SELECT r, COUNT(*) AS c FROM h GROUP BY r", 4_000, 4_000),
        ] {
            let q = format!("SELECT COUNT(*), SUM(c) FROM ({q}) AS x");
            for (fewest, ours) in [(entries * 8 / 10, true), (entries * 12 / 10, false)] {
                e.intgroup.min_text_entries.store(fewest, Ordering::Relaxed);
                let before = intgroup::ANSWERED.load(Ordering::Relaxed);
                let j = to_json(&e.execute(&q, Role::Reader).unwrap()).unwrap();
                assert_eq!(intgroup::ANSWERED.load(Ordering::Relaxed) > before, ours, "{q}, at least {fewest} entries");
                let rows = if q.contains("WHERE") { n / 4 } else { n };
                assert!(j.contains(&format!("[[{groups},{rows}]]")), "{q}: {j}");
            }
        }
        // a filter that keeps nothing: no estimate, DataFusion answers
        e.intgroup.min_text_entries.store(1, Ordering::Relaxed);
        let j = to_json(&e.execute("SELECT u, COUNT(*) FROM h WHERE q = 9 GROUP BY u", Role::Reader).unwrap()).unwrap();
        assert!(j.contains("\"rows\":[]"), "{j}");
        drop(e);
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn roles_and_disabled_statements() {
        assert_eq!(required_role("SELECT 1").unwrap(), Role::Reader);
        assert_eq!(required_role("explain select * from t").unwrap(), Role::Reader);
        assert_eq!(required_role("INSERT INTO x VALUES (1)").unwrap(), Role::Writer);
        assert_eq!(required_role("CREATE TABLE x (a INT)").unwrap(), Role::Admin);
        assert_eq!(required_role("DROP TABLE x").unwrap(), Role::Admin);
        assert!(required_role("SELECT 1; DROP TABLE x").is_err());
        assert!(required_role("CREATE EXTERNAL TABLE x STORED AS CSV LOCATION '/etc/passwd'").is_err());
        assert!(required_role("COPY (SELECT 1) TO '/tmp/x.csv'").is_err());

        let e = engine(1000);
        assert!(matches!(e.execute("CREATE TABLE x (a INT)", Role::Reader), Err(SqlError::Forbidden(_))));
        e.execute("CREATE TABLE x (a INT, s VARCHAR)", Role::Admin).unwrap();
        let ins = e.execute("INSERT INTO x VALUES (1, 'a'), (2, NULL)", Role::Writer).unwrap();
        assert_eq!(ins.tag, "INSERT 0 2");
        let out = e.execute("SELECT x.a, x.s, COUNT(t.ts) FROM x LEFT JOIN t ON t.region_id = x.a GROUP BY x.a, x.s ORDER BY x.a", Role::Reader).unwrap();
        let j = to_json(&out).unwrap();
        assert!(j.contains("[1,\"a\",") && j.contains("[2,null,"), "{j}");
        assert!(matches!(e.execute("SET datafusion.execution.batch_size = 1", Role::Admin), Err(SqlError::Failed(_))));
    }

    #[test]
    fn a2_plan_cache_hits_and_invalidates_on_ddl_and_register() {
        let e = engine(10_000);
        let q = "SELECT region_id, COUNT(*), SUM(val) FROM t GROUP BY region_id ORDER BY region_id";
        let r1 = e.execute(q, Role::Reader).unwrap();
        assert_eq!(e.cache_misses.load(Ordering::Relaxed), 1);
        assert_eq!(e.cache_hits.load(Ordering::Relaxed), 0);

        let r2 = e.execute(q, Role::Reader).unwrap();
        assert_eq!(e.cache_hits.load(Ordering::Relaxed), 1);
        assert_eq!(to_json(&r1).unwrap(), to_json(&r2).unwrap());

        // DDL clears cache
        e.execute("CREATE TABLE inv_test (a INT)", Role::Admin).unwrap();
        let _ = e.execute(q, Role::Reader).unwrap();
        assert_eq!(e.cache_misses.load(Ordering::Relaxed), 2);
        assert_eq!(e.cache_hits.load(Ordering::Relaxed), 1);

        // registering a table clears cache
        e.register_provider("t2", Arc::new(datafusion::datasource::empty::EmptyTable::new(r1.schema.clone()))).unwrap();
        let _ = e.execute(q, Role::Reader).unwrap();
        assert_eq!(e.cache_misses.load(Ordering::Relaxed), 3);
        assert_eq!(e.cache_hits.load(Ordering::Relaxed), 1);
    }

    #[test]
    fn a2_now_is_not_cached() {
        let e = engine(100);
        let r1 = to_json(&e.execute("SELECT now()", Role::Reader).unwrap()).unwrap();
        std::thread::sleep(std::time::Duration::from_millis(15));
        let r2 = to_json(&e.execute("SELECT now()", Role::Reader).unwrap()).unwrap();
        assert_ne!(r1, r2, "now() must never be served from plan cache: {r1} == {r2}");
        assert_eq!(e.cache_hits.load(Ordering::Relaxed), 0);
    }

    #[test]
    fn a2_concurrent_ddl_invalidation_stress() {
        let e = Arc::new(engine(1000));
        let mut handles = Vec::new();
        for tid in 0..8 {
            let eng = Arc::clone(&e);
            handles.push(std::thread::spawn(move || {
                for i in 0..15 {
                    if tid % 2 == 0 {
                        let tbl = format!("stress_{tid}_{i}");
                        let _ = eng.execute(&format!("CREATE TABLE {tbl} (x INT)"), Role::Admin);
                        let _ = eng.execute(&format!("DROP TABLE IF EXISTS {tbl}"), Role::Admin);
                    } else {
                        let out = eng.execute("SELECT COUNT(*) FROM t", Role::Reader).unwrap();
                        assert_eq!(out.row_count(), 1);
                    }
                }
            }));
        }
        for h in handles {
            h.join().unwrap();
        }
    }
}

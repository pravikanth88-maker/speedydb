//! What PostgreSQL's SQL has and DataFusion's does not, for application tables: JSON and UUID
//! values (text underneath, marked with their type), their operators and functions, and sequences.

use std::collections::HashMap;
use std::ops::ControlFlow;
use std::sync::{Arc, Mutex};

use datafusion::arrow::datatypes::{DataType, Field, FieldRef};
use datafusion::common::{DFSchema, Result as DFResult, ScalarValue, exec_err};
use datafusion::logical_expr::planner::{ExprPlanner, PlannerResult, RawBinaryExpr};
use datafusion::logical_expr::{ColumnarValue, Expr, ExprSchemable, ReturnFieldArgs, ScalarFunctionArgs, ScalarUDF, ScalarUDFImpl, Signature, TypeSignature, Volatility};
use datafusion::execution::FunctionRegistry;
use datafusion::prelude::SessionContext;
use datafusion::sql::sqlparser::ast::{self, BinaryOperator as Op, Statement};
use datafusion::sql::sqlparser::dialect::PostgreSqlDialect;

use crate::rows::Store;
use crate::rows::json::{self, Json};

/// The mark on a text column that says which PostgreSQL type it is.
pub const MARK: &str = "pg_type";
/// How many characters a `VARCHAR(n)` column takes, for the client to know.
pub const LENGTH: &str = "pg_length";
pub const JSONB: &str = "3802";
pub const UUID: &str = "2950";

pub fn marked(f: Field, oid: &str) -> Field {
    f.with_metadata(HashMap::from([(MARK.to_string(), oid.to_string())]))
}

/// A connection's number, for `currval` and `lastval`; what it took is forgotten with it.
pub struct SessionId(pub u64);

impl Default for SessionId {
    fn default() -> Self {
        static NEXT: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(1);
        SessionId(NEXT.fetch_add(1, std::sync::atomic::Ordering::Relaxed))
    }
}

impl Drop for SessionId {
    fn drop(&mut self) {
        TAKEN.lock().unwrap().get_or_insert_default().remove(&self.0);
    }
}

/// Per connection, the last number it took from each sequence ("": from any).
static TAKEN: Mutex<Option<HashMap<u64, HashMap<String, i64>>>> = Mutex::new(None);

tokio::task_local! {
    /// The connection a statement runs for.
    pub static SESSION: u64;
}

pub fn session() -> u64 {
    SESSION.try_with(|s| *s).unwrap_or(0)
}

/// `CREATE SEQUENCE` with its options in the one order the parser takes; PostgreSQL's (and
/// `pg_dump`'s) may come in any.
pub fn in_order(sql: &str) -> Option<String> {
    let words: Vec<&str> = sql.trim().trim_end_matches(';').split_whitespace().collect();
    let is = |i: usize, w: &str| words.get(i).is_some_and(|x| x.eq_ignore_ascii_case(w));
    if !(is(0, "CREATE") && is(1, "SEQUENCE")) {
        return None;
    }
    let name = if is(2, "IF") { 5 } else { 2 };
    let mut parts: Vec<(usize, Vec<String>)> = Vec::new();
    let mut i = name + 1;
    let mut head: Vec<&str> = words.get(..i)?.to_vec();
    if is(i, "AS") {
        head.extend(words.get(i..i + 2)?);
        i += 2;
    }
    while i < words.len() {
        let w = words[i].to_ascii_uppercase();
        let no = w == "NO";
        let what = if no { words.get(i + 1)?.to_ascii_uppercase() } else { w };
        let (place, mut n) = match what.as_str() {
            "INCREMENT" => (0, 2 + is(i + 1, "BY") as usize),
            "MINVALUE" => (1, 2),
            "MAXVALUE" => (2, 2),
            "START" => (3, 2 + is(i + 1, "WITH") as usize),
            "CACHE" => (4, 2),
            "CYCLE" => (5, 1),
            "OWNED" => (6, 3),
            _ => return None,
        };
        if no {
            n = 2;
        }
        parts.push((place, words.get(i..i + n)?.iter().map(|x| x.to_string()).collect()));
        i += n;
    }
    parts.sort_by_key(|p| p.0);
    Some(head.into_iter().map(String::from).chain(parts.into_iter().flat_map(|p| p.1)).collect::<Vec<_>>().join(" "))
}

/// Whether a statement may take a number from a sequence, or set one.
pub fn changes_sequence(sql: &str) -> bool {
    let l = sql.to_ascii_lowercase();
    l.contains("nextval") || l.contains("setval")
}

/// The statement in forms that the planner knows, if it has others. Not for DDL, whose
/// expressions are kept as they were written.
/// The statements of a text. One statement passes many hands on its way (rights, forms, kinds,
/// columns, running), each of which reads it: the last few texts of a thread are parsed once.
pub fn parsed(sql: &str) -> DFResult<std::collections::VecDeque<datafusion::sql::parser::Statement>> {
    use std::cell::RefCell;
    use std::collections::VecDeque;
    type Kept = VecDeque<(String, VecDeque<datafusion::sql::parser::Statement>)>;
    thread_local!(static LAST: RefCell<Kept> = const { RefCell::new(VecDeque::new()) });
    let known = LAST.with(|l| l.borrow().iter().find(|x| x.0 == sql).map(|x| x.1.clone()));
    if let Some(s) = known {
        return Ok(s);
    }
    let known = known_locks(sql);
    let sql_ = known.as_deref().unwrap_or(sql);
    let some = conflict_where(sql_);
    let s = datafusion::sql::parser::DFParser::parse_sql_with_dialect(some.as_deref().unwrap_or(sql_), &PostgreSqlDialect {})?;
    // (long ones, as INSERTs of many rows, are not worth the memory)
    if sql.len() <= 16 << 10 {
        LAST.with(|l| {
            let mut l = l.borrow_mut();
            if l.len() >= 8 {
                l.pop_back();
            }
            l.push_front((sql.to_string(), s.clone()));
        });
    }
    Ok(s)
}

/// `ON CONFLICT (a, b) WHERE ..` (the key of an index for some rows), which the parser does not
/// know, as a constraint's name that says it: `some_rows` takes it apart.
fn conflict_where(sql: &str) -> Option<String> {
    let has = |w: &str| sql.as_bytes().windows(w.len()).any(|x| x.eq_ignore_ascii_case(w.as_bytes()));
    if !has("conflict") || !has("where") {
        return None;
    }
    let toks = crate::plpg::parser::scan(sql).ok()?;
    let word = |i: usize, w: &str| toks.get(i).is_some_and(|t| sql[t.from..t.to].eq_ignore_ascii_case(w));
    let on = (0..toks.len()).find(|&i| word(i, "on") && word(i + 1, "conflict") && word(i + 2, "("))?;
    let end = (on + 3..toks.len()).find(|&i| word(i, ")"))?;
    if !word(end + 1, "where") {
        return None;
    }
    let act = (end + 2..toks.len()).find(|&i| word(i, "do") && (word(i + 1, "nothing") || word(i + 1, "update")))?;
    let cols = sql[toks[on + 2].to..toks[end].from].split(',').map(|c| {
        let c = c.trim();
        c.strip_prefix('"').and_then(|x| x.strip_suffix('"')).map_or_else(|| c.to_ascii_lowercase(), |q| q.replace("\"\"", "\""))
    });
    let name = format!("{SOME_ROWS}{}{SOME_ROWS}{}", cols.collect::<Vec<_>>().join("\n"), sql[toks[end + 2].from..toks[act - 1].to].trim());
    Some(format!("{} ON CONSTRAINT \"{}\" {}", &sql[..toks[on + 1].to], name.replace('"', "\"\""), &sql[toks[act].from..]))
}

const SOME_ROWS: char = '\u{2}';

/// The columns and the condition of `ON CONFLICT (..) WHERE ..`.
pub fn some_rows(name: &str) -> Option<(Vec<String>, &str)> {
    let (cols, cond) = name.strip_prefix(SOME_ROWS)?.split_once(SOME_ROWS)?;
    Some((cols.split('\n').map(str::to_string).collect(), cond))
}

/// `FOR NO KEY UPDATE` and `FOR KEY SHARE`, which the parser does not know, as the stronger `FOR
/// UPDATE` and `FOR SHARE`: others wait a little more, and nothing is let through.
fn known_locks(sql: &str) -> Option<String> {
    let has = |w: &str| sql.as_bytes().windows(w.len()).any(|x| x.eq_ignore_ascii_case(w.as_bytes()));
    if !has(" key ") || !has("for ") {
        return None;
    }
    let toks = crate::plpg::parser::scan(sql).ok()?;
    let word = |i: usize, w: &str| toks.get(i).is_some_and(|t| sql[t.from..t.to].eq_ignore_ascii_case(w));
    let mut out = sql.to_string();
    for i in (0..toks.len()).rev().filter(|&i| word(i, "for")) {
        let end = if word(i + 1, "no") && word(i + 2, "key") && word(i + 3, "update") {
            i + 2
        } else if word(i + 1, "key") && word(i + 2, "share") {
            i + 1
        } else {
            continue;
        };
        out.replace_range(toks[i + 1].from..toks[end].to, "");
    }
    (out != sql).then_some(out)
}

/// The same for texts of plain SQL statements only.
pub fn parsed_plain(sql: &str) -> DFResult<Vec<Statement>> {
    parsed(sql)?.into_iter().map(|s| match s {
        datafusion::sql::parser::Statement::Statement(s) => Ok(*s),
        s => exec_err!("not a plain SQL statement: {s}"),
    }).collect()
}

pub fn rewrite(sql: &str) -> Option<String> {
    let cur = spaced(sql);
    let cur_s = cur.as_deref().unwrap_or(sql);
    let u = rewrite_from_unnest(cur_s);
    let cur_s = u.as_deref().unwrap_or(cur_s);
    let a = rewrite_update_array_elem(cur_s);
    let cur_s = a.as_deref().unwrap_or(cur_s);
    let f = rewrite_forms(cur_s);
    f.or(a).or(u).or(cur)
}

/// W5: rewrites `SELECT ... FROM <tbl> [AS alias], [LATERAL] unnest(<expr>) [AS <u>]`
/// (and `CROSS JOIN [LATERAL] unnest(<expr>) [AS <u>]`) into DataFusion's projection-level
/// `unnest(<expr>) AS <u>`, avoiding DataFusion 56's `OuterReferenceColumn` error.
pub fn rewrite_from_unnest(sql: &str) -> Option<String> {
    let lower = sql.to_ascii_lowercase();
    if !lower.starts_with("select ") || !lower.contains("unnest(") {
        return None;
    }
    let trimmed = sql.trim();
    let tl = trimmed.to_ascii_lowercase();
    let from_pos = tl.find(" from ")?;
    let rest = &trimmed[from_pos + 6..];
    let rl = &tl[from_pos + 6..];
    let (sep_start, unnest_kw_pos) = if let Some(p) = rl.find("cross join lateral unnest(") {
        (p, p + "cross join lateral ".len())
    } else if let Some(p) = rl.find("cross join unnest(") {
        (p, p + "cross join ".len())
    } else if let Some(p) = rl.find(", lateral unnest(") {
        (p, p + ", lateral ".len())
    } else if let Some(p) = rl.find(", unnest(") {
        (p, p + ", ".len())
    } else {
        return None;
    };
    let open = unnest_kw_pos + "unnest".len();
    let rb = rest.as_bytes();
    let mut depth = 0usize;
    let mut close = None;
    for (i, &c) in rb[open..].iter().enumerate() {
        match c {
            b'(' => depth += 1,
            b')' => {
                depth = depth.saturating_sub(1);
                if depth == 0 {
                    close = Some(open + i);
                    break;
                }
            }
            _ => {}
        }
    }
    let close = close?;
    let unnest_expr = &rest[unnest_kw_pos..=close];
    let after = &rest[close + 1..];
    let after_trim = after.trim_start();
    let after_l = after_trim.to_ascii_lowercase();
    let (alias, tail) = if after_l.starts_with("as ") {
        let s = after_trim[3..].trim_start();
        let end = s.find(|c: char| !(c.is_ascii_alphanumeric() || c == '_')).unwrap_or(s.len());
        (Some(&s[..end]), &s[end..])
    } else if let Some(c) = after_trim.bytes().next()
        && (c.is_ascii_alphabetic() || c == b'_')
    {
        let end = after_trim.find(|c: char| !(c.is_ascii_alphanumeric() || c == '_')).unwrap_or(after_trim.len());
        let w = &after_trim[..end];
        if ["where", "group", "order", "having", "limit", "union", "offset"].contains(&w.to_ascii_lowercase().as_str()) {
            (None, after)
        } else {
            (Some(w), &after_trim[end..])
        }
    } else {
        (None, after)
    };
    let sel_part = &trimmed[7..from_pos];
    let new_sel = if let Some(al) = alias {
        let sb = sel_part.as_bytes();
        let mut out = String::with_capacity(sel_part.len() + unnest_expr.len() + 8);
        let mut i = 0usize;
        let mut replaced = false;
        while i < sb.len() {
            if sb[i] == b'\'' || sb[i] == b'"' {
                let q = sb[i];
                let s = i;
                i += 1;
                while i < sb.len() && sb[i] != q { i += 1; }
                i = (i + 1).min(sb.len());
                out.push_str(&sel_part[s..i]);
                continue;
            }
            if (sb[i].is_ascii_alphanumeric() || sb[i] == b'_') && (i == 0 || !(sb[i - 1].is_ascii_alphanumeric() || sb[i - 1] == b'_')) {
                let s = i;
                while i < sb.len() && (sb[i].is_ascii_alphanumeric() || sb[i] == b'_') { i += 1; }
                let w = &sel_part[s..i];
                if !replaced && w.eq_ignore_ascii_case(al) {
                    out.push_str(&format!("{unnest_expr} AS {al}"));
                    replaced = true;
                } else {
                    out.push_str(w);
                }
                continue;
            }
            out.push(sb[i] as char);
            i += 1;
        }
        if !replaced {
            format!("{sel_part}, {unnest_expr} AS {al}")
        } else {
            out
        }
    } else {
        format!("{sel_part}, {unnest_expr}")
    };
    Some(format!("SELECT {new_sel} FROM {}{tail}", rest[..sep_start].trim_end()))
}

/// W6: rewrites `UPDATE <tbl> SET <col>[<idx>] = <val> [WHERE ...]` into DataFusion's
/// `array_concat` + `array_slice` (1-based PostgreSQL indexing, safe for index 1 and end).
pub fn rewrite_update_array_elem(sql: &str) -> Option<String> {
    let trimmed = sql.trim().trim_end_matches(';').trim();
    let lower = trimmed.to_ascii_lowercase();
    if !lower.starts_with("update ") || !lower.contains('[') {
        return None;
    }
    let set_pos = lower.find(" set ")?;
    let after_set = &trimmed[set_pos + 5..];
    let after_set_l = &lower[set_pos + 5..];
    let end_set = [" where ", " returning ", " from "]
        .iter()
        .filter_map(|kw| after_set_l.find(kw))
        .min()
        .unwrap_or(after_set.len());
    let assign_raw = after_set[..end_set].trim();
    let tail = &after_set[end_set..];
    let mut parts_out = Vec::new();
    let mut changed = false;
    for part in assign_raw.split(',') {
        let p = part.trim();
        let Some((lhs, rhs)) = p.split_once('=') else {
            parts_out.push(p.to_string());
            continue;
        };
        let lhs = lhs.trim();
        let rhs = rhs.trim();
        if let Some(br) = lhs.find('[')
            && lhs.ends_with(']')
        {
            let col = lhs[..br].trim();
            let idx = lhs[br + 1..lhs.len() - 1].trim();
            if !col.is_empty() && !idx.is_empty() {
                parts_out.push(format!(
                    "{col} = array_concat(CASE WHEN ({idx}) <= 1 THEN [] ELSE array_slice({col}, 1, ({idx}) - 1) END, [{rhs}], CASE WHEN ({idx}) >= array_length({col}) THEN [] ELSE array_slice({col}, ({idx}) + 1, array_length({col})) END)"
                ));
                changed = true;
                continue;
            }
        }
        parts_out.push(p.to_string());
    }
    changed.then(|| format!("{} SET {}{tail}", &trimmed[..set_pos], parts_out.join(", ")))
}

/// `d#>>'{a}'`: the parser takes `d#` for a name, so a space goes before the `#`.
pub fn spaced(sql: &str) -> Option<String> {
    if !sql.contains("#>") {
        return None;
    }
    let (mut out, mut quote, mut last) = (String::with_capacity(sql.len() + 4), None, ' ');
    let mut it = sql.chars().peekable();
    while let Some(ch) = it.next() {
        match quote {
            Some(q) if ch == q => quote = None,
            None if matches!(ch, '\'' | '"') => quote = Some(ch),
            None if ch == '#' && it.peek() == Some(&'>') && !last.is_whitespace() => out.push(' '),
            _ => {}
        }
        out.push(ch);
        last = ch;
    }
    (out != sql).then_some(out)
}

fn rewrite_forms(sql: &str) -> Option<String> {
    let l = sql.to_ascii_lowercase();
    let special = ["json", "uuid", "val(", "val (", "?", "^", "to_char", "varchar", "varying", "variance", "fetch", "[]", "limit 1", "escape", "bytea", "array", "cardinality", "any(", "any (", "all(", "all ("].iter().any(|w| l.contains(w));
    let query = ["select", "with", "("].iter().any(|w| l.trim_start().starts_with(w));
    // (INSERT INTO t SELECT g, g ..: named once below)
    let query = query || l.contains("select");
    if !special && !query {
        return None;
    }
    let mut stmts = parsed_plain(sql).ok()?;
    let mut changed = false;
    for s in stmts.iter_mut().filter(|s| matches!(s, Statement::Query(_) | Statement::Insert(_) | Statement::Update(_) | Statement::Delete(_) | Statement::Explain { .. })) {
        if special {
            let _ = ast::visit_expressions_mut(s, |e| {
                changed |= one(e);
                ControlFlow::<()>::Continue(())
            });
        }
        if l.contains("generate_series") && !l.contains("value") || l.contains("unnest") {
            let _ = ast::VisitMut::visit(s, &mut SeriesNamed(&mut changed));
        }
        match s {
            Statement::Query(q) => changed |= named_once(&mut q.body) | first_rows(q),
            Statement::Insert(ast::Insert { source: Some(q), .. }) => changed |= named_once(&mut q.body) | first_rows(q),
            _ => {}
        }
    }
    changed.then(|| stmts.iter().map(|s| s.to_string()).collect::<Vec<_>>().join("; "))
}

/// `generate_series(1, 9) AS g`: the column is called g too, as in PostgreSQL.
struct SeriesNamed<'a>(&'a mut bool);

impl ast::VisitorMut for SeriesNamed<'_> {
    type Break = ();
    fn pre_visit_table_factor(&mut self, t: &mut ast::TableFactor) -> ControlFlow<()> {
        if let ast::TableFactor::Table { name, args: Some(_), alias: Some(a), .. } = t
            && a.columns.is_empty()
            && name.to_string().eq_ignore_ascii_case("generate_series")
        {
            a.columns.push(ast::TableAliasColumnDef { name: a.name.clone(), data_type: None });
            *self.0 = true;
        }
        // `unnest(list) AS e` names its column as well, and may be called LATERAL
        if let ast::TableFactor::Function { lateral: true, name, args, with_ordinality: false, alias } = t
            && name.to_string().eq_ignore_ascii_case("unnest")
            && let Some(array_exprs) = args.iter().map(|a| if let ast::FunctionArg::Unnamed(ast::FunctionArgExpr::Expr(e)) = a { Some(e.clone()) } else { None }).collect::<Option<Vec<_>>>()
        {
            *t = ast::TableFactor::UNNEST { alias: alias.take(), array_exprs, with_offset: false, with_offset_alias: None, with_ordinality: false };
            *self.0 = true;
        }
        if let ast::TableFactor::UNNEST { alias: Some(a), array_exprs, with_offset: false, with_ordinality: false, .. } = t
            && a.columns.is_empty()
            && array_exprs.len() == 1
        {
            a.columns.push(ast::TableAliasColumnDef { name: a.name.clone(), data_type: None });
            *self.0 = true;
        }
        ControlFlow::Continue(())
    }
}

/// The values of an array written as text: `{1,"a b",NULL}`. None: a list of lists, or not one.
pub fn list_items(s: &str) -> Option<Vec<Option<String>>> {
    let s = s.trim().strip_prefix('{')?.strip_suffix('}')?;
    if s.trim().is_empty() {
        return Some(vec![]);
    }
    let (mut out, mut it) = (Vec::new(), s.chars());
    // the value so far, whether any of it was quoted, and whether the quotes are open
    let (mut x, mut quoted, mut inside) = (String::new(), false, false);
    loop {
        match it.next() {
            Some('\\') => {
                x.push(it.next()?);
                quoted = true;
            }
            Some('"') => (inside, quoted) = (!inside, true),
            Some('{' | '}') if !inside => return None,
            c @ (Some(',') | None) if !inside => {
                let v = if quoted { std::mem::take(&mut x) } else { std::mem::take(&mut x).trim().to_string() };
                if v.is_empty() && !quoted {
                    return None;
                }
                out.push(Some(v).filter(|v| quoted || !v.eq_ignore_ascii_case("null")));
                quoted = false;
                if c.is_none() {
                    return Some(out);
                }
            }
            Some(c) => x.push(c),
            None => return None,
        }
    }
}

/// The forms of `one` in an expression.
pub(super) fn own_forms(e: &mut ast::Expr) {
    let _ = ast::visit_expressions_mut(e, |e| {
        one(e);
        ControlFlow::<()>::Continue(())
    });
}

/// `FETCH FIRST n ROWS ONLY` is LIMIT n.
fn first_rows(q: &mut ast::Query) -> bool {
    let Some(f) = q.fetch.as_ref().filter(|f| !f.with_ties && !f.percent) else { return false };
    let n = f.quantity.clone().unwrap_or_else(|| ast::Expr::Value(ast::Value::Number("1".into(), false).into()));
    match &mut q.limit_clause {
        None => q.limit_clause = Some(ast::LimitClause::LimitOffset { limit: Some(n), offset: None, limit_by: vec![] }),
        Some(ast::LimitClause::LimitOffset { limit: l @ None, .. }) => *l = Some(n),
        _ => return false,
    }
    q.fetch = None;
    true
}

/// `SELECT count(*), count(*)`: DataFusion takes a name only once, so the second gets its own.
fn named_once(b: &mut ast::SetExpr) -> bool {
    match b {
        ast::SetExpr::Select(s) => {
            let mut seen = std::collections::HashSet::new();
            let mut any = false;
            for p in &mut s.projection {
                let (name, e) = match p {
                    // (the planner has one name for every subquery)
                    ast::SelectItem::UnnamedExpr(e @ ast::Expr::Subquery(_)) => ("(<subquery>)".into(), e.clone()),
                    ast::SelectItem::UnnamedExpr(e) => (e.to_string(), e.clone()),
                    ast::SelectItem::ExprWithAlias { expr, alias } => (alias.value.clone(), expr.clone()),
                    _ => continue,
                };
                if !seen.insert(name.clone()) {
                    let own = (2..).map(|i| format!("{name} ({i})")).find(|n| !seen.contains(n)).unwrap();
                    seen.insert(own.clone());
                    *p = ast::SelectItem::ExprWithAlias { expr: e, alias: ast::Ident::with_quote('"', own) };
                    any = true;
                }
            }
            any
        }
        ast::SetExpr::Query(q) => named_once(&mut q.body),
        ast::SetExpr::SetOperation { left, right, .. } => named_once(left) | named_once(right),
        _ => false,
    }
}

/// The names PostgreSQL gives the columns of a statement's answer; None where they cannot be told
/// from its text (`*`), or it is no such statement.
pub fn names(sql: &str) -> Option<Vec<String>> {
    fn id(i: &ast::Ident) -> String {
        if i.quote_style.is_some() { i.value.clone() } else { i.value.to_lowercase() }
    }
    fn of(e: &ast::Expr) -> Option<String> {
        use ast::Expr as E;
        Some(match e {
            E::Identifier(i) => id(i),
            E::CompoundIdentifier(l) => id(l.last()?),
            E::Function(f) => id(f.name.0.last()?.as_ident()?),
            E::Nested(e) | E::Collate { expr: e, .. } => return of(e),
            E::Cast { expr, data_type, .. } => {
                return of(expr).or_else(|| {
                    let t = data_type.to_string().to_lowercase();
                    let t = t.split('(').next().unwrap_or("").trim();
                    Some(match t {
                        "int" | "integer" => "int4",
                        "bigint" => "int8",
                        "smallint" => "int2",
                        "boolean" => "bool",
                        "character varying" => "varchar",
                        "double precision" => "float8",
                        "real" => "float4",
                        "decimal" => "numeric",
                        t => t,
                    }.to_string())
                });
            }
            E::Case { else_result, .. } => return Some(else_result.as_ref().and_then(|e| of(e)).unwrap_or("case".into())),
            E::Exists { .. } => "exists".into(),
            E::Extract { .. } => "extract".into(),
            E::Substring { shorthand, .. } => if *shorthand { "substr" } else { "substring" }.into(),
            E::Trim { .. } => "btrim".into(),
            E::Position { .. } => "position".into(),
            E::Ceil { .. } => "ceil".into(),
            E::Floor { .. } => "floor".into(),
            E::Array(_) => "array".into(),
            E::Subquery(q) => return list(&first(&q.body)?.projection)?.into_iter().next(),
            _ => return None,
        })
    }
    fn first(b: &ast::SetExpr) -> Option<&ast::Select> {
        match b {
            ast::SetExpr::Select(s) => Some(s),
            ast::SetExpr::Query(q) => first(&q.body),
            ast::SetExpr::SetOperation { left, .. } => first(left),
            _ => None,
        }
    }
    fn list(p: &[ast::SelectItem]) -> Option<Vec<String>> {
        p.iter()
            .map(|p| match p {
                ast::SelectItem::UnnamedExpr(e) => Some(of(e).unwrap_or("?column?".into())),
                ast::SelectItem::ExprWithAlias { alias, .. } => Some(id(alias)),
                _ => None,
            })
            .collect()
    }
    let st = parsed_plain(sql).ok()?;
    match st.first()? {
        Statement::Query(q) => list(&first(&q.body)?.projection),
        Statement::Insert(i) => list(i.returning.as_ref()?),
        Statement::Update(u) => list(u.returning.as_ref()?),
        Statement::Delete(d) => list(d.returning.as_ref()?),
        _ => None,
    }
}

/// The same for one expression.
pub fn rewrite_expr(sql: &str) -> String {
    match rewrite(&format!("SELECT {sql}")) {
        Some(s) => s["SELECT ".len()..].to_string(),
        None => sql.to_string(),
    }
}

pub fn call(name: &str, args: Vec<ast::Expr>) -> ast::Expr {
    let list = args.into_iter().map(|a| ast::FunctionArg::Unnamed(ast::FunctionArgExpr::Expr(a))).collect();
    ast::Expr::Function(ast::Function {
        name: ast::ObjectName::from(vec![ast::Ident::new(name)]),
        uses_odbc_syntax: false,
        parameters: ast::FunctionArguments::None,
        args: ast::FunctionArguments::List(ast::FunctionArgumentList { duplicate_treatment: None, args: list, clauses: vec![] }),
        filter: None,
        null_treatment: None,
        over: None,
        within_group: vec![],
    })
}

fn one(e: &mut ast::Expr) -> bool {
    match e {
        ast::Expr::Subquery(_) => super::pgshape::first_of_each(e),
        // `LIKE p ESCAPE ''`: no character escapes another, a backslash is one of the text
        ast::Expr::Like { pattern, escape_char, .. } | ast::Expr::ILike { pattern, escape_char, .. } if escape_char.as_ref().is_some_and(|c| c.to_string() == "''") => {
            let text = |s: &str| ast::Expr::Value(ast::Value::SingleQuotedString(s.to_string()).into());
            **pattern = call("replace", vec![(**pattern).clone(), text("\\"), text("\\\\")]);
            *escape_char = None;
            true
        }
        // (text cast to VARCHAR(3) is cut to three characters)
        ast::Expr::Cast { expr, data_type: ast::DataType::Varchar(Some(ast::CharacterLength::IntegerLength { length, .. })) | ast::DataType::CharacterVarying(Some(ast::CharacterLength::IntegerLength { length, .. })), .. } => {
            let n = ast::Expr::Value(ast::Value::Number(length.to_string(), false).into());
            let whole = ast::Expr::Cast { kind: ast::CastKind::Cast, expr: expr.clone(), data_type: ast::DataType::Varchar(None), format: None };
            *e = call("left", vec![whole, n]);
            true
        }
        // (the planner's `^` is XOR)
        ast::Expr::BinaryOp { left, op: ast::BinaryOperator::PGExp, right } => {
            let double = |x: &ast::Expr| ast::Expr::Cast { kind: ast::CastKind::Cast, expr: Box::new(ast::Expr::Nested(Box::new(x.clone()))), data_type: ast::DataType::Double(ast::ExactNumberInfo::None), format: None };
            *e = call("power", vec![double(left), double(right)]);
            true
        }
        // `'\\x00ff'::bytea`: the planner would take the text's own bytes
        ast::Expr::Cast { expr, data_type: ast::DataType::Bytea, .. } => {
            let ast::Expr::Value(v) = expr.as_ref() else { return false };
            let ast::Value::SingleQuotedString(s) = &v.value else { return false };
            let Ok(b) = crate::copy::bytea(s) else {
                *e = call("pg_no_list", vec![ast::Expr::Value(ast::Value::SingleQuotedString(s.clone()).into())]);
                return true;
            };
            *e = ast::Expr::Value(ast::Value::HexStringLiteral(b.iter().map(|b| format!("{b:02x}")).collect()).into());
            true
        }
        // `x = ANY (list)`: the planner's own forms take NULL for a value like others. Plain lists
        // of constants stay: there an index is found
        ast::Expr::AnyOp { .. } | ast::Expr::AllOp { .. } if matches!(e, ast::Expr::AnyOp { right, .. } | ast::Expr::AllOp { right, .. } if !matches!(**right, ast::Expr::Subquery(_))) => {
            let is_any = matches!(e, ast::Expr::AnyOp { .. });
            let (ast::Expr::AnyOp { left, compare_op, right, .. } | ast::Expr::AllOp { left, compare_op, right }) = &mut *e else { return false };
            let constants = !matches!(**right, ast::Expr::Value(_)) && ast::visit_expressions(right.as_ref(), |e| match e {
                ast::Expr::Identifier(_) | ast::Expr::CompoundIdentifier(_) => ControlFlow::Break(()),
                ast::Expr::Value(v) if v.value == ast::Value::Null => ControlFlow::Break(()),
                _ => ControlFlow::Continue(()),
            }).is_continue();
            if constants {
                return false;
            }
            // `id = ANY ('{1,2}')`: the same as IN, which finds its index
            if let ast::Expr::Value(v) = right.as_ref()
                && let ast::Value::SingleQuotedString(s) = &v.value
                && let Some(items) = list_items(s).filter(|l| !l.is_empty())
                && matches!((&*compare_op, is_any), (ast::BinaryOperator::Eq, true) | (ast::BinaryOperator::NotEq, false))
            {
                let list = items.into_iter().map(|x| ast::Expr::Value(x.map_or(ast::Value::Null, ast::Value::SingleQuotedString).into())).collect();
                let expr = left.clone();
                let negated = !is_any;
                *e = ast::Expr::InList { expr, list, negated };
                return true;
            }
            let op = ast::Expr::Value(ast::Value::SingleQuotedString(compare_op.to_string()).into());
            let args = vec![op, (**left).clone(), (**right).clone()];
            *e = call(if is_any { "pg_any" } else { "pg_all" }, args);
            true
        }
        // `'{1,2}'::int[]`, as drivers send lists
        ast::Expr::Cast { expr, data_type: ast::DataType::Array(ast::ArrayElemTypeDef::SquareBracket(of, size)), .. } => {
            let mut inner = expr.as_ref();
            while let ast::Expr::Nested(x) = inner {
                inner = x;
            }
            let text = match inner {
                ast::Expr::Value(v) => match &v.value {
                    ast::Value::SingleQuotedString(s) => s.clone(),
                    _ => return false,
                },
                _ => return false,
            };
            let Some(items) = list_items(&text) else {
                *e = call("pg_no_list", vec![ast::Expr::Value(ast::Value::SingleQuotedString(text).into())]);
                return true;
            };
            let item = |x: Option<String>| ast::Expr::Cast { kind: ast::CastKind::Cast, expr: Box::new(ast::Expr::Value(x.map_or(ast::Value::Null, ast::Value::SingleQuotedString).into())), data_type: (**of).clone(), format: None };
            let empty = items.is_empty();
            let to = ast::DataType::Array(ast::ArrayElemTypeDef::SquareBracket(of.clone(), *size));
            let list = call("make_array", items.into_iter().map(item).collect());
            *e = if empty { ast::Expr::Cast { kind: ast::CastKind::Cast, expr: Box::new(list), data_type: to, format: None } } else { list };
            true
        }
        ast::Expr::Cast { expr, data_type, .. } => {
            let f = match data_type.to_string().to_ascii_uppercase().as_str() {
                "JSON" | "JSONB" => "pg_json",
                "UUID" => "pg_uuid",
                "REGCLASS" => return false,
                _ => return false,
            };
            *e = call(f, vec![(**expr).clone()]);
            true
        }
        // (DataFusion reads the text again in a dialect without this one)
        ast::Expr::BinaryOp { left, op: ast::BinaryOperator::Question, right } => {
            *e = call("pg_json_has", vec![(**left).clone(), (**right).clone()]);
            true
        }
        ast::Expr::Function(f) => {
            let name = f.name.0.last().map(|x| x.to_string().to_ascii_lowercase()).unwrap_or_default();
            let ast::FunctionArguments::List(l) = &mut f.args else { return false };
            match name.as_str() {
                // (the planner's are unsigned, which PostgreSQL does not have)
                "array_length" | "cardinality" | "array_position" | "array_ndims" => {
                    // (an empty array has no length)
                    let none = f.name.to_string().eq_ignore_ascii_case("array_length");
                    *e = ast::Expr::Cast { kind: ast::CastKind::Cast, expr: Box::new(e.clone()), data_type: ast::DataType::Int(None), format: None };
                    if none {
                        *e = call("nullif", vec![e.clone(), ast::Expr::Value(ast::Value::Number("0".into(), false).into())]);
                    }
                    return true;
                }
                // (a format with % is DataFusion's own)
                "to_char" if l.args.len() == 2 && !l.args[1].to_string().contains('%') => {
                    f.name = ast::ObjectName::from(vec![ast::Ident::new("pg_to_char")]);
                    true
                }
                "variance" => {
                    f.name = ast::ObjectName::from(vec![ast::Ident::new("var_samp")]);
                    true
                }
                "gen_random_uuid" | "uuid_generate_v4" => {
                    *e = call("pg_uuid", vec![call("uuid", vec![])]);
                    true
                }
                "nextval" | "currval" | "setval" | "lastval" => {
                    let mut args: Vec<ast::Expr> = l
                        .args
                        .iter()
                        .filter_map(|a| match a {
                            // 'name'::regclass
                            ast::FunctionArg::Unnamed(ast::FunctionArgExpr::Expr(ast::Expr::Cast { expr, .. })) => Some((**expr).clone()),
                            ast::FunctionArg::Unnamed(ast::FunctionArgExpr::Expr(x)) => Some(x.clone()),
                            _ => None,
                        })
                        .collect();
                    args.insert(0, ast::Expr::Value(ast::Value::Number(session().to_string(), false).into()));
                    *e = call(&format!("pg_{name}"), args);
                    true
                }
                "jsonb_agg" | "json_agg" => {
                    let mut inner = f.clone();
                    inner.name = ast::ObjectName::from(vec![ast::Ident::new("array_agg")]);
                    // (a list does not remember that its texts are JSON: each is made JSON first)
                    if let ast::FunctionArguments::List(l) = &mut inner.args
                        && let Some(ast::FunctionArg::Unnamed(ast::FunctionArgExpr::Expr(x))) = l.args.first_mut()
                    {
                        *x = call("to_jsonb", vec![x.clone()]);
                    }
                    *e = call("pg_json_list", vec![ast::Expr::Function(inner)]);
                    true
                }
                _ => false,
            }
        }
        _ => false,
    }
}

pub type Run = dyn Fn(&[ScalarValue], &[FieldRef]) -> Result<ScalarValue, String> + Send + Sync;

/// A function by rows.
struct Fun {
    name: std::borrow::Cow<'static, str>,
    gives: DataType,
    mark: Option<&'static str>,
    signature: Signature,
    /// Runs with NULLs too; otherwise a NULL gives NULL.
    nulls: bool,
    run: Arc<Run>,
}

impl std::fmt::Debug for Fun {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "{}", self.name)
    }
}
impl PartialEq for Fun {
    fn eq(&self, o: &Self) -> bool {
        self.name == o.name
    }
}
impl Eq for Fun {}
impl std::hash::Hash for Fun {
    fn hash<H: std::hash::Hasher>(&self, h: &mut H) {
        self.name.hash(h)
    }
}

impl ScalarUDFImpl for Fun {
    fn name(&self) -> &str {
        &self.name
    }
    fn signature(&self) -> &Signature {
        &self.signature
    }
    fn return_type(&self, _: &[DataType]) -> DFResult<DataType> {
        Ok(self.gives.clone())
    }
    fn return_field_from_args(&self, _: ReturnFieldArgs) -> DFResult<FieldRef> {
        let f = Field::new(self.name.to_string(), self.gives.clone(), true);
        Ok(Arc::new(match self.mark {
            Some(m) => marked(f, m),
            None => f,
        }))
    }
    fn invoke_with_args(&self, a: ScalarFunctionArgs) -> DFResult<ColumnarValue> {
        // (what gives a new value each time runs for each row, whatever its arguments)
        let constant = self.signature.volatility != Volatility::Volatile && a.args.iter().all(|x| matches!(x, ColumnarValue::Scalar(_)));
        let n = if constant { 1 } else { a.number_rows };
        let mut out = Vec::with_capacity(n);
        for i in 0..n {
            let args = a.args.iter().map(|x| match x {
                ColumnarValue::Scalar(s) => Ok(s.clone()),
                ColumnarValue::Array(v) => ScalarValue::try_from_array(v, i),
            });
            let args = args.collect::<DFResult<Vec<_>>>()?;
            let v = if !self.nulls && args.iter().any(ScalarValue::is_null) { ScalarValue::Null } else { (self.run)(&args, &a.arg_fields).or_else(|e| exec_err!("{e}"))? };
            out.push(if v.is_null() { ScalarValue::try_from(&self.gives)? } else { v });
        }
        if constant {
            return Ok(ColumnarValue::Scalar(out.remove(0)));
        }
        Ok(ColumnarValue::Array(if out.is_empty() { datafusion::arrow::array::new_empty_array(&self.gives) } else { ScalarValue::iter_to_array(out)? }))
    }
}

/// A function of the user's, called for each row, NULLs too.
pub fn function(name: String, gives: DataType, mark: Option<&'static str>, run: Arc<Run>) -> ScalarUDF {
    let signature = Signature::one_of(vec![TypeSignature::Nullary, TypeSignature::VariadicAny], Volatility::Volatile);
    ScalarUDF::new_from_impl(Fun { name: name.into(), gives, mark, signature, nulls: true, run })
}

/// Year, month and day of a day since 1970 (Gregorian).
fn civil(days: i64) -> (i64, u32, u32) {
    let z = days + 719_468;
    let (era, e) = (z.div_euclid(146_097), z.rem_euclid(146_097));
    let y = (e - e / 1460 + e / 36_524 - e / 146_096) / 365;
    let n = e - (365 * y + y / 4 - y / 100);
    let k = (5 * n + 2) / 153;
    let m = if k < 10 { k + 3 } else { k - 9 };
    (y + era * 400 + (m <= 2) as i64, m as u32, (n - (153 * k + 2) / 5 + 1) as u32)
}

/// A time in PostgreSQL's patterns. What is not known is an error, never left standing.
fn to_char(v: &ScalarValue, format: &str) -> Result<String, String> {
    use datafusion::arrow::datatypes::TimeUnit;
    if !matches!(v.data_type(), DataType::Timestamp(..) | DataType::Date32 | DataType::Date64) {
        return Err(format!("to_char: only dates and timestamps are supported, not {}", v.data_type()));
    }
    let ScalarValue::TimestampMicrosecond(Some(us), _) = v.cast_to(&DataType::Timestamp(TimeUnit::Microsecond, None)).map_err(|e| e.to_string())? else { return Err("to_char: no time".into()) };
    let (days, us) = (us.div_euclid(86_400_000_000), us.rem_euclid(86_400_000_000));
    let (year, m, d) = civil(days);
    let (sec, us) = ((us / 1_000_000) as u32, us % 1_000_000);
    let (hour, minute, second) = (sec / 3600, sec / 60 % 60, sec % 60);
    let weekday = (days + 4).rem_euclid(7) as u32; // 0: Sunday
    let first = |y: i64| (0..=366).map(|b| days - b).find(|x| civil(*x) == (y, 1, 1));
    let of_year = (days - first(year).expect("a year has a first day")) as u32 + 1;
    let iso = (weekday + 6) % 7 + 1;
    // the week of this day's Thursday
    let thursday = days + 4 - iso as i64;
    let in_year = (0..366).find(|b| civil(thursday - b).1 == 1 && civil(thursday - b).2 == 1).unwrap_or(0) as u32;
    let week = in_year / 7 + 1;
    const MONTHS: [&str; 12] = ["January", "February", "March", "April", "May", "June", "July", "August", "September", "October", "November", "December"];
    const DAYS: [&str; 7] = ["Sunday", "Monday", "Tuesday", "Wednesday", "Thursday", "Friday", "Saturday"];
    let (month, day) = (MONTHS[m as usize - 1], DAYS[weekday as usize]);
    let h12 = if hour % 12 == 0 { 12 } else { hour % 12 };
    let half = if hour < 12 { "am" } else { "pm" };
    let mut out = String::new();
    let mut rest = format;
    while let Some(c) = rest.chars().next() {
        if c == '"' {
            let (inside, after) = rest[1..].split_once('"').ok_or("to_char: a quote is not closed")?;
            out += inside;
            rest = after;
            continue;
        }
        if !c.is_ascii_alphabetic() {
            out.push(c);
            rest = &rest[c.len_utf8()..];
            continue;
        }
        let bare = rest.strip_prefix("FM").or(rest.strip_prefix("fm"));
        let from = bare.unwrap_or(rest);
        let up = from.to_ascii_uppercase();
        let number = |n: u32, w: usize| if bare.is_some() { n.to_string() } else { format!("{n:0w$}") };
        // names: as the pattern is written, filled up to nine places unless FM
        let cased = |s: &str, p: &str| match p {
            _ if p.chars().all(|c| c.is_ascii_uppercase()) => s.to_uppercase(),
            _ if p.starts_with(|c: char| c.is_ascii_uppercase()) => s.to_string(),
            _ => s.to_lowercase(),
        };
        let long = |s: &str, p: &str| if bare.is_some() { cased(s, p) } else { format!("{:9}", cased(s, p)) };
        let known = ["YYYY", "MONTH", "HH24", "HH12", "SSSS", "DDD", "DAY", "MON", "YYY", "YY", "MM", "DD", "DY", "HH", "MI", "SS", "MS", "US", "AM", "PM", "IW", "ID", "Y", "D", "Q"];
        let p = known.into_iter().find(|p| up.starts_with(p)).ok_or_else(|| format!("to_char: pattern \"{from}\" is not supported"))?;
        let written = &from[..p.len()];
        let year = year.unsigned_abs() as u32;
        out += &match p {
            "YYYY" => number(year, 4),
            "YYY" => number(year % 1000, 3),
            "YY" => number(year % 100, 2),
            "Y" => number(year % 10, 1),
            "MONTH" => long(month, written),
            "MON" => cased(&month[..3], written),
            "MM" => number(m, 2),
            "DAY" => long(day, written),
            "DY" => cased(&day[..3], written),
            "DDD" => number(of_year, 3),
            "DD" => number(d, 2),
            "D" => (weekday + 1).to_string(),
            "ID" => iso.to_string(),
            "IW" => number(week, 2),
            "Q" => ((m - 1) / 3 + 1).to_string(),
            "HH24" => number(hour, 2),
            "HH12" | "HH" => number(h12, 2),
            "MI" => number(minute, 2),
            "SSSS" => sec.to_string(),
            "SS" => number(second, 2),
            "MS" => format!("{:03}", us / 1000),
            "US" => format!("{:06}", us),
            _ => cased(half, if written.starts_with(|c: char| c.is_ascii_uppercase()) { "AM" } else { "am" }),
        };
        rest = &from[p.len()..];
        if ["TH", "th", "SP"].iter().any(|x| rest.starts_with(x)) {
            return Err(format!("to_char: \"{}\" after {p} is not supported", &rest[..2]));
        }
    }
    Ok(out)
}

fn quoted(v: &ScalarValue, how: char) -> Result<String, String> {
    let s = text(v)?;
    let plain = !s.is_empty() && s.chars().all(|c| c.is_ascii_lowercase() || c.is_ascii_digit() || c == '_') && !s.starts_with(|c: char| c.is_ascii_digit());
    Ok(match how {
        'I' if plain && !RESERVED.contains(&s.as_str()) => s,
        'I' => format!("\"{}\"", s.replace('"', "\"\"")),
        _ => format!("'{}'", s.replace('\'', "''")),
    })
}

const RESERVED: &[&str] = &["all", "and", "any", "as", "asc", "case", "cast", "check", "column", "constraint", "create", "default", "desc", "distinct", "do", "else", "end", "except", "false", "for", "foreign", "from", "grant", "group", "having", "in", "into", "limit", "not", "null", "offset", "on", "only", "or", "order", "primary", "references", "select", "table", "then", "to", "true", "union", "unique", "user", "using", "when", "where", "window", "with"];

/// `format('%s %I %L', ..)`.
fn formatted(a: &[ScalarValue]) -> Result<ScalarValue, String> {
    if a.first().is_none_or(ScalarValue::is_null) {
        return Ok(ScalarValue::Null);
    }
    let (f, mut out, mut n) = (text(&a[0])?, String::new(), 0);
    let mut it = f.chars();
    while let Some(c) = it.next() {
        if c != '%' {
            out.push(c);
            continue;
        }
        let k = it.next().ok_or("unterminated format() type specifier")?;
        if k == '%' {
            out.push('%');
            continue;
        }
        n += 1;
        let v = a.get(n).ok_or("too few arguments for format()")?;
        match k {
            's' if v.is_null() => {}
            's' => out += &text(v)?,
            'I' if v.is_null() => return Err("null values cannot be formatted as an SQL identifier".into()),
            'L' if v.is_null() => out += "NULL",
            'I' | 'L' => out += &quoted(v, k)?,
            k => return Err(format!("format(): %{k} is not supported (%s, %I, %L and %% are)")),
        }
    }
    Ok(ScalarValue::from(out))
}

fn text(v: &ScalarValue) -> Result<String, String> {
    match v.cast_to(&DataType::Utf8).map_err(|e| e.to_string())? {
        ScalarValue::Utf8(Some(s)) => Ok(s),
        _ => Err("text expected".into()),
    }
}

fn int(v: &ScalarValue) -> Result<i64, String> {
    match v.cast_to(&DataType::Int64).map_err(|e| e.to_string())? {
        ScalarValue::Int64(Some(s)) => Ok(s),
        _ => Err("a whole number expected".into()),
    }
}

fn doc(v: &ScalarValue) -> Result<Json, String> {
    json::parse(&text(v)?)
}

fn is_json(f: &Field) -> bool {
    f.metadata().get(MARK).is_some_and(|m| m == JSONB)
}

/// Any value as JSON.
pub fn to_json(v: &ScalarValue, f: Option<&Field>) -> Result<Json, String> {
    use datafusion::arrow::array::Array;
    if v.is_null() {
        return Ok(Json::Null);
    }
    let list = match v {
        ScalarValue::List(l) => Some(l.value(0)),
        ScalarValue::LargeList(l) => Some(l.value(0)),
        _ => None,
    };
    if let Some(l) = list {
        let inner = match v.data_type() {
            DataType::List(f) | DataType::LargeList(f) => f,
            _ => return Err("a list expected".into()),
        };
        // (the mark of a list's values may be on the list)
        let of = f.filter(|f| is_json(f)).unwrap_or(&inner);
        return (0..l.len()).map(|i| to_json(&ScalarValue::try_from_array(&l, i).map_err(|e| e.to_string())?, Some(of))).collect::<Result<_, _>>().map(Json::List);
    }
    if f.is_some_and(is_json) {
        return doc(v);
    }
    let t = v.data_type();
    Ok(match v {
        ScalarValue::Boolean(Some(b)) => Json::Bool(*b),
        _ if t.is_numeric() => json::parse(&text(v)?).or_else(|_| text(v).map(Json::Text))?,
        _ if matches!(t, DataType::Timestamp(..)) => Json::Text(text(v)?.replace(' ', "T")),
        _ => Json::Text(text(v)?),
    })
}

fn say(j: Option<&Json>) -> ScalarValue {
    ScalarValue::Utf8(j.map(|j| j.to_string()))
}

fn step(j: &Json, k: &ScalarValue) -> Result<Option<Json>, String> {
    let place = k.data_type().is_integer();
    Ok(match j {
        Json::Map(_) if place => None,
        Json::List(_) if !place => None,
        j => j.get(&text(k)?).cloned(),
    })
}

fn along(j: &Json, path: &[String]) -> Option<Json> {
    path.iter().try_fold(j, |j, k| j.get(k)).cloned()
}

pub fn register(ctx: &SessionContext) -> DFResult<()> {
    let mut own = ctx.clone(); // (the same context: clones share it)
    let add = |name: &'static str, gives: DataType, mark: Option<&'static str>, volatility: Volatility, nulls: bool, run: Arc<Run>| {
        let signature = Signature::one_of(vec![TypeSignature::Nullary, TypeSignature::VariadicAny], volatility);
        ctx.register_udf(ScalarUDF::new_from_impl(Fun { name: name.into(), gives, mark, signature, nulls, run }));
    };
    use DataType::{Boolean, Int32, Utf8};
    let fixed = Volatility::Immutable;
    let j = Some(JSONB);
    add("pg_json", Utf8, j, fixed, false, Arc::new(|a, _| Ok(say(Some(&doc(&a[0])?)))));
    add("quote_ident", Utf8, None, fixed, false, Arc::new(|a, _| Ok(ScalarValue::from(quoted(&a[0], 'I')?))));
    add("quote_literal", Utf8, None, fixed, false, Arc::new(|a, _| Ok(ScalarValue::from(quoted(&a[0], 'L')?))));
    add("quote_nullable", Utf8, None, fixed, true, Arc::new(|a, _| Ok(ScalarValue::from(if a[0].is_null() { "NULL".into() } else { quoted(&a[0], 'L')? }))));
    add("pg_no_list", Utf8, None, Volatility::Volatile, false, Arc::new(|a, _| {
        let t = text(&a[0])?;
        Err(if t.trim_start().starts_with("{{") { format!("lists of lists are not supported: \"{t}\"") } else { format!("invalid input syntax: malformed array literal: \"{t}\"") })
    }));
    use datafusion::arrow::datatypes::{IntervalMonthDayNanoType, IntervalUnit};
    add("pg_interval_times", DataType::Interval(IntervalUnit::MonthDayNano), None, fixed, false, Arc::new(|a, _| {
        let whole = a[0].cast_to(&DataType::Interval(IntervalUnit::MonthDayNano)).map_err(|e| e.to_string())?;
        let ScalarValue::IntervalMonthDayNano(Some(v)) = whole else { return Err("an interval is expected".into()) };
        let ScalarValue::Float64(Some(n)) = a[1].cast_to(&DataType::Float64).map_err(|e| e.to_string())? else { return Err("a number is expected".into()) };
        // (what is left of a month counts as days of 30, what is left of a day as hours)
        let months = v.months as f64 * n;
        let days = v.days as f64 * n + months.fract() * 30.0;
        let nanos = v.nanoseconds as f64 * n + days.fract() * 86_400e9;
        if !months.is_finite() || months.abs() > i32::MAX as f64 || days.abs() > i32::MAX as f64 || nanos.abs() > i64::MAX as f64 {
            return Err("interval out of range".into());
        }
        // (whole numbers of nanoseconds stay exact)
        let exact = if n.fract() == 0.0 && v.nanoseconds.checked_mul(n as i64).is_some() { v.nanoseconds * n as i64 } else { nanos.round() as i64 };
        Ok(ScalarValue::IntervalMonthDayNano(Some(IntervalMonthDayNanoType::make_value(months.trunc() as i32, days.trunc() as i32, exact))))
    }));
    add("pg_to_char", Utf8, None, fixed, false, Arc::new(|a, _| to_char(&a[0], &text(&a[1])?).map(ScalarValue::from)));
    add("format", Utf8, None, fixed, true, Arc::new(|a, _| formatted(a)));
    add("pg_uuid", Utf8, Some(UUID), fixed, false, Arc::new(|a, _| Ok(ScalarValue::from(json::uuid(&text(&a[0])?)?))));
    add("pg_json_list", Utf8, j, fixed, false, Arc::new(|a, _| {
        use datafusion::arrow::array::Array;
        let ScalarValue::List(l) = &a[0] else { return Err("a list is needed".into()) };
        let items = l.value(0);
        let one = |i| ScalarValue::try_from_array(&items, i).map_err(|e| e.to_string()).and_then(|v| if v.is_null() { Ok("null".into()) } else { text(&v) });
        let all = (0..items.len()).map(one).collect::<Result<Vec<String>, String>>()?;
        Ok(say(Some(&doc(&ScalarValue::from(format!("[{}]", all.join(","))))?)))
    }));
    add("to_jsonb", Utf8, j, fixed, false, Arc::new(|a, f| Ok(say(Some(&to_json(&a[0], f.first().map(|f| &**f))?)))));
    add("to_json", Utf8, j, fixed, false, Arc::new(|a, f| Ok(say(Some(&to_json(&a[0], f.first().map(|f| &**f))?)))));
    add("pg_json_get", Utf8, j, fixed, false, Arc::new(|a, _| Ok(say(step(&doc(&a[0])?, &a[1])?.as_ref()))));
    add("pg_json_get_text", Utf8, None, fixed, false, Arc::new(|a, _| Ok(ScalarValue::Utf8(step(&doc(&a[0])?, &a[1])?.and_then(|j| j.plain())))));
    let path = |v: &ScalarValue| json::path(&text(v)?).ok_or_else(|| "a path is written '{a,b}'".to_string());
    add("pg_json_path", Utf8, j, fixed, false, Arc::new(move |a, _| Ok(say(along(&doc(&a[0])?, &path(&a[1])?).as_ref()))));
    add("pg_json_path_text", Utf8, None, fixed, false, Arc::new(move |a, _| Ok(ScalarValue::Utf8(along(&doc(&a[0])?, &path(&a[1])?).and_then(|j| j.plain())))));
    for (n, plain) in [("jsonb_extract_path", false), ("jsonb_extract_path_text", true), ("json_extract_path", false), ("json_extract_path_text", true)] {
        add(n, Utf8, if plain { None } else { j }, fixed, false, Arc::new(move |a, _| {
            let v = along(&doc(&a[0])?, &a[1..].iter().map(text).collect::<Result<Vec<_>, _>>()?);
            Ok(if plain { ScalarValue::Utf8(v.and_then(|j| j.plain())) } else { say(v.as_ref()) })
        }));
    }
    add("pg_json_contains", Boolean, None, fixed, false, Arc::new(|a, _| Ok(ScalarValue::from(doc(&a[0])?.contains(&doc(&a[1])?)))));
    add("pg_json_has", Boolean, None, fixed, false, Arc::new(|a, _| {
        let k = text(&a[1])?;
        Ok(ScalarValue::from(match doc(&a[0])? {
            Json::Map(m) => m.iter().any(|x| x.0 == k),
            Json::List(v) => v.contains(&Json::Text(k)),
            Json::Text(t) => t == k,
            _ => false,
        }))
    }));
    add("pg_json_join", Utf8, j, fixed, false, Arc::new(|a, _| Ok(say(Some(&doc(&a[0])?.join(doc(&a[1])?))))));
    add("pg_json_without", Utf8, j, fixed, false, Arc::new(|a, _| Ok(say(Some(&doc(&a[0])?.without(&text(&a[1])?))))));
    for n in ["jsonb_typeof", "json_typeof"] {
        add(n, Utf8, None, fixed, false, Arc::new(|a, _| {
            Ok(ScalarValue::from(match doc(&a[0])? {
                Json::Null => "null",
                Json::Bool(_) => "boolean",
                Json::Num(_) => "number",
                Json::Text(_) => "string",
                Json::List(_) => "array",
                Json::Map(_) => "object",
            }))
        }));
    }
    for n in ["jsonb_array_length", "json_array_length"] {
        add(n, Int32, None, fixed, false, Arc::new(|a, _| match doc(&a[0])? {
            Json::List(v) => Ok(ScalarValue::Int32(Some(v.len() as i32))),
            _ => Err("cannot get array length of a non-array".into()),
        }));
    }
    for n in ["jsonb_build_object", "json_build_object"] {
        add(n, Utf8, j, fixed, true, Arc::new(|a, f| {
            if a.len() % 2 != 0 {
                return Err("argument list must have even number of elements".into());
            }
            let parts = (0..a.len() / 2).map(|i| if a[2 * i].is_null() { Err("argument of jsonb_build_object: key must not be null".to_string()) } else { Ok((text(&a[2 * i])?, to_json(&a[2 * i + 1], Some(&f[2 * i + 1]))?)) });
            Ok(say(Some(&json::map(parts.collect::<Result<_, _>>()?))))
        }));
    }
    for n in ["jsonb_build_array", "json_build_array"] {
        add(n, Utf8, j, fixed, true, Arc::new(|a, f| Ok(say(Some(&Json::List(a.iter().zip(f).map(|(v, f)| to_json(v, Some(f))).collect::<Result<_, _>>()?))))));
    }
    add("jsonb_set", Utf8, j, fixed, false, Arc::new(move |a, _| {
        let create = !matches!(a.get(3), Some(ScalarValue::Boolean(Some(false))));
        Ok(say(Some(&doc(&a[0])?.set(&path(&a[1])?, &doc(&a[2])?, create))))
    }));
    super::arrays::Lists::all().for_each(|f| ctx.register_udf(ScalarUDF::new_from_impl(f)));
    // (before the others: theirs take `list || '{a}'` for one more value, and NULL for equal to NULL)
    let state = ctx.state_ref();
    let mut state = state.write();
    let mut planners: Vec<Arc<dyn ExprPlanner>> = vec![Arc::new(Planner)];
    planners.extend(state.expr_planners().iter().cloned());
    *state = datafusion::execution::SessionStateBuilder::new_from_existing(state.clone()).with_expr_planners(planners).build();
    Ok(())
}

/// `nextval` and its kin; their first argument is the connection.
pub fn register_sequences(ctx: &SessionContext, store: &Arc<Store>) {
    let add = |name: &'static str, run: Arc<Run>| {
        ctx.register_udf(ScalarUDF::new_from_impl(Fun { name: name.into(), gives: DataType::Int64, mark: None, signature: Signature::one_of(vec![TypeSignature::Nullary, TypeSignature::VariadicAny], Volatility::Volatile), nulls: false, run }));
    };
    fn plain(v: &ScalarValue) -> Result<String, String> {
        let t = text(v)?;
        let t = t.rsplit_once('.').map_or(t.as_str(), |x| x.1);
        Ok(match t.strip_prefix('"').and_then(|x| x.strip_suffix('"')) {
            Some(q) => q.replace("\"\"", "\""),
            None => t.to_lowercase(),
        })
    }
    fn took(session: i64, name: &str, v: i64) {
        if session != 0 {
            let mut t = TAKEN.lock().unwrap();
            let m = t.get_or_insert_default().entry(session as u64).or_default();
            m.insert(name.to_string(), v);
            m.insert(String::new(), v);
        }
    }
    let s = store.clone();
    add("pg_nextval", Arc::new(move |a, _| {
        let n = plain(a.get(1).ok_or("nextval: which sequence?")?)?;
        let v = s.next_value(&n)?;
        took(int(&a[0])?, &n, v);
        Ok(ScalarValue::from(v))
    }));
    let s = store.clone();
    add("pg_setval", Arc::new(move |a, _| {
        let (Some(n), Some(v)) = (a.get(1), a.get(2)) else { return Err("setval(sequence, value [, is_called])".into()) };
        let (n, v) = (plain(n)?, int(v)?);
        let called = !matches!(a.get(3), Some(ScalarValue::Boolean(Some(false))));
        s.set_value(&n, v, called)?;
        if called {
            took(int(&a[0])?, &n, v);
        }
        Ok(ScalarValue::from(v))
    }));
    add("pg_currval", Arc::new(|a, _| {
        let n = plain(a.get(1).ok_or("currval: which sequence?")?)?;
        let t = TAKEN.lock().unwrap();
        t.as_ref().and_then(|t| t.get(&(int(&a[0]).ok()? as u64))?.get(&n)).map(|v| ScalarValue::from(*v)).ok_or_else(|| format!("currval of sequence \"{n}\" is not yet defined in this session"))
    }));
    add("pg_lastval", Arc::new(|a, _| {
        let t = TAKEN.lock().unwrap();
        t.as_ref().and_then(|t| t.get(&(int(&a[0]).ok()? as u64))?.get("")).map(|v| ScalarValue::from(*v)).ok_or_else(|| "lastval is not yet defined in this session".to_string())
    }));
}

/// The operators of JSON and UUID values.
#[derive(Debug)]
struct Planner;

impl ExprPlanner for Planner {
    fn plan_binary_op(&self, x: RawBinaryExpr, schema: &DFSchema) -> DFResult<PlannerResult<RawBinaryExpr>> {
        let mark = |e: &Expr| e.to_field(schema).ok().and_then(|f| f.1.metadata().get(MARK).cloned());
        let is_text = |e: &Expr| e.get_type(schema).is_ok_and(|t| matches!(t, DataType::Utf8 | DataType::LargeUtf8 | DataType::Utf8View));
        let kind = |e: &Expr| e.get_type(schema).ok();
        let spans = |e: &Expr| matches!(kind(e), Some(DataType::Interval(_)));
        if x.op == Op::Multiply && spans(&x.left) != spans(&x.right) {
            let (span, n) = if spans(&x.left) { (x.left, x.right) } else { (x.right, x.left) };
            if kind(&n).is_some_and(|t| t.is_numeric()) {
                return Ok(PlannerResult::Planned(udf("pg_interval_times", vec![span, n])));
            }
            return Ok(PlannerResult::Original(RawBinaryExpr { left: span, right: n, op: x.op }));
        }
        // an array beside a text constant: `tags = '{a,b}'`, `tags @> '{a}'`
        let list = |e: &Expr| kind(e).and_then(|t| if let DataType::List(f) | DataType::LargeList(f) = t { Some(f) } else { None });
        let x = match (list(&x.left), list(&x.right)) {
            (Some(f), None) => RawBinaryExpr { right: as_list(x.right, &f)?, ..x },
            (None, Some(f)) => RawBinaryExpr { left: as_list(x.left, &f)?, ..x },
            _ => x,
        };
        if let (Some(_), Some(_)) = (list(&x.left), list(&x.right)) {
            match x.op {
                Op::AtArrow => return Ok(PlannerResult::Planned(udf("pg_list_contains", vec![x.left, x.right]))),
                Op::ArrowAt => return Ok(PlannerResult::Planned(udf("pg_list_contains", vec![x.right, x.left]))),
                Op::PGOverlap => return Ok(PlannerResult::Planned(udf("pg_list_overlap", vec![x.left, x.right]))),
                _ => {}
            }
        }
        // a bytea beside a text constant
        let x = match (kind(&x.left), kind(&x.right)) {
            (Some(DataType::Binary), _) => RawBinaryExpr { right: as_bytes(x.right)?, ..x },
            (_, Some(DataType::Binary)) => RawBinaryExpr { left: as_bytes(x.left)?, ..x },
            _ => x,
        };
        let f = match x.op {
            Op::Arrow => "pg_json_get",
            Op::LongArrow => "pg_json_get_text",
            Op::HashArrow => "pg_json_path",
            Op::HashLongArrow => "pg_json_path_text",
            Op::AtArrow | Op::ArrowAt if is_text(&x.left) && is_text(&x.right) => "pg_json_contains",
            Op::Question => "pg_json_has",
            Op::StringConcat if mark(&x.left).is_some_and(|m| m == JSONB) && mark(&x.right).is_some_and(|m| m == JSONB) => "pg_json_join",
            Op::Minus if mark(&x.left).is_some_and(|m| m == JSONB) => "pg_json_without",
            // a constant is compared in the form the column's values have
            Op::Eq | Op::NotEq => {
                let (l, r) = (mark(&x.left), mark(&x.right));
                let form = |e: Expr, m: Option<String>| match m.as_deref() {
                    Some(JSONB) => udf("pg_json", vec![e]),
                    Some(UUID) => udf("pg_uuid", vec![e]),
                    _ => e,
                };
                return Ok(PlannerResult::Original(match (l, r) {
                    (Some(m), None) if matches!(x.right, Expr::Literal(..)) => RawBinaryExpr { right: form(x.right, Some(m)), ..x },
                    (None, Some(m)) if matches!(x.left, Expr::Literal(..)) => RawBinaryExpr { left: form(x.left, Some(m)), ..x },
                    _ => x,
                }));
            }
            _ => return Ok(PlannerResult::Original(x)),
        };
        let args = if x.op == Op::ArrowAt { vec![x.right, x.left] } else { vec![x.left, x.right] };
        Ok(PlannerResult::Planned(udf(f, args)))
    }
}

fn as_bytes(e: Expr) -> DFResult<Expr> {
    let Expr::Literal(ScalarValue::Utf8(Some(s)) | ScalarValue::LargeUtf8(Some(s)) | ScalarValue::Utf8View(Some(s)), _) = &e else { return Ok(e) };
    match crate::copy::bytea(s) {
        Ok(b) => Ok(Expr::Literal(ScalarValue::Binary(Some(b)), None)),
        Err((_, m)) => exec_err!("{m}"),
    }
}

/// A text constant as the array it writes; anything else stays.
fn as_list(e: Expr, f: &FieldRef) -> DFResult<Expr> {
    let Expr::Literal(ScalarValue::Utf8(Some(s)) | ScalarValue::LargeUtf8(Some(s)) | ScalarValue::Utf8View(Some(s)), _) = &e else { return Ok(e) };
    if !s.trim_start().starts_with('{') {
        return Ok(e); // (`tags || 'x'`: one more value)
    }
    let Some(items) = list_items(s) else { return exec_err!("malformed array literal: \"{s}\"") };
    let v = items.into_iter().map(|x| ScalarValue::Utf8(x).cast_to(f.data_type())).collect::<DFResult<Vec<_>>>()?;
    Ok(Expr::Literal(ScalarValue::List(ScalarValue::new_list_nullable(&v, f.data_type())), None))
}

/// A call of one of the functions above, from where no context is at hand.
fn udf(name: &'static str, args: Vec<Expr>) -> Expr {
    static ALL: std::sync::OnceLock<HashMap<String, Arc<ScalarUDF>>> = std::sync::OnceLock::new();
    let all = ALL.get_or_init(|| {
        let ctx = SessionContext::new();
        register(&ctx).expect("own functions");
        ctx.state().scalar_functions().iter().filter(|f| f.0.starts_with("pg_")).map(|(n, f)| (n.clone(), f.clone())).collect()
    });
    Expr::ScalarFunction(datafusion::logical_expr::expr::ScalarFunction::new_udf(all[name].clone(), args))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn rewrites_from_unnest_and_array_element_update() {
        assert_eq!(
            rewrite_from_unnest("SELECT id, u FROM items t, unnest(t.tags) AS u WHERE id > 1").unwrap(),
            "SELECT id, unnest(t.tags) AS u FROM items t WHERE id > 1"
        );
        assert_eq!(
            rewrite_from_unnest("SELECT id, u FROM items t CROSS JOIN LATERAL unnest(t.tags) AS u").unwrap(),
            "SELECT id, unnest(t.tags) AS u FROM items t"
        );
        assert_eq!(
            rewrite_update_array_elem("UPDATE items SET tags[2] = 'new' WHERE id = 7").unwrap(),
            "UPDATE items SET tags = array_concat(CASE WHEN (2) <= 1 THEN [] ELSE array_slice(tags, 1, (2) - 1) END, ['new'], CASE WHEN (2) >= array_length(tags) THEN [] ELSE array_slice(tags, (2) + 1, array_length(tags)) END) WHERE id = 7"
        );
    }
}

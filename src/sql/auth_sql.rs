//! SQL user/role management (`CREATE USER|ROLE`, `ALTER ROLE`, `DROP ROLE`, `GRANT`, `REVOKE`)
//! and per-table privilege enforcement.

use std::ops::ControlFlow;
use std::sync::Arc;

use datafusion::sql::sqlparser::ast::{
    self, Statement, visit_relations,
};

use crate::rows::auth::{Acl, AuthOp, PRIV_ALL, PRIV_CREATE, PRIV_DELETE, PRIV_INSERT, PRIV_REFERENCES, PRIV_SELECT, PRIV_TRUNCATE, PRIV_UPDATE, PUBLIC_ROLE, SCHEMA_PUBLIC, User};
use crate::rows::Store;
use super::{SqlError, SqlOutput};

fn unquote(s: &str) -> String {
    let t = s.trim();
    if let Some(inner) = t.strip_prefix('\'').and_then(|x| x.strip_suffix('\'')) {
        inner.replace("''", "'")
    } else if let Some(inner) = t.strip_prefix('"').and_then(|x| x.strip_suffix('"')) {
        inner.replace("\"\"", "\"")
    } else {
        t.to_string()
    }
}

fn norm_ident(s: &str) -> String {
    unquote(s).to_ascii_lowercase()
}

/// A table's name as it is kept: without its schema, in lower case unless it is quoted.
fn norm_table(s: &str) -> Result<String, String> {
    let parts = datafusion::sql::sqlparser::parser::Parser::new(&datafusion::sql::sqlparser::dialect::PostgreSqlDialect {})
        .try_with_sql(s)
        .and_then(|mut p| {
            let n = p.parse_object_name(false)?;
            p.expect_token(&datafusion::sql::sqlparser::tokenizer::Token::EOF)?;
            Ok(n)
        })
        .map_err(|e| format!("{s}: {e}"))?;
    Ok(name_of(&parts))
}

fn name_of(n: &ast::ObjectName) -> String {
    match n.0.last().and_then(|p| p.as_ident()) {
        Some(i) if i.quote_style.is_some() => i.value.clone(),
        Some(i) => i.value.to_ascii_lowercase(),
        None => n.to_string(),
    }
}

/// The role that `ALTER TABLE .. OWNER TO` names, if the user of the statement may name it.
pub fn new_owner(acl: &Acl, o: &ast::Owner) -> Result<String, String> {
    let me = super::functions::user_now();
    let to = match o {
        ast::Owner::Ident(i) if i.quote_style.is_none() => i.value.to_ascii_lowercase(),
        ast::Owner::Ident(i) => i.value.clone(),
        _ => me.clone().ok_or("the owner must be a user of this database, by name")?,
    };
    if acl.user(&to).is_none() {
        return Err(format!("role \"{to}\" does not exist"));
    }
    if let Some(me) = me.filter(|m| !acl.is_superuser(m) && !acl.effective_roles(m).contains(&to.to_ascii_lowercase())) {
        return Err(format!("\u{1}42501\u{1}must be a member of role \"{to}\" ({me} is not)\u{1}"));
    }
    Ok(to)
}

fn parse_privs(list: &str) -> Result<u8, String> {
    let mut bits = 0u8;
    for part in list.split(',') {
        let p = part.trim().to_ascii_uppercase();
        let p = p.strip_suffix(" PRIVILEGES").unwrap_or(&p).trim();
        match p {
            "SELECT" => bits |= PRIV_SELECT,
            "INSERT" => bits |= PRIV_INSERT,
            "UPDATE" => bits |= PRIV_UPDATE,
            "DELETE" => bits |= PRIV_DELETE,
            "REFERENCES" => bits |= PRIV_REFERENCES,
            "TRUNCATE" => bits |= PRIV_TRUNCATE,
            "ALL" => bits |= PRIV_ALL,
            "" => {}
            other => return Err(format!("unsupported privilege: {other}")),
        }
    }
    if bits == 0 {
        return Err("no privileges specified".into());
    }
    Ok(bits)
}

fn done_tag(tag: &str) -> SqlOutput {
    SqlOutput {
        schema: Arc::new(datafusion::arrow::datatypes::Schema::empty()),
        batches: vec![],
        fast_path_aggregates: 0,
        tag: tag.to_string(),
        explain: None,
    }
}

/// Returns true if `sql` looks like a DCL statement handled by [`try_execute`].
pub fn is_dcl(sql: &str) -> bool {
    let first = sql.split_whitespace().next().unwrap_or("").to_ascii_uppercase();
    if matches!(first.as_str(), "GRANT" | "REVOKE") {
        return true;
    }
    if matches!(first.as_str(), "CREATE" | "ALTER" | "DROP") {
        let second = sql.split_whitespace().nth(1).unwrap_or("").to_ascii_uppercase();
        return matches!(second.as_str(), "USER" | "ROLE");
    }
    false
}

/// Executes `CREATE/ALTER/DROP USER|ROLE` and `GRANT/REVOKE` directly against the row store.
/// Returns `None` if `sql` is not one of these statements.
/// `user`: who asks, if it is a user of the database. `tables`: the names of all tables and views.
pub fn try_execute(store: &Arc<Store>, sql: &str, is_admin: bool, user: Option<&str>, tables: &dyn Fn() -> Vec<String>) -> Option<Result<SqlOutput, SqlError>> {
    let trimmed = sql.trim().trim_end_matches(';').trim();
    if !is_dcl(trimmed) {
        return None;
    }
    if !is_admin && !user.is_some_and(|u| own_affair(store, trimmed, u, tables)) {
        return Some(Err(SqlError::Forbidden("permission denied: only superusers or admins may manage roles and privileges".into())));
    }
    let res = run_dcl(store, trimmed, tables).map_err(SqlError::Failed);
    Some(res)
}

/// What a user may do without being a superuser: give others rights on tables that are theirs, and
/// change their own password.
fn own_affair(store: &Store, sql: &str, user: &str, tables: &dyn Fn() -> Vec<String>) -> bool {
    let toks = tokenize_dcl(sql);
    let up: Vec<String> = toks.iter().map(|t| t.to_ascii_uppercase()).collect();
    match up.iter().map(String::as_str).collect::<Vec<_>>().as_slice() {
        ["ALTER", "USER" | "ROLE", _, "PASSWORD", _] | ["ALTER", "USER" | "ROLE", _, "WITH", "PASSWORD", _] => norm_ident(&toks[2]) == user.to_ascii_lowercase(),
        ["GRANT" | "REVOKE", ..] => {
            let Ok(Some(On::Tables(t))) = object_of(&toks, &up, tables) else { return false };
            let acl = store.acl();
            !t.is_empty() && t.iter().all(|t| acl.owns(user, t))
        }
        _ => false,
    }
}

/// What a GRANT or REVOKE of rights is about.
enum On {
    Tables(Vec<String>),
    Schema,
    /// What everyone has here: using the schema, connecting, sequences.
    Open,
}

/// The object between `ON` and `TO`/`FROM`; None: roles are given, not rights.
fn object_of(toks: &[String], up: &[String], tables: &dyn Fn() -> Vec<String>) -> Result<Option<On>, String> {
    let kw = if up[0] == "GRANT" { "TO" } else { "FROM" };
    let Some(end) = up.iter().rposition(|t| t == kw) else { return Ok(None) };
    let Some(on) = up[..end].iter().position(|t| t == "ON") else { return Ok(None) };
    let (obj, raw) = (&up[on + 1..end], &toks[on + 1..end]);
    let public = |s: Option<&String>| match s.map(|s| norm_ident(s)) {
        Some(s) if s == "public" => Ok(()),
        s => Err(format!("schema \"{}\" does not exist", s.unwrap_or_default())),
    };
    Ok(Some(match obj.iter().map(String::as_str).collect::<Vec<_>>().as_slice() {
        ["ALL", "TABLES", "IN", "SCHEMA", ..] => {
            public(raw.get(4))?;
            On::Tables(tables())
        }
        ["ALL", "SEQUENCES", "IN", "SCHEMA", ..] => {
            public(raw.get(4))?;
            On::Open
        }
        ["SCHEMA", ..] => {
            public(raw.get(1))?;
            On::Schema
        }
        ["SEQUENCE" | "DATABASE", ..] => On::Open,
        [first, ..] => {
            let there = tables();
            let mut of = Vec::new();
            for t in raw[(*first == "TABLE") as usize..].split(|t| t == ",") {
                let n = norm_table(&t.join(" "))?;
                if !there.contains(&n) {
                    return Err(format!("relation \"{n}\" does not exist"));
                }
                of.push(n);
            }
            On::Tables(of)
        }
        [] => return Err("missing table name".into()),
    }))
}

fn tokenize_dcl(s: &str) -> Vec<String> {
    let mut out = Vec::new();
    let chars: Vec<char> = s.chars().collect();
    let mut i = 0;
    while i < chars.len() {
        while i < chars.len() && chars[i].is_whitespace() {
            i += 1;
        }
        if i >= chars.len() {
            break;
        }
        if chars[i] == '\'' || chars[i] == '"' {
            let q = chars[i];
            let mut tok = String::new();
            tok.push(q);
            i += 1;
            while i < chars.len() {
                tok.push(chars[i]);
                if chars[i] == q {
                    if i + 1 < chars.len() && chars[i + 1] == q {
                        tok.push(chars[i + 1]);
                        i += 2;
                        continue;
                    }
                    i += 1;
                    break;
                }
                i += 1;
            }
            out.push(tok);
        } else if chars[i] == ',' {
            out.push(",".into());
            i += 1;
        } else {
            let start = i;
            while i < chars.len() && !chars[i].is_whitespace() && chars[i] != ',' {
                i += 1;
            }
            out.push(chars[start..i].iter().collect());
        }
    }
    out
}

fn run_dcl(store: &Arc<Store>, sql: &str, tables: &dyn Fn() -> Vec<String>) -> Result<SqlOutput, String> {
    let toks = tokenize_dcl(sql);
    let up: Vec<String> = toks.iter().map(|t| t.to_ascii_uppercase()).collect();
    if toks.len() < 3 {
        return Err("syntax error in a statement about users or rights".into());
    }
    match (up[0].as_str(), up[1].as_str()) {
        ("CREATE", "USER" | "ROLE") => {
            let default_login = up[1] == "USER";
            let name = norm_ident(&toks[2]);
            let mut login = default_login;
            let mut superuser = false;
            let mut password: Option<String> = None;
            let mut i = 3;
            while i < toks.len() {
                match up[i].as_str() {
                    "WITH" => i += 1,
                    "LOGIN" => {
                        login = true;
                        i += 1;
                    }
                    "NOLOGIN" => {
                        login = false;
                        i += 1;
                    }
                    "SUPERUSER" => {
                        superuser = true;
                        i += 1;
                    }
                    "NOSUPERUSER" => {
                        superuser = false;
                        i += 1;
                    }
                    "PASSWORD" => {
                        let pw = toks.get(i + 1).ok_or("PASSWORD requires a string value")?;
                        password = Some(unquote(pw));
                        i += 2;
                    }
                    other => return Err(format!("unsupported option in CREATE ROLE: {other}")),
                }
            }
            if store.acl().user(&name).is_some() {
                return Err(format!("role \"{name}\" already exists"));
            }
            let mut u = User::new(name, login, superuser);
            if let Some(pw) = password {
                u.set_password(&pw)?;
            }
            store.apply_auth(vec![AuthOp::CreateUser(u)])?;
            Ok(done_tag("CREATE ROLE"))
        }
        ("ALTER", "USER" | "ROLE") => {
            let name = norm_ident(&toks[2]);
            if store.acl().user(&name).is_none() {
                return Err(format!("role \"{name}\" does not exist"));
            }
            let mut ops = Vec::new();
            let mut login = None;
            let mut superuser = None;
            let mut i = 3;
            while i < toks.len() {
                match up[i].as_str() {
                    "WITH" => i += 1,
                    "LOGIN" => {
                        login = Some(true);
                        i += 1;
                    }
                    "NOLOGIN" => {
                        login = Some(false);
                        i += 1;
                    }
                    "SUPERUSER" => {
                        superuser = Some(true);
                        i += 1;
                    }
                    "NOSUPERUSER" => {
                        superuser = Some(false);
                        i += 1;
                    }
                    "PASSWORD" => {
                        let pw = toks.get(i + 1).ok_or("PASSWORD requires a string value")?;
                        let mut u = User::new(name.clone(), true, false);
                        u.set_password(&unquote(pw))?;
                        ops.push(AuthOp::SetPassword {
                            name: name.clone(),
                            salt: u.salt,
                            iterations: u.iterations,
                            stored_key: u.stored_key,
                            server_key: u.server_key,
                        });
                        i += 2;
                    }
                    other => return Err(format!("unsupported option in ALTER ROLE: {other}")),
                }
            }
            if login.is_some() || superuser.is_some() {
                ops.push(AuthOp::SetFlags { name, login, superuser });
            }
            store.apply_auth(ops)?;
            Ok(done_tag("ALTER ROLE"))
        }
        ("DROP", "USER" | "ROLE") => {
            let (if_exists, idx) = if up.get(2).map(String::as_str) == Some("IF") && up.get(3).map(String::as_str) == Some("EXISTS") {
                (true, 4)
            } else {
                (false, 2)
            };
            let name = norm_ident(toks.get(idx).ok_or("DROP ROLE requires a role name")?);
            if store.acl().user(&name).is_none() {
                if if_exists {
                    return Ok(done_tag("DROP ROLE"));
                }
                return Err(format!("role \"{name}\" does not exist"));
            }
            if let Some((t, _)) = store.acl().owners.iter().find(|o| *o.1 == name) {
                return Err(format!("role \"{name}\" cannot be dropped because some objects depend on it: it owns table {t}"));
            }
            store.apply_auth(vec![AuthOp::DropUser(name)])?;
            Ok(done_tag("DROP ROLE"))
        }
        ("GRANT", _) | ("REVOKE", _) => {
            let is_grant = up[0] == "GRANT";
            let kw = if is_grant { "TO" } else { "FROM" };
            let kw_pos = up.iter().rposition(|t| t == kw).ok_or_else(|| format!("{}: missing {kw}", up[0]))?;
            let targets: Vec<String> = toks[kw_pos + 1..].iter().filter(|t| *t != ",").map(|t| norm_ident(t)).collect();
            if targets.is_empty() {
                return Err(format!("{}: missing role name", up[0]));
            }
            if let Some(on_pos) = up[1..kw_pos].iter().position(|t| t == "ON").map(|p| p + 1) {
                let priv_str = toks[1..on_pos].join(" ");
                let (privs, table_names) = match object_of(&toks, &up, tables)?.ok_or("missing table name")? {
                    On::Tables(t) => (parse_privs(&priv_str)?, t),
                    On::Schema | On::Open if !is_grant && !priv_str.to_ascii_uppercase().contains("CREATE") => {
                        return Err("REVOKE: using the schema and its sequences, and connecting, cannot be taken from a user here".into());
                    }
                    // (everyone may: nothing to give)
                    On::Open => (0, vec![]),
                    On::Schema => {
                        let mut bits = 0;
                        for p in priv_str.to_ascii_uppercase().split(',').map(str::trim) {
                            match p {
                                "CREATE" | "ALL" | "ALL PRIVILEGES" => bits = PRIV_CREATE,
                                "USAGE" if is_grant => {}
                                _ => return Err(format!("unsupported privilege on a schema: {p}")),
                            }
                        }
                        (bits, if bits == 0 { vec![] } else { vec![SCHEMA_PUBLIC.to_string()] })
                    }
                };
                for role in &targets {
                    if role != PUBLIC_ROLE && store.acl().user(role).is_none() {
                        return Err(format!("role \"{role}\" does not exist"));
                    }
                }
                let mut ops = Vec::new();
                for t in &table_names {
                    for role in &targets {
                        if is_grant {
                            ops.push(AuthOp::GrantTable { table: t.clone(), role: role.clone(), privs });
                        } else {
                            ops.push(AuthOp::RevokeTable { table: t.clone(), role: role.clone(), privs });
                        }
                    }
                }
                store.apply_auth(ops)?;
                Ok(done_tag(if is_grant { "GRANT" } else { "REVOKE" }))
            } else {
                // GRANT|REVOKE role TO|FROM member
                let roles: Vec<String> = toks[1..kw_pos].iter().filter(|t| *t != ",").map(|t| norm_ident(t)).collect();
                let mut ops = Vec::new();
                for r in &roles {
                    if store.acl().user(r).is_none() {
                        return Err(format!("role \"{r}\" does not exist"));
                    }
                    for m in &targets {
                        if store.acl().user(m).is_none() {
                            return Err(format!("role \"{m}\" does not exist"));
                        }
                        if is_grant {
                            ops.push(AuthOp::GrantRole { role: r.clone(), member: m.clone() });
                        } else {
                            ops.push(AuthOp::RevokeRole { role: r.clone(), member: m.clone() });
                        }
                    }
                }
                store.apply_auth(ops)?;
                Ok(done_tag(if is_grant { "GRANT ROLE" } else { "REVOKE ROLE" }))
            }
        }
        _ => Err("this statement about users or rights is not supported".into()),
    }
}

/// Collects every relation name referenced by a statement (including subqueries, CTEs,
/// `ON CONFLICT`, `RETURNING`, `FOR UPDATE`, and foreign key targets).
pub fn referenced_tables(st: &Statement) -> Vec<(String, u8)> {
    let mut need: Vec<(String, u8)> = Vec::new();
    let mut add = |n: String, p: u8| match need.iter_mut().find(|(x, _)| *x == n) {
        _ if n.is_empty() => {}
        Some(e) => e.1 |= p,
        None => need.push((n, p)),
    };
    let rels = |s: &dyn Fn(&mut dyn FnMut(&ast::ObjectName))| {
        let mut all: Vec<String> = Vec::new();
        s(&mut |r| all.push(name_of(r)));
        all
    };
    let of_statement = || {
        rels(&|f| {
            let _ = visit_relations(st, |r| {
                f(r);
                ControlFlow::<()>::Continue(())
            });
        })
    };
    let of_query = |q: &ast::Query| {
        rels(&|f| {
            let _ = visit_relations(q, |r| {
                f(r);
                ControlFlow::<()>::Continue(())
            });
        })
    };
    // (the table a statement changes is among its relations once; once more, it is read too)
    let reads = |target: &[String]| {
        let mut all = of_statement();
        for t in target {
            if let Some(i) = all.iter().position(|r| r == t) {
                all.remove(i);
            }
        }
        all
    };
    let target = |t: &ast::TableFactor| match t {
        ast::TableFactor::Table { name, .. } => name_of(name),
        t => t.to_string(),
    };
    match st {
        Statement::Query(q) => {
            // (FOR UPDATE keeps others from changing the rows)
            let how = if q.locks.is_empty() { PRIV_SELECT } else { PRIV_SELECT | PRIV_UPDATE };
            of_statement().into_iter().for_each(|r| add(r, how));
        }
        Statement::Insert(ins) => {
            let t = match &ins.table {
                ast::TableObject::TableName(n) => name_of(n),
                t => t.to_string(),
            };
            let on = match &ins.on {
                Some(ast::OnInsert::OnConflict(c)) if matches!(c.action, ast::OnConflictAction::DoNothing) => PRIV_SELECT,
                Some(_) => PRIV_SELECT | PRIV_UPDATE,
                None => 0,
            };
            add(t.clone(), PRIV_INSERT | on | if ins.returning.is_some() { PRIV_SELECT } else { 0 });
            reads(&[t]).into_iter().for_each(|r| add(r, PRIV_SELECT));
        }
        Statement::Update(upd) => {
            let t = target(&upd.table.relation);
            let mut read = upd.selection.is_some() || upd.returning.is_some();
            for a in &upd.assignments {
                let _ = ast::visit_expressions(&a.value, |e| {
                    read |= matches!(e, ast::Expr::Identifier(_) | ast::Expr::CompoundIdentifier(_));
                    ControlFlow::<()>::Continue(())
                });
            }
            add(t.clone(), if read { PRIV_UPDATE | PRIV_SELECT } else { PRIV_UPDATE });
            reads(&[t]).into_iter().for_each(|r| add(r, PRIV_SELECT));
        }
        Statement::Delete(del) => {
            let (ast::FromTable::WithFromKeyword(v) | ast::FromTable::WithoutKeyword(v)) = &del.from;
            let t: Vec<String> = v.iter().map(|t| target(&t.relation)).collect();
            let read = if del.selection.is_some() || del.returning.is_some() { PRIV_SELECT } else { 0 };
            t.iter().for_each(|t| add(t.clone(), PRIV_DELETE | read));
            reads(&t).into_iter().for_each(|r| add(r, PRIV_SELECT));
        }
        Statement::CreateTable(ct) => {
            if let Some(q) = &ct.query {
                of_query(q).into_iter().for_each(|r| add(r, PRIV_SELECT));
            }
            let own = name_of(&ct.name);
            let given = ct.columns.iter().flat_map(|c| &c.options).filter_map(|o| if let ast::ColumnOption::ForeignKey(k) = &o.option { Some(k) } else { None });
            given.chain(ct.constraints.iter().filter_map(pointer)).map(|k| name_of(&k.foreign_table)).filter(|t| *t != own).for_each(|t| add(t, PRIV_REFERENCES));
        }
        Statement::AlterTable(a) => {
            for op in &a.operations {
                match op {
                    ast::AlterTableOperation::AddConstraint { constraint, .. } => pointer(constraint).into_iter().for_each(|k| add(name_of(&k.foreign_table), PRIV_REFERENCES)),
                    ast::AlterTableOperation::AddColumn { column_def, .. } => {
                        column_def.options.iter().for_each(|o| if let ast::ColumnOption::ForeignKey(k) = &o.option { add(name_of(&k.foreign_table), PRIV_REFERENCES) })
                    }
                    _ => {}
                }
            }
        }
        Statement::Truncate(t) => t.table_names.iter().for_each(|n| add(name_of(&n.name), PRIV_TRUNCATE)),
        Statement::Lock(l) => l.tables.iter().for_each(|n| add(name_of(&n.name), PRIV_UPDATE)),
        Statement::ShowColumns { .. } | Statement::ExplainTable { .. } => of_statement().into_iter().for_each(|r| add(r, PRIV_SELECT)),
        _ => {}
    }
    need
}

fn pointer(c: &ast::TableConstraint) -> Option<&ast::ForeignKeyConstraint> {
    if let ast::TableConstraint::ForeignKey(k) = c { Some(k) } else { None }
}

/// The tables whose owner alone may run `st`, and whether it makes a table; None: not one of the
/// changes an owner may make (only superusers run it, or it is no change of tables at all).
/// `indexed`: the table an index is on.
fn owner_of(st: &Statement, indexed: &dyn Fn(&str) -> Option<String>) -> Option<(Vec<String>, bool)> {
    use ast::ObjectType;
    let of_index = |n: &ast::ObjectName| indexed(&name_of(n));
    Some(match st {
        Statement::CreateTable(ct) if !ct.temporary => (vec![], true),
        Statement::AlterTable(a) => (vec![name_of(&a.name)], false),
        Statement::CreateIndex(c) => (vec![name_of(&c.table_name)], false),
        Statement::Drop { object_type: ObjectType::Table, names, temporary: false, .. } => (names.iter().map(name_of).collect(), false),
        Statement::Drop { object_type: ObjectType::Index, names, .. } => (names.iter().filter_map(of_index).collect(), false),
        Statement::Comment { object_type: ast::CommentObject::Table, object_name, .. } => (vec![name_of(object_name)], false),
        Statement::Comment { object_type: ast::CommentObject::Column, object_name: ast::ObjectName(p), .. } if p.len() > 1 => (vec![name_of(&ast::ObjectName(p[..p.len() - 1].to_vec()))], false),
        Statement::AlterIndex { name, .. } => (of_index(name).into_iter().collect(), false),
        // (a right of its own, and the owner has it; RESTART and CASCADE reach further)
        Statement::Truncate(t) if t.cascade.is_none() => (vec![], false),
        _ => return None,
    })
}

/// Whether `st` changes tables in a way their owner may: `check_privileges` has let it through.
pub fn owners_change(st: &Statement) -> bool {
    owner_of(st, &|_| None).is_some()
}

/// Enforces the rights of `user` on `st`. `there`: whether a table of that name exists; a name
/// that is none is a `WITH` query's, or gives "not found" later.
pub fn check_privileges(acl: &Acl, user: &str, there: &dyn Fn(&str) -> bool, indexed: &dyn Fn(&str) -> Option<String>, st: &Statement) -> Result<(), SqlError> {
    if acl.is_superuser(user) {
        return Ok(());
    }
    if let Statement::Explain { statement, .. } = st {
        return check_privileges(acl, user, there, indexed, statement);
    }
    // (the system's tables are answered apart, with the rows this user may see; mixed with others
    // they would show every name)
    let system = visit_relations(st, |r| {
        let of = |i: usize| r.0.get(i).and_then(|p| p.as_ident()).map(|i| i.value.to_ascii_lowercase());
        if r.0.len() > 1 && of(r.0.len() - 2).is_some_and(|s| s == "information_schema") { ControlFlow::Break(()) } else { ControlFlow::Continue(()) }
    });
    if system.is_break() {
        return Err(SqlError::Forbidden("permission denied: information_schema is read on its own, not together with other tables".into()));
    }
    for (table, needed) in referenced_tables(st) {
        if !acl.has_priv(user, &table, needed) && there(&table) {
            return Err(SqlError::Forbidden(format!("permission denied for table {table}")));
        }
    }
    if let Some((tables, makes)) = owner_of(st, indexed) {
        if makes && !acl.has_priv(user, SCHEMA_PUBLIC, PRIV_CREATE) {
            return Err(SqlError::Forbidden("permission denied for schema public".into()));
        }
        if let Some(t) = tables.iter().find(|t| !acl.owns(user, t) && there(t)) {
            return Err(SqlError::Forbidden(format!("must be owner of table {t}")));
        }
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn names_of_tables_are_exact() {
        let need = |q: &str| {
            let st = datafusion::sql::sqlparser::parser::Parser::parse_sql(&datafusion::sql::sqlparser::dialect::PostgreSqlDialect {}, q).unwrap().remove(0);
            referenced_tables(&st)
        };
        let t = |n: &str, p: u8| (n.to_string(), p);
        assert_eq!(need("UPDATE secret AS s SET x = 1"), vec![t("secret", PRIV_UPDATE)]);
        assert_eq!(need("UPDATE a SET x = x + 1"), vec![t("a", PRIV_UPDATE | PRIV_SELECT)]);
        assert_eq!(need("UPDATE a SET x = (SELECT 1 FROM a)"), vec![t("a", PRIV_UPDATE | PRIV_SELECT)]);
        assert_eq!(need("DELETE FROM public.\"A.b\" x"), vec![t("A.b", PRIV_DELETE)]);
        assert_eq!(need("INSERT INTO a SELECT * FROM a"), vec![t("a", PRIV_INSERT | PRIV_SELECT)]);
        assert_eq!(need("CREATE TABLE b (x INT REFERENCES a (x), y INT REFERENCES b (x))"), vec![t("a", PRIV_REFERENCES)]);
        assert_eq!(need("CREATE TABLE b AS SELECT * FROM a"), vec![t("a", PRIV_SELECT)]);
    }

    #[test]
    fn dcl_create_grant_revoke_roundtrip() {
        let dir = std::env::temp_dir().join(format!("speedydb_dcl_test_{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&dir);
        let store = Store::open(&dir).unwrap();
        try_execute(&store, "CREATE USER alice WITH PASSWORD 'secret'", true, None, &|| vec!["items".to_string()]).unwrap().unwrap();
        try_execute(&store, "CREATE ROLE readers NOLOGIN", true, None, &|| vec!["items".to_string()]).unwrap().unwrap();
        try_execute(&store, "GRANT readers TO alice", true, None, &|| vec!["items".to_string()]).unwrap().unwrap();
        try_execute(&store, "GRANT SELECT, INSERT ON TABLE items TO readers", true, None, &|| vec!["items".to_string()]).unwrap().unwrap();

        let acl = store.acl();
        assert!(acl.has_priv("alice", "items", PRIV_SELECT));
        assert!(acl.has_priv("alice", "items", PRIV_INSERT));
        assert!(!acl.has_priv("alice", "items", PRIV_DELETE));

        try_execute(&store, "REVOKE INSERT ON items FROM readers", true, None, &|| vec!["items".to_string()]).unwrap().unwrap();
        assert!(!store.acl().has_priv("alice", "items", PRIV_INSERT));
        assert!(store.acl().has_priv("alice", "items", PRIV_SELECT));

        // Non-admin cannot execute DCL.
        assert!(matches!(try_execute(&store, "DROP USER alice", false, None, &|| vec!["items".to_string()]), Some(Err(SqlError::Forbidden(_)))));

        // Persists across restart (via WAL).
        drop(store);
        let store2 = Store::open(&dir).unwrap();
        assert!(store2.acl().has_priv("alice", "items", PRIV_SELECT));
        assert!(!store2.acl().has_priv("alice", "items", PRIV_INSERT));

        let _ = std::fs::remove_dir_all(&dir);
    }
}

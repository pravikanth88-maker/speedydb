// Questions about the system tables (pgcat.rs) in shapes that DataFusion does not plan, written
// so that it does. Object-relational mappers ask such questions: Django, SQLAlchemy.
//
//   - a subquery for one value that depends on the row outside and has no aggregate
//   - `FROM t, unnest(t.list) WITH ORDINALITY u(value, place)`
//   - `array(SELECT attname FROM unnest(key) .. JOIN pg_attribute ..)`, the names of a key's columns

use datafusion::sql::sqlparser::ast::{self, Expr, FunctionArg, FunctionArgExpr, FunctionArguments, JoinConstraint, JoinOperator, Query, Select, SelectItem, SetExpr, Statement, TableFactor, VisitMut, VisitorMut, visit_expressions};
use datafusion::sql::sqlparser::{dialect::PostgreSqlDialect, parser::Parser};
use std::ops::ControlFlow;

pub fn reshape(st: &mut Statement) {
    let _ = VisitMut::visit(st, &mut Shapes);
}

struct Shapes;

impl VisitorMut for Shapes {
    type Break = ();

    fn pre_visit_query(&mut self, q: &mut Query) -> ControlFlow<()> {
        if let SetExpr::Select(s) = q.body.as_mut()
            && let Some((from, new, old)) = with_places(s)
        {
            s.from = from;
            let _ = ast::visit_expressions_mut(q, |e| {
                if let Expr::CompoundIdentifier(i) = e
                    && i.len() == 2
                    && low(&i[0]) == old
                {
                    *i = vec![ast::Ident::with_quote('"', new.clone()), ast::Ident::with_quote('"', format!("{old}.{}", low(&i[1])))];
                }
                ControlFlow::<()>::Continue(())
            });
        }
        if let SetExpr::Select(s) = q.body.as_mut()
            && let Some((from, old, new)) = with_list(s)
        {
            s.from = from;
            // what was named after the list is now a column of the table
            let _ = ast::visit_expressions_mut(q, |e| {
                if let Expr::CompoundIdentifier(i) = e
                    && i.len() == 2
                    && low(&i[0]) == old
                {
                    i[0] = ast::Ident::with_quote('"', new.clone());
                }
                ControlFlow::<()>::Continue(())
            });
        }
        ControlFlow::Continue(())
    }

    fn pre_visit_expr(&mut self, e: &mut Expr) -> ControlFlow<()> {
        if let Some(n) = key_names(e).or_else(|| places(e)) {
            *e = n;
        }
        ControlFlow::Continue(())
    }

    fn post_visit_expr(&mut self, e: &mut Expr) -> ControlFlow<()> {
        if let Some(n) = one_value(e) {
            *e = n;
        }
        ControlFlow::Continue(())
    }
}

fn low(i: &ast::Ident) -> String {
    if i.quote_style.is_some() { i.value.clone() } else { i.value.to_lowercase() }
}

fn expr(s: &str) -> Option<Expr> {
    Parser::new(&PostgreSqlDialect {}).try_with_sql(s).ok()?.parse_expr().ok()
}

/// The name a table goes by in its query.
fn called(t: &TableFactor) -> Option<String> {
    match t {
        TableFactor::Table { alias: Some(a), .. } | TableFactor::Derived { alias: Some(a), .. } | TableFactor::UNNEST { alias: Some(a), .. } => Some(low(&a.name)),
        TableFactor::Table { name, .. } => name.0.last()?.as_ident().map(low),
        _ => None,
    }
}

fn tables(s: &Select) -> Option<Vec<String>> {
    s.from.iter().flat_map(|f| std::iter::once(&f.relation).chain(f.joins.iter().map(|j| &j.relation))).map(called).collect()
}

/// The tables that the columns of `e` name, and whether some column names none.
fn qualifiers(e: &Expr) -> (Vec<String>, bool) {
    let (mut all, mut bare) = (Vec::new(), false);
    let _ = visit_expressions(e, |e| {
        match e {
            Expr::CompoundIdentifier(i) if i.len() > 1 => all.push(low(&i[i.len() - 2])),
            Expr::Identifier(_) | Expr::Subquery(_) | Expr::Exists { .. } | Expr::InSubquery { .. } => bare = true,
            _ => {}
        }
        ControlFlow::<()>::Continue(())
    });
    (all, bare)
}

fn parts<'a>(e: &'a Expr, out: &mut Vec<&'a Expr>) {
    match e {
        Expr::BinaryOp { left, op: ast::BinaryOperator::And, right } => {
            parts(left, out);
            parts(right, out);
        }
        Expr::Nested(x) => parts(x, out),
        e => out.push(e),
    }
}

/// `(SELECT x FROM t WHERE t.a = outer.b AND outer.c)`: the first `x`, and what only the row
/// outside decides goes outside. (PostgreSQL refuses more than one row; here keys are compared.)
fn one_value(e: &Expr) -> Option<Expr> {
    let Expr::Subquery(q) = e else { return None };
    let SetExpr::Select(s) = q.body.as_ref() else { return None };
    if q.with.is_some() || q.limit_clause.is_some() || q.order_by.is_some() || s.distinct.is_some() || s.having.is_some() || !matches!(&s.group_by, ast::GroupByExpr::Expressions(g, _) if g.is_empty()) {
        return None;
    }
    let [SelectItem::UnnamedExpr(x) | SelectItem::ExprWithAlias { expr: x, .. }] = s.projection.as_slice() else { return None };
    let own = tables(s)?;
    let outside = |e: &Expr| qualifiers(e).0.iter().any(|t| !own.contains(t));
    let mut all = Vec::new();
    parts(s.selection.as_ref()?, &mut all);
    if !all.iter().any(|e| outside(e)) && !outside(x) {
        return None;
    }
    let mut aggregate = false;
    let _ = visit_expressions(x, |e| {
        if let Expr::Function(f) = e {
            let n = f.name.0.last().and_then(|p| p.as_ident()).map(low).unwrap_or_default();
            aggregate |= ["count", "sum", "min", "max", "avg", "array_agg", "string_agg", "json_agg", "jsonb_agg", "bool_and", "bool_or", "every", "first_value", "last_value"].contains(&n.as_str());
        }
        ControlFlow::<()>::Continue(())
    });
    if aggregate {
        return None;
    }
    let (before, rest): (Vec<&Expr>, Vec<&Expr>) = all.into_iter().partition(|e| {
        let (t, bare) = qualifiers(e);
        !bare && !t.is_empty() && t.iter().all(|t| !own.contains(t))
    });
    let and = |v: &[&Expr]| v.iter().map(|e| format!("({e})")).collect::<Vec<_>>().join(" AND ");
    let from = s.from.iter().map(|f| f.to_string()).collect::<Vec<_>>().join(", ");
    let filter = if rest.is_empty() { String::new() } else { format!(" WHERE {}", and(&rest)) };
    let mut sql = if outside(x) {
        // `x` holds columns of both: those from here are fetched one by one
        let mut x = x.clone();
        let _ = ast::visit_expressions_mut(&mut x, |e| {
            if let Expr::CompoundIdentifier(i) = &*e
                && i.len() > 1
                && own.contains(&low(&i[i.len() - 2]))
                && let Some(n) = expr(&format!("(SELECT min({e}) FROM {from}{filter})"))
            {
                *e = n;
            }
            ControlFlow::<()>::Continue(())
        });
        format!("CASE WHEN (SELECT count(*) FROM {from}{filter}) > 0 THEN {x} END")
    } else {
        format!("(SELECT min({x}) FROM {from}{filter})")
    };
    // (an aggregate loses the mark of JSON)
    if x.to_string().to_lowercase().starts_with("json") {
        sql = format!("pg_json({sql})");
    }
    if !before.is_empty() {
        sql = format!("CASE WHEN {} THEN {sql} END", and(&before));
    }
    expr(&sql)
}

/// `(SELECT x FROM t WHERE t.a = outer.b ORDER BY k LIMIT 1)` is
/// `(SELECT first_value(x ORDER BY k) FROM t WHERE t.a = outer.b)`, which the planner can join.
/// For any table, not only the system's.
pub fn first_of_each(e: &mut Expr) -> bool {
    let new = (|| {
        let Expr::Subquery(q) = &*e else { return None };
        let SetExpr::Select(s) = q.body.as_ref() else { return None };
        let Some(ast::LimitClause::LimitOffset { limit: Some(Expr::Value(n)), offset: None, limit_by }) = &q.limit_clause else { return None };
        if !matches!(&n.value, ast::Value::Number(n, _) if n == "1") || !limit_by.is_empty() || q.with.is_some() || q.fetch.is_some() || !q.locks.is_empty() {
            return None;
        }
        if s.distinct.is_some() || s.having.is_some() || s.qualify.is_some() || !matches!(&s.group_by, ast::GroupByExpr::Expressions(g, _) if g.is_empty()) {
            return None;
        }
        let [SelectItem::UnnamedExpr(x) | SelectItem::ExprWithAlias { expr: x, .. }] = s.projection.as_slice() else { return None };
        let (own, filter) = (tables(s)?, s.selection.as_ref()?);
        // (only where it depends on the row outside; `x` itself must not, and is a plain column)
        if !qualifiers(filter).0.iter().any(|t| !own.contains(t)) || !matches!(x, Expr::Identifier(_) | Expr::CompoundIdentifier(_)) || qualifiers(x).0.iter().any(|t| !own.contains(t)) {
            return None;
        }
        let order = match &q.order_by {
            None => String::new(),
            Some(o) => {
                let ast::OrderByKind::Expressions(by) = &o.kind else { return None };
                // (`ORDER BY 1` is the first column)
                if by.iter().any(|b| matches!(b.expr, Expr::Value(_)) || qualifiers(&b.expr).0.iter().any(|t| !own.contains(t))) {
                    return None;
                }
                format!(" ORDER BY {}", by.iter().map(|b| b.to_string()).collect::<Vec<_>>().join(", "))
            }
        };
        let from = s.from.iter().map(|f| f.to_string()).collect::<Vec<_>>().join(", ");
        expr(&format!("(SELECT first_value({x}{order}) FROM {from} WHERE {filter})"))
    })();
    new.map(|n| *e = n).is_some()
}

/// `FROM t JOIN _pg_expandarray(t.list) u ON 1 = 1`: the list's values `u.x` and their places
/// `u.n` beside the columns of `t`, as `"u.x"` and `"u.n"`. Returns the new FROM, `t` and `u`.
fn with_places(s: &Select) -> Option<(Vec<ast::TableWithJoins>, String, String)> {
    let [from] = s.from.as_slice() else { return None };
    let (at, arg, u) = from.joins.iter().enumerate().find_map(|(at, j)| {
        let TableFactor::Table { name, args: Some(a), alias: Some(alias), .. } = &j.relation else { return None };
        let always = match &j.join_operator {
            JoinOperator::CrossJoin(_) => true,
            JoinOperator::Join(JoinConstraint::On(e)) | JoinOperator::Inner(JoinConstraint::On(e)) => ["1 = 1", "true", "TRUE"].contains(&e.to_string().as_str()),
            _ => false,
        };
        let [FunctionArg::Unnamed(FunctionArgExpr::Expr(arg))] = a.args.as_slice() else { return None };
        (always && low(name.0.last()?.as_ident()?) == "_pg_expandarray" && alias.columns.is_empty()).then(|| (at, arg.clone(), low(&alias.name)))
    })?;
    let of = match qualifiers(&arg) {
        (t, false) if t.len() == 1 => t[0].clone(),
        _ => return None,
    };
    let mut from = from.clone();
    from.joins.remove(at);
    let t = std::iter::once(&mut from.relation).chain(from.joins.iter_mut().map(|j| &mut j.relation)).find(|t| matches!(t, TableFactor::Table { .. }) && called(t).as_deref() == Some(of.as_str()))?;
    let q = |s: &str| format!("\"{}\"", s.replace('"', "\"\""));
    let sql = format!("SELECT * FROM (SELECT {}.*, unnest({arg}) AS {}, unnest(generate_series(1, CAST(array_length({arg}) AS BIGINT))) AS {} FROM {t}) AS {}", q(&of), q(&format!("{u}.x")), q(&format!("{u}.n")), q(&of));
    let Statement::Query(new) = Parser::parse_sql(&PostgreSqlDialect {}, &sql).ok()?.pop()? else { return None };
    let SetExpr::Select(new) = *new.body else { return None };
    *t = new.from.into_iter().next()?.relation;
    Some((vec![from], of, u))
}

/// `FROM t, unnest(t.a, t.b) WITH ORDINALITY u(x, y, n)`: the lists' values beside the columns of
/// `t`. Returns the new FROM, `u` and the name that `t` goes by.
fn with_list(s: &Select) -> Option<(Vec<ast::TableWithJoins>, String, String)> {
    let (t, list) = match s.from.as_slice() {
        [t, l] if t.joins.is_empty() && l.joins.is_empty() => (&t.relation, &l.relation),
        [t] if t.joins.len() == 1 && matches!(&t.joins[0].join_operator, JoinOperator::CrossJoin(JoinConstraint::None)) => (&t.relation, &t.joins[0].relation),
        _ => return None,
    };
    let TableFactor::UNNEST { alias: Some(a), array_exprs, with_offset: false, with_ordinality, .. } = list else { return None };
    let TableFactor::Table { .. } = t else { return None };
    let name = called(t)?;
    if a.columns.len() != array_exprs.len() + *with_ordinality as usize || array_exprs.is_empty() || array_exprs.iter().any(|e| qualifiers(e).0 != [name.clone()]) {
        return None;
    }
    let q = |s: &str| format!("\"{}\"", s.replace('"', "\"\""));
    let mut cols: Vec<String> = array_exprs.iter().zip(&a.columns).map(|(e, c)| format!("unnest({e}) AS {}", q(&low(&c.name)))).collect();
    if *with_ordinality {
        cols.push(format!("unnest(generate_series(1, CAST(array_length({}) AS BIGINT))) AS {}", array_exprs[0], q(&low(&a.columns.last()?.name))));
    }
    let sql = format!("SELECT * FROM (SELECT {}.*, {} FROM {t}) AS {}", q(&name), cols.join(", "), q(&name));
    let Statement::Query(new) = Parser::parse_sql(&PostgreSqlDialect {}, &sql).ok()?.pop()? else { return None };
    let SetExpr::Select(new) = *new.body else { return None };
    Some((new.from, low(&a.name), name))
}

/// `generate_subscripts(list, 1)`: the places of its values. (Those of an index count from 0.)
fn places(e: &Expr) -> Option<Expr> {
    let Expr::Function(f) = e else { return None };
    if f.name.0.last()?.as_ident().map(low)? != "generate_subscripts" {
        return None;
    }
    let FunctionArguments::List(l) = &f.args else { return None };
    let [FunctionArg::Unnamed(FunctionArgExpr::Expr(x)), _] = l.args.as_slice() else { return None };
    let last = match x {
        Expr::Identifier(i) => low(i),
        Expr::CompoundIdentifier(i) => low(i.last()?),
        _ => String::new(),
    };
    let from = !["indkey", "indoption", "indclass", "indcollation"].contains(&last.as_str()) as i64;
    expr(&format!("unnest(generate_series({from}, CAST(array_length({x}) AS BIGINT) - {}))", 1 - from))
}

/// `array(SELECT attname FROM unnest(K) WITH ORDINALITY u(a, n) JOIN pg_attribute p ON u.a =
/// p.attnum WHERE p.attrelid = R ORDER BY u.n)` is `pg_key_names(R, K)`.
fn key_names(e: &Expr) -> Option<Expr> {
    let Expr::Function(f) = e else { return None };
    if !f.name.to_string().eq_ignore_ascii_case("array") {
        return None;
    }
    let q = match &f.args {
        FunctionArguments::Subquery(q) => q.as_ref(),
        FunctionArguments::List(l) => match l.args.as_slice() {
            [FunctionArg::Unnamed(FunctionArgExpr::Expr(Expr::Subquery(q)))] => q.as_ref(),
            _ => return None,
        },
        FunctionArguments::None => return None,
    };
    let SetExpr::Select(s) = q.body.as_ref() else { return None };
    let ([SelectItem::UnnamedExpr(x)], [from]) = (s.projection.as_slice(), s.from.as_slice()) else { return None };
    let [join] = from.joins.as_slice() else { return None };
    let (JoinOperator::Join(JoinConstraint::On(on)) | JoinOperator::Inner(JoinConstraint::On(on))) = &join.join_operator else { return None };
    let TableFactor::UNNEST { alias: Some(a), array_exprs, with_ordinality: true, .. } = &from.relation else { return None };
    let TableFactor::Table { name, .. } = &join.relation else { return None };
    let ([list], [value, place], "pg_attribute") = (array_exprs.as_slice(), a.columns.as_slice(), name.0.last()?.as_ident().map(low)?.as_str()) else { return None };
    let (u, p) = (low(&a.name), called(&join.relation)?);
    // whether `e` is the column `c` of the table `t`
    let is = |e: &Expr, t: &str, c: &str| match e {
        Expr::Identifier(i) => low(i) == c,
        Expr::CompoundIdentifier(i) => i.len() >= 2 && low(&i[i.len() - 1]) == c && low(&i[i.len() - 2]) == t,
        _ => false,
    };
    let ast::OrderByKind::Expressions(by) = &q.order_by.as_ref()?.kind else { return None };
    if !is(x, &p, "attname") || q.limit_clause.is_some() || s.distinct.is_some() || by.len() != 1 || !matches!(by[0].options.sort, None | Some(ast::OrderBySort::Asc)) || !is(&by[0].expr, &u, &low(&place.name)) {
        return None;
    }
    let mut all = Vec::new();
    parts(on, &mut all);
    parts(s.selection.as_ref()?, &mut all);
    let [a1, a2] = all.as_slice() else { return None };
    let sides = |e: &Expr| match e {
        Expr::BinaryOp { left, op: ast::BinaryOperator::Eq, right } => Some(((**left).clone(), (**right).clone())),
        _ => None,
    };
    let (mut rel, mut number) = (None, false);
    for (l, r) in [sides(a1)?, sides(a2)?] {
        for (l, r) in [(&l, &r), (&r, &l)] {
            if is(l, &p, "attrelid") {
                rel = Some(r.clone());
            }
            number |= is(l, &p, "attnum") && is(r, &u, &low(&value.name));
        }
    }
    let rel = rel.filter(|_| number)?;
    expr(&format!("pg_key_names({rel}, {list})"))
}

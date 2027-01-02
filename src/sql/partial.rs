//! `CREATE INDEX .. WHERE`: SQL's conditions as the row store keeps them (`rows::cond`), and when a
//! query may use such an index.

use datafusion::arrow::datatypes::{DataType, Schema};
use datafusion::common::tree_node::TreeNode;
use datafusion::common::DFSchema;
use datafusion::logical_expr::{Expr, Operator, Volatility, utils::split_conjunction};
use datafusion::prelude::SessionContext;
use datafusion::scalar::ScalarValue;
use datafusion::sql::sqlparser::ast;

use super::apptables::{key_value, ready, schema_of, to_batch};
use crate::rows::Meta;
use crate::rows::cond::{Cmp, Cond};
use crate::rows::value::{Type, Value};

/// A condition of SQL over one table's columns; None: one the store cannot test.
pub fn cond_of(e: &Expr, m: &Meta) -> Option<Cond> {
    let many = |v: [&Expr; 2], f: fn(Vec<Cond>) -> Cond| {
        let mut all = Vec::new();
        for e in v {
            match (f(vec![]), cond_of(e, m)?) {
                (Cond::All(_), Cond::All(x)) | (Cond::Any(_), Cond::Any(x)) => all.extend(x),
                (_, x) => all.push(x),
            }
        }
        Some(f(all))
    };
    let is = |a: &Expr, how: Cmp, b: &Expr| {
        let c = column(a, m)?;
        let Expr::Literal(v, _) = b else { return None };
        Some(Cond::Is(c, how, key_value(v, m.columns[c].ty)?))
    };
    let not = |c: Cond| Cond::Not(Box::new(c));
    Some(match e {
        Expr::Alias(a) => cond_of(&a.expr, m)?,
        Expr::Column(_) => {
            let c = column(e, m)?;
            if m.columns[c].ty != Type::Bool {
                return None;
            }
            Cond::Bool(c)
        }
        Expr::Not(e) => match cond_of(e, m)? {
            Cond::Not(c) => *c,
            c => not(c),
        },
        Expr::IsNull(e) => Cond::Null(column(e, m)?),
        Expr::IsNotNull(e) => not(Cond::Null(column(e, m)?)),
        Expr::IsTrue(e) => Cond::Sure(Box::new(cond_of(e, m)?), true),
        Expr::IsFalse(e) => Cond::Sure(Box::new(cond_of(e, m)?), false),
        Expr::IsNotTrue(e) => not(Cond::Sure(Box::new(cond_of(e, m)?), true)),
        Expr::IsNotFalse(e) => not(Cond::Sure(Box::new(cond_of(e, m)?), false)),
        Expr::Between(b) => {
            let c = Cond::All(vec![is(&b.expr, Cmp::Ge, &b.low)?, is(&b.expr, Cmp::Le, &b.high)?]);
            if b.negated { not(c) } else { c }
        }
        Expr::InList(l) => {
            let c = column(&l.expr, m)?;
            let v = l.list.iter().map(|e| if let Expr::Literal(v, _) = e { key_value(v, m.columns[c].ty) } else { None }).collect::<Option<Vec<_>>>()?;
            if l.negated { not(Cond::In(c, v)) } else { Cond::In(c, v) }
        }
        Expr::BinaryExpr(b) => {
            let (how, turned) = match b.op {
                Operator::And => return many([&b.left, &b.right], Cond::All),
                Operator::Or => return many([&b.left, &b.right], Cond::Any),
                Operator::Eq => (Cmp::Eq, Cmp::Eq),
                Operator::NotEq => (Cmp::Ne, Cmp::Ne),
                Operator::Lt => (Cmp::Lt, Cmp::Gt),
                Operator::LtEq => (Cmp::Le, Cmp::Ge),
                Operator::Gt => (Cmp::Gt, Cmp::Lt),
                Operator::GtEq => (Cmp::Ge, Cmp::Le),
                _ => return None,
            };
            is(&b.left, how, &b.right).or_else(|| is(&b.right, turned, &b.left))?
        }
        _ => return None,
    })
}

/// A column by itself, or made wider without a change of its value.
fn column(e: &Expr, m: &Meta) -> Option<usize> {
    match e {
        Expr::Column(c) => m.columns.iter().position(|x| x.name == c.name),
        Expr::Cast(c) => {
            let i = column(&c.expr, m)?;
            let to = c.field.data_type();
            let same = match m.columns[i].ty {
                Type::Int(n) => matches!((n, to), (2, DataType::Int32 | DataType::Int64) | (4 | 8, DataType::Int64)),
                Type::Text => matches!(to, DataType::Utf8 | DataType::LargeUtf8 | DataType::Utf8View),
                Type::Dec(p, s) => matches!(to, DataType::Decimal128(q, t) if *t >= s && q - *t as u8 >= p - s as u8),
                _ => false,
            };
            same.then_some(i)
        }
        _ => None,
    }
}

/// The condition of a new index.
pub fn read(ctx: &SessionContext, e: &ast::Expr, m: &Meta) -> Result<Cond, String> {
    // (columns without NOT NULL: the store tests the condition before that rule)
    let schema = Schema::new(schema_of(m, false).fields().iter().map(|f| f.as_ref().clone().with_nullable(true)).collect::<Vec<_>>());
    let df = DFSchema::try_from_qualified_schema(m.name.as_str(), &schema).map_err(|e| e.to_string())?;
    let state = ctx.state();
    let text = e.to_string();
    let logical = state.create_logical_expr(&super::pgforms::rewrite_expr(&text), &df).map_err(|e| e.to_string())?;
    let changes = logical.exists(|e| Ok(matches!(e, Expr::ScalarFunction(f) if f.func.signature().volatility != Volatility::Immutable))).map_err(|e| e.to_string())?;
    if changes {
        return Err("\u{1}42P17\u{1}functions in index predicate must be marked IMMUTABLE\u{1}".into());
    }
    let logical = ready(&state, logical, &df).map_err(|e| e.to_string())?;
    cond_of(&logical, m).ok_or_else(|| format!("CREATE INDEX .. WHERE {text}: only comparisons of columns with constants, IS NULL, IN, yes-or-no columns, AND, OR and NOT are supported"))
}

/// What a query's filter says about the rows it wants, part by part.
pub fn facts(filter: &Expr, m: &Meta) -> Vec<Cond> {
    split_conjunction(filter).into_iter().filter_map(|e| cond_of(e, m)).collect()
}

/// The values one of which a column must have, each once: `a IN (1, 2)`, `a = 1 OR a = 2`.
pub fn one_of(fact: &Cond) -> Option<(usize, Vec<Value>)> {
    let (c, mut v) = match fact {
        Cond::In(c, v) => (*c, v.clone()),
        Cond::Any(parts) => {
            let (mut column, mut all) = (None, Vec::new());
            for p in parts {
                let (c, v) = match p {
                    Cond::Is(c, Cmp::Eq, v) => (*c, vec![v.clone()]),
                    p => one_of(p)?,
                };
                if column.replace(c).is_some_and(|x| x != c) {
                    return None;
                }
                all.extend(v);
            }
            (column?, all)
        }
        _ => return None,
    };
    v.sort();
    v.dedup();
    Some((c, v))
}

/// The columns that the facts fix to one value, NULL among them.
pub fn fixed(facts: &[Cond]) -> Vec<(usize, Value)> {
    facts
        .iter()
        .filter_map(|f| match f {
            Cond::Null(c) => Some((*c, Value::Null)),
            Cond::Bool(c) => Some((*c, Value::Bool(true))),
            Cond::Not(x) => if let Cond::Bool(c) = **x { Some((c, Value::Bool(false))) } else { None },
            _ => None,
        })
        .collect()
}

/// Whether every row that fulfils the facts fulfils the index's condition. In doubt: no.
pub fn implied(cond: &Cond, facts: &[Cond], fixed: &[(usize, Value)]) -> bool {
    let known = |c: usize| fixed.iter().find(|f| f.0 == c).map(|f| &f.1);
    // (a comparison that is true is one of a value that is there)
    let there = |c: usize| known(c).is_some_and(|v| !v.is_null()) || facts.iter().any(|f| matches!(f, Cond::Is(x, ..) | Cond::In(x, _) if *x == c));
    if let Cond::All(v) = cond {
        return v.iter().all(|c| implied(c, facts, fixed));
    }
    facts.contains(cond)
        || matches!(cond.eval(&known), Ok(Some(true)))
        || matches!(cond, Cond::Any(v) if v.iter().any(|c| implied(c, facts, fixed)))
        || matches!(cond, Cond::Not(x) if matches!(**x, Cond::Null(c) if there(c)))
}

/// The condition as SQL, as PostgreSQL writes it.
pub fn text(c: &Cond, m: &Meta) -> String {
    let name = |i: usize| super::pgcat::quote_ident(&m.columns[i].name);
    let value = |i: usize, v: &Value| -> String {
        let schema = std::sync::Arc::new(Schema::new(vec![schema_of(m, false).field(i).clone().with_nullable(true)]));
        let mut row = vec![Value::Null; m.columns.len()];
        row[i] = v.clone();
        let s = to_batch(&schema, &[i], &[(0, row.into())]).ok().and_then(|b| ScalarValue::try_from_array(b.column(0), 0).ok()).map(|v| match v {
            ScalarValue::Utf8(Some(s)) => s,
            ScalarValue::TimestampMicrosecond(Some(t), z) => {
                let t = datafusion::arrow::temporal_conversions::timestamp_us_to_datetime(t).map(|t| t.format("%Y-%m-%d %H:%M:%S%.f").to_string()).unwrap_or_default();
                if z.is_some() { t + "+00" } else { t }
            }
            v => v.cast_to(&DataType::Utf8).map(|v| v.to_string()).unwrap_or_default(),
        }).unwrap_or_default();
        let quoted = |kind: &str| format!("'{}'::{kind}", s.replace('\'', "''"));
        match m.columns[i].ty {
            Type::Bool | Type::Int(_) => s,
            Type::Float(_) => quoted("double precision"),
            Type::Dec(..) => if s.starts_with('-') { quoted("numeric") } else { s },
            Type::Date => quoted("date"),
            Type::Time(false) => quoted("timestamp without time zone"),
            Type::Time(true) => quoted("timestamp with time zone"),
            Type::Json => quoted("jsonb"),
            Type::Uuid => quoted("uuid"),
            Type::Bytes => quoted("bytea"),
            Type::Text => quoted("text"),
            Type::List(_) => quoted("text[]"),
        }
    };
    let of = |i: usize| if m.columns[i].most > 0 { format!("({})::text", name(i)) } else { name(i) };
    let join = |v: &[Cond], word: &str| format!("({})", v.iter().map(|c| text(c, m)).collect::<Vec<_>>().join(word));
    match c {
        Cond::All(v) => join(v, " AND "),
        Cond::Any(v) => join(v, " OR "),
        Cond::Null(c) => format!("({} IS NULL)", name(*c)),
        Cond::Not(x) => match &**x {
            Cond::Null(c) => format!("({} IS NOT NULL)", name(*c)),
            Cond::Sure(x, b) => format!("({} IS NOT {})", text(x, m), if *b { "TRUE" } else { "FALSE" }),
            x => format!("(NOT {})", text(x, m)),
        },
        Cond::Bool(c) => name(*c),
        Cond::Is(c, how, v) => format!("({} {} {})", of(*c), match how { Cmp::Eq => "=", Cmp::Ne => "<>", Cmp::Lt => "<", Cmp::Le => "<=", Cmp::Gt => ">", Cmp::Ge => ">=" }, value(*c, v)),
        Cond::In(c, v) => format!("({} = ANY (ARRAY[{}]))", of(*c), v.iter().map(|v| value(*c, v)).collect::<Vec<_>>().join(", ")),
        Cond::Sure(x, b) => format!("({} IS {})", text(x, m), if *b { "TRUE" } else { "FALSE" }),
    }
}

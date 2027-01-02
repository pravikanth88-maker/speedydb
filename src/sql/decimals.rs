// Constants written next to decimals, taken exactly.
//
// DataFusion reads 8.3 as a double and then, beside a DECIMAL, turns it into a decimal of 15
// digits after the point: 8.300000000000001, so `rate = 8.3` found nothing (DuckDB and
// PostgreSQL read 8.3 as a decimal). This rule runs before that: in a comparison, BETWEEN, IN
// or arithmetic with a decimal on the other side, a double constant becomes the decimal with
// the digits it was written with (the shortest ones that read back as the same double).
// Constants beside doubles, integers and text stay as they are.
// CAST(1.005 AS NUMERIC(10, 2)) is 1.01 for the same reason.
//
// Beside Decimal32 and Decimal64 whole constants are made decimals too: DataFusion would cast the
// column to BIGINT, and 1.5 = 1 was true. (`import` stores those types as Decimal128.)

use datafusion::arrow::datatypes::DataType;
use datafusion::common::config::ConfigOptions;
use datafusion::common::tree_node::{Transformed, TreeNode};
use datafusion::common::{DFSchema, Result, ScalarValue};
use datafusion::logical_expr::expr_rewriter::NamePreserver;
use datafusion::logical_expr::utils::merge_schema;
use datafusion::logical_expr::{Expr, ExprSchemable, LogicalPlan, Operator};
use datafusion::optimizer::AnalyzerRule;
use datafusion::sql::sqlparser::{ast, dialect::PostgreSqlDialect, parser::Parser};

#[derive(Debug)]
pub struct ExactDecimals;

fn narrow(t: &DataType) -> bool {
    matches!(t, DataType::Decimal32(..) | DataType::Decimal64(..))
}

fn decimal(t: &DataType) -> bool {
    narrow(t) || matches!(t, DataType::Decimal128(..) | DataType::Decimal256(..))
}

/// `v` as the decimal its shortest digits spell; None past 38 digits.
fn digits(v: f64) -> Option<ScalarValue> {
    if !v.is_finite() {
        return None;
    }
    let s = v.abs().to_string();
    let (whole, part) = s.split_once('.').unwrap_or((&s, ""));
    let all = format!("{}{part}", whole.trim_start_matches('0'));
    if all.len() > 38 {
        return None;
    }
    let n: i128 = if all.is_empty() { 0 } else { all.parse().ok()? };
    Some(ScalarValue::Decimal128(Some(if v < 0.0 { -n } else { n }), all.len().max(1) as u8, part.len() as i8))
}

/// The constant `e` as a decimal, to stand beside a column of type `beside`.
fn exact(e: &Expr, beside: &DataType) -> Option<Expr> {
    match e {
        Expr::Negative(x) => match exact(x, beside)? {
            Expr::Literal(ScalarValue::Decimal128(Some(n), p, s), m) => Some(Expr::Literal(ScalarValue::Decimal128(Some(-n), p, s), m)),
            _ => None,
        },
        Expr::Literal(ScalarValue::Float64(Some(v)), m) => Some(Expr::Literal(digits(*v)?, m.clone())),
        Expr::Literal(ScalarValue::Int64(Some(v)), m) if narrow(beside) => Some(Expr::Literal(ScalarValue::Decimal128(Some(*v as i128), 19, 0), m.clone())),
        _ => None,
    }
}

/// A value that was said to be a double: a client's parameter, or a text cast to one. A decimal
/// beside it is compared as a double, as in PostgreSQL (DataFusion makes 8.3 a decimal of 15 digits
/// after the point, which is not 8.3).
fn said_double(e: &Expr) -> bool {
    match e {
        Expr::Negative(x) => said_double(x),
        Expr::Cast(c) => *c.field.data_type() == DataType::Float64 && matches!(c.expr.as_ref(), Expr::Literal(ScalarValue::Utf8(_) | ScalarValue::Utf8View(_), _)),
        Expr::ScalarFunction(f) => super::prepared::double_place(&f.func),
        _ => false,
    }
}

fn compares(op: &Operator) -> bool {
    use Operator::*;
    matches!(op, Eq | NotEq | Lt | LtEq | Gt | GtEq | IsDistinctFrom | IsNotDistinctFrom)
}

fn rewrite(e: Expr, schema: &DFSchema) -> Result<Transformed<Expr>> {
    // (a type that cannot be told here is left to DataFusion's own checks)
    let beside = |e: &Expr| -> Option<DataType> {
        if matches!(e, Expr::Literal(..)) {
            return None;
        }
        e.get_type(schema).ok().filter(decimal)
    };
    let double = |e: &mut Expr| *e = datafusion::logical_expr::cast(std::mem::take(e), DataType::Float64);
    let e = match e {
        Expr::BinaryExpr(mut b) if compares(&b.op) && said_double(&b.right) && beside(&b.left).is_some() => {
            double(&mut b.left);
            return Ok(Transformed::yes(Expr::BinaryExpr(b)));
        }
        Expr::BinaryExpr(mut b) if compares(&b.op) && said_double(&b.left) && beside(&b.right).is_some() => {
            double(&mut b.right);
            return Ok(Transformed::yes(Expr::BinaryExpr(b)));
        }
        Expr::Between(mut b) if (said_double(&b.low) || said_double(&b.high)) && beside(&b.expr).is_some() => {
            double(&mut b.expr);
            return Ok(Transformed::yes(Expr::Between(b)));
        }
        Expr::InList(mut l) if l.list.iter().any(said_double) && beside(&l.expr).is_some() => {
            double(&mut l.expr);
            return Ok(Transformed::yes(Expr::InList(l)));
        }
        e => e,
    };
    let mut changed = false;
    let mut fix = |e: &mut Expr, t: &DataType| {
        if let Some(x) = exact(e, t) {
            *e = x;
            changed = true;
        }
    };
    let e = match e {
        Expr::BinaryExpr(mut b) => {
            use Operator::*;
            if matches!(b.op, Eq | NotEq | Lt | LtEq | Gt | GtEq | IsDistinctFrom | IsNotDistinctFrom | Plus | Minus | Multiply | Divide | Modulo) {
                if let Some(t) = beside(&b.left) {
                    fix(&mut b.right, &t);
                } else if let Some(t) = beside(&b.right) {
                    fix(&mut b.left, &t);
                }
            }
            Expr::BinaryExpr(b)
        }
        Expr::Between(mut b) => {
            if let Some(t) = beside(&b.expr) {
                fix(&mut b.low, &t);
                fix(&mut b.high, &t);
            }
            Expr::Between(b)
        }
        Expr::InList(mut l) => {
            if let Some(t) = beside(&l.expr) {
                l.list.iter_mut().for_each(|x| fix(x, &t));
            }
            Expr::InList(l)
        }
        Expr::Cast(mut c) => {
            let t = c.field.data_type().clone();
            if decimal(&t) {
                fix(&mut c.expr, &t);
            }
            Expr::Cast(c)
        }
        e => e,
    };
    Ok(if changed { Transformed::yes(e) } else { Transformed::no(e) })
}

/// The same for an expression that is not part of a query (CHECK, DEFAULT, functions).
pub fn exact_in(e: Expr, schema: &DFSchema) -> Result<Expr> {
    Ok(e.transform_up(|e| rewrite(e, schema))?.data)
}

/// The text of a number constant, with its sign.
fn number(e: &ast::Expr) -> Option<String> {
    match e {
        ast::Expr::Nested(x) => number(x),
        ast::Expr::UnaryOp { op: ast::UnaryOperator::Minus, expr } => number(expr).filter(|s| !s.starts_with('-')).map(|s| format!("-{s}")),
        ast::Expr::Value(v) => match &v.value {
            ast::Value::Number(s, _) => Some(s.clone()),
            _ => None,
        },
        _ => None,
    }
}

/// `number` if a double cannot hold it: DataFusion would read it as the nearest double, and
/// 12345678901234567.89 became ...567.68 in a DECIMAL column.
fn lost(e: &ast::Expr) -> Option<String> {
    let text = number(e)?;
    let s = text.trim_start_matches('-');
    let n = s.bytes().filter(u8::is_ascii_digit).count();
    // (integers of 64 bits are read exactly; 38 digits are what a decimal constant holds)
    if !(16..=38).contains(&n) || !s.bytes().all(|b| b.is_ascii_digit() || b == b'.') || s.parse::<u64>().is_ok() {
        return None;
    }
    // the same number once zeros that say nothing are gone: a double holds it
    let bare = |x: &str| if x.contains('.') { x.trim_matches('0').trim_end_matches('.').to_string() } else { x.trim_start_matches('0').to_string() };
    (bare(&s.parse::<f64>().ok()?.to_string()) != bare(s)).then_some(text)
}

/// `sql` with such constants written so that they keep their digits: as text where they are cast
/// or inserted (read straight into the target's type), as decimals where they are compared.
/// None: nothing to change (most statements are not even parsed for it).
pub fn exact_text(sql: &str) -> Option<String> {
    let mut run = 0;
    if !sql.bytes().any(|b| {
        run = if b.is_ascii_digit() { run + 1 } else if b == b'.' { run } else { 0 };
        run >= 16
    }) {
        return None;
    }
    let mut stmts = super::pgforms::parsed_plain(sql).ok()?;
    let mut changed = false;
    let mut texts = false;
    let mut text = |e: &mut ast::Expr| {
        if let Some(s) = lost(e) {
            *e = ast::Expr::Value(ast::Value::SingleQuotedString(s).into());
            texts = true;
        }
    };
    for s in &mut stmts {
        if let ast::Statement::Insert(i) = s
            && let Some(q) = &mut i.source
            && let ast::SetExpr::Values(v) = q.body.as_mut()
        {
            // every number of such a column: text beside numbers would be read as doubles again
            let cols: Vec<usize> = v.rows.iter().flat_map(|r| r.iter().enumerate().filter(|(_, e)| lost(e).is_some()).map(|(k, _)| k)).collect();
            for r in &mut v.rows {
                for (_, e) in r.iter_mut().enumerate().filter(|(k, _)| cols.contains(k)) {
                    if let Some(s) = number(e) {
                        *e = ast::Expr::Value(ast::Value::SingleQuotedString(s).into());
                        changed = true;
                    }
                }
            }
        }
        if let ast::Statement::Update(u) = s {
            u.assignments.iter_mut().for_each(|a| text(&mut a.value));
        }
    }
    let mut compared = false;
    let mut decimal = |e: &mut ast::Expr| {
        if let Some(s) = lost(e) {
            let digits = s.bytes().filter(u8::is_ascii_digit).count();
            let scale = s.split_once('.').map_or(0, |x| x.1.len());
            if let Ok(x) = Parser::new(&PostgreSqlDialect {}).try_with_sql(&format!("CAST('{s}' AS DECIMAL({digits}, {scale}))")).and_then(|mut p| p.parse_expr()) {
                *e = x;
                compared = true;
            }
        }
    };
    let _ = ast::visit_expressions_mut(&mut stmts, |e| {
        use ast::BinaryOperator::*;
        match e {
            ast::Expr::Cast { expr, .. } => text(expr),
            ast::Expr::BinaryOp { left, op: Eq | NotEq | Lt | LtEq | Gt | GtEq, right } => {
                decimal(left);
                decimal(right);
            }
            ast::Expr::Between { low, high, .. } => {
                decimal(low);
                decimal(high);
            }
            ast::Expr::InList { list, .. } => list.iter_mut().for_each(&mut decimal),
            _ => {}
        }
        std::ops::ControlFlow::<()>::Continue(())
    });
    (changed || texts || compared).then(|| stmts.iter().map(|s| s.to_string()).collect::<Vec<_>>().join("; "))
}

impl AnalyzerRule for ExactDecimals {
    fn name(&self) -> &str {
        "exact_decimals"
    }
    fn analyze(&self, plan: LogicalPlan, _: &ConfigOptions) -> Result<LogicalPlan> {
        plan.transform_up_with_subqueries(|p| {
            let schema = merge_schema(&p.inputs());
            let casts = || p.expressions().iter().any(|e| e.exists(|e| Ok(matches!(e, Expr::Cast(c) if decimal(c.field.data_type())))).unwrap_or(false));
            if !schema.fields().iter().any(|f| decimal(f.data_type())) && !casts() {
                return Ok(Transformed::no(p));
            }
            // columns keep the names they had (`SELECT price * 8.3`)
            let names = NamePreserver::new(&p);
            p.map_expressions(|e| {
                let name = names.save(&e);
                e.transform_up(|x| rewrite(x, &schema)).map(|t| t.update_data(|e| name.restore(e)))
            })?
            .map_data(|p| p.recompute_schema())
        })
        .map(|t| t.data)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_double_becomes_the_digits_it_was_written_with() {
        for (v, n, p, s) in [(8.3, 83, 2, 1), (-0.05, -5, 2, 2), (0.0, 0, 1, 0), (1e3, 1000, 4, 0), (1234.5678, 12_345_678, 8, 4), (100.0, 100, 3, 0)] {
            assert_eq!(digits(v), Some(ScalarValue::Decimal128(Some(n), p, s)), "{v}");
        }
        assert_eq!(digits(1e40), None);
        assert_eq!(digits(f64::NAN), None);
        assert_eq!(digits(1e-40), None);
    }

    #[test]
    fn long_constants_keep_their_digits() {
        let same = ["SELECT 1", "SELECT 0.30000000000000004 = x", "INSERT INTO t VALUES (9223372036854775807, 0.10000000000000001, 1234567890123456.0)", "SELECT x * 3.14159265358979323846", "SELECT '12345678901234567.89' = x"];
        for s in same {
            // (0.10000000000000001 is not how a double is written, but it is exact text all the same)
            if let Some(x) = exact_text(s) {
                assert_eq!(x, "INSERT INTO t VALUES (9223372036854775807, '0.10000000000000001', 1234567890123456.0)");
            }
        }
        for (s, want) in [
            ("INSERT INTO t VALUES (1.5, -12345678901234567.89), (2, 0.25)", "INSERT INTO t VALUES (1.5, '-12345678901234567.89'), (2, '0.25')"),
            ("SELECT CAST(12345678901234567.89 AS DECIMAL(20, 2))", "SELECT CAST('12345678901234567.89' AS DECIMAL(20,2))"),
            ("SELECT * FROM t WHERE a = 12345678901234567.89", "SELECT * FROM t WHERE a = CAST('12345678901234567.89' AS DECIMAL(19,2))"),
            ("UPDATE t SET a = 123456789012345678901 WHERE b IN (1, 12345678901234567.89)", "UPDATE t SET a = '123456789012345678901' WHERE b IN (1, CAST('12345678901234567.89' AS DECIMAL(19,2)))"),
        ] {
            assert_eq!(exact_text(s).as_deref(), Some(want));
        }
    }

    #[test]
    fn constants_beside_decimals_are_exact() {
        let rt = tokio::runtime::Builder::new_multi_thread().enable_all().build().unwrap();
        let ctx = datafusion::prelude::SessionContext::new_with_state(super::super::files::session_state(Default::default(), Default::default()));
        let ask = |sql: &str| {
            let b = rt.block_on(async { ctx.sql(sql).await.unwrap().collect().await.unwrap() });
            let name = b[0].schema().field(0).name().clone();
            (datafusion::arrow::util::display::array_value_to_string(b[0].column(0), 0).unwrap(), name)
        };
        for (t, v) in ["Decimal32(7, 4)", "Decimal64(12, 4)", "Decimal128(12, 4)", "Decimal256(12, 4)"].iter().flat_map(|t| [(t, "8.3"), (t, "-8.3")]) {
            let of = |e: &str| ask(&format!("SELECT {e} FROM (SELECT arrow_cast('{v}', '{t}') AS v)")).0;
            for (e, want) in [
                (format!("v = {v}"), "true"),
                (format!("{v} = v"), "true"),
                (format!("v <> {v}"), "false"),
                (format!("v IN (1, {v})"), "true"),
                (format!("v BETWEEN {v} AND {v}"), "true"),
                ("v = 8 OR v = -8".into(), "false"),
                ("v IN (8, -8)".into(), "false"),
                ("abs(v) BETWEEN 8.29 AND 8.31".into(), "true"),
                (format!("v - {v} = 0"), "true"),
            ] {
                assert_eq!(of(&e), want, "{e} for {t} {v}");
            }
        }
        // names stay, doubles stay doubles
        assert_eq!(ask("SELECT v * 8.3 FROM (SELECT CAST('2.5' AS DECIMAL(5,1)) AS v)"), ("20.75".into(), "v * Float64(8.3)".into()));
        assert_eq!(ask("SELECT arrow_typeof(v * 8.3) FROM (SELECT CAST(2.5 AS DOUBLE) AS v)").0, "Float64");
        assert_eq!(ask("SELECT SUM(v * 1.1) FROM (VALUES (CAST('0.10' AS DECIMAL(9,2))), (CAST('0.20' AS DECIMAL(9,2)))) AS t(v)").0, "0.330");
    }
}

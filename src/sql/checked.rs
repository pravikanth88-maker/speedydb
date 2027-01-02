//! Whole-number arithmetic that fails instead of wrapping around.
//!
//! 9223372036854775807 + 1 was -9223372036854775808: Arrow's sums wrap, as DuckDB's and
//! PostgreSQL's do not. In statements over application tables, or over no table, `+`, `-` and `*`
//! of whole numbers become functions that say "bigint out of range", and `/` of doubles one that
//! says "division by zero" (it gave Infinity). Statements over column tables keep
//! the plain operators (as ClickHouse does): the check would cost their totals speed.

use datafusion::arrow::array::{Array, ArrayRef, AsArray, Float64Array};
use datafusion::arrow::compute::kernels::numeric;
use datafusion::arrow::datatypes::{DataType, Decimal128Type, Field, FieldRef, Int64Type};
use datafusion::common::config::ConfigOptions;
use datafusion::common::tree_node::{Transformed, TreeNode, TreeNodeRecursion};
use datafusion::common::{DFSchema, Result, ScalarValue, exec_err};
use datafusion::datasource::source_as_provider;
use datafusion::logical_expr::expr::ScalarFunction;
use datafusion::logical_expr::function::{AccumulatorArgs, StateFieldsArgs};
use datafusion::logical_expr::expr_rewriter::NamePreserver;
use datafusion::logical_expr::utils::merge_schema;
use datafusion::logical_expr::{Accumulator, AggregateUDF, AggregateUDFImpl, ColumnarValue, Expr, ExprSchemable, LogicalPlan, Operator, ScalarFunctionArgs, ScalarUDF, ScalarUDFImpl, Signature, Volatility};
use datafusion::optimizer::AnalyzerRule;
use std::sync::{Arc, LazyLock};

#[derive(Debug, PartialEq, Eq, Hash)]
struct Sum {
    name: &'static str,
    signature: Signature,
}

impl ScalarUDFImpl for Sum {
    fn name(&self) -> &str {
        self.name
    }
    fn signature(&self) -> &Signature {
        &self.signature
    }
    fn return_type(&self, a: &[DataType]) -> Result<DataType> {
        Ok(a[0].clone())
    }
    fn invoke_with_args(&self, a: ScalarFunctionArgs) -> Result<ColumnarValue> {
        let constant = a.args.iter().all(|x| matches!(x, ColumnarValue::Scalar(_)));
        let v = a.args.iter().map(|x| x.to_array(if constant { 1 } else { a.number_rows })).collect::<Result<Vec<ArrayRef>>>()?;
        let r = match self.name {
            "pg_int_add" => numeric::add(&v[0], &v[1]),
            "pg_int_sub" => numeric::sub(&v[0], &v[1]),
            "pg_int_mul" => numeric::mul(&v[0], &v[1]),
            _ => {
                let by = v[1].as_any().downcast_ref::<Float64Array>().expect("doubles are divided");
                if (0..by.len()).any(|i| by.is_valid(i) && v[0].is_valid(i) && by.value(i) == 0.0) {
                    return exec_err!("division by zero");
                }
                numeric::div(&v[0], &v[1])
            }
        };
        let Ok(r) = r else {
            return exec_err!("{} out of range", match v[0].data_type() {
                DataType::Int16 => "smallint",
                DataType::Int32 => "integer",
                _ => "bigint",
            });
        };
        if constant {
            return Ok(ColumnarValue::Scalar(ScalarValue::try_from_array(&r, 0)?));
        }
        Ok(ColumnarValue::Array(r))
    }
}

static SUMS: LazyLock<[Arc<ScalarUDF>; 4]> = LazyLock::new(|| {
    ["pg_int_add", "pg_int_sub", "pg_int_mul", "pg_float_div"].map(|name| {
        let types = if name == "pg_float_div" { vec![DataType::Float64] } else { vec![DataType::Int16, DataType::Int32, DataType::Int64] };
        Arc::new(ScalarUDF::new_from_impl(Sum { name, signature: Signature::uniform(2, types, Volatility::Immutable) }))
    })
});

/// `sum` of BIGINTs, added in 128 bits: what does not fit a BIGINT is an error.
#[derive(Debug, PartialEq, Eq, Hash)]
struct Total {
    signature: Signature,
}

#[derive(Debug, Default)]
struct Adding(Option<i128>);

/// How a part of a total goes from one thread to another.
const PART: DataType = DataType::Decimal128(38, 0);

impl AggregateUDFImpl for Total {
    fn name(&self) -> &str {
        "sum"
    }
    fn signature(&self) -> &Signature {
        &self.signature
    }
    fn return_type(&self, _: &[DataType]) -> Result<DataType> {
        Ok(DataType::Int64)
    }
    fn accumulator(&self, _: AccumulatorArgs) -> Result<Box<dyn Accumulator>> {
        Ok(Box::<Adding>::default())
    }
    fn state_fields(&self, a: StateFieldsArgs) -> Result<Vec<FieldRef>> {
        Ok(vec![Arc::new(Field::new(format!("{}[sum]", a.name), PART, true))])
    }
}

impl Accumulator for Adding {
    fn update_batch(&mut self, v: &[ArrayRef]) -> Result<()> {
        for x in v[0].as_primitive::<Int64Type>().iter().flatten() {
            *self.0.get_or_insert(0) += x as i128;
        }
        Ok(())
    }
    fn merge_batch(&mut self, v: &[ArrayRef]) -> Result<()> {
        for x in v[0].as_primitive::<Decimal128Type>().iter().flatten() {
            *self.0.get_or_insert(0) += x;
        }
        Ok(())
    }
    fn state(&mut self) -> Result<Vec<ScalarValue>> {
        Ok(vec![ScalarValue::Decimal128(self.0, 38, 0)])
    }
    fn evaluate(&mut self) -> Result<ScalarValue> {
        match self.0.map(i64::try_from) {
            None => Ok(ScalarValue::Int64(None)),
            Some(Ok(x)) => Ok(ScalarValue::Int64(Some(x))),
            Some(Err(_)) => exec_err!("bigint out of range"),
        }
    }
    fn size(&self) -> usize {
        size_of_val(self)
    }
}

static TOTAL: LazyLock<Arc<AggregateUDF>> = LazyLock::new(|| Arc::new(AggregateUDF::new_from_impl(Total { signature: Signature::exact(vec![DataType::Int64], Volatility::Immutable) })));

fn rewrite(e: Expr, schema: &DFSchema) -> Result<Transformed<Expr>> {
    if let Expr::AggregateFunction(mut f) = e {
        let ours = f.func.name() == "sum" && !Arc::ptr_eq(&f.func, &TOTAL) && f.params.args.len() == 1 && f.params.args[0].get_type(schema)? == DataType::Int64;
        if ours {
            f.func = TOTAL.clone();
        }
        return Ok(if ours { Transformed::yes(Expr::AggregateFunction(f)) } else { Transformed::no(Expr::AggregateFunction(f)) });
    }
    // an array as text is {1,2}, not [1, 2]
    if let Expr::Cast(c) = &e
        && c.field.data_type().is_string()
        && matches!(c.expr.get_type(schema)?, DataType::List(_) | DataType::LargeList(_))
    {
        let Expr::Cast(c) = e else { unreachable!() };
        return Ok(Transformed::yes(Expr::ScalarFunction(ScalarFunction::new_udf(super::arrays::AS_TEXT.clone(), vec![*c.expr]))));
    }
    if let Expr::Cast(c) = &e
        && let t @ DataType::List(_) = c.field.data_type()
        && c.expr.get_type(schema)?.is_string()
    {
        let f = super::arrays::to_list(t.clone());
        let Expr::Cast(c) = e else { unreachable!() };
        return Ok(Transformed::yes(Expr::ScalarFunction(ScalarFunction::new_udf(f, vec![*c.expr]))));
    }
    let Expr::BinaryExpr(b) = e else { return Ok(Transformed::no(e)) };
    let f = match b.op {
        Operator::Plus => 0,
        Operator::Minus => 1,
        Operator::Multiply => 2,
        Operator::Divide => 3,
        _ => return Ok(Transformed::no(Expr::BinaryExpr(b))),
    };
    let types = (b.left.get_type(schema)?, b.right.get_type(schema)?);
    let ours = if f == 3 { matches!(types.0, DataType::Float64) } else { matches!(types.0, DataType::Int16 | DataType::Int32 | DataType::Int64) };
    if !ours || types.0 != types.1 {
        return Ok(Transformed::no(Expr::BinaryExpr(b)));
    }
    Ok(Transformed::yes(Expr::ScalarFunction(ScalarFunction::new_udf(SUMS[f].clone(), vec![*b.left, *b.right]))))
}

/// The same for an expression that is not part of a query. Call after its types are settled.
pub fn checked_in(e: Expr, schema: &DFSchema) -> Result<Expr> {
    Ok(e.transform_up(|e| rewrite(e, schema))?.data)
}

#[derive(Debug)]
pub struct CheckedSums;

impl AnalyzerRule for CheckedSums {
    fn name(&self) -> &str {
        "checked_sums"
    }
    fn analyze(&self, plan: LogicalPlan, _: &ConfigOptions) -> Result<LogicalPlan> {
        let mut others = false;
        plan.apply_with_subqueries(|n| {
            if let LogicalPlan::TableScan(t) = n {
                others |= !source_as_provider(&t.source).is_ok_and(|p| p.downcast_ref::<super::apptables::RowsProvider>().is_some());
            }
            Ok(if others { TreeNodeRecursion::Stop } else { TreeNodeRecursion::Continue })
        })?;
        if others {
            return Ok(plan);
        }
        let done = plan.transform_up_with_subqueries(|node| {
            let mut schema = merge_schema(&node.inputs());
            if let LogicalPlan::TableScan(t) = &node {
                schema.merge(&DFSchema::try_from_qualified_schema(t.table_name.clone(), &t.source.schema())?);
            }
            let names = NamePreserver::new(&node);
            node.map_expressions(|e| {
                let name = names.save(&e);
                Ok(e.transform_up(|e| rewrite(e, &schema))?.update_data(|e| name.restore(e)))
            })
        })?;
        done.data.recompute_schema()
    }
}

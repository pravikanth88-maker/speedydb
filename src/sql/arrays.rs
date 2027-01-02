//! Tests of arrays as PostgreSQL makes them, NULLs included: `x = ANY (list)`, `x <> ALL (list)`,
//! `@>`, `<@` and `&&`.

use std::cmp::Ordering;
use std::sync::{Arc, LazyLock};

use datafusion::arrow::array::{Array, ArrayRef, AsArray, BinaryArray, BooleanArray, ListArray, StringArray, UInt32Array, make_comparator};
use datafusion::arrow::compute::kernels::cmp;
use datafusion::arrow::compute::{CastOptions, SortOptions, cast_with_options, concat, take};
use datafusion::arrow::datatypes::{DataType, Field};
use datafusion::common::{Result as DFResult, exec_err};
use datafusion::logical_expr::type_coercion::binary::comparison_coercion;
use datafusion::logical_expr::{ColumnarValue, ScalarFunctionArgs, ScalarUDF, ScalarUDFImpl, Signature, Volatility};

#[derive(Debug, PartialEq, Eq, Hash, Clone, Copy)]
pub enum What {
    /// `pg_any('=', x, list)`
    Any,
    All,
    /// The first list has every value of the second.
    Contains,
    /// The lists have a value in common.
    Overlap,
    /// The list as text: `{1,2}`.
    Text,
}

pub static AS_TEXT: LazyLock<Arc<ScalarUDF>> = LazyLock::new(|| Arc::new(ScalarUDF::new_from_impl(Lists { what: What::Text, signature: Signature::any(1, Volatility::Immutable) })));

#[derive(Debug, PartialEq, Eq, Hash)]
pub struct Lists {
    what: What,
    signature: Signature,
}

impl Lists {
    pub fn all() -> impl Iterator<Item = Lists> {
        [What::Any, What::All, What::Contains, What::Overlap].into_iter().map(|what| Lists { what, signature: Signature::variadic_any(Volatility::Immutable) })
    }
}

fn to(a: &ArrayRef, t: &DataType) -> DFResult<ArrayRef> {
    if a.data_type() == t {
        return Ok(a.clone());
    }
    Ok(cast_with_options(a, t, &CastOptions { safe: false, ..Default::default() })?)
}

/// Both as one type. Text beside another type is a constant of that type.
fn alike(a: ArrayRef, b: ArrayRef) -> DFResult<(ArrayRef, ArrayRef)> {
    let (x, y) = (a.data_type().clone(), b.data_type().clone());
    if x == y {
        return Ok((a, b));
    }
    let t = match (x.is_string(), y.is_string()) {
        _ if x.is_null() => y,
        _ if y.is_null() => x,
        (true, false) => y,
        (false, true) => x,
        _ => match comparison_coercion(&x, &y) {
            Some(t) => t,
            None => return exec_err!("operator does not exist: {x} and an array of {y}"),
        },
    };
    Ok((to(&a, &t)?, to(&b, &t)?))
}

/// A column of lists; text (`'{1,2}'`) is taken apart.
fn lists(a: &ArrayRef) -> DFResult<ListArray> {
    Ok(match a.data_type() {
        DataType::List(_) => a.as_list::<i32>().clone(),
        DataType::LargeList(f) | DataType::FixedSizeList(f, _) => to(a, &DataType::List(f.clone()))?.as_list::<i32>().clone(),
        DataType::Null => ListArray::new_null(Arc::new(Field::new_list_field(DataType::Null, true)), a.len()),
        t if t.is_string() => {
            let a = to(a, &DataType::Utf8)?;
            let (mut items, mut lengths, mut there) = (Vec::new(), Vec::new(), Vec::new());
            for x in a.as_string::<i32>() {
                let n = items.len();
                if let Some(x) = x {
                    match super::pgforms::list_items(x) {
                        Some(v) => items.extend(v),
                        None => return exec_err!("malformed array literal: \"{x}\""),
                    }
                }
                lengths.push(items.len() - n);
                there.push(x.is_some());
            }
            let field = Arc::new(Field::new_list_field(DataType::Utf8, true));
            ListArray::try_new(field, datafusion::arrow::buffer::OffsetBuffer::from_lengths(lengths), Arc::new(StringArray::from(items)), Some(there.into()))?
        }
        t => return exec_err!("op ANY/ALL (array) requires array on right side, not {t}"),
    })
}

fn range(l: &ListArray, i: usize) -> std::ops::Range<usize> {
    l.value_offsets()[i] as usize..l.value_offsets()[i + 1] as usize
}

fn quantified(op: &str, x: ArrayRef, l: &ListArray, all: bool) -> DFResult<BooleanArray> {
    let at: Vec<u32> = (0..l.len()).flat_map(|i| std::iter::repeat_n(i as u32, range(l, i).len())).collect();
    let places = UInt32Array::from((0..l.len()).flat_map(|i| range(l, i)).map(|p| p as u32).collect::<Vec<_>>());
    let (x, v) = alike(take(&x, &UInt32Array::from(at), None)?, take(l.values(), &places, None)?)?;
    let hits = if x.data_type().is_null() {
        BooleanArray::new_null(x.len())
    } else {
        match op {
            "=" => cmp::eq(&x, &v)?,
            "<>" | "!=" => cmp::neq(&x, &v)?,
            "<" => cmp::lt(&x, &v)?,
            "<=" => cmp::lt_eq(&x, &v)?,
            ">" => cmp::gt(&x, &v)?,
            ">=" => cmp::gt_eq(&x, &v)?,
            _ => return exec_err!("{op} ANY/ALL (array) is not supported"),
        }
    };
    let mut from = 0;
    Ok((0..l.len())
        .map(|i| {
            let n = range(l, i).len();
            let mine = from..from + n;
            from += n;
            if l.is_null(i) {
                return None;
            }
            let mut null = false;
            for k in mine {
                match hits.is_valid(k).then(|| hits.value(k)) {
                    Some(h) if h != all => return Some(!all),
                    None => null = true,
                    _ => {}
                }
            }
            (!null).then_some(all)
        })
        .collect())
}

fn shared(a: &ListArray, b: &ListArray, what: What) -> DFResult<BooleanArray> {
    let (x, y) = alike(a.values().clone(), b.values().clone())?;
    let same = make_comparator(&x, &y, SortOptions::default())?;
    let has = |r: std::ops::Range<usize>, j: usize| y.is_valid(j) && r.into_iter().any(|i| x.is_valid(i) && same(i, j) == Ordering::Equal);
    Ok((0..a.len())
        .map(|i| {
            if a.is_null(i) || b.is_null(i) {
                return None;
            }
            let (mine, mut theirs) = (range(a, i), range(b, i));
            Some(if what == What::Contains { theirs.all(|j| has(mine.clone(), j)) } else { theirs.any(|j| has(mine.clone(), j)) })
        })
        .collect())
}

impl ScalarUDFImpl for Lists {
    fn name(&self) -> &str {
        match self.what {
            What::Any => "pg_any",
            What::All => "pg_all",
            What::Contains => "pg_list_contains",
            What::Overlap => "pg_list_overlap",
            What::Text => "pg_list_text",
        }
    }
    fn signature(&self) -> &Signature {
        &self.signature
    }
    fn return_type(&self, _: &[DataType]) -> DFResult<DataType> {
        Ok(if self.what == What::Text { DataType::Utf8 } else { DataType::Boolean })
    }
    fn invoke_with_args(&self, a: ScalarFunctionArgs) -> DFResult<ColumnarValue> {
        let constant = a.args.iter().all(|x| matches!(x, ColumnarValue::Scalar(_)));
        let n = if constant { 1 } else { a.number_rows };
        let args = a.args.iter().map(|x| x.clone().into_array(n)).collect::<DFResult<Vec<_>>>()?;
        if self.what == What::Text {
            let out: ArrayRef = Arc::new(crate::pgwire::list_text(&(Arc::new(lists(&args[0])?) as ArrayRef)).or_else(|e| exec_err!("{e}"))?);
            return Ok(if constant { ColumnarValue::Scalar(datafusion::common::ScalarValue::try_from_array(&out, 0)?) } else { ColumnarValue::Array(out) });
        }
        let out = match (self.what, args.as_slice()) {
            (What::Any | What::All, [op, x, l]) => {
                let op = to(op, &DataType::Utf8)?;
                if n == 0 { BooleanArray::from(Vec::<bool>::new()) } else { quantified(op.as_string::<i32>().value(0), x.clone(), &lists(l)?, self.what == What::All)? }
            }
            (what @ (What::Contains | What::Overlap), [a, b]) => shared(&lists(a)?, &lists(b)?, what)?,
            _ => return exec_err!("{}: wrong number of arguments", self.name()),
        };
        if constant {
            return Ok(ColumnarValue::Scalar(datafusion::common::ScalarValue::try_from_array(&out, 0)?));
        }
        Ok(ColumnarValue::Array(Arc::new(out)))
    }
}

/// Text read as a list of this type. (Arrow's own cast makes a list of one value of it: the whole text.)
#[derive(Debug, PartialEq, Eq, Hash)]
struct ToList {
    gives: DataType,
    signature: Signature,
}

pub fn to_list(gives: DataType) -> Arc<ScalarUDF> {
    Arc::new(ScalarUDF::new_from_impl(ToList { gives, signature: Signature::any(1, Volatility::Immutable) }))
}

impl ScalarUDFImpl for ToList {
    fn name(&self) -> &str {
        "pg_to_list"
    }
    fn signature(&self) -> &Signature {
        &self.signature
    }
    fn return_type(&self, _: &[DataType]) -> DFResult<DataType> {
        Ok(self.gives.clone())
    }
    fn invoke_with_args(&self, a: ScalarFunctionArgs) -> DFResult<ColumnarValue> {
        let constant = matches!(a.args[0], ColumnarValue::Scalar(_));
        let l = lists(&a.args[0].clone().into_array(if constant { 1 } else { a.number_rows })?)?;
        let out = match &self.gives {
            DataType::List(f) if *f.data_type() == DataType::Binary => {
                let v = l.values().as_string::<i32>().iter().map(|x| x.map(crate::copy::bytea).transpose()).collect::<Result<Vec<_>, _>>().or_else(|(_, m)| exec_err!("{m}"))?;
                Arc::new(ListArray::try_new(f.clone(), l.offsets().clone(), Arc::new(BinaryArray::from_iter(v)), l.nulls().cloned())?) as ArrayRef
            }
            t => to(&(Arc::new(l) as ArrayRef), t)?,
        };
        Ok(if constant { ColumnarValue::Scalar(datafusion::common::ScalarValue::try_from_array(&out, 0)?) } else { ColumnarValue::Array(out) })
    }
}

/// Pieces as one array.
pub fn joined(parts: &[ArrayRef]) -> Result<ArrayRef, String> {
    concat(&parts.iter().map(|p| p.as_ref()).collect::<Vec<_>>()).map_err(|e| e.to_string())
}

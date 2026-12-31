// Integer and decimal arithmetic in 64 bits, where the values prove it safe.
//
// DataFusion works decimals out in 128 bits, one value at a time, each step checked for overflow:
// 65% of the time of `SUM(price * (1 - discount))`. A decimal is a whole number and a scale, and
// most are small. `Calc` holds expressions of `+`, `-` and `*` over integer and decimal columns as
// steps on whole numbers. Given each column's smallest and largest value it bounds every step
// (interval arithmetic); a step whose bounds fit its type cannot overflow and runs in 64 bits with no
// checks. What cannot be proven is left to DataFusion's own expression, so results and errors
// are the same. Used by `groups`, with bounds from the blocks' entries. (The same for arithmetic elsewhere, after
// joins say, gained 1.03x and was taken out: docs/PLAN_MIGRATION.md, decimal sums.)

use datafusion::arrow::datatypes::{DataType, Schema};
use datafusion::common::ScalarValue;
use datafusion::logical_expr::Operator;
use datafusion::physical_expr::expressions::{BinaryExpr, CastExpr, Column, Literal};
use datafusion::physical_expr::PhysicalExpr;
use std::sync::Arc;

/// Rows worked out at a time: the steps' values stay in the nearest cache.
pub(super) const STEP: usize = 2048;

#[derive(Clone, Copy, Debug, PartialEq)]
enum Op {
    /// a column, by its place in `Calc::cols`
    Col(usize),
    Const(i64),
    Add(usize, usize),
    Sub(usize, usize),
    Mul(usize, usize),
}

#[derive(Clone, Copy, Debug, PartialEq)]
struct Step {
    op: Op,
    /// what its type holds (at most the i64 range)
    lo: i64,
    hi: i64,
}

#[derive(Clone, Debug, Default)]
pub(super) struct Calc {
    steps: Vec<Step>,
    /// the input columns used
    pub(super) cols: Vec<usize>,
}

pub(super) type Bounds = Option<(i64, i64)>;

/// A step's values: one for all rows, or one each.
#[derive(Clone, Copy)]
pub(super) enum Vals<'a> {
    One(i64),
    Each(&'a [i64]),
}

/// The range of an integer type, or of a decimal's whole numbers, within i64; its scale.
fn range(t: &DataType) -> Option<(i64, i64, i8)> {
    Some(match t {
        DataType::Int8 => (i8::MIN as i64, i8::MAX as i64, 0),
        DataType::Int16 => (i16::MIN as i64, i16::MAX as i64, 0),
        DataType::Int32 => (i32::MIN as i64, i32::MAX as i64, 0),
        DataType::Int64 => (i64::MIN, i64::MAX, 0),
        DataType::UInt8 => (0, u8::MAX as i64, 0),
        DataType::UInt16 => (0, u16::MAX as i64, 0),
        DataType::UInt32 => (0, u32::MAX as i64, 0),
        // (values past i64::MAX are never proven)
        DataType::UInt64 => (0, i64::MAX, 0),
        DataType::Decimal128(_, s) => (i64::MIN, i64::MAX, *s),
        // (as columns only, for MIN, MAX and COUNT: no arithmetic or cast below takes them)
        DataType::Date32 => (i32::MIN as i64, i32::MAX as i64, 0),
        DataType::Date64 | DataType::Timestamp(..) => (i64::MIN, i64::MAX, 0),
        _ => return None,
    })
}

/// Digits before the point that hold every value of a type.
fn whole_digits(t: &DataType) -> Option<i32> {
    Some(match t {
        DataType::Int8 | DataType::UInt8 => 3,
        DataType::Int16 | DataType::UInt16 => 5,
        DataType::Int32 | DataType::UInt32 => 10,
        DataType::Int64 => 19,
        DataType::UInt64 => 20,
        DataType::Decimal128(p, s) => *p as i32 - *s as i32,
        _ => return None,
    })
}

impl Calc {
    fn push(&mut self, op: Op, lo: i64, hi: i64) -> usize {
        let s = Step { op, lo, hi };
        self.steps.iter().position(|x| *x == s).unwrap_or_else(|| {
            self.steps.push(s);
            self.steps.len() - 1
        })
    }

    /// Input column `i`'s place in `cols`.
    pub(super) fn col(&mut self, i: usize) -> usize {
        self.cols.iter().position(|&c| c == i).unwrap_or_else(|| {
            self.cols.push(i);
            self.cols.len() - 1
        })
    }

    fn scaled(&mut self, at: usize, by: i32) -> Option<usize> {
        if by == 0 {
            return Some(at);
        }
        let k = 10i64.checked_pow(u32::try_from(by).ok()?)?;
        let k = self.push(Op::Const(k), i64::MIN, i64::MAX);
        Some(self.push(Op::Mul(at, k), i64::MIN, i64::MAX))
    }

    /// `e` over columns of `schema` as steps; the step with its value. None: not of this kind.
    pub(super) fn add(&mut self, e: &Arc<dyn PhysicalExpr>, schema: &Schema) -> Option<usize> {
        let t = e.data_type(schema).ok()?;
        let (lo, hi, scale) = range(&t)?;
        if let Some(c) = e.downcast_ref::<Column>() {
            // (a UInt64 column's stored numbers are not its values)
            if t == DataType::UInt64 {
                return None;
            }
            let c = self.col(c.index());
            return Some(self.push(Op::Col(c), lo, hi));
        }
        if let Some(l) = e.downcast_ref::<Literal>() {
            let v = match l.value() {
                ScalarValue::Decimal128(Some(v), _, _) => i64::try_from(*v).ok()?,
                ScalarValue::Int8(Some(v)) => *v as i64,
                ScalarValue::Int16(Some(v)) => *v as i64,
                ScalarValue::Int32(Some(v)) => *v as i64,
                ScalarValue::Int64(Some(v)) => *v,
                ScalarValue::UInt8(Some(v)) => *v as i64,
                ScalarValue::UInt16(Some(v)) => *v as i64,
                ScalarValue::UInt32(Some(v)) => *v as i64,
                _ => return None,
            };
            return Some(self.push(Op::Const(v), lo, hi));
        }
        if let Some(c) = e.downcast_ref::<CastExpr>() {
            // casts that every value of the type survives
            let from = c.expr().data_type(schema).ok()?;
            let (flo, fhi, fs) = range(&from)?;
            let safe = match (&from, &t) {
                (_, DataType::Decimal128(..)) => scale >= fs && whole_digits(&t)? >= whole_digits(&from)?,
                (DataType::Decimal128(..), _) => false,
                _ => lo <= flo && fhi <= hi && from != DataType::UInt64 && whole_digits(&t).is_some() && whole_digits(&from).is_some(),
            };
            if !safe {
                return None;
            }
            let at = self.add(c.expr(), schema)?;
            return self.scaled(at, scale as i32 - fs as i32);
        }
        let b = e.downcast_ref::<BinaryExpr>()?;
        let (lt, rt) = (b.left().data_type(schema).ok()?, b.right().data_type(schema).ok()?);
        let (ls, rs) = match (&lt, &rt, &t) {
            (DataType::Decimal128(_, l), DataType::Decimal128(_, r), DataType::Decimal128(..)) => (*l as i32, *r as i32),
            _ if lt == t && rt == t && whole_digits(&t).is_some() => (0, 0),
            _ => return None,
        };
        let sum = matches!(b.op(), Operator::Plus | Operator::Minus);
        if !sum && *b.op() != Operator::Multiply || scale as i32 != if sum { ls.max(rs) } else { ls + rs } {
            return None;
        }
        let (mut l, mut r) = (self.add(b.left(), schema)?, self.add(b.right(), schema)?);
        if sum {
            l = self.scaled(l, scale as i32 - ls)?;
            r = self.scaled(r, scale as i32 - rs)?;
        }
        let op = match b.op() {
            Operator::Plus => Op::Add(l, r),
            Operator::Minus => Op::Sub(l, r),
            _ => Op::Mul(l, r),
        };
        Some(self.push(op, lo, hi))
    }

    /// Whether step `at` computes anything (no plain column or constant).
    pub(super) fn computes(&self, at: usize) -> bool {
        !matches!(self.steps[at].op, Op::Col(_) | Op::Const(_))
    }

    /// The places in `cols` step `at` depends on.
    pub(super) fn deps(&self, at: usize) -> Vec<usize> {
        let (mut out, mut todo) = (Vec::new(), vec![at]);
        while let Some(i) = todo.pop() {
            match self.steps[i].op {
                Op::Col(c) if !out.contains(&c) => out.push(c),
                Op::Add(a, b) | Op::Sub(a, b) | Op::Mul(a, b) => todo.extend([a, b]),
                _ => {}
            }
        }
        out
    }

    /// Each step's smallest and largest possible value from the columns' (by place in `cols`);
    /// None where it might not fit its type.
    pub(super) fn bounds(&self, cols: &[Bounds], out: &mut Vec<Bounds>) {
        out.clear();
        for s in &self.steps {
            let two = |a: usize, b: usize| Some((out[a]?, out[b]?));
            let b: Option<(i128, i128)> = match s.op {
                Op::Col(c) => cols[c].map(|(l, h)| (l as i128, h as i128)),
                Op::Const(v) => Some((v as i128, v as i128)),
                Op::Add(a, b) => two(a, b).map(|(a, b)| (a.0 as i128 + b.0 as i128, a.1 as i128 + b.1 as i128)),
                Op::Sub(a, b) => two(a, b).map(|(a, b)| (a.0 as i128 - b.1 as i128, a.1 as i128 - b.0 as i128)),
                Op::Mul(a, b) => two(a, b).map(|(a, b)| {
                    let p = [a.0 as i128 * b.0 as i128, a.0 as i128 * b.1 as i128, a.1 as i128 * b.0 as i128, a.1 as i128 * b.1 as i128];
                    (*p.iter().min().unwrap(), *p.iter().max().unwrap())
                }),
            };
            out.push(b.filter(|&(l, h)| l >= s.lo as i128 && h <= s.hi as i128).map(|(l, h)| (l as i64, h as i64)));
        }
    }

    /// Whether column `c`'s values are looked at when only the steps `wanted` are run.
    pub(super) fn reads(&self, c: usize, wanted: &[bool], bounds: &[Bounds]) -> bool {
        self.steps.iter().zip(wanted).zip(bounds).any(|((s, w), b)| *w && s.op == Op::Col(c) && b.is_some_and(|b| b.0 != b.1))
    }

    /// The steps needed for those in `ends`.
    pub(super) fn wanted(&self, ends: impl Iterator<Item = usize>, bounds: &[Bounds]) -> Vec<bool> {
        let mut w = vec![false; self.steps.len()];
        ends.for_each(|e| w[e] = true);
        for i in (0..self.steps.len()).rev() {
            if w[i]
                && bounds[i].is_some_and(|b| b.0 != b.1)
                && let Op::Add(a, b) | Op::Sub(a, b) | Op::Mul(a, b) = self.steps[i].op
            {
                (w[a], w[b]) = (true, true);
            }
        }
        w
    }

    /// Works out rows `at..at + n` (n <= STEP) of the steps in `wanted`, whose bounds are all
    /// known. `cols`: the columns' values, by place in `cols` (unused where `reads` says no).
    pub(super) fn run(&self, wanted: &[bool], bounds: &[Bounds], cols: &[Vec<i64>], at: usize, n: usize, regs: &mut Vec<Vec<i64>>) {
        regs.resize_with(self.steps.len(), Vec::new);
        for (i, s) in self.steps.iter().enumerate() {
            let (Op::Add(a, b) | Op::Sub(a, b) | Op::Mul(a, b)) = s.op else { continue };
            if !wanted[i] || bounds[i].is_none_or(|b| b.0 == b.1) {
                continue;
            }
            let (done, rest) = regs.split_at_mut(i);
            let out = &mut rest[0];
            out.resize(STEP, 0);
            let (x, y) = (self.vals(a, bounds, cols, at, n, done), self.vals(b, bounds, cols, at, n, done));
            // (the bounds say none of these wraps; a damaged file may lie, which must not panic)
            match s.op {
                Op::Add(..) => zip(&mut out[..n], x, y, i64::wrapping_add),
                Op::Sub(..) => zip(&mut out[..n], x, y, i64::wrapping_sub),
                _ => zip(&mut out[..n], x, y, i64::wrapping_mul),
            }
        }
    }

    /// Step `i`'s values for the rows `run` last worked out.
    pub(super) fn vals<'a>(&self, i: usize, bounds: &[Bounds], cols: &'a [Vec<i64>], at: usize, n: usize, regs: &'a [Vec<i64>]) -> Vals<'a> {
        match (bounds[i], self.steps[i].op) {
            (Some((l, h)), _) if l == h => Vals::One(l),
            (_, Op::Const(v)) => Vals::One(v),
            (_, Op::Col(c)) => Vals::Each(&cols[c][at..at + n]),
            _ => Vals::Each(&regs[i][..n]),
        }
    }
}

#[inline(always)]
fn zip(out: &mut [i64], a: Vals, b: Vals, f: impl Fn(i64, i64) -> i64) {
    match (a, b) {
        (Vals::Each(a), Vals::Each(b)) => out.iter_mut().zip(a).zip(b).for_each(|((o, &a), &b)| *o = f(a, b)),
        (Vals::Each(a), Vals::One(b)) => out.iter_mut().zip(a).for_each(|(o, &a)| *o = f(a, b)),
        (Vals::One(a), Vals::Each(b)) => out.iter_mut().zip(b).for_each(|(o, &b)| *o = f(a, b)),
        (Vals::One(a), Vals::One(b)) => out.fill(f(a, b)),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use datafusion::arrow::datatypes::Field;

    #[test]
    fn bounds_find_every_overflow() {
        let schema = Schema::new(vec![Field::new("a", DataType::Int32, false), Field::new("b", DataType::Int64, false)]);
        let c = |n: &str, i| Arc::new(Column::new(n, i)) as Arc<dyn PhysicalExpr>;
        for (o, a, b, fits) in [
            (Operator::Multiply, (i32::MIN as i64, 0), (i32::MIN as i64, 0), false),
            (Operator::Multiply, (-46_340, 46_340), (-46_340, 46_340), true),
            (Operator::Plus, (0, i32::MAX as i64), (0, 1), false),
            (Operator::Minus, (i32::MIN as i64, 0), (0, 0), true),
            (Operator::Minus, (i32::MIN as i64, 0), (0, 1), false),
        ] {
            let mut k = Calc::default();
            let two = Schema::new(vec![Field::new("a", DataType::Int32, false), Field::new("b", DataType::Int32, false)]);
            let e = Arc::new(BinaryExpr::new(c("a", 0), o, c("b", 1))) as Arc<dyn PhysicalExpr>;
            let end = k.add(&e, &two).unwrap();
            let mut out = Vec::new();
            k.bounds(&[Some(a), Some(b)], &mut out);
            assert_eq!(out[end].is_some(), fits, "{o} {a:?} {b:?}");
        }
        // Int32 beside Int64 without a cast is not a type DataFusion gives us
        assert!(Calc::default().add(&(Arc::new(BinaryExpr::new(c("a", 0), Operator::Plus, c("b", 1))) as Arc<dyn PhysicalExpr>), &schema).is_none());
    }
}

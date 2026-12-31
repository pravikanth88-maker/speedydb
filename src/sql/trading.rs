//! Trading aggregates usable anywhere in SQL (GROUP BY, window frames), not only in SAMPLE BY:
//!
//! - `vwap(price, size)`: sum(price * size) / sum(size) over rows where both are non-null and
//!   size is not 0 in total (else NULL).
//! - `twa(value, ts)`: time-weighted average, each value holding until the next row's time (a
//!   step function), over the span from the first to the last time; rows with a NULL value or
//!   time are skipped; values at the same time count as their average (rows split over
//!   partitions have no input order to pick by). One distinct time: that average. No rows: NULL.

use std::sync::Arc;

use datafusion::arrow::array::{Array, ArrayRef, Float64Array, Int64Array, ListArray};
use datafusion::arrow::compute::cast;
use datafusion::arrow::datatypes::{DataType, Field, FieldRef};
use datafusion::common::{Result, ScalarValue};
use datafusion::logical_expr::function::{AccumulatorArgs, StateFieldsArgs};
use datafusion::logical_expr::{Accumulator, AggregateUDF, AggregateUDFImpl, Signature, Volatility};

pub fn register(ctx: &datafusion::prelude::SessionContext) {
    ctx.register_udaf(AggregateUDF::from(Vwap::new()));
    ctx.register_udaf(AggregateUDF::from(Twa::new()));
}

fn f64s(a: &ArrayRef) -> Result<Float64Array> {
    Ok(cast(a, &DataType::Float64)?.as_any().downcast_ref::<Float64Array>().unwrap().clone())
}

/// Times as i64: timestamps in their own unit, dates in days, integers as they are.
fn i64s(a: &ArrayRef) -> Result<Int64Array> {
    let x = match a.data_type() {
        DataType::Date32 => cast(&cast(a, &DataType::Int32)?, &DataType::Int64)?,
        _ => cast(a, &DataType::Int64)?,
    };
    Ok(x.as_any().downcast_ref::<Int64Array>().unwrap().clone())
}

#[derive(Debug, PartialEq, Eq, Hash)]
struct Vwap {
    sig: Signature,
}

impl Vwap {
    fn new() -> Self {
        Vwap { sig: Signature::any(2, Volatility::Immutable) }
    }
}

impl AggregateUDFImpl for Vwap {
    fn name(&self) -> &str {
        "vwap"
    }
    fn signature(&self) -> &Signature {
        &self.sig
    }
    fn return_type(&self, args: &[DataType]) -> Result<DataType> {
        if !args.iter().all(|t| t.is_numeric()) {
            return datafusion::common::plan_err!("vwap(price, size) takes numbers, got {args:?}");
        }
        Ok(DataType::Float64)
    }
    fn accumulator(&self, _: AccumulatorArgs) -> Result<Box<dyn Accumulator>> {
        Ok(Box::new(VwapAcc { pv: 0.0, v: 0.0 }))
    }
    fn state_fields(&self, a: StateFieldsArgs) -> Result<Vec<FieldRef>> {
        Ok(vec![Arc::new(Field::new(format!("{}_pv", a.name), DataType::Float64, true)), Arc::new(Field::new(format!("{}_v", a.name), DataType::Float64, true))])
    }
}

#[derive(Debug)]
struct VwapAcc {
    pv: f64,
    v: f64,
}

impl Accumulator for VwapAcc {
    fn update_batch(&mut self, values: &[ArrayRef]) -> Result<()> {
        let (p, s) = (f64s(&values[0])?, f64s(&values[1])?);
        for i in 0..p.len() {
            if p.is_valid(i) && s.is_valid(i) {
                self.pv += p.value(i) * s.value(i);
                self.v += s.value(i);
            }
        }
        Ok(())
    }
    fn merge_batch(&mut self, states: &[ArrayRef]) -> Result<()> {
        let (pv, v) = (f64s(&states[0])?, f64s(&states[1])?);
        for i in 0..pv.len() {
            if pv.is_valid(i) {
                self.pv += pv.value(i);
                self.v += v.value(i);
            }
        }
        Ok(())
    }
    fn state(&mut self) -> Result<Vec<ScalarValue>> {
        Ok(vec![ScalarValue::Float64(Some(self.pv)), ScalarValue::Float64(Some(self.v))])
    }
    fn evaluate(&mut self) -> Result<ScalarValue> {
        Ok(ScalarValue::Float64((self.v != 0.0).then(|| self.pv / self.v)))
    }
    fn size(&self) -> usize {
        std::mem::size_of::<Self>()
    }
    fn retract_batch(&mut self, values: &[ArrayRef]) -> Result<()> {
        let (p, s) = (f64s(&values[0])?, f64s(&values[1])?);
        for i in 0..p.len() {
            if p.is_valid(i) && s.is_valid(i) {
                self.pv -= p.value(i) * s.value(i);
                self.v -= s.value(i);
            }
        }
        Ok(())
    }
    fn supports_retract_batch(&self) -> bool {
        true
    }
}

#[derive(Debug, PartialEq, Eq, Hash)]
struct Twa {
    sig: Signature,
}

impl Twa {
    fn new() -> Self {
        Twa { sig: Signature::any(2, Volatility::Immutable) }
    }
}

impl AggregateUDFImpl for Twa {
    fn name(&self) -> &str {
        "twa"
    }
    fn signature(&self) -> &Signature {
        &self.sig
    }
    fn return_type(&self, args: &[DataType]) -> Result<DataType> {
        let time_ok = matches!(args[1], DataType::Timestamp(..) | DataType::Date32 | DataType::Date64) || args[1].is_integer();
        if !args[0].is_numeric() || !time_ok {
            return datafusion::common::plan_err!("twa(value, time) takes a number and a time, got {args:?}");
        }
        Ok(DataType::Float64)
    }
    fn accumulator(&self, _: AccumulatorArgs) -> Result<Box<dyn Accumulator>> {
        Ok(Box::new(TwaAcc { pts: Vec::new() }))
    }
    fn state_fields(&self, a: StateFieldsArgs) -> Result<Vec<FieldRef>> {
        let l = |n: &str, t: DataType| Arc::new(Field::new(format!("{}_{n}", a.name), DataType::List(Arc::new(Field::new_list_field(t, true))), true));
        Ok(vec![l("t", DataType::Int64), l("v", DataType::Float64)])
    }
}

/// The points seen: (time, value).
#[derive(Debug)]
struct TwaAcc {
    pts: Vec<(i64, f64)>,
}

impl TwaAcc {
    fn push(&mut self, t: i64, v: f64) {
        self.pts.push((t, v));
    }
}

impl Accumulator for TwaAcc {
    fn update_batch(&mut self, values: &[ArrayRef]) -> Result<()> {
        let (v, t) = (f64s(&values[0])?, i64s(&values[1])?);
        for i in 0..v.len() {
            if v.is_valid(i) && t.is_valid(i) {
                self.push(t.value(i), v.value(i));
            }
        }
        Ok(())
    }
    fn merge_batch(&mut self, states: &[ArrayRef]) -> Result<()> {
        let ts = states[0].as_any().downcast_ref::<ListArray>().unwrap();
        let vs = states[1].as_any().downcast_ref::<ListArray>().unwrap();
        for r in 0..ts.len() {
            if ts.is_null(r) {
                continue;
            }
            let (t, v) = (i64s(&ts.value(r))?, f64s(&vs.value(r))?);
            for i in 0..t.len() {
                self.push(t.value(i), v.value(i));
            }
        }
        Ok(())
    }
    fn state(&mut self) -> Result<Vec<ScalarValue>> {
        let t: Vec<ScalarValue> = self.pts.iter().map(|p| ScalarValue::Int64(Some(p.0))).collect();
        let v: Vec<ScalarValue> = self.pts.iter().map(|p| ScalarValue::Float64(Some(p.1))).collect();
        Ok(vec![ScalarValue::List(ScalarValue::new_list_nullable(&t, &DataType::Int64)), ScalarValue::List(ScalarValue::new_list_nullable(&v, &DataType::Float64))])
    }
    fn evaluate(&mut self) -> Result<ScalarValue> {
        if self.pts.is_empty() {
            return Ok(ScalarValue::Float64(None));
        }
        // sorted by (time, value): the same order whatever order the rows came in
        self.pts.sort_by(|a, b| a.0.cmp(&b.0).then(a.1.total_cmp(&b.1)));
        // equal times: their average
        let mut pts: Vec<(i64, f64)> = Vec::with_capacity(self.pts.len());
        let mut n = 0.0;
        for &(t, v) in &self.pts {
            match pts.last_mut() {
                Some(l) if l.0 == t => {
                    n += 1.0;
                    l.1 += (v - l.1) / n;
                }
                _ => {
                    pts.push((t, v));
                    n = 1.0;
                }
            }
        }
        if pts.len() == 1 {
            return Ok(ScalarValue::Float64(Some(pts[0].1)));
        }
        let span = (pts[pts.len() - 1].0 - pts[0].0) as f64;
        let area: f64 = pts.windows(2).map(|w| w[0].1 * (w[1].0 - w[0].0) as f64).sum();
        Ok(ScalarValue::Float64(Some(area / span)))
    }
    fn size(&self) -> usize {
        std::mem::size_of::<Self>() + self.pts.capacity() * 16
    }
}

#[cfg(test)]
mod tests {
    use datafusion::arrow::array::{Array, Float64Array, Int64Array, RecordBatch};
    use datafusion::arrow::datatypes::{DataType, Field, Schema};
    use datafusion::datasource::MemTable;
    use datafusion::prelude::SessionContext;
    use std::sync::Arc;

    fn q(ctx: &SessionContext, rt: &tokio::runtime::Runtime, sql: &str) -> Vec<(i64, Option<f64>)> {
        let b = rt.block_on(async { ctx.sql(sql).await.unwrap().collect().await.unwrap() });
        let mut out = Vec::new();
        for b in b {
            let k = b.column(0).as_any().downcast_ref::<Int64Array>().unwrap();
            let v = b.column(1).as_any().downcast_ref::<Float64Array>().unwrap();
            for i in 0..b.num_rows() {
                out.push((k.value(i), v.is_valid(i).then(|| v.value(i))));
            }
        }
        out.sort_by_key(|x| x.0);
        out
    }

    /// vwap and twa against hand-computed answers: groups, NULLs, equal times (averaged),
    /// one point, rows split over partitions (merged states), and vwap as a rolling window.
    #[test]
    fn vwap_and_twa_by_hand() {
        let rt = tokio::runtime::Builder::new_multi_thread().enable_all().build().unwrap();
        let ctx = SessionContext::new();
        super::register(&ctx);
        let s = Arc::new(Schema::new(vec![
            Field::new("g", DataType::Int64, false),
            Field::new("t", DataType::Int64, true),
            Field::new("p", DataType::Float64, true),
            Field::new("s", DataType::Float64, true),
        ]));
        let rows: Vec<(i64, Option<i64>, Option<f64>, Option<f64>)> = vec![
            // g1: 10 for 2, 20 for 8 -> twa 18; vwap (10*1 + 20*3 + 30*1) / 5 = 20
            (1, Some(0), Some(10.0), Some(1.0)),
            (1, Some(2), Some(20.0), Some(3.0)),
            (1, Some(10), Some(30.0), Some(1.0)),
            // g2: NULLs skipped; equal times averaged (5, 7 -> 6): points (0,1),(4,6),(8,1)
            // -> twa (1*4 + 6*4) / 8 = 3.5; vwap ignores time: (1 + 100 + 5 + 7 + 1) / 5 = 22.8
            (2, Some(0), Some(1.0), Some(1.0)),
            (2, None, Some(100.0), Some(1.0)),
            (2, Some(4), Some(5.0), Some(1.0)),
            (2, Some(4), Some(7.0), Some(1.0)),
            (2, Some(6), None, Some(1.0)),
            (2, Some(8), Some(1.0), Some(1.0)),
            // g3: one point; size 0 -> vwap NULL
            (3, Some(5), Some(42.0), Some(0.0)),
        ];
        let batch = |r: &[(i64, Option<i64>, Option<f64>, Option<f64>)]| {
            RecordBatch::try_new(
                s.clone(),
                vec![
                    Arc::new(Int64Array::from(r.iter().map(|x| x.0).collect::<Vec<_>>())),
                    Arc::new(Int64Array::from(r.iter().map(|x| x.1).collect::<Vec<_>>())),
                    Arc::new(Float64Array::from(r.iter().map(|x| x.2).collect::<Vec<_>>())),
                    Arc::new(Float64Array::from(r.iter().map(|x| x.3).collect::<Vec<_>>())),
                ],
            )
            .unwrap()
        };
        // one partition per row: every group's state is merged
        let parts: Vec<Vec<RecordBatch>> = rows.iter().map(|r| vec![batch(std::slice::from_ref(r))]).collect();
        ctx.register_table("x", Arc::new(MemTable::try_new(s.clone(), parts).unwrap())).unwrap();
        ctx.register_table("y", Arc::new(MemTable::try_new(s.clone(), vec![vec![batch(&rows)]]).unwrap())).unwrap();
        for t in ["x", "y"] {
            assert_eq!(q(&ctx, &rt, &format!("SELECT g, twa(p, t) FROM {t} GROUP BY g")), vec![(1, Some(18.0)), (2, Some(3.5)), (3, Some(42.0))], "{t}");
            assert_eq!(q(&ctx, &rt, &format!("SELECT g, vwap(p, s) FROM {t} GROUP BY g")), vec![(1, Some(20.0)), (2, Some(22.8)), (3, None)], "{t}");
        }
        // rolling: vwap over the last 2 time units of g1 (uses retract)
        let r = q(&ctx, &rt, "SELECT t, vwap(p, s) OVER (ORDER BY t RANGE BETWEEN 2 PRECEDING AND CURRENT ROW) FROM y WHERE g = 1");
        assert_eq!(r, vec![(0, Some(10.0)), (2, Some(17.5)), (10, Some(30.0))]);
        // a timestamp time column works too
        let tw = q(&ctx, &rt, "SELECT g, twa(p, to_timestamp_seconds(t)) FROM y GROUP BY g");
        assert_eq!(tw, vec![(1, Some(18.0)), (2, Some(3.5)), (3, Some(42.0))]);
    }
}

//! ASOF JOIN in bounded memory (R6, T1): both sides sorted by (key, time) through DataFusion
//! (its sort spills to disk under the memory pool), then merged as two streams. For each left
//! row the right side is read up to the row's (key, time), keeping only the last right row seen
//! of the current key: memory holds one batch of each side and that row's batch, whatever the
//! size of the tables.
//!
//! The answer is the in-memory join's (`AsofProvider::scan`): each left row once, with the last
//! right row of its key whose time is at or before the left row's time, or NULLs; NULL keys and
//! NULL times never match. Rows come out in (key, time) order instead of the left table's.

use std::sync::Arc;

use datafusion::arrow::array::{new_null_array, Array, ArrayRef, RecordBatch};
use datafusion::arrow::compute::{cast, interleave};
use datafusion::arrow::datatypes::{DataType, SchemaRef};
use datafusion::arrow::row::{OwnedRow, RowConverter, Rows, SortField};
use datafusion::error::{DataFusionError, Result as DFResult};
use datafusion::execution::{SendableRecordBatchStream, TaskContext};
use datafusion::physical_plan::stream::RecordBatchStreamAdapter;
use datafusion::physical_plan::streaming::PartitionStream;
use datafusion::physical_plan::ExecutionPlan;
use futures::{SinkExt, StreamExt};

/// Where each output column comes from: the left input's column, or the right input's.
#[derive(Clone, Debug)]
pub enum Out {
    Left(usize),
    Right(usize),
}

/// The join as a single partition stream (`StreamingTable`).
#[derive(Debug)]
pub struct AsofStream {
    /// Both sides sorted by (key ASC NULLS LAST, time ASC NULLS LAST), each one partition.
    pub left: Arc<dyn ExecutionPlan>,
    pub right: Arc<dyn ExecutionPlan>,
    /// Columns of the time (and key) in each side's input; key None: no `by`.
    pub l_time: usize,
    pub r_time: usize,
    pub l_key: Option<usize>,
    pub r_key: Option<usize>,
    pub schema: SchemaRef,
    pub out: Vec<Out>,
}

impl PartitionStream for AsofStream {
    fn schema(&self) -> &SchemaRef {
        &self.schema
    }

    fn execute(&self, ctx: Arc<TaskContext>) -> SendableRecordBatchStream {
        let (mut tx, rx) = futures::channel::mpsc::channel::<DFResult<RecordBatch>>(2);
        let me = Arc::new(AsofParts {
            left: self.left.clone(),
            right: self.right.clone(),
            l_time: self.l_time,
            r_time: self.r_time,
            l_key: self.l_key,
            r_key: self.r_key,
            schema: self.schema.clone(),
            out: self.out.clone(),
        });
        tokio::spawn(async move {
            let mut send = tx.clone();
            if let Err(e) = me.run(ctx, &mut send).await {
                let _ = tx.send(Err(e)).await;
            }
        });
        Box::pin(RecordBatchStreamAdapter::new(self.schema.clone(), rx))
    }
}

struct AsofParts {
    left: Arc<dyn ExecutionPlan>,
    right: Arc<dyn ExecutionPlan>,
    l_time: usize,
    r_time: usize,
    l_key: Option<usize>,
    r_key: Option<usize>,
    schema: SchemaRef,
    out: Vec<Out>,
}

/// One side's batch, with its keys as comparable rows and its times as i64 (None: NULL).
struct Side {
    batch: RecordBatch,
    keys: Option<Rows>,
    times: Vec<Option<i64>>,
}

/// Times as i64 in the left time column's type (NULL: None).
fn times(a: &ArrayRef, ty: &DataType) -> DFResult<Vec<Option<i64>>> {
    let a = if a.data_type() == ty { a.clone() } else { cast(a, ty)? };
    let x = match a.data_type() {
        DataType::Date32 => cast(&cast(&a, &DataType::Int32)?, &DataType::Int64)?,
        _ => cast(&a, &DataType::Int64)?,
    };
    let p = x.as_any().downcast_ref::<datafusion::arrow::array::Int64Array>().ok_or_else(|| DataFusionError::Internal("asof time".into()))?;
    Ok((0..p.len()).map(|i| p.is_valid(i).then(|| p.value(i))).collect())
}

impl AsofParts {
    fn side(&self, b: RecordBatch, left: bool, conv: &Option<(RowConverter, DataType)>, tty: &DataType) -> DFResult<Side> {
        let (t, k) = if left { (self.l_time, self.l_key) } else { (self.r_time, self.r_key) };
        let times = times(b.column(t), tty)?;
        let keys = match (k, conv) {
            (Some(k), Some((c, kty))) => {
                let col = b.column(k);
                let col = if col.data_type() == kty { col.clone() } else { cast(col, kty)? };
                Some(c.convert_columns(&[col])?)
            }
            _ => None,
        };
        Ok(Side { batch: b, keys, times })
    }

    async fn run(&self, ctx: Arc<TaskContext>, tx: &mut futures::channel::mpsc::Sender<DFResult<RecordBatch>>) -> DFResult<()> {
        let mut ls = self.left.execute(0, ctx.clone())?;
        let mut rs = self.right.execute(0, ctx)?;
        let tty = self.left.schema().field(self.l_time).data_type().clone();
        // keys compared as rows of the left key's type (ascending, NULLs last: the sort's order)
        let conv = match self.l_key {
            Some(k) => {
                let kty = match self.left.schema().field(k).data_type() {
                    DataType::Dictionary(_, v) => v.as_ref().clone(),
                    t => t.clone(),
                };
                let opts = datafusion::arrow::compute::SortOptions { descending: false, nulls_first: false };
                Some((RowConverter::new(vec![SortField::new_with_options(kty.clone(), opts)])?, kty))
            }
            None => None,
        };
        let mut right: Option<(Side, usize)> = None;
        let mut right_done = false;
        // the last right row read of the current key: (key, batch, row)
        let mut last: Option<(Option<OwnedRow>, RecordBatch, usize)> = None;
        let r_schema = self.right.schema();
        let null_row: RecordBatch = RecordBatch::try_new_with_options(
            r_schema.clone(),
            r_schema.fields().iter().map(|f| new_null_array(f.data_type(), 1)).collect(),
            &datafusion::arrow::record_batch::RecordBatchOptions::new().with_row_count(Some(1)),
        )?;
        let lkey_col_null = |s: &Side, i: usize| self.l_key.is_some_and(|k| s.batch.column(k).is_null(i));
        let rkey_col_null = |s: &Side, i: usize| self.r_key.is_some_and(|k| s.batch.column(k).is_null(i));
        while let Some(lb) = ls.next().await {
            let lb = lb?;
            if lb.num_rows() == 0 {
                continue;
            }
            let l = self.side(lb, true, &conv, &tty)?;
            // sources for the right columns: 0 = a NULL row, then the right batches matched
            let mut sources: Vec<RecordBatch> = vec![null_row.clone()];
            let mut picks: Vec<(usize, usize)> = Vec::with_capacity(l.batch.num_rows());
            for i in 0..l.batch.num_rows() {
                let (Some(lt), false) = (l.times[i], lkey_col_null(&l, i)) else {
                    picks.push((0, 0));
                    continue;
                };
                let lk = l.keys.as_ref().map(|k| k.row(i));
                // read the right side up to (lk, lt)
                loop {
                    if right.as_ref().is_none_or(|(s, p)| *p >= s.batch.num_rows()) {
                        if right_done {
                            break;
                        }
                        match rs.next().await {
                            Some(b) => {
                                let b = b?;
                                right = Some((self.side(b, false, &conv, &tty)?, 0));
                                continue;
                            }
                            None => {
                                right_done = true;
                                break;
                            }
                        }
                    }
                    let (s, p) = right.as_mut().unwrap();
                    let j = *p;
                    // a NULL key sorts last: past every left key
                    if rkey_col_null(s, j) {
                        break;
                    }
                    let ord = match (&s.keys, lk) {
                        (Some(rk), Some(lk)) => rk.row(j).cmp(&lk),
                        _ => std::cmp::Ordering::Equal,
                    };
                    let take = match ord {
                        std::cmp::Ordering::Less => true,
                        std::cmp::Ordering::Greater => false,
                        // NULL times sort last within a key: never at or before a left time
                        std::cmp::Ordering::Equal => s.times[j].is_some_and(|rt| rt <= lt),
                    };
                    if !take {
                        break;
                    }
                    if s.times[j].is_some() {
                        last = Some((s.keys.as_ref().map(|k| k.row(j).owned()), s.batch.clone(), j));
                    }
                    *p += 1;
                }
                let hit = match &last {
                    Some((k, b, j)) if k.as_ref().map(|k| k.row()) == lk => Some((b, *j)),
                    _ => None,
                };
                match hit {
                    None => picks.push((0, 0)),
                    Some((b, j)) => {
                        // the same batch as the last source: reuse its index
                        let at = match sources.last() {
                            Some(x) if sources.len() > 1 && Arc::ptr_eq(x.column(0), b.column(0)) => sources.len() - 1,
                            _ => {
                                sources.push(b.clone());
                                sources.len() - 1
                            }
                        };
                        picks.push((at, j));
                    }
                }
            }
            let mut cols: Vec<ArrayRef> = Vec::with_capacity(self.out.len());
            for o in &self.out {
                cols.push(match o {
                    Out::Left(c) => l.batch.column(*c).clone(),
                    Out::Right(c) => {
                        let parts: Vec<&dyn Array> = sources.iter().map(|b| b.column(*c).as_ref()).collect();
                        interleave(&parts, &picks)?
                    }
                });
            }
            let out = RecordBatch::try_new_with_options(self.schema.clone(), cols, &datafusion::arrow::record_batch::RecordBatchOptions::new().with_row_count(Some(l.batch.num_rows())))?;
            if tx.send(Ok(out)).await.is_err() {
                return Ok(()); // the reader went away
            }
        }
        Ok(())
    }
}

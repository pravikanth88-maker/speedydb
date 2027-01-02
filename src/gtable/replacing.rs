//! Latest-version tables (`ReplacingMergeTree` + `FINAL`, docs/PLAN_MIGRATION.md, step 4).
//!
//! A column table created with `WITH (..., replace_key = 'k1,k2'[, version = 'ver'])` keeps
//! the latest row per key on every read (and accepts `FROM tbl FINAL`). When `version` is
//! given, the highest non-NULL version wins (ties broken by last commit order); without
//! `version`, the last committed row wins.
//!
//! Correctness invariant: filters are never pushed below deduplication, and the granule
//! index fast path is bypassed, so a newer version that fails a `WHERE` predicate always
//! hides an older version that would have matched it.
//!
//! Scaling (Phase A1): when buffered input rows exceed `SPEEDYDB_REPLACING_MEM_MB` (default
//! 256 MB; `SPEEDYDB_REPLACING_MEM_BYTES` overrides for tests), chunks are deduplicated,
//! sorted by encoded key bytes, spilled to temp Arrow IPC files, and k-way merged in strict
//! oldest -> newest commit order.

use std::cmp::Reverse;
use std::collections::{BinaryHeap, HashMap};
use std::fmt;
use std::fs::File;
use std::path::PathBuf;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::Arc;

use datafusion::arrow::array::{Array, RecordBatch, UInt32Array};
use datafusion::arrow::compute::{concat_batches, interleave, take};
use datafusion::arrow::datatypes::SchemaRef;
use datafusion::arrow::ipc::reader::FileReader;
use datafusion::arrow::ipc::writer::FileWriter;
use datafusion::arrow::row::{RowConverter, Rows, SortField};
use datafusion::common::{Result as DFResult, ScalarValue};
use datafusion::error::DataFusionError;
use datafusion::execution::{SendableRecordBatchStream, TaskContext};
use datafusion::physical_expr::EquivalenceProperties;
use datafusion::physical_plan::execution_plan::{Boundedness, EmissionType};
use datafusion::physical_plan::stream::RecordBatchStreamAdapter;
use datafusion::physical_plan::{DisplayAs, DisplayFormatType, ExecutionPlan, Partitioning, PlanProperties};
use futures::StreamExt;

/// Number of spill runs written across the process (used by tests to verify spilling ran).
pub static SPILLS: AtomicU64 = AtomicU64::new(0);
static SPILL_ID: AtomicU64 = AtomicU64::new(0);

const SPILL_OUT_BATCH: usize = 8192;

fn spill_mem_bytes() -> usize {
    if let Ok(v) = std::env::var("SPEEDYDB_REPLACING_MEM_BYTES") {
        if let Ok(n) = v.parse::<usize>() {
            return n.max(1);
        }
    }
    let mb = std::env::var("SPEEDYDB_REPLACING_MEM_MB").ok().and_then(|v| v.parse::<usize>().ok()).unwrap_or(256);
    mb.max(1) << 20
}

struct SpillGuard(Vec<PathBuf>);

impl Drop for SpillGuard {
    fn drop(&mut self) {
        for p in self.0.drain(..) {
            let _ = std::fs::remove_file(&p);
        }
    }
}

#[inline]
fn should_replace(cand: &Option<ScalarValue>, prev: &Option<ScalarValue>) -> bool {
    match (cand, prev) {
        (None, None) => true, // no version column: last committed row wins
        (Some(c), Some(p)) => match (c.is_null(), p.is_null()) {
            (_, true) => true,
            (true, false) => false,
            (false, false) => matches!(c.partial_cmp(p), Some(std::cmp::Ordering::Greater | std::cmp::Ordering::Equal)),
        },
        _ => true,
    }
}

fn make_converter(schema: &SchemaRef, key_cols: &[usize]) -> Result<RowConverter, String> {
    let sort_fields: Vec<SortField> = key_cols
        .iter()
        .map(|&i| SortField::new(schema.field(i).data_type().clone()))
        .collect();
    RowConverter::new(sort_fields).map_err(|e| format!("replacing key converter: {e}"))
}

fn convert_keys(converter: &RowConverter, batch: &RecordBatch, key_cols: &[usize]) -> Result<Rows, String> {
    let key_arrays: Vec<_> = key_cols.iter().map(|&i| batch.column(i).clone()).collect();
    converter.convert_columns(&key_arrays).map_err(|e| format!("replacing convert keys: {e}"))
}

/// Core dedup helper: returns `(deduped_batch, winning_keys)` in either commit order or sorted
/// by encoded key bytes (for external sort-merge spill runs).
fn dedup_inner(
    schema: &SchemaRef,
    batches: &[RecordBatch],
    key_cols: &[usize],
    version_col: Option<usize>,
    sort_by_key: bool,
) -> Result<Option<RecordBatch>, String> {
    if batches.is_empty() {
        return Ok(None);
    }
    let one = concat_batches(schema, batches).map_err(|e| format!("replacing concat: {e}"))?;
    let nrows = one.num_rows();
    if nrows == 0 {
        return Ok(None);
    }

    let converter = make_converter(schema, key_cols)?;
    let keys = convert_keys(&converter, &one, key_cols)?;

    // Map key bytes -> (winning_row_idx, winning_version)
    let mut best: HashMap<Box<[u8]>, (usize, Option<ScalarValue>)> = HashMap::with_capacity(nrows);
    let mut order: Vec<Box<[u8]>> = Vec::with_capacity(nrows);

    for r in 0..nrows {
        let kb: Box<[u8]> = keys.row(r).as_ref().into();
        let ver = match version_col {
            Some(vc) => Some(ScalarValue::try_from_array(one.column(vc), r).map_err(|e| format!("replacing version: {e}"))?),
            None => None,
        };
        match best.get_mut(&kb) {
            None => {
                best.insert(kb.clone(), (r, ver));
                order.push(kb);
            }
            Some((win_row, win_ver)) => {
                if should_replace(&ver, win_ver) {
                    *win_row = r;
                    *win_ver = ver;
                }
            }
        }
    }

    let idxs: Vec<u32> = if sort_by_key {
        let mut pairs: Vec<(Box<[u8]>, u32)> = order.into_iter().map(|k| { let r = best[&k].0 as u32; (k, r) }).collect();
        pairs.sort_unstable_by(|a, b| a.0.cmp(&b.0));
        pairs.into_iter().map(|(_, r)| r).collect()
    } else {
        let mut v: Vec<u32> = order.into_iter().map(|k| best[&k].0 as u32).collect();
        v.sort_unstable();
        v
    };
    let idx_arr = UInt32Array::from(idxs);
    let cols = one
        .columns()
        .iter()
        .map(|c| take(c.as_ref(), &idx_arr, None))
        .collect::<Result<Vec<_>, _>>()
        .map_err(|e| format!("replacing take: {e}"))?;
    let out = RecordBatch::try_new(schema.clone(), cols).map_err(|e| format!("replacing batch: {e}"))?;
    Ok(Some(out))
}

/// Deduplicates `batches` (ordered oldest -> newest in commit order) by `key_cols`.
/// When `version_col` is `Some(v)`, the row with the highest version wins (ties keep the
/// later row in commit order, matching ClickHouse `ReplacingMergeTree`).
pub fn dedup_batches(
    schema: &SchemaRef,
    batches: &[RecordBatch],
    key_cols: &[usize],
    version_col: Option<usize>,
) -> Result<Option<RecordBatch>, String> {
    dedup_inner(schema, batches, key_cols, version_col, false)
}

fn spill_chunk(
    schema: &SchemaRef,
    batches: &mut Vec<RecordBatch>,
    key_cols: &[usize],
    version_col: Option<usize>,
    guard: &mut SpillGuard,
) -> Result<(), String> {
    let Some(sorted) = dedup_inner(schema, batches, key_cols, version_col, true)? else {
        batches.clear();
        return Ok(());
    };
    batches.clear();
    let id = SPILL_ID.fetch_add(1, Ordering::Relaxed);
    let path = std::env::temp_dir().join(format!("speedydb-repl-{}-{id}.ipc", std::process::id()));
    let f = File::create(&path).map_err(|e| format!("replacing spill create: {e}"))?;
    let mut w = FileWriter::try_new(f, schema).map_err(|e| format!("replacing spill header: {e}"))?;
    w.write(&sorted).map_err(|e| format!("replacing spill write: {e}"))?;
    w.finish().map_err(|e| format!("replacing spill finish: {e}"))?;
    guard.0.push(path);
    SPILLS.fetch_add(1, Ordering::Relaxed);
    Ok(())
}

struct RunCursor {
    reader: FileReader<File>,
    batch: RecordBatch,
    keys: Rows,
    pos: usize,
    batch_seq: usize,
}

impl RunCursor {
    fn open(path: &PathBuf, converter: &RowConverter, key_cols: &[usize]) -> Result<Option<Self>, String> {
        let f = File::open(path).map_err(|e| format!("replacing spill open: {e}"))?;
        let mut reader = FileReader::try_new(f, None).map_err(|e| format!("replacing spill reader: {e}"))?;
        loop {
            match reader.next() {
                None => return Ok(None),
                Some(Err(e)) => return Err(format!("replacing spill read: {e}")),
                Some(Ok(b)) if b.num_rows() == 0 => continue,
                Some(Ok(b)) => {
                    let keys = convert_keys(converter, &b, key_cols)?;
                    return Ok(Some(Self { reader, batch: b, keys, pos: 0, batch_seq: 0 }));
                }
            }
        }
    }

    fn cur_key(&self) -> Box<[u8]> {
        self.keys.row(self.pos).as_ref().into()
    }

    fn advance(&mut self, converter: &RowConverter, key_cols: &[usize]) -> Result<bool, String> {
        self.pos += 1;
        if self.pos < self.batch.num_rows() {
            return Ok(true);
        }
        loop {
            match self.reader.next() {
                None => return Ok(false),
                Some(Err(e)) => return Err(format!("replacing spill read: {e}")),
                Some(Ok(b)) if b.num_rows() == 0 => continue,
                Some(Ok(b)) => {
                    let keys = convert_keys(converter, &b, key_cols)?;
                    self.batch = b;
                    self.keys = keys;
                    self.pos = 0;
                    self.batch_seq += 1;
                    return Ok(true);
                }
            }
        }
    }
}

fn flush_picks(schema: &SchemaRef, pool: &mut Vec<RecordBatch>, pool_map: &mut HashMap<(usize, usize), usize>, picks: &mut Vec<(usize, usize)>) -> Result<RecordBatch, String> {
    let ncols = schema.fields().len();
    let mut cols = Vec::with_capacity(ncols);
    for c in 0..ncols {
        let arrs: Vec<&dyn Array> = pool.iter().map(|b| b.column(c).as_ref()).collect();
        cols.push(interleave(&arrs, picks).map_err(|e| format!("replacing interleave: {e}"))?);
    }
    pool.clear();
    pool_map.clear();
    picks.clear();
    RecordBatch::try_new(schema.clone(), cols).map_err(|e| format!("replacing merge batch: {e}"))
}

fn project_batch(b: RecordBatch, final_proj: &Option<Vec<usize>>) -> DFResult<RecordBatch> {
    match final_proj {
        None => Ok(b),
        Some(proj) => b.project(proj).map_err(|e| DataFusionError::ArrowError(Box::new(e), None)),
    }
}

fn kway_merge_spills(
    schema: &SchemaRef,
    key_cols: &[usize],
    version_col: Option<usize>,
    guard: SpillGuard,
) -> Result<Vec<RecordBatch>, String> {
    let converter = make_converter(schema, key_cols)?;
    let mut cursors: Vec<RunCursor> = Vec::with_capacity(guard.0.len());
    // BinaryHeap is max-heap; Reverse orders by smallest key_bytes, then oldest run_idx.
    let mut heap: BinaryHeap<Reverse<(Box<[u8]>, usize)>> = BinaryHeap::new();
    for p in &guard.0 {
        if let Some(c) = RunCursor::open(p, &converter, key_cols)? {
            let idx = cursors.len();
            heap.push(Reverse((c.cur_key(), idx)));
            cursors.push(c);
        }
    }

    let mut out = Vec::new();
    let mut pool: Vec<RecordBatch> = Vec::new();
    let mut pool_map: HashMap<(usize, usize), usize> = HashMap::new();
    let mut picks: Vec<(usize, usize)> = Vec::with_capacity(SPILL_OUT_BATCH);

    while let Some(Reverse((cur_key, first_run))) = heap.pop() {
        let mut win_batch = cursors[first_run].batch.clone();
        let mut win_seq = cursors[first_run].batch_seq;
        let mut win_run = first_run;
        let mut win_row = cursors[first_run].pos;
        let mut win_ver = match version_col {
            Some(vc) => Some(ScalarValue::try_from_array(win_batch.column(vc), win_row).map_err(|e| format!("replacing version: {e}"))?),
            None => None,
        };
        if cursors[first_run].advance(&converter, key_cols)? {
            heap.push(Reverse((cursors[first_run].cur_key(), first_run)));
        }

        // Consume all equal keys in strict oldest -> newest run order.
        while let Some(Reverse((next_key, _))) = heap.peek() {
            if *next_key != cur_key {
                break;
            }
            let Reverse((_, r_idx)) = heap.pop().unwrap();
            let c_batch = &cursors[r_idx].batch;
            let c_row = cursors[r_idx].pos;
            let cand_ver = match version_col {
                Some(vc) => Some(ScalarValue::try_from_array(c_batch.column(vc), c_row).map_err(|e| format!("replacing version: {e}"))?),
                None => None,
            };
            if should_replace(&cand_ver, &win_ver) {
                win_batch = c_batch.clone();
                win_seq = cursors[r_idx].batch_seq;
                win_run = r_idx;
                win_row = c_row;
                win_ver = cand_ver;
            }
            if cursors[r_idx].advance(&converter, key_cols)? {
                heap.push(Reverse((cursors[r_idx].cur_key(), r_idx)));
            }
        }

        let pidx = *pool_map.entry((win_run, win_seq)).or_insert_with(|| {
            let i = pool.len();
            pool.push(win_batch);
            i
        });
        picks.push((pidx, win_row));
        if picks.len() >= SPILL_OUT_BATCH {
            out.push(flush_picks(schema, &mut pool, &mut pool_map, &mut picks)?);
        }
    }
    if !picks.is_empty() {
        out.push(flush_picks(schema, &mut pool, &mut pool_map, &mut picks)?);
    }
    drop(cursors);
    drop(guard);
    Ok(out)
}

/// Physical operator that consumes ordered input plans (oldest part -> newest part -> tail),
/// deduplicates by `key_cols` (keeping highest `version_col` or last row), spills to disk when
/// buffered rows exceed `SPEEDYDB_REPLACING_MEM_MB`, and optionally projects back to `final_proj`.
pub struct LatestVersionExec {
    inputs: Vec<Arc<dyn ExecutionPlan>>,
    full_schema: SchemaRef,
    key_cols: Vec<usize>,
    version_col: Option<usize>,
    final_proj: Option<Vec<usize>>,
    out_schema: SchemaRef,
    props: Arc<PlanProperties>,
}

impl LatestVersionExec {
    pub fn new(
        inputs: Vec<Arc<dyn ExecutionPlan>>,
        full_schema: SchemaRef,
        key_cols: Vec<usize>,
        version_col: Option<usize>,
        final_proj: Option<Vec<usize>>,
    ) -> DFResult<Self> {
        let out_schema = match &final_proj {
            Some(p) => Arc::new(full_schema.project(p)?),
            None => full_schema.clone(),
        };
        let props = Arc::new(PlanProperties::new(
            EquivalenceProperties::new(out_schema.clone()),
            Partitioning::UnknownPartitioning(1),
            EmissionType::Final,
            Boundedness::Bounded,
        ));
        Ok(Self { inputs, full_schema, key_cols, version_col, final_proj, out_schema, props })
    }
}

impl fmt::Debug for LatestVersionExec {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("LatestVersionExec")
            .field("inputs", &self.inputs.len())
            .field("key_cols", &self.key_cols)
            .field("version_col", &self.version_col)
            .finish()
    }
}

impl DisplayAs for LatestVersionExec {
    fn fmt_as(&self, _t: DisplayFormatType, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "LatestVersionExec: inputs={}, keys={:?}, version={:?}", self.inputs.len(), self.key_cols, self.version_col)
    }
}

impl ExecutionPlan for LatestVersionExec {
    fn name(&self) -> &str {
        "LatestVersionExec"
    }

    fn properties(&self) -> &Arc<PlanProperties> {
        &self.props
    }

    fn apply_expressions(&self, _f: &mut dyn FnMut(&Arc<dyn datafusion::physical_expr::PhysicalExpr>) -> DFResult<datafusion::common::tree_node::TreeNodeRecursion>) -> DFResult<datafusion::common::tree_node::TreeNodeRecursion> {
        Ok(datafusion::common::tree_node::TreeNodeRecursion::Continue)
    }

    fn children(&self) -> Vec<&Arc<dyn ExecutionPlan>> {
        self.inputs.iter().collect()
    }

    fn with_new_children(self: Arc<Self>, children: Vec<Arc<dyn ExecutionPlan>>) -> DFResult<Arc<dyn ExecutionPlan>> {
        Ok(Arc::new(Self::new(children, self.full_schema.clone(), self.key_cols.clone(), self.version_col, self.final_proj.clone())?))
    }

    fn execute(&self, _partition: usize, ctx: Arc<TaskContext>) -> DFResult<SendableRecordBatchStream> {
        let inputs = self.inputs.clone();
        let full_schema = self.full_schema.clone();
        let key_cols = self.key_cols.clone();
        let version_col = self.version_col;
        let final_proj = self.final_proj.clone();
        let out_schema = self.out_schema.clone();
        let mem_limit = spill_mem_bytes();

        let fut = async move {
            let mut batches = Vec::new();
            let mut cur_bytes = 0usize;
            let mut guard = SpillGuard(Vec::new());
            // Sequential oldest -> newest guarantees deterministic commit-order tie-breaking.
            for child in inputs {
                let parts = child.properties().output_partitioning().partition_count();
                for p in 0..parts {
                    let mut stream = child.execute(p, ctx.clone())?;
                    while let Some(b) = stream.next().await {
                        let b = b?;
                        if b.num_rows() == 0 {
                            continue;
                        }
                        cur_bytes += b.get_array_memory_size();
                        batches.push(b);
                        if cur_bytes >= mem_limit {
                            spill_chunk(&full_schema, &mut batches, &key_cols, version_col, &mut guard)
                                .map_err(DataFusionError::Execution)?;
                            cur_bytes = 0;
                        }
                    }
                }
            }
            if guard.0.is_empty() {
                let deduped = dedup_batches(&full_schema, &batches, &key_cols, version_col)
                    .map_err(DataFusionError::Execution)?;
                match deduped {
                    None => Ok(Vec::new()),
                    Some(b) => Ok(vec![project_batch(b, &final_proj)?]),
                }
            } else {
                if !batches.is_empty() {
                    spill_chunk(&full_schema, &mut batches, &key_cols, version_col, &mut guard)
                        .map_err(DataFusionError::Execution)?;
                }
                let merged = kway_merge_spills(&full_schema, &key_cols, version_col, guard)
                    .map_err(DataFusionError::Execution)?;
                merged.into_iter().map(|b| project_batch(b, &final_proj)).collect::<DFResult<Vec<_>>>()
            }
        };
        let stream = futures::stream::once(fut)
            .flat_map(|res| match res {
                Ok(bs) => futures::stream::iter(bs.into_iter().map(Ok)).boxed(),
                Err(e) => futures::stream::once(async move { Err(e) }).boxed(),
            });
        Ok(Box::pin(RecordBatchStreamAdapter::new(out_schema, stream)))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use datafusion::arrow::array::{Float64Array, Int64Array, StringArray};
    use datafusion::arrow::datatypes::{DataType, Field, Schema};

    #[test]
    fn dedup_keeps_highest_version_and_last_tie() {
        let schema = Arc::new(Schema::new(vec![
            Field::new("k", DataType::Utf8, false),
            Field::new("ver", DataType::Int64, true),
            Field::new("v", DataType::Float64, true),
        ]));
        let b1 = RecordBatch::try_new(
            schema.clone(),
            vec![
                Arc::new(StringArray::from(vec!["a", "b", "c"])),
                Arc::new(Int64Array::from(vec![Some(10), Some(5), Some(1)])),
                Arc::new(Float64Array::from(vec![Some(1.0), Some(2.0), Some(3.0)])),
            ],
        ).unwrap();
        let b2 = RecordBatch::try_new(
            schema.clone(),
            vec![
                Arc::new(StringArray::from(vec!["a", "b", "c"])),
                Arc::new(Int64Array::from(vec![Some(9), Some(5), Some(2)])), // a older, b tie, c newer
                Arc::new(Float64Array::from(vec![Some(10.0), Some(20.0), Some(30.0)])),
            ],
        ).unwrap();
        let out = dedup_batches(&schema, &[b1, b2], &[0], Some(1)).unwrap().unwrap();
        assert_eq!(out.num_rows(), 3);
        let ks = out.column(0).as_any().downcast_ref::<StringArray>().unwrap();
        let vs = out.column(2).as_any().downcast_ref::<Float64Array>().unwrap();
        let got: HashMap<_, _> = (0..3).map(|i| (ks.value(i), vs.value(i))).collect();
        assert_eq!(got["a"], 1.0);   // version 10 beats 9
        assert_eq!(got["b"], 20.0);  // tie at version 5: later batch wins
        assert_eq!(got["c"], 30.0);  // version 2 beats 1
    }

    #[test]
    fn dedup_without_version_keeps_last_commit() {
        let schema = Arc::new(Schema::new(vec![
            Field::new("k", DataType::Utf8, false),
            Field::new("v", DataType::Int64, false),
        ]));
        let b1 = RecordBatch::try_new(schema.clone(), vec![Arc::new(StringArray::from(vec!["x", "y"])), Arc::new(Int64Array::from(vec![1, 2]))]).unwrap();
        let b2 = RecordBatch::try_new(schema.clone(), vec![Arc::new(StringArray::from(vec!["x"])), Arc::new(Int64Array::from(vec![99]))]).unwrap();
        let out = dedup_batches(&schema, &[b1, b2], &[0], None).unwrap().unwrap();
        assert_eq!(out.num_rows(), 2);
        let ks = out.column(0).as_any().downcast_ref::<StringArray>().unwrap();
        let vs = out.column(1).as_any().downcast_ref::<Int64Array>().unwrap();
        let got: HashMap<_, _> = (0..2).map(|i| (ks.value(i), vs.value(i))).collect();
        assert_eq!(got["x"], 99);
        assert_eq!(got["y"], 2);
    }

    #[test]
    fn spill_merge_matches_in_memory_dedup() {
        let schema = Arc::new(Schema::new(vec![
            Field::new("k", DataType::Utf8, false),
            Field::new("ver", DataType::Int64, true),
            Field::new("v", DataType::Int64, false),
        ]));
        let mk = |rows: Vec<(&str, Option<i64>, i64)>| {
            RecordBatch::try_new(
                schema.clone(),
                vec![
                    Arc::new(StringArray::from(rows.iter().map(|r| r.0).collect::<Vec<_>>())),
                    Arc::new(Int64Array::from(rows.iter().map(|r| r.1).collect::<Vec<_>>())),
                    Arc::new(Int64Array::from(rows.iter().map(|r| r.2).collect::<Vec<_>>())),
                ],
            ).unwrap()
        };
        let chunks = vec![
            mk(vec![("a", Some(5), 1), ("b", None, 2), ("c", Some(3), 3)]),
            mk(vec![("a", Some(2), 10), ("b", Some(1), 20), ("d", Some(7), 4)]),
            mk(vec![("a", Some(5), 100), ("c", None, 300), ("d", Some(7), 400)]),
        ];
        let mem = dedup_batches(&schema, &chunks, &[0], Some(1)).unwrap().unwrap();
        let mut guard = SpillGuard(Vec::new());
        let before = SPILLS.load(Ordering::Relaxed);
        for c in chunks {
            let mut v = vec![c];
            spill_chunk(&schema, &mut v, &[0], Some(1), &mut guard).unwrap();
        }
        assert!(SPILLS.load(Ordering::Relaxed) >= before + 3);
        let merged = kway_merge_spills(&schema, &[0], Some(1), guard).unwrap();
        let sp = concat_batches(&schema, &merged).unwrap();
        let to_map = |b: &RecordBatch| {
            let ks = b.column(0).as_any().downcast_ref::<StringArray>().unwrap();
            let vs = b.column(2).as_any().downcast_ref::<Int64Array>().unwrap();
            (0..b.num_rows()).map(|i| (ks.value(i).to_string(), vs.value(i))).collect::<HashMap<_, _>>()
        };
        assert_eq!(to_map(&sp), to_map(&mem));
        assert_eq!(to_map(&sp)["a"], 100); // tie ver=5 -> later run wins
        assert_eq!(to_map(&sp)["b"], 20);  // ver=1 beats NULL
        assert_eq!(to_map(&sp)["c"], 3);   // ver=3 beats NULL
        assert_eq!(to_map(&sp)["d"], 400); // tie ver=7 -> later run wins
    }
}

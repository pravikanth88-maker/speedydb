// SPB part files: layout, writer and reader.
//
//   [header: "SPBPART1", 56 zero bytes]
//   [column blocks, each 64-byte aligned: column 0's blocks in order, then column 1's, ...]
//   [footer]
//   [tail, 32 bytes: footer offset u64, footer length u64, CRC-32 of the footer u32,
//    version u32, "SPBTAIL1"]
//
// Footer: rows u64, columns u32, blocks u32; per column: name and Arrow type (u16 length +
// UTF-8 each), nullable u8, kind u8, zero u8;
// per block: rows u32; then per block and column an entry of 48 bytes:
//   offset u64, length u64, validity offset u64 (0: no NULLs), NULLs u32, encoding u8,
//   bits u8, flags u8 (1: min and max hold), zero u8, min i64, max i64.
// Integers keep min and max as i64, floats as f64 bits; text keeps none.
// Files are written under a temporary name, fsynced and renamed, so a part is whole or absent.

use super::ints::{self, Aligned, Block, BLOCK_ROWS};
use super::text;
use datafusion::arrow::array::{Array, ArrayData, ArrayRef, AsArray, RecordBatch, make_array};
use datafusion::arrow::buffer::{BooleanBuffer, Buffer, NullBuffer};
use datafusion::arrow::datatypes::*;
use std::io::Write;
use std::path::{Path, PathBuf};
use std::sync::Arc;

pub const EXT: &str = "spb";
const HEAD: &[u8; 8] = b"SPBPART1";
const TAIL: &[u8; 8] = b"SPBTAIL1";
/// 3: text blocks OnPair-compressed (2: FSST tables in blocks; 1: in the footer)
/// 4: the same with column types an older build does not know (decimals, lists, structs, ..). Written only for
/// parts that have such a column: every other part stays readable by builds that read 3.
const VERSION: u32 = 4;
const VERSION_PLAIN: u32 = 3;
const ENTRY: usize = 48;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Kind {
    /// Integer-like: stored by `ints` (booleans as 0 and 1).
    Int,
    Float,
    Text,
    /// Decimals of more than 18 digits: stored by `wide`.
    Wide,
    /// Types made of parts (lists, structs, UUIDs, ..): stored by `nested`.
    Nested,
}

impl Kind {
    /// The kind a file names by `b`.
    pub(super) fn of(b: u8) -> Option<Kind> {
        [Kind::Int, Kind::Float, Kind::Text, Kind::Wide, Kind::Nested].into_iter().find(|&k| k as u8 == b)
    }
}

/// The digits and scale of a decimal type.
pub(super) fn decimal(dt: &DataType) -> Option<(u8, i8)> {
    match dt {
        DataType::Decimal32(p, s) | DataType::Decimal64(p, s) | DataType::Decimal128(p, s) | DataType::Decimal256(p, s) => Some((*p, *s)),
        _ => None,
    }
}

/// How a column of this type is stored, or None when SPB does not store it.
pub fn kind_of(dt: &DataType) -> Option<Kind> {
    use DataType::*;
    Some(match dt {
        Boolean | Int8 | Int16 | Int32 | Int64 | UInt8 | UInt16 | UInt32 | UInt64 | Date32 | Date64 | Time32(_) | Time64(_) | Timestamp(_, _) | Duration(_) => Kind::Int,
        Float32 | Float64 => Kind::Float,
        Utf8 | LargeUtf8 | Utf8View | Binary | LargeBinary | BinaryView => Kind::Text,
        // up to 18 digits: the whole number behind it (12.34 as 1234) fits an i64
        Decimal32(..) | Decimal64(..) => Kind::Int,
        Decimal128(p, _) | Decimal256(p, _) => if *p <= 18 { Kind::Int } else { Kind::Wide },
        t if super::nested::stores(t) => Kind::Nested,
        _ => return None,
    })
}

/// True when every column of `schema` can be stored.
pub fn supports(schema: &Schema) -> Result<(), String> {
    for f in schema.fields() {
        if kind_of(f.data_type()).is_none() {
            return Err(format!("SPB does not store column {} of type {}", f.name(), f.data_type()));
        }
    }
    Ok(())
}

#[derive(Clone, Copy, Debug, Default)]
pub struct Entry {
    pub off: u64,
    pub len: u64,
    pub valid_off: u64,
    pub nulls: u32,
    pub enc: u8,
    pub bits: u8,
    pub flags: u8,
    pub min: i64,
    pub max: i64,
}

impl Entry {
    pub fn has_stats(&self) -> bool {
        self.flags & 1 != 0
    }
    fn put(&self, out: &mut Vec<u8>) {
        out.extend_from_slice(&self.off.to_le_bytes());
        out.extend_from_slice(&self.len.to_le_bytes());
        out.extend_from_slice(&self.valid_off.to_le_bytes());
        out.extend_from_slice(&self.nulls.to_le_bytes());
        out.extend_from_slice(&[self.enc, self.bits, self.flags, 0]);
        out.extend_from_slice(&self.min.to_le_bytes());
        out.extend_from_slice(&self.max.to_le_bytes());
    }
    fn get(b: &[u8]) -> Entry {
        let u = |at: usize| u64::from_le_bytes(b[at..at + 8].try_into().unwrap());
        Entry { off: u(0), len: u(8), valid_off: u(16), nulls: u32::from_le_bytes(b[24..28].try_into().unwrap()), enc: b[28], bits: b[29], flags: b[30], min: u(32) as i64, max: u(40) as i64 }
    }
}

// ---- writing ---------------------------------------------------------------------------

/// The values of an integer-like array as i64, NULLs as the smallest valid value (so they never
/// widen a block). (min, max) of the valid values, None when all are NULL.
fn int_values(a: &dyn Array) -> (Vec<i64>, Option<(i64, i64)>) {
    use DataType::*;
    macro_rules! p { ($t:ty) => { a.as_primitive::<$t>().values().iter().map(|&x| x as i64).collect::<Vec<i64>>() } }
    let mut v: Vec<i64> = match a.data_type() {
        Boolean => a.as_boolean().values().iter().map(|b| b as i64).collect(),
        Int8 => p!(Int8Type),
        Int16 => p!(Int16Type),
        Int32 => p!(Int32Type),
        Int64 => p!(Int64Type),
        UInt8 => p!(UInt8Type),
        UInt16 => p!(UInt16Type),
        UInt32 => p!(UInt32Type),
        UInt64 => p!(UInt64Type),
        Date32 => p!(Date32Type),
        Date64 => p!(Date64Type),
        Time32(TimeUnit::Second) => p!(Time32SecondType),
        Time32(_) => p!(Time32MillisecondType),
        Time64(TimeUnit::Microsecond) => p!(Time64MicrosecondType),
        Time64(_) => p!(Time64NanosecondType),
        Timestamp(TimeUnit::Second, _) => p!(TimestampSecondType),
        Timestamp(TimeUnit::Millisecond, _) => p!(TimestampMillisecondType),
        Timestamp(TimeUnit::Microsecond, _) => p!(TimestampMicrosecondType),
        Timestamp(TimeUnit::Nanosecond, _) => p!(TimestampNanosecondType),
        Duration(TimeUnit::Second) => p!(DurationSecondType),
        Duration(TimeUnit::Millisecond) => p!(DurationMillisecondType),
        Duration(TimeUnit::Microsecond) => p!(DurationMicrosecondType),
        Duration(TimeUnit::Nanosecond) => p!(DurationNanosecondType),
        Decimal32(..) => p!(Decimal32Type),
        Decimal64(..) => p!(Decimal64Type),
        Decimal128(..) => p!(Decimal128Type),
        Decimal256(..) => a.as_primitive::<Decimal256Type>().values().iter().map(|x| x.as_i128() as i64).collect(),
        t => unreachable!("not an integer kind: {t}"),
    };
    // u64 keeps its bits: compare as u64 for min/max
    let unsigned = matches!(a.data_type(), UInt64);
    let valid = |i: usize| a.is_valid(i);
    let mut mm: Option<(i64, i64)> = None;
    for (i, &x) in v.iter().enumerate() {
        if valid(i) {
            mm = Some(match mm {
                None => (x, x),
                Some((lo, hi)) if unsigned => (if (x as u64) < (lo as u64) { x } else { lo }, if (x as u64) > (hi as u64) { x } else { hi }),
                Some((lo, hi)) => (lo.min(x), hi.max(x)),
            });
        }
    }
    if a.null_count() > 0 {
        let fill = mm.map_or(0, |m| m.0);
        for (i, x) in v.iter_mut().enumerate() {
            if !valid(i) {
                *x = fill;
            }
        }
    }
    (v, mm)
}

/// `int_values` of a column without NULLs (the order of its values is theirs).
pub(super) fn order_keys(a: &dyn Array) -> Vec<i64> {
    int_values(a).0
}

/// True when every valid value of a decimal column stored as i64 fits one. Its type allows 18
/// digits, but Arrow does not check values against their type.
fn decimals_fit(a: &dyn Array) -> bool {
    macro_rules! ok { ($t:ty, $f:expr) => { a.as_primitive::<$t>().iter().flatten().all($f) } }
    match a.data_type() {
        DataType::Decimal128(..) => ok!(Decimal128Type, |x| i64::try_from(x).is_ok()),
        DataType::Decimal256(..) => ok!(Decimal256Type, |x| x.to_i128().is_some_and(|x| i64::try_from(x).is_ok())),
        _ => true,
    }
}

/// The values of a wide decimal array, NULLs as the smallest valid value.
fn wide_values(a: &dyn Array) -> Vec<i256> {
    let v: Vec<Option<i256>> = match a.data_type() {
        DataType::Decimal128(..) => a.as_primitive::<Decimal128Type>().iter().map(|x| x.map(i256::from_i128)).collect(),
        DataType::Decimal256(..) => a.as_primitive::<Decimal256Type>().iter().collect(),
        t => unreachable!("not a wide decimal: {t}"),
    };
    let fill = v.iter().flatten().copied().min().unwrap_or_default();
    v.into_iter().map(|x| x.unwrap_or(fill)).collect()
}

/// The values of a text or binary array as byte slices (NULLs empty).
fn byte_values(a: &dyn Array) -> Vec<&[u8]> {
    use DataType::*;
    // `$s.value(i)` as bytes for each valid row, empty for NULLs
    macro_rules! vals { ($s:expr, $bytes:ident) => {{ let s = $s; (0..a.len()).map(|i| if a.is_valid(i) { vals!(@ s.value(i), $bytes) } else { &[][..] }).collect() }};
        (@ $v:expr, str) => { $v.as_bytes() };
        (@ $v:expr, bin) => { $v };
    }
    match a.data_type() {
        Utf8 => vals!(a.as_string::<i32>(), str),
        LargeUtf8 => vals!(a.as_string::<i64>(), str),
        Utf8View => vals!(a.as_string_view(), str),
        Binary => vals!(a.as_binary::<i32>(), bin),
        LargeBinary => vals!(a.as_binary::<i64>(), bin),
        BinaryView => vals!(a.as_binary_view(), bin),
        t => unreachable!("not a text kind: {t}"),
    }
}

/// One encoded column block: payload, validity bitmap, entry fields.
pub(super) struct ColBlock {
    pub payload: Vec<u8>,
    pub valid: Option<Vec<u8>>,
    pub entry: Entry,
    /// `kind` as asked, or Wide for decimals with more digits than their type says.
    pub kind: Kind,
}

/// Writes a part file from record batches: `create`, any number of `write`, then `finish`.
///
/// Full blocks wait in a small queue and are encoded together, every column of every queued
/// block at once (as DataFusion's parallel Parquet writer encodes row groups and columns in
/// parallel): one block alone leaves most threads idle while its longest text column encodes.
/// A full queue is encoded in the background while the next one fills (one queue at a time,
/// results kept in block order), so reading the input and encoding overlap.
/// SPEEDYDB_SPB_ENCODE_BLOCKS sets the queue (default half the threads, 1-8; 1 encodes each
/// block as it fills).
///
/// Blocks are encoded as they fill and held until `finish`, which writes them column by
/// column: each column's blocks sit together, as in ClickHouse's wide parts, Parquet's column
/// chunks and Vortex's segments. A scan of a few columns then reads a few contiguous ranges
/// (and the kernel's read-ahead stays within them) instead of touching the whole file.
pub struct Writer {
    path: PathBuf,
    tmp: PathBuf,
    file: std::io::BufWriter<std::fs::File>,
    schema: SchemaRef,
    kinds: Vec<Kind>,
    pending: Vec<RecordBatch>,
    pending_rows: usize,
    at: u64,
    rows: u64,
    block_rows: Vec<u32>,
    /// full blocks not yet encoded
    ready: Vec<RecordBatch>,
    /// the queue being encoded in the background: its blocks' rows, and where its columns come
    inflight: Option<(Vec<u32>, std::sync::mpsc::Receiver<Vec<ColBlock>>)>,
    /// encoded blocks, each with every column, until `finish`
    held: Vec<Vec<ColBlock>>,
    held_bytes: u64,
    /// written at no more than the merges' speed (`set_paced`), and bytes since the last sync
    paced: bool,
    unsynced: usize,
}

/// SPEEDYDB_MERGE_WRITE_MB: megabytes a second merges and re-sorts may write, all tables
/// together (0, the default: no limit). For disks that stall under long writes.
fn merge_limit() -> f64 {
    static MB: std::sync::OnceLock<f64> = std::sync::OnceLock::new();
    *MB.get_or_init(|| std::env::var("SPEEDYDB_MERGE_WRITE_MB").ok().and_then(|v| v.parse().ok()).filter(|v| *v > 0.0).unwrap_or(0.0) * 1048576.0)
}

/// Waits until `bytes` more may be written at `limit` bytes a second.
fn pace(bytes: usize, limit: f64) {
    static NEXT: std::sync::Mutex<Option<std::time::Instant>> = std::sync::Mutex::new(None);
    let now = std::time::Instant::now();
    let at = {
        let mut next = NEXT.lock().unwrap();
        let at = next.unwrap_or(now).max(now);
        *next = Some(at + std::time::Duration::from_secs_f64(bytes as f64 / limit));
        at
    };
    std::thread::sleep(at - now);
}

impl Writer {
    /// Holds this file to the merges' write limit, if one is set.
    pub fn set_paced(&mut self) {
        self.paced = merge_limit() > 0.0;
    }

    pub fn create(path: &Path, schema: SchemaRef) -> Result<Writer, String> {
        supports(&schema)?;
        let tmp = path.with_extension("spb.tmp");
        let mut file = std::io::BufWriter::with_capacity(4 << 20, std::fs::File::create(&tmp).map_err(|e| format!("{}: {e}", tmp.display()))?);
        let mut head = [0u8; 64];
        head[..8].copy_from_slice(HEAD);
        file.write_all(&head).map_err(|e| e.to_string())?;
        let kinds = schema.fields().iter().map(|f| kind_of(f.data_type()).unwrap()).collect();
        Ok(Writer { path: path.to_path_buf(), tmp, file, schema, kinds, pending: Vec::new(), pending_rows: 0, at: 64, rows: 0, block_rows: Vec::new(), ready: Vec::new(), inflight: None, held: Vec::new(), held_bytes: 0, paced: false, unsynced: 0 })
    }

    pub fn rows(&self) -> u64 {
        let inflight = self.inflight.as_ref().map_or(0, |(r, _)| r.iter().map(|&x| x as u64).sum::<u64>());
        self.rows + inflight + self.ready.iter().map(|b| b.num_rows() as u64).sum::<u64>() + self.pending_rows as u64
    }

    /// Encoded bytes so far (blocks only, not those still queued; the footer comes at `finish`).
    pub fn bytes(&self) -> u64 {
        self.held_bytes
    }

    pub fn write(&mut self, batch: &RecordBatch) -> Result<(), String> {
        if batch.schema().fields() != self.schema.fields() {
            return Err("SPB writer: batch schema differs from the file's".into());
        }
        for (c, f) in self.schema.fields().iter().enumerate() {
            if self.kinds[c] == Kind::Int && decimal(f.data_type()).is_some() && !decimals_fit(batch.column(c).as_ref()) {
                return Err(format!("SPB writer: a value of column {} has more digits than its type {}", f.name(), f.data_type()));
            }
        }
        let mut b = batch.clone();
        while b.num_rows() > 0 {
            let take = (BLOCK_ROWS - self.pending_rows).min(b.num_rows());
            self.pending.push(b.slice(0, take));
            self.pending_rows += take;
            b = b.slice(take, b.num_rows() - take);
            if self.pending_rows == BLOCK_ROWS {
                self.flush_block()?;
            }
        }
        Ok(())
    }

    /// Queues the rows waiting as one block; encodes the queue once it is full.
    fn flush_block(&mut self) -> Result<(), String> {
        if self.pending_rows == 0 {
            return Ok(());
        }
        let batch = datafusion::arrow::compute::concat_batches(&self.schema, &self.pending).map_err(|e| e.to_string())?;
        self.pending.clear();
        self.pending_rows = 0;
        self.ready.push(batch);
        if self.ready.len() >= encode_blocks() {
            self.encode_ready()?;
        }
        Ok(())
    }

    /// Starts encoding the queued blocks in the background, every column of every block in
    /// parallel, after taking in the queue encoded before them.
    fn encode_ready(&mut self) -> Result<(), String> {
        self.take_encoded()?;
        if self.ready.is_empty() {
            return Ok(());
        }
        let ready = std::mem::take(&mut self.ready);
        let rows = ready.iter().map(|b| b.num_rows() as u32).collect();
        let kinds = self.kinds.clone();
        let (tx, rx) = std::sync::mpsc::channel();
        let job = move || {
            use rayon::prelude::*;
            let n = kinds.len();
            let cols: Vec<ColBlock> = (0..ready.len() * n).into_par_iter().map(|i| encode_col(ready[i / n].column(i % n).as_ref(), kinds[i % n])).collect();
            let _ = tx.send(cols);
        };
        // on a rayon worker, waiting for a job of the same pool could leave none to run it
        if rayon::current_thread_index().is_some() {
            job();
        } else {
            rayon::spawn(job);
        }
        self.inflight = Some((rows, rx));
        Ok(())
    }

    /// Waits for the queue being encoded and keeps its blocks, in order.
    fn take_encoded(&mut self) -> Result<(), String> {
        let Some((rows, rx)) = self.inflight.take() else { return Ok(()) };
        let mut cols = rx.recv().map_err(|_| "SPB writer: encoding a block failed".to_string())?;
        let n = self.kinds.len();
        for r in rows {
            let rest = cols.split_off(n);
            let block = std::mem::replace(&mut cols, rest);
            self.held_bytes += block.iter().map(|cb| (cb.payload.len() + cb.valid.as_ref().map_or(0, |v| v.len())) as u64).sum::<u64>();
            self.held.push(block);
            self.block_rows.push(r);
            self.rows += r as u64;
        }
        Ok(())
    }

    /// Appends `b` at the next 64-byte boundary; returns its offset.
    fn put(&mut self, b: &[u8]) -> Result<u64, String> {
        let pad = (self.at.next_multiple_of(64) - self.at) as usize;
        self.file.write_all(&[0u8; 64][..pad]).map_err(|e| e.to_string())?;
        let off = self.at + pad as u64;
        if self.paced {
            pace(b.len(), merge_limit());
        }
        self.file.write_all(b).map_err(|e| e.to_string())?;
        self.unsynced += b.len();
        if self.paced && self.unsynced >= 16 << 20 {
            // onto the disk as it goes, not in one burst from the page cache at the end
            self.file.flush().and_then(|_| self.file.get_ref().sync_data()).map_err(|e| e.to_string())?;
            self.unsynced = 0;
        }
        self.at = off + b.len() as u64;
        Ok(off)
    }

    /// Writes the last block and the footer, fsyncs and renames into place. Returns the file's
    /// bytes.
    pub fn finish(self) -> Result<u64, String> {
        self.finish_with(true)
    }

    /// `finish`; `sync: false` leaves flushing the file and its directory to the caller (a live
    /// table publishes parts with its own syncs and save points).
    pub fn finish_with(mut self, sync: bool) -> Result<u64, String> {
        self.flush_block()?;
        self.encode_ready()?;
        self.take_encoded()?;
        // column by column; entries stay in block order, as the footer lists them
        let ncols = self.kinds.len();
        let mut held = std::mem::take(&mut self.held);
        let mut entries: Vec<Option<Entry>> = vec![None; held.len() * ncols];
        for c in 0..ncols {
            for (b, block) in held.iter_mut().enumerate() {
                let cb = &mut block[c];
                let payload = std::mem::take(&mut cb.payload);
                cb.entry.off = self.put(&payload)?;
                cb.entry.len = payload.len() as u64;
                if let Some(v) = cb.valid.take() {
                    cb.entry.valid_off = self.put(&v)?;
                }
                entries[b * ncols + c] = Some(cb.entry);
            }
        }
        drop(held);
        let mut f = Vec::new();
        f.extend_from_slice(&self.rows.to_le_bytes());
        f.extend_from_slice(&(self.kinds.len() as u32).to_le_bytes());
        f.extend_from_slice(&(self.block_rows.len() as u32).to_le_bytes());
        for (c, field) in self.schema.fields().iter().enumerate() {
            let name = field.name().as_bytes();
            let ty = field.data_type().to_string();
            f.extend_from_slice(&(name.len() as u16).to_le_bytes());
            f.extend_from_slice(name);
            f.extend_from_slice(&(ty.len() as u16).to_le_bytes());
            f.extend_from_slice(ty.as_bytes());
            f.push(field.is_nullable() as u8);
            f.push(self.kinds[c] as u8);
            f.push(0);
        }
        self.block_rows.iter().for_each(|r| f.extend_from_slice(&r.to_le_bytes()));
        let mut uses_zstd = false;
        let ncols = self.kinds.len();
        entries.iter().enumerate().for_each(|(idx, e)| {
            let e = e.expect("every column of every block");
            e.put(&mut f);
            let k = self.kinds[idx % ncols];
            // Detect ClickHouse-style ZSTD blocks so older readers reject cleanly by version.
            if (k == Kind::Float && e.enc == FLOAT_ZSTD) || (k == Kind::Text && e.bits == text::ZSTD) {
                uses_zstd = true;
            }
        });
        let foot = self.put(&f.clone())?;
        let mut tail = Vec::with_capacity(32);
        tail.extend_from_slice(&foot.to_le_bytes());
        tail.extend_from_slice(&(f.len() as u64).to_le_bytes());
        tail.extend_from_slice(&crc32fast::hash(&f).to_le_bytes());
        let new = uses_zstd || self.schema.fields().iter().any(|f| decimal(f.data_type()).is_some() || kind_of(f.data_type()) == Some(Kind::Nested));
        tail.extend_from_slice(&(if new { VERSION } else { VERSION_PLAIN }).to_le_bytes());
        tail.extend_from_slice(TAIL);
        self.file.write_all(&tail).map_err(|e| e.to_string())?;
        let bytes = self.at + 32;
        let file = self.file.into_inner().map_err(|e| e.to_string())?;
        if sync {
            crate::storage::disk::written(&self.tmp);
            file.sync_all().map_err(|e| e.to_string())?;
            crate::storage::disk::synced(&self.tmp);
        }
        drop(file);
        crate::storage::disk::rename(&self.tmp, &self.path).map_err(|e| format!("{}: {e}", self.path.display()))?;
        if let Some(dir) = self.path.parent().filter(|_| sync) {
            crate::format::fsync_dir(dir).map_err(|e| e.to_string())?;
        }
        Ok(bytes)
    }
}

/// Blocks a writer encodes together (see `Writer`).
fn encode_blocks() -> usize {
    static N: std::sync::OnceLock<usize> = std::sync::OnceLock::new();
    *N.get_or_init(|| std::env::var("SPEEDYDB_SPB_ENCODE_BLOCKS").ok().and_then(|v| v.parse().ok()).unwrap_or(rayon::current_num_threads() / 2).clamp(1, 8))
}

/// A float block's encoding (`Entry::enc`): raw little-endian values, ALP (f32/f64), or
/// byte-shuffled/XOR-delta + ZSTD (f32/f64).
pub const FLOAT_RAW: u8 = 0;
pub const FLOAT_ALP: u8 = 1;
pub const FLOAT_ZSTD: u8 = 2;

/// SPEEDYDB_SPB_ALP=off writes floats raw (for comparisons); files with either are read.
fn alp_enabled() -> bool {
    static ON: std::sync::OnceLock<bool> = std::sync::OnceLock::new();
    *ON.get_or_init(|| !matches!(std::env::var("SPEEDYDB_SPB_ALP").as_deref(), Ok("off") | Ok("0")))
}

pub(super) fn encode_col(a: &dyn Array, kind: Kind) -> ColBlock {
    // (a column's own values are checked in `write`; those inside a list or struct are not)
    let kind = if kind == Kind::Int && decimal(a.data_type()).is_some() && !decimals_fit(a) { Kind::Wide } else { kind };
    let valid = (a.null_count() > 0).then(|| {
        let n = a.nulls().unwrap();
        // the bits from offset 0 (a slice may start mid-byte)
        let bits = BooleanBuffer::from_iter((0..a.len()).map(|i| n.is_valid(i)));
        bits.values().to_vec()
    });
    let mut entry = Entry { nulls: a.null_count() as u32, ..Default::default() };
    let payload = match kind {
        Kind::Int => {
            let (v, mm) = int_values(a);
            let e = ints::encode(&v);
            entry.enc = e.enc;
            entry.bits = e.bits;
            // the encoded minimum is what decoding adds back; the entry's min/max are the
            // valid values' (for pruning), kept apart when they differ (u64 order)
            entry.flags = mm.is_some() as u8;
            let (lo, hi) = mm.unwrap_or((e.min, e.max));
            entry.min = lo;
            entry.max = hi;
            // decoding needs the block's own base: stored in the payload's first 8 bytes
            let mut p = Vec::with_capacity(64 + e.payload.len());
            p.extend_from_slice(&e.min.to_le_bytes());
            p.resize(64, 0);
            p.extend_from_slice(&e.payload);
            p
        }
        Kind::Float => {
            let (bytes, mm) = match a.data_type() {
                DataType::Float32 => {
                    let v = a.as_primitive::<Float32Type>();
                    let mm = minmax_f((0..v.len()).filter(|&i| v.is_valid(i)).map(|i| v.value(i) as f64));
                    // decimals at heart: ALP, else XOR/byte-shuffle + ZSTD (raw when neither saves enough)
                    match alp_enabled().then(|| super::alp::encode_f32(v.values())).flatten() {
                        Some(p) => {
                            entry.enc = FLOAT_ALP;
                            (p, mm)
                        }
                        None => match text::zstd_enabled().then(|| super::alp::encode_f32_zstd(v.values())).flatten() {
                            Some(p) => {
                                entry.enc = FLOAT_ZSTD;
                                (p, mm)
                            }
                            None => (v.values().iter().flat_map(|x| x.to_le_bytes()).collect::<Vec<u8>>(), mm),
                        },
                    }
                }
                _ => {
                    let v = a.as_primitive::<Float64Type>();
                    let mm = if v.null_count() == 0 {
                        super::simd::minmax_f64(v.values())
                    } else {
                        minmax_f((0..v.len()).filter(|&i| v.is_valid(i)).map(|i| v.value(i)))
                    };
                    // decimals at heart: ALP, else XOR/byte-shuffle + ZSTD (raw when neither saves enough)
                    match alp_enabled().then(|| super::alp::encode(v.values())).flatten() {
                        Some(p) => {
                            entry.enc = FLOAT_ALP;
                            (p, mm)
                        }
                        None => match text::zstd_enabled().then(|| super::alp::encode_f64_zstd(v.values())).flatten() {
                            Some(p) => {
                                entry.enc = FLOAT_ZSTD;
                                (p, mm)
                            }
                            None => (v.values().iter().flat_map(|x| x.to_le_bytes()).collect::<Vec<u8>>(), mm),
                        },
                    }
                }
            };
            if let Some((lo, hi)) = mm {
                entry.flags = 1;
                entry.min = lo.to_bits() as i64;
                entry.max = hi.to_bits() as i64;
            }
            bytes
        }
        Kind::Text => {
            let p = text::encode(&byte_values(a));
            entry.enc = p[0];
            entry.bits = p[1];
            p
        }
        Kind::Wide => {
            let (enc, p) = super::wide::encode(&wide_values(a), if matches!(a.data_type(), DataType::Decimal256(..)) { 4 } else { 2 });
            entry.enc = enc;
            p
        }
        Kind::Nested => super::nested::encode_block(&make_array(a.to_data())),
    };
    ColBlock { payload, valid, entry, kind }
}

/// (min, max) of floats, None when there are none or a NaN (no safe bounds).
fn minmax_f(v: impl Iterator<Item = f64>) -> Option<(f64, f64)> {
    let mut mm: Option<(f64, f64)> = None;
    for x in v {
        if x.is_nan() {
            return None;
        }
        mm = Some(mm.map_or((x, x), |(a, b)| (a.min(x), b.max(x))));
    }
    mm
}

// ---- reading ---------------------------------------------------------------------------

/// The bytes of a part file: mapped into memory on Linux and Windows, read by range elsewhere
/// (or where mapping fails).
enum Source {
    #[cfg(target_os = "linux")]
    Map { ptr: *const u8, len: usize, reader: Option<Arc<std::fs::File>> },
    #[cfg(windows)]
    Map { ptr: *const u8, len: usize },
    #[allow(dead_code)]
    File { file: std::fs::File, len: usize },
}
unsafe impl Send for Source {}
unsafe impl Sync for Source {}

impl Drop for Source {
    fn drop(&mut self) {
        #[cfg(target_os = "linux")]
        if let Source::Map { ptr, len, .. } = self {
            unsafe { libc::munmap(*ptr as *mut libc::c_void, *len) };
        }
        #[cfg(windows)]
        if let Source::Map { ptr, .. } = self {
            // SAFETY: the address MapViewOfFile gave, unmapped once
            unsafe { map::UnmapViewOfFile(*ptr as *const _) };
        }
    }
}

/// Windows' calls for mapping a file. std opens files so that others may delete or rename them,
/// and a mapping keeps that: a merge can remove a part that a query still reads.
#[cfg(windows)]
mod map {
    use std::ffi::c_void;
    #[repr(C)]
    pub struct Range {
        pub start: *const c_void,
        pub bytes: usize,
    }
    #[link(name = "kernel32")]
    unsafe extern "system" {
        pub fn CreateFileMappingW(file: *mut c_void, attr: *const c_void, protect: u32, hi: u32, lo: u32, name: *const u16) -> *mut c_void;
        pub fn MapViewOfFile(mapping: *mut c_void, access: u32, hi: u32, lo: u32, bytes: usize) -> *mut c_void;
        pub fn UnmapViewOfFile(at: *const c_void) -> i32;
        pub fn CloseHandle(h: *mut c_void) -> i32;
        pub fn GetCurrentProcess() -> *mut c_void;
        pub fn PrefetchVirtualMemory(process: *mut c_void, count: usize, ranges: *const Range, flags: u32) -> i32;
    }
    pub const PAGE_READONLY: u32 = 2;
    pub const FILE_MAP_READ: u32 = 4;

    /// SPEEDYDB_SPB_MAP=off: parts are read by range, as before (for comparisons).
    pub fn on() -> bool {
        static ON: std::sync::OnceLock<bool> = std::sync::OnceLock::new();
        *ON.get_or_init(|| !matches!(std::env::var("SPEEDYDB_SPB_MAP").as_deref(), Ok("off") | Ok("0")))
    }

    /// The whole file mapped for reading, None when Windows refuses.
    pub fn open(file: &std::fs::File) -> Option<*const u8> {
        use std::os::windows::io::AsRawHandle;
        // SAFETY: a valid file handle; the view keeps the mapping alive after its handle closes
        unsafe {
            let m = CreateFileMappingW(file.as_raw_handle() as *mut _, std::ptr::null(), PAGE_READONLY, 0, 0, std::ptr::null());
            if m.is_null() {
                return None;
            }
            let at = MapViewOfFile(m, FILE_MAP_READ, 0, 0, 0);
            CloseHandle(m);
            (!at.is_null()).then_some(at as *const u8)
        }
    }
}

/// SPEEDYDB_SPB_PREFETCH=off: no exact read-ahead advice before reading a mapped range.
#[cfg(any(target_os = "linux", windows))]
fn prefetch() -> bool {
    static ON: std::sync::OnceLock<bool> = std::sync::OnceLock::new();
    *ON.get_or_init(|| !matches!(std::env::var("SPEEDYDB_SPB_PREFETCH").as_deref(), Ok("off") | Ok("0")))
}

#[cfg(any(target_os = "linux", windows))]
fn advise_each() -> bool {
    static ON: std::sync::OnceLock<bool> = std::sync::OnceLock::new();
    *ON.get_or_init(|| !matches!(std::env::var("SPEEDYDB_SPB_ADVISE_EACH").as_deref(), Ok("off") | Ok("0")))
}

/// Bytes of a file range: borrowed from the mapping, or read into an aligned buffer.
pub enum Bytes<'a> {
    Borrowed(&'a [u8]),
    Owned(Aligned),
}
impl Bytes<'_> {
    pub fn get(&self) -> &[u8] {
        match self {
            Bytes::Borrowed(b) => b,
            Bytes::Owned(a) => a.bytes(),
        }
    }
}

impl Source {
    fn open(path: &Path) -> Result<Source, String> {
        let file = std::fs::File::open(path).map_err(|e| format!("{}: {e}", path.display()))?;
        let len = file.metadata().map_err(|e| e.to_string())?.len() as usize;
        #[cfg(target_os = "linux")]
        if len > 0 {
            use std::os::fd::AsRawFd;
            let ptr = unsafe { libc::mmap(std::ptr::null_mut(), len, libc::PROT_READ, libc::MAP_PRIVATE, file.as_raw_fd(), 0) };
            if ptr != libc::MAP_FAILED {
                crate::hw::advise_hugepage(ptr, len);
                // the read-ahead helpers' own handle, with the kernel's read-around off: they
                // read exactly the stretches asked for (a separate open file, so the mapping's
                // own faults keep their usual behaviour)
                let reader = (reader::helpers() > 0).then(|| std::fs::File::open(path).ok()).flatten().map(|f| {
                    unsafe { libc::posix_fadvise(f.as_raw_fd(), 0, 0, libc::POSIX_FADV_RANDOM) };
                    Arc::new(f)
                });
                return Ok(Source::Map { ptr: ptr as *const u8, len, reader });
            }
        }
        #[cfg(windows)]
        if len > 0
            && map::on()
            && let Some(ptr) = map::open(&file)
        {
            return Ok(Source::Map { ptr, len });
        }
        Ok(Source::File { file, len })
    }

    fn len(&self) -> usize {
        match self {
            #[cfg(any(target_os = "linux", windows))]
            Source::Map { len, .. } => *len,
            Source::File { len, .. } => *len,
        }
    }

    /// Starts reading bytes `off..off + len` of a mapped file into the page cache, without
    /// waiting (MADV_WILLNEED); nothing for a file read with `pread` or with the switch off.
    fn advise(&self, off: u64, len: u64) {
        #[cfg(target_os = "linux")]
        if let Source::Map { ptr, len: size, .. } = self
            && len > 0
            && prefetch()
            && off.saturating_add(len) <= *size as u64
        {
            let start = off as usize / 4096 * 4096;
            // SAFETY: inside the mapping (checked above); madvise only gives advice
            unsafe { libc::madvise(ptr.add(start) as *mut libc::c_void, off as usize + len as usize - start, libc::MADV_WILLNEED) };
        }
        #[cfg(windows)]
        if let Source::Map { ptr, len: size } = self
            && len > 0
            && prefetch()
            && off.saturating_add(len) <= *size as u64
        {
            // SAFETY: inside the mapping (checked above); only advice
            unsafe { map::PrefetchVirtualMemory(map::GetCurrentProcess(), 1, &map::Range { start: ptr.add(off as usize) as *const _, bytes: len as usize }, 0) };
        }
        let _ = (off, len);
    }

    fn range(&self, off: u64, len: u64) -> Result<Bytes<'_>, String> {
        let end = off.checked_add(len).filter(|&e| e <= self.len() as u64).ok_or("SPB: range outside the file")?;
        let _ = end;
        match self {
            #[cfg(any(target_os = "linux", windows))]
            Source::Map { ptr, .. } => {
                // Ask for exactly these bytes before touching them. Otherwise the first fault
                // reads `read_ahead_kb` around the page (8 MB on WSL's disks, 128 KB on most
                // servers), mostly other columns' data when a column is small. With the pages
                // read or in flight, the fault adds no read-around. Scans ask ahead for whole
                // stretches; this covers every other read (filtered output columns, top-k
                // scans, text lengths). SPEEDYDB_SPB_ADVISE_EACH=off: only the stretches.
                if advise_each() {
                    self.advise(off, len);
                }
                Ok(Bytes::Borrowed(unsafe { std::slice::from_raw_parts(ptr.add(off as usize), len as usize) }))
            }
            Source::File { file, .. } => {
                let mut buf = vec![0u8; len as usize];
                read_at(file, &mut buf, off).map_err(|e| e.to_string())?;
                Ok(Bytes::Owned(Aligned::new(&buf)))
            }
        }
    }
}

#[cfg(unix)]
fn read_at(f: &std::fs::File, buf: &mut [u8], off: u64) -> std::io::Result<()> {
    use std::os::unix::fs::FileExt;
    f.read_exact_at(buf, off)
}
#[cfg(windows)]
fn read_at(f: &std::fs::File, mut buf: &mut [u8], mut off: u64) -> std::io::Result<()> {
    use std::os::windows::fs::FileExt;
    while !buf.is_empty() {
        let n = f.seek_read(buf, off)?;
        if n == 0 {
            return Err(std::io::ErrorKind::UnexpectedEof.into());
        }
        buf = &mut buf[n..];
        off += n as u64;
    }
    Ok(())
}

struct Cursor<'a> {
    b: &'a [u8],
    at: usize,
}
impl<'a> Cursor<'a> {
    fn take(&mut self, n: usize) -> Option<&'a [u8]> {
        let s = self.b.get(self.at..self.at.checked_add(n)?)?;
        self.at += n;
        Some(s)
    }
}

/// Read-ahead helpers: a few threads that read the stretches scans ask for, in the order asked
/// and in long pieces, so a disk sees a few long sequential reads instead of every scan thread's
/// faults (the scheme of ClickHouse's `pread_threadpool`, reads handed to a pool unless the data
/// is cached). Each piece is a `pread` through a handle with the kernel's read-around off, so
/// exactly the stretch is read (MADV_POPULATE_READ, tried first, faults pages in with the
/// mapping's read-around: 3-7x the bytes); the pages land in the page cache the mapping
/// shares. A scan waits on its stretch's ticket before reading it, so its own reads find the
/// pages and add no seeks.
/// SPEEDYDB_SPB_READERS: the number of helpers (default 4: 1, 2 and 4 were close on a hard disk;
/// 0: none, the kernel is asked, as before). Cold ClickBench, all 43 taking turns on 28
/// December: 4,760 ms against 5,998 without helpers and 6,596 for Vortex.
pub mod reader {
    use std::sync::{Arc, Condvar, Mutex, OnceLock};
    use std::sync::atomic::{AtomicBool, Ordering};

    /// Helpers; 0 turns them off.
    pub fn helpers() -> usize {
        static N: OnceLock<usize> = OnceLock::new();
        *N.get_or_init(|| std::env::var("SPEEDYDB_SPB_READERS").ok().and_then(|v| v.parse().ok()).unwrap_or(4))
    }

    /// Bytes per call: long enough for a disk to stream, short enough to stop a dropped job soon.
    const PIECE: usize = 4 << 20;

    #[derive(Default)]
    struct Done {
        ready: Mutex<bool>,
        cv: Condvar,
        /// the ticket was dropped before the job ran: nobody waits for these pages
        dropped: AtomicBool,
    }

    /// Ready once the stretches it was given for are in the page cache (or failed: the scan's
    /// own reads then fetch the pages).
    pub struct Ticket(Option<Arc<Done>>);

    impl Ticket {
        pub fn ready() -> Ticket {
            Ticket(None)
        }
        pub fn wait(&self) {
            if let Some(d) = &self.0 {
                let mut r = d.ready.lock().unwrap();
                while !*r {
                    r = d.cv.wait(r).unwrap();
                }
            }
        }
    }

    impl Drop for Ticket {
        fn drop(&mut self) {
            if let Some(d) = &self.0 {
                d.dropped.store(true, Ordering::Relaxed);
            }
        }
    }

    struct Job {
        file: Arc<std::fs::File>,
        size: usize,
        ranges: Vec<(u64, u64)>,
        done: Arc<Done>,
    }

    fn queue() -> &'static std::sync::mpsc::Sender<Job> {
        static Q: OnceLock<std::sync::mpsc::Sender<Job>> = OnceLock::new();
        Q.get_or_init(|| {
            let (tx, rx) = std::sync::mpsc::channel::<Job>();
            let rx = Arc::new(Mutex::new(rx));
            for i in 0..helpers() {
                let rx = rx.clone();
                let _ = std::thread::Builder::new().name(format!("spb-read-{i}")).spawn(move || {
                    let mut buf = vec![0u8; PIECE];
                    loop {
                        let job = { rx.lock().unwrap().recv() };
                        let Ok(job) = job else { return };
                        run(&job, &mut buf);
                        *job.done.ready.lock().unwrap() = true;
                        job.done.cv.notify_all();
                    }
                });
            }
            tx
        })
    }

    #[cfg(unix)]
    fn run(job: &Job, buf: &mut [u8]) {
        use std::os::unix::fs::FileExt;
        for &(off, len) in &job.ranges {
            let end = (off + len).min(job.size as u64);
            let mut at = off;
            while at < end {
                if job.done.dropped.load(Ordering::Relaxed) {
                    return;
                }
                let n = (PIECE as u64).min(end - at) as usize;
                // a failed read leaves the pages to the scan's own reads
                if job.file.read_exact_at(&mut buf[..n], at).is_err() {
                    break;
                }
                at += n as u64;
            }
        }
    }

    #[cfg(not(unix))]
    fn run(_: &Job, _: &mut [u8]) {}

    /// True when the first, middle and last page of every range are in memory: the job would
    /// find everything cached (a repeat), so it is not queued.
    #[cfg(target_os = "linux")]
    fn cached(base: usize, size: usize, ranges: &[(u64, u64)]) -> bool {
        ranges.iter().all(|&(off, len)| {
            [off, off + len / 2, off + len.saturating_sub(1)].iter().all(|&o| {
                let page = (o as usize) / 4096 * 4096;
                if page >= size {
                    return true;
                }
                let mut v = 0u8;
                // SAFETY: mincore writes one byte for the one page asked about
                unsafe { libc::mincore((base + page) as *mut libc::c_void, 4096, &mut v) == 0 && v & 1 == 1 }
            })
        })
    }

    /// Queues the stretches `ranges` (offset, length) of the mapping at `base` (`size` bytes).
    #[cfg(target_os = "linux")]
    pub(super) fn read(file: Arc<std::fs::File>, base: usize, size: usize, ranges: Vec<(u64, u64)>) -> Ticket {
        if ranges.is_empty() || cached(base, size, &ranges) {
            return Ticket::ready();
        }
        let done = Arc::new(Done::default());
        if queue().send(Job { file, size, ranges, done: done.clone() }).is_err() {
            return Ticket::ready();
        }
        Ticket(Some(done))
    }
}

/// A table's footer index (`_footers`, written with its parts by an import): every part's
/// name, size, modification time, footer position, footer CRC and footer, in one file read in
/// one go. Opening a table then reads no part's header, tail or footer (on a hard disk two
/// seeks a part); a part whose size or time differs from its entry, or that has none, is
/// opened from its own footer.
///   "SPBIDX01", parts u32; per part: name (u16 length + UTF-8), size u64, modified u64
///   (nanoseconds since 1970), footer offset u64, footer CRC u32, footer length u32, footer;
///   then CRC-32 of all before it, u32.
pub const INDEX: &str = "_footers";
const INDEX_HEAD: &[u8; 8] = b"SPBIDX01";

/// Writes `dir`'s footer index for `paths` (parts of that directory), replacing any old one.
pub fn write_index(dir: &Path, paths: &[PathBuf]) -> Result<(), String> {
    let mut out = INDEX_HEAD.to_vec();
    out.extend_from_slice(&(paths.len() as u32).to_le_bytes());
    for p in paths {
        let name = p.file_name().and_then(|n| n.to_str()).ok_or_else(|| format!("{}: no name", p.display()))?;
        let mut file = std::fs::File::open(p).map_err(|e| format!("{}: {e}", p.display()))?;
        let meta = file.metadata().map_err(|e| e.to_string())?;
        let size = meta.len();
        let bad = || format!("{}: not a valid SPB part (tail)", p.display());
        if size < 64 + 32 {
            return Err(bad());
        }
        use std::io::{Read, Seek, SeekFrom};
        let mut t = [0u8; 32];
        file.seek(SeekFrom::Start(size - 32)).and_then(|_| file.read_exact(&mut t)).map_err(|e| e.to_string())?;
        if &t[24..32] != TAIL {
            return Err(bad());
        }
        let (foff, flen) = (u64::from_le_bytes(t[..8].try_into().unwrap()), u64::from_le_bytes(t[8..16].try_into().unwrap()));
        if foff.checked_add(flen).is_none_or(|e| e + 32 != size) || flen > u32::MAX as u64 {
            return Err(bad());
        }
        let mut f = vec![0u8; flen as usize];
        file.seek(SeekFrom::Start(foff)).and_then(|_| file.read_exact(&mut f)).map_err(|e| e.to_string())?;
        out.extend_from_slice(&(name.len() as u16).to_le_bytes());
        out.extend_from_slice(name.as_bytes());
        out.extend_from_slice(&size.to_le_bytes());
        out.extend_from_slice(&modified(&meta).to_le_bytes());
        out.extend_from_slice(&foff.to_le_bytes());
        out.extend_from_slice(&t[16..20]);
        out.extend_from_slice(&(flen as u32).to_le_bytes());
        out.extend_from_slice(&f);
    }
    out.extend_from_slice(&crc32fast::hash(&out).to_le_bytes());
    crate::gtable::write_atomic_pub(&dir.join(INDEX), &out)
}

/// A file's modification time in nanoseconds since 1970 (0 when unknown, which never matches).
fn modified(m: &std::fs::Metadata) -> u64 {
    m.modified().ok().and_then(|t| t.duration_since(std::time::UNIX_EPOCH).ok()).map_or(0, |d| d.as_nanos() as u64)
}

/// One part's entry in a footer index: size, modification time, footer offset, footer CRC,
/// footer.
struct IndexEntry<'a> {
    size: u64,
    modified: u64,
    foff: u64,
    crc: u32,
    footer: &'a [u8],
}

/// The entries of a footer index by part name; None when the file is absent or damaged (the
/// parts are then opened from their own footers).
fn read_index(bytes: &[u8]) -> Option<std::collections::HashMap<&str, IndexEntry<'_>>> {
    let (body, sum) = bytes.split_at_checked(bytes.len().checked_sub(4)?)?;
    if body.get(..8)? != INDEX_HEAD || crc32fast::hash(body) != u32::from_le_bytes(sum.try_into().ok()?) {
        return None;
    }
    let mut c = Cursor { b: body, at: 8 };
    let n = u32::from_le_bytes(c.take(4)?.try_into().ok()?) as usize;
    let mut m = std::collections::HashMap::with_capacity(n.min(1 << 16));
    for _ in 0..n {
        let k = u16::from_le_bytes(c.take(2)?.try_into().ok()?) as usize;
        let name = std::str::from_utf8(c.take(k)?).ok()?;
        let size = u64::from_le_bytes(c.take(8)?.try_into().ok()?);
        let modified = u64::from_le_bytes(c.take(8)?.try_into().ok()?);
        let foff = u64::from_le_bytes(c.take(8)?.try_into().ok()?);
        let crc = u32::from_le_bytes(c.take(4)?.try_into().ok()?);
        let flen = u32::from_le_bytes(c.take(4)?.try_into().ok()?) as usize;
        m.insert(name, IndexEntry { size, modified, foff, crc, footer: c.take(flen)? });
    }
    (c.at == body.len()).then_some(m)
}

/// SPEEDYDB_SPB_OPEN=plain: parts opened one after another, each from its own footer (as
/// before the footer index and parallel opening).
fn open_plain() -> bool {
    static ON: std::sync::OnceLock<bool> = std::sync::OnceLock::new();
    *ON.get_or_init(|| matches!(std::env::var("SPEEDYDB_SPB_OPEN").as_deref(), Ok("plain")))
}

/// Opens the parts `paths`, in parallel, each from `dir`'s footer index when it holds the part
/// at its present size (`dir`: the parts' directory, None for loose files).
pub fn open_parts(dir: Option<&Path>, paths: &[PathBuf]) -> Result<Vec<PartFile>, String> {
    if open_plain() {
        return paths.iter().map(|p| PartFile::open(p)).collect();
    }
    let bytes = dir.and_then(|d| std::fs::read(d.join(INDEX)).ok()).unwrap_or_default();
    let index = read_index(&bytes).unwrap_or_default();
    use rayon::prelude::*;
    paths
        .par_iter()
        .map(|p| {
            let hit = p.file_name().and_then(|n| n.to_str()).and_then(|n| index.get(n));
            // the entry holds while the part has the size and time it had when indexed
            match hit.filter(|e| std::fs::metadata(p).is_ok_and(|m| m.len() == e.size && modified(&m) == e.modified && e.modified != 0)) {
                Some(e) => PartFile::parse(p, Source::open(p)?, e.foff, e.crc, e.footer),
                None => PartFile::open(p),
            }
        })
        .collect()
}

/// An open part file: its footer parsed and checked.
pub struct PartFile {
    pub path: PathBuf,
    src: Source,
    pub schema: SchemaRef,
    pub kinds: Vec<Kind>,
    pub block_rows: Vec<u32>,
    entries: Vec<Entry>,
    pub rows: u64,
    /// Blocks of columns the table got after this part was written (`with_columns`): their
    /// entries point past `ADDED`.
    added: Vec<Arc<Aligned>>,
}

/// Offsets from here on are in `PartFile::added`: `ADDED + (index << 32)`, plus the place there.
const ADDED: u64 = 1 << 62;

impl std::fmt::Debug for PartFile {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "PartFile({}, {} rows)", self.path.display(), self.rows)
    }
}

impl PartFile {
    pub fn open(path: &Path) -> Result<PartFile, String> {
        let bad = |why: &str| format!("{}: not a valid SPB part ({why})", path.display());
        let src = Source::open(path)?;
        let len = src.len() as u64;
        if len < 64 + 32 {
            return Err(bad("too short"));
        }
        if src.range(0, 8)?.get() != HEAD {
            return Err(bad("header"));
        }
        let t = src.range(len - 32, 32)?;
        let t = t.get();
        if &t[24..32] != TAIL {
            return Err(bad("tail"));
        }
        let version = u32::from_le_bytes(t[20..24].try_into().unwrap());
        if !(VERSION_PLAIN..=VERSION).contains(&version) {
            return Err(bad(&format!("version {version}, this build reads {VERSION_PLAIN} to {VERSION}")));
        }
        let (foff, flen) = (u64::from_le_bytes(t[..8].try_into().unwrap()), u64::from_le_bytes(t[8..16].try_into().unwrap()));
        let crc = u32::from_le_bytes(t[16..20].try_into().unwrap());
        if foff.checked_add(flen).is_none_or(|e| e > len - 32) {
            return Err(bad("footer position"));
        }
        let f = src.range(foff, flen)?.get().to_vec();
        Self::parse(path, src, foff, crc, &f)
    }

    /// A part whose footer `f` (at `foff`, with CRC `crc`) was read elsewhere: from the part
    /// itself or from its table's footer index (`index`).
    fn parse(path: &Path, src: Source, foff: u64, crc: u32, f: &[u8]) -> Result<PartFile, String> {
        let bad = |why: &str| format!("{}: not a valid SPB part ({why})", path.display());
        if foff.checked_add(f.len() as u64 + 32).is_none_or(|e| e != src.len() as u64) {
            return Err(bad("footer position"));
        }
        if crc32fast::hash(f) != crc {
            return Err(bad("footer checksum"));
        }
        let mut cur = Cursor { b: f, at: 0 };
        let short = bad("footer too short");
        let mut take = |n: usize| -> Result<&[u8], String> { cur.take(n).ok_or_else(|| short.clone()) };
        let rows = u64::from_le_bytes(take(8)?.try_into().unwrap());
        let ncols = u32::from_le_bytes(take(4)?.try_into().unwrap()) as usize;
        let nblocks = u32::from_le_bytes(take(4)?.try_into().unwrap()) as usize;
        let mut fields = Vec::with_capacity(ncols);
        let mut kinds = Vec::with_capacity(ncols);
        for _ in 0..ncols {
            let n = u16::from_le_bytes(take(2)?.try_into().unwrap()) as usize;
            let name = std::str::from_utf8(take(n)?).map_err(|_| bad("column name"))?.to_string();
            let n = u16::from_le_bytes(take(2)?.try_into().unwrap()) as usize;
            let ty: DataType = std::str::from_utf8(take(n)?).map_err(|_| bad("column type"))?.parse().map_err(|_| bad("column type"))?;
            let nullable = take(1)?[0] == 1;
            let kind = Kind::of(take(1)?[0]).ok_or_else(|| bad("column kind"))?;
            if kind_of(&ty) != Some(kind) {
                return Err(bad("column kind and type"));
            }
            if take(1)?[0] != 0 {
                return Err(bad("column flags"));
            }
            fields.push(Field::new(name, ty, nullable));
            kinds.push(kind);
        }
        let mut block_rows = Vec::with_capacity(nblocks);
        for _ in 0..nblocks {
            block_rows.push(u32::from_le_bytes(take(4)?.try_into().unwrap()));
        }
        if block_rows.iter().map(|&r| r as u64).sum::<u64>() != rows || block_rows.iter().any(|&r| r == 0 || r as usize > BLOCK_ROWS) {
            return Err(bad("block rows"));
        }
        let mut entries = Vec::with_capacity(nblocks * ncols);
        for i in 0..nblocks * ncols {
            let e = Entry::get(take(ENTRY)?);
            let b = i / ncols;
            let ends_ok = |o: u64, l: u64| o % 64 == 0 && o.checked_add(l).is_some_and(|x| x <= foff);
            let vlen = (block_rows[b] as u64).div_ceil(8);
            if !ends_ok(e.off, e.len) || (e.valid_off != 0 && !ends_ok(e.valid_off, vlen)) {
                return Err(bad("block position"));
            }
            entries.push(e);
        }
        drop(take);
        if cur.at != f.len() {
            return Err(bad("footer length"));
        }
        Ok(PartFile { path: path.to_path_buf(), src, schema: Arc::new(Schema::new(fields)), kinds, block_rows, entries, rows, added: Vec::new() })
    }

    fn range(&self, off: u64, len: u64) -> Result<Bytes<'_>, String> {
        if off < ADDED {
            return self.src.range(off, len);
        }
        let (i, at) = (((off - ADDED) >> 32) as usize, (off & 0xFFFF_FFFF) as usize);
        self.added.get(i).and_then(|b| b.bytes().get(at..at + len as usize)).map(Bytes::Borrowed).ok_or_else(|| "SPB: range outside an added column".into())
    }

    /// The part read with the columns of `schema`, those it lacks being NULL in every row
    /// (`ALTER TABLE .. ADD COLUMN`: parts written before it are not touched, and merges write
    /// the column in). Columns `schema` does not name (an import's text codes) come after them.
    pub fn with_columns(mut self, schema: &Schema) -> Result<PartFile, String> {
        let n = self.kinds.len();
        let own: Vec<Option<usize>> = schema.fields().iter().map(|f| self.schema.index_of(f.name()).ok()).collect();
        let rest: Vec<usize> = (0..n).filter(|i| !own.contains(&Some(*i))).collect();
        // for each column: its place in the file, or its type
        let from: Vec<Result<usize, &DataType>> = own.iter().zip(schema.fields()).map(|(o, f)| o.ok_or(f.data_type())).chain(rest.iter().map(|&i| Ok(i))).collect();
        let kinds = from.iter().map(|c| match c {
            Ok(i) => Ok(self.kinds[*i]),
            Err(t) => kind_of(t).ok_or_else(|| format!("SPB stores no {t}")),
        }).collect::<Result<Vec<_>, String>>()?;
        let mut made: std::collections::HashMap<(usize, u32), Entry> = Default::default();
        let mut entries = Vec::with_capacity(self.block_rows.len() * from.len());
        for (b, &rows) in self.block_rows.iter().enumerate() {
            for (k, c) in from.iter().enumerate() {
                let t = match c {
                    Ok(i) => {
                        entries.push(self.entries[b * n + i]);
                        continue;
                    }
                    Err(t) => *t,
                };
                if let Some(e) = made.get(&(k, rows)) {
                    entries.push(*e);
                    continue;
                }
                let c = encode_col(datafusion::arrow::array::new_null_array(t, rows as usize).as_ref(), kinds[k]);
                let mut bytes = c.payload;
                let len = bytes.len();
                let valid = len.next_multiple_of(64);
                bytes.resize(valid, 0);
                bytes.extend_from_slice(&c.valid.ok_or("SPB: a NULL column without a bitmap")?);
                let off = ADDED + ((self.added.len() as u64) << 32);
                self.added.push(Arc::new(Aligned::new(&bytes)));
                let e = Entry { off, len: len as u64, valid_off: off + valid as u64, ..c.entry };
                made.insert((k, rows), e);
                entries.push(e);
            }
        }
        let fields: Vec<_> = schema.fields().iter().cloned().chain(rest.iter().map(|&i| self.schema.fields()[i].clone())).collect();
        (self.kinds, self.entries, self.schema) = (kinds, entries, Arc::new(Schema::new(fields)));
        Ok(self)
    }

    pub fn blocks(&self) -> usize {
        self.block_rows.len()
    }

    /// Bytes of column `col` in block `block` (payload and validity).
    pub fn col_bytes(&self, block: usize, col: usize) -> u64 {
        let e = self.entry(block, col);
        e.len + if e.valid_off > 0 { (self.block_rows[block] as u64).div_ceil(8) } else { 0 }
    }

    /// Starts reading columns `cols` of blocks `blocks` into the page cache, one request a
    /// column: a column's blocks sit together, so each is one sequential stretch of the file
    /// (long reads for a hard disk, many in flight for an SSD). With the read-ahead helpers
    /// (`reader::helpers`), the stretches go to them, in order and in long pieces; the ticket
    /// tells when they are read. Otherwise the kernel is asked (MADV_WILLNEED) and the ticket
    /// is ready at once.
    pub fn prefetch(&self, blocks: std::ops::Range<usize>, cols: &[usize]) -> reader::Ticket {
        if blocks.is_empty() {
            return reader::Ticket::ready();
        }
        let mut ranges = Vec::with_capacity(cols.len());
        for &c in cols {
            let (mut lo, mut hi) = (u64::MAX, 0u64);
            for b in blocks.clone() {
                let e = self.entry(b, c);
                if e.off >= ADDED {
                    continue;
                }
                lo = lo.min(e.off);
                hi = hi.max(e.off + e.len);
                if e.valid_off > 0 {
                    lo = lo.min(e.valid_off);
                    hi = hi.max(e.valid_off + (self.block_rows[b] as u64).div_ceil(8));
                }
            }
            if hi > lo {
                ranges.push((lo, hi - lo));
            }
        }
        #[cfg(target_os = "linux")]
        if let Source::Map { ptr, len, reader: Some(file) } = &self.src
            && prefetch()
        {
            return reader::read(file.clone(), *ptr as usize, *len, ranges);
        }
        for (off, len) in ranges {
            self.src.advise(off, len);
        }
        reader::Ticket::ready()
    }

    pub fn entry(&self, block: usize, col: usize) -> &Entry {
        &self.entries[block * self.kinds.len() + col]
    }

    /// The validity of a column block, None when it has no NULLs.
    fn nulls(&self, e: &Entry, rows: usize) -> Result<Option<NullBuffer>, String> {
        if e.valid_off == 0 {
            return if e.nulls == 0 { Ok(None) } else { Err(format!("{}: NULL count without a bitmap", self.path.display())) };
        }
        let b = self.range(e.valid_off, rows.div_ceil(8) as u64)?;
        let n = NullBuffer::new(BooleanBuffer::new(Buffer::from(b.get().to_vec()), 0, rows));
        if n.null_count() != e.nulls as usize {
            return Err(format!("{}: NULL count differs from its bitmap", self.path.display()));
        }
        Ok(Some(n))
    }

    /// An integer-like column block decoded as i64 (u64 as its bits) into `out` (resized to the
    /// block's rows); NULL slots hold the block's smallest value. Returns the validity.
    pub fn ints(&self, block: usize, col: usize, out: &mut Vec<i64>) -> Result<Option<NullBuffer>, String> {
        let rows = self.block_rows[block] as usize;
        let e = *self.entry(block, col);
        let damaged = || format!("{}: block {block} of column {} is damaged", self.path.display(), self.schema.field(col).name());
        if self.kinds[col] != Kind::Int {
            return Err(damaged());
        }
        let nulls = self.nulls(&e, rows)?;
        let p = self.range(e.off, e.len)?;
        let p = p.get();
        if p.len() < 64 {
            return Err(damaged());
        }
        let b = Block { enc: e.enc, bits: e.bits, min: i64::from_le_bytes(p[..8].try_into().unwrap()), rows, payload: &p[64..] };
        if !b.valid() {
            return Err(damaged());
        }
        out.resize(rows, 0);
        b.decode(&mut out[..]);
        Ok(nulls)
    }

    /// As `ints`, for the rows `sel` (ascending) only.
    pub fn ints_of(&self, block: usize, col: usize, sel: &[usize], out: &mut Vec<i64>) -> Result<Option<NullBuffer>, String> {
        let rows = self.block_rows[block] as usize;
        let e = *self.entry(block, col);
        let damaged = || format!("{}: block {block} of column {} is damaged", self.path.display(), self.schema.field(col).name());
        if self.kinds[col] != Kind::Int || sel.last().is_some_and(|&i| i >= rows) {
            return Err(damaged());
        }
        let nulls = self.nulls(&e, rows)?;
        let p = self.range(e.off, e.len)?;
        let p = p.get();
        if p.len() < 64 {
            return Err(damaged());
        }
        let b = Block { enc: e.enc, bits: e.bits, min: i64::from_le_bytes(p[..8].try_into().unwrap()), rows, payload: &p[64..] };
        if !b.valid() {
            return Err(damaged());
        }
        out.resize(sel.len(), 0);
        b.decode_rows(sel, out);
        Ok(nulls.map(|n| NullBuffer::new(BooleanBuffer::collect_bool(sel.len(), |k| n.is_valid(sel[k])))).filter(|n| n.null_count() > 0))
    }

    /// The rows of an integer block whose values pass `keep` (`Block::mask_where`), NULL rows
    /// cleared.
    pub fn int_mask(&self, block: usize, col: usize, keep: impl Fn(i64) -> bool) -> Result<BooleanBuffer, String> {
        let rows = self.block_rows[block] as usize;
        let e = *self.entry(block, col);
        let damaged = || format!("{}: block {block} of column {} is damaged", self.path.display(), self.schema.field(col).name());
        if self.kinds[col] != Kind::Int {
            return Err(damaged());
        }
        let nulls = self.nulls(&e, rows)?;
        let p = self.range(e.off, e.len)?;
        let p = p.get();
        if p.len() < 64 {
            return Err(damaged());
        }
        let b = Block { enc: e.enc, bits: e.bits, min: i64::from_le_bytes(p[..8].try_into().unwrap()), rows, payload: &p[64..] };
        if !b.valid() {
            return Err(damaged());
        }
        let m = BooleanBuffer::new(Buffer::from_vec(b.mask_where(keep)), 0, rows);
        Ok(match nulls {
            Some(n) => &m & n.inner(),
            None => m,
        })
    }

    /// False when no row of an integer block holds any of `vs` (`Block::holds_any`).
    pub fn int_holds(&self, block: usize, col: usize, vs: &[i64]) -> Result<bool, String> {
        let rows = self.block_rows[block] as usize;
        let e = *self.entry(block, col);
        let damaged = || format!("{}: block {block} of column {} is damaged", self.path.display(), self.schema.field(col).name());
        if self.kinds[col] != Kind::Int {
            return Err(damaged());
        }
        if e.enc != super::ints::RLE && e.enc != super::ints::DICT {
            return Ok(true);
        }
        let p = self.range(e.off, e.len)?;
        let p = p.get();
        if p.len() < 64 {
            return Err(damaged());
        }
        let b = Block { enc: e.enc, bits: e.bits, min: i64::from_le_bytes(p[..8].try_into().unwrap()), rows, payload: &p[64..] };
        if !b.valid() {
            return Err(damaged());
        }
        Ok(b.holds_any(vs))
    }

    /// How many rows of an integer block without NULLs pass `keep` (`Block::count_where`).
    pub fn int_count(&self, block: usize, col: usize, keep: impl Fn(i64) -> bool) -> Result<usize, String> {
        let rows = self.block_rows[block] as usize;
        let e = *self.entry(block, col);
        let damaged = || format!("{}: block {block} of column {} is damaged", self.path.display(), self.schema.field(col).name());
        if self.kinds[col] != Kind::Int || e.nulls != 0 {
            return Err(damaged());
        }
        let p = self.range(e.off, e.len)?;
        let p = p.get();
        if p.len() < 64 {
            return Err(damaged());
        }
        let b = Block { enc: e.enc, bits: e.bits, min: i64::from_le_bytes(p[..8].try_into().unwrap()), rows, payload: &p[64..] };
        if !b.valid() {
            return Err(damaged());
        }
        Ok(b.count_where(keep))
    }

    /// The sum of an integer block's non-NULL values (as i64, two's complement), from its
    /// encoding (`Block::sum_offsets`), without decoding it into a buffer.
    pub fn int_sum(&self, block: usize, col: usize) -> Result<i128, String> {
        let rows = self.block_rows[block] as usize;
        let e = *self.entry(block, col);
        let damaged = || format!("{}: block {block} of column {} is damaged", self.path.display(), self.schema.field(col).name());
        if self.kinds[col] != Kind::Int {
            return Err(damaged());
        }
        let p = self.range(e.off, e.len)?;
        let p = p.get();
        if p.len() < 64 {
            return Err(damaged());
        }
        let base = i64::from_le_bytes(p[..8].try_into().unwrap());
        let b = Block { enc: e.enc, bits: e.bits, min: base, rows, payload: &p[64..] };
        if !b.valid() {
            return Err(damaged());
        }
        // NULL slots hold the base: rows' bases, less the NULLs', plus the distances
        Ok(base as i128 * (rows - e.nulls as usize) as i128 + b.sum_offsets() as i128)
    }

    /// Which rows of a text block match `like`, searched without decoding where it can be
    /// (`text::like`), with the rows' validity. None when the block must be decoded.
    pub fn like(&self, block: usize, col: usize, like: &text::Test) -> Result<Option<(Vec<bool>, Option<NullBuffer>)>, String> {
        if self.kinds[col] != Kind::Text {
            return Ok(None);
        }
        let rows = self.block_rows[block] as usize;
        let e = *self.entry(block, col);
        let nulls = self.nulls(&e, rows)?;
        let p = self.range(e.off, e.len)?;
        let v = match like {
            text::Test::Like(l) => text::like(p.get(), rows, l),
            t => text::test(p.get(), rows, t),
        };
        Ok(v.map(|v| (v, nulls)))
    }

    /// `eval` (a filter over this one text column, given its values and one NULL after them)
    /// on a DICT block: run once per distinct value and mapped to the rows by code. None for
    /// other blocks (the caller decodes the rows).
    pub fn eval_distinct(&self, block: usize, col: usize, eval: &dyn Fn(ArrayRef) -> Result<Vec<bool>, String>) -> Result<Option<Vec<bool>>, String> {
        if self.kinds[col] != Kind::Text {
            return Ok(None);
        }
        let rows = self.block_rows[block] as usize;
        let e = *self.entry(block, col);
        let p = self.range(e.off, e.len)?;
        let p = p.get();
        if p.first() != Some(&text::DICT) {
            return Ok(None);
        }
        let dt = self.schema.field(col).data_type().clone();
        let damaged = || format!("{}: block {block} of column {} is damaged", self.path.display(), self.schema.field(col).name());
        let nulls = self.nulls(&e, rows)?;
        let d = text::decode(p, rows).ok_or_else(damaged)?;
        let Some(codes) = d.codes else { return Ok(None) };
        if matches!(dt, DataType::Utf8 | DataType::LargeUtf8 | DataType::Utf8View) {
            let s = std::str::from_utf8(&d.bytes).map_err(|_| damaged())?;
            if !d.ends.iter().all(|&e| s.is_char_boundary(e)) {
                return Err(damaged());
            }
        }
        let k = d.ends.len();
        // SAFETY: built for this type and length; text checked as UTF-8 above
        let vals = make_array(unsafe { text_data(dt.clone(), text::Decoded { bytes: d.bytes, ends: d.ends, codes: None }, k).ok_or_else(damaged)?.build_unchecked() });
        let with_null = datafusion::arrow::compute::concat(&[vals.as_ref(), datafusion::arrow::array::new_null_array(&dt, 1).as_ref()]).map_err(|e| e.to_string())?;
        let hit = eval(with_null)?;
        if hit.len() != k + 1 || codes.iter().any(|&c| c as usize >= k) {
            return Err(damaged());
        }
        Ok(Some(match nulls {
            None => codes.iter().map(|&c| hit[c as usize]).collect(),
            Some(n) => (0..rows).map(|i| if n.is_valid(i) { hit[codes[i] as usize] } else { hit[k] }).collect(),
        }))
    }

    /// The byte lengths of a text block's rows (from the stored lengths), Int32 with the
    /// text's validity.
    pub fn lengths(&self, block: usize, col: usize) -> Result<ArrayRef, String> {
        let damaged = || format!("{}: block {block} of column {} is damaged", self.path.display(), self.schema.field(col).name());
        if self.kinds[col] != Kind::Text {
            return Err(format!("{}: column {} is not text", self.path.display(), self.schema.field(col).name()));
        }
        let rows = self.block_rows[block] as usize;
        let e = *self.entry(block, col);
        let nulls = self.nulls(&e, rows)?;
        let p = self.range(e.off, e.len)?;
        let l = text::lengths(p.get(), rows).ok_or_else(damaged)?;
        Ok(Arc::new(datafusion::arrow::array::Int32Array::new(l.into(), nulls)))
    }

    /// Which rows of a text block are empty strings (from the lengths), with the validity.
    pub fn empty(&self, block: usize, col: usize) -> Result<Option<(Vec<bool>, Option<NullBuffer>)>, String> {
        if self.kinds[col] != Kind::Text {
            return Ok(None);
        }
        let rows = self.block_rows[block] as usize;
        let e = *self.entry(block, col);
        let nulls = self.nulls(&e, rows)?;
        let p = self.range(e.off, e.len)?;
        Ok(text::empty(p.get(), rows).map(|v| (v, nulls)))
    }

    /// The rows `sel` picks (ascending) of one column of one block, decoding only those rows where
    /// the column's kind can.
    pub fn read_rows(&self, block: usize, col: usize, sel: &[usize]) -> Result<ArrayRef, String> {
        // integers: only the groups of 1,024 holding the rows (SPEEDYDB_SPB_SELECTIVE=off: all)
        let whole = match self.kinds[col] {
            Kind::Int => self.schema.field(col).data_type() == &DataType::Boolean || !selective_ints(),
            Kind::Float => true,
            Kind::Text | Kind::Wide | Kind::Nested => false,
        };
        if whole {
            let a = self.read(block, col)?;
            let idx = datafusion::arrow::array::UInt32Array::from_iter_values(sel.iter().map(|&i| i as u32));
            return datafusion::arrow::compute::take(a.as_ref(), &idx, None).map_err(|e| e.to_string());
        }
        self.decode(block, col, Some(sel), None)
    }

    /// One column of one block as an Arrow array of the column's type.
    pub fn read(&self, block: usize, col: usize) -> Result<ArrayRef, String> {
        self.decode(block, col, None, None)
    }

    /// `read` (or `read_rows` with `sel`) of a struct column, only the fields marked: the others
    /// come back NULL.
    pub fn read_fields(&self, block: usize, col: usize, sel: Option<&[usize]>, fields: &[bool]) -> Result<ArrayRef, String> {
        self.decode(block, col, sel, Some(fields))
    }

    fn decode(&self, block: usize, col: usize, sel: Option<&[usize]>, fields: Option<&[bool]>) -> Result<ArrayRef, String> {
        let rows = self.block_rows[block] as usize;
        let e = *self.entry(block, col);
        let nulls = self.nulls(&e, rows)?;
        let p = self.range(e.off, e.len)?;
        let dt = self.schema.field(col).data_type();
        match fields {
            Some(_) if self.kinds[col] == Kind::Nested => super::nested::decode_fields(dt, p.get(), rows, nulls, sel, fields),
            _ => decode_col(dt, self.kinds[col], e.enc, e.bits, nulls, p.get(), rows, sel),
        }
        .ok_or_else(|| format!("{}: block {block} of column {} is damaged", self.path.display(), self.schema.field(col).name()))
    }

    /// The columns `cols` of one block as a record batch with `schema` (their fields).
    pub fn read_batch(&self, block: usize, cols: &[usize], schema: &SchemaRef) -> Result<RecordBatch, String> {
        let arrays: Vec<ArrayRef> = cols.iter().map(|&c| self.read(block, c)).collect::<Result<_, _>>()?;
        let opts = datafusion::arrow::array::RecordBatchOptions::new().with_row_count(Some(self.block_rows[block] as usize));
        RecordBatch::try_new_with_options(schema.clone(), arrays, &opts).map_err(|e| e.to_string())
    }
}

/// One encoded block of `rows` values, or only its rows `sel` (ascending), as an array of type
/// `dt`; `nulls` are the whole block's. None when it is damaged.
#[allow(clippy::too_many_arguments)]
pub(super) fn decode_col(dt: &DataType, kind: Kind, enc: u8, bits: u8, nulls: Option<NullBuffer>, p: &[u8], rows: usize, sel: Option<&[usize]>) -> Option<ArrayRef> {
    if sel.is_some_and(|s| s.iter().any(|&i| i >= rows)) {
        return None;
    }
    if kind == Kind::Nested {
        return super::nested::decode_block(dt, p, rows, nulls, sel);
    }
    if let Some(s) = sel
        && (kind == Kind::Float || dt == &DataType::Boolean)
    {
        let a = decode_col(dt, kind, enc, bits, nulls, p, rows, None)?;
        let idx = datafusion::arrow::array::UInt32Array::from_iter_values(s.iter().map(|&i| i as u32));
        return datafusion::arrow::compute::take(a.as_ref(), &idx, None).ok();
    }
    let n = sel.map_or(rows, |s| s.len());
    let nulls = match (nulls, sel) {
        (Some(v), Some(s)) => Some(NullBuffer::new(BooleanBuffer::collect_bool(n, |k| v.is_valid(s[k])))).filter(|v| v.null_count() > 0),
        (v, _) => v,
    };
    let dt = dt.clone();
    let data = match kind {
        Kind::Int => {
            if p.len() < 64 {
                return None;
            }
            let b = Block { enc, bits, min: i64::from_le_bytes(p[..8].try_into().unwrap()), rows, payload: &p[64..] };
            if !b.valid() {
                return None;
            }
            macro_rules! vals { ($t:ty) => { Buffer::from_vec(match sel {
                None => b.decode_vec::<$t>(),
                Some(s) => {
                    let mut v = vec![<$t>::default(); n];
                    b.decode_rows(s, &mut v);
                    v
                }
            }) } }
            let buf = if dt == DataType::Boolean {
                let mut v = vec![0u8; rows];
                b.decode(&mut v);
                BooleanBuffer::from_iter(v.iter().map(|&x| x != 0)).into_inner()
            } else {
                match dt.primitive_width() {
                    Some(1) => vals!(i8),
                    Some(2) => vals!(i16),
                    Some(4) => vals!(i32),
                    Some(16) => vals!(i128),
                    Some(32) => vals!(i256),
                    _ => vals!(i64),
                }
            };
            ArrayData::builder(dt).len(n).add_buffer(buf).nulls(nulls)
        }
        Kind::Float => {
            let w = dt.primitive_width()?;
            let buf = if enc == FLOAT_ALP && w == 8 {
                Buffer::from_vec(super::alp::decode(p, rows)?)
            } else if enc == FLOAT_ALP && w == 4 {
                Buffer::from_vec(super::alp::decode_f32(p, rows)?)
            } else if enc == FLOAT_ZSTD && w == 8 {
                Buffer::from_vec(super::alp::decode_f64_zstd(p, rows)?)
            } else if enc == FLOAT_ZSTD && w == 4 {
                Buffer::from_vec(super::alp::decode_f32_zstd(p, rows)?)
            } else if enc != FLOAT_RAW || p.len() != rows * w {
                return None;
            } else if w == 4 {
                Buffer::from_vec(p.chunks_exact(4).map(|c| f32::from_le_bytes(c.try_into().unwrap())).collect::<Vec<f32>>())
            } else {
                Buffer::from_vec(p.chunks_exact(8).map(|c| f64::from_le_bytes(c.try_into().unwrap())).collect::<Vec<f64>>())
            };
            ArrayData::builder(dt).len(n).add_buffer(buf).nulls(nulls)
        }
        Kind::Text => {
            let d = match sel {
                None => text::decode(p, rows)?,
                Some(s) => {
                    let (bytes, ends) = text::decode_rows(p, rows, s)?;
                    text::Decoded { bytes, ends, codes: None }
                }
            };
            if matches!(dt, DataType::Utf8 | DataType::LargeUtf8 | DataType::Utf8View) {
                // the whole buffer, and each value's end on a character boundary
                let s = std::str::from_utf8(&d.bytes).ok()?;
                if !d.ends.iter().all(|&e| s.is_char_boundary(e)) {
                    return None;
                }
            }
            text_data(dt, d, n)?.nulls(nulls)
        }
        Kind::Wide => {
            let buf = wide_buffer(&dt, enc, p, rows, sel)?;
            ArrayData::builder(dt).len(n).add_buffer(buf).nulls(nulls)
        }
        Kind::Nested => unreachable!("above"),
    };
    // SAFETY: buffers built above for exactly this type and length; text checked as UTF-8
    Some(make_array(unsafe { data.build_unchecked() }))
}

/// A wide decimal block (or its rows `sel`) as a buffer of `dt`'s values; None when damaged.
fn wide_buffer(dt: &DataType, enc: u8, p: &[u8], rows: usize, sel: Option<&[usize]>) -> Option<Buffer> {
    Some(match dt {
        DataType::Decimal256(..) => Buffer::from_vec(super::wide::decode::<i256>(enc, p, rows, sel)?),
        _ => Buffer::from_vec(super::wide::decode::<i128>(enc, p, rows, sel)?),
    })
}

/// Integer columns of a filtered block decode only the selected rows' groups
/// (`Block::decode_rows`); SPEEDYDB_SPB_SELECTIVE=off decodes the block and takes the rows.
pub(super) fn selective_ints() -> bool {
    static ON: std::sync::OnceLock<bool> = std::sync::OnceLock::new();
    *ON.get_or_init(|| !matches!(std::env::var("SPEEDYDB_SPB_SELECTIVE").as_deref(), Ok("off") | Ok("0")))
}

/// Bytes of the SPB parts in `dir` by column (blocks of each encoding, NULL bitmaps
/// included), largest first.
pub fn info(dir: &Path) -> Result<String, String> {
    let paths = super::table::part_paths(dir)?;
    let mut cols: Vec<(String, String, u64, [u64; 4], u64)> = Vec::new();
    let mut total = 0u64;
    for p in &paths {
        let f = PartFile::open(p)?;
        total += std::fs::metadata(p).map_err(|e| e.to_string())?.len();
        if cols.is_empty() {
            cols = f.schema.fields().iter().map(|x| (x.name().clone(), x.data_type().to_string(), 0, [0; 4], 0)).collect();
        }
        for b in 0..f.blocks() {
            for (c, col) in cols.iter_mut().enumerate() {
                let e = f.entry(b, c);
                let bytes = e.len + if e.valid_off != 0 { f.block_rows[b].div_ceil(8) as u64 } else { 0 };
                col.2 += bytes;
                col.3[(e.enc as usize).min(3)] += 1;
                if f.kinds[c] == Kind::Text && e.enc == super::text::DICT {
                    col.4 += 1;
                }
            }
        }
    }
    cols.sort_by_key(|c| std::cmp::Reverse(c.2));
    let mut out = format!("{} parts, {:.2} GB\n{:<24} {:>10} {:>9}  blocks by encoding (ints: const/for/rle/dict; text: plain/dict)\n", paths.len(), total as f64 / 1e9, "column", "MB", "type");
    for (name, ty, bytes, enc, _) in &cols {
        let ty: String = ty.chars().take(9).collect();
        out += &format!("{name:<24} {:>10.1} {ty:>9}  {enc:?}\n", *bytes as f64 / 1e6);
    }
    Ok(out)
}

/// Array data for decoded text of type `dt` (offsets or views; the caller adds the NULLs).
fn text_data(dt: DataType, d: text::Decoded, rows: usize) -> Option<datafusion::arrow::array::ArrayDataBuilder> {
    use DataType::*;
    // offsets need every row's bytes; views can share a dictionary's
    let d = match (&dt, d.codes.is_some()) {
        (Utf8View | BinaryView, _) | (_, false) => d,
        _ => {
            let (bytes, ends) = d.expand();
            text::Decoded { bytes, ends, codes: None }
        }
    };
    Some(match dt {
        Utf8 | Binary => {
            if d.bytes.len() > i32::MAX as usize {
                return None;
            }
            let offs: Vec<i32> = std::iter::once(0).chain(d.ends.iter().map(|&e| e as i32)).collect();
            ArrayData::builder(dt).len(rows).add_buffer(Buffer::from_vec(offs)).add_buffer(Buffer::from_vec(d.bytes))
        }
        LargeUtf8 | LargeBinary => {
            let offs: Vec<i64> = std::iter::once(0).chain(d.ends.iter().map(|&e| e as i64)).collect();
            ArrayData::builder(dt).len(rows).add_buffer(Buffer::from_vec(offs)).add_buffer(Buffer::from_vec(d.bytes))
        }
        _ => {
            // views: length, then the value itself when at most 12 bytes, else its first 4
            // bytes, buffer 0 and the offset
            if d.bytes.len() > u32::MAX as usize {
                return None;
            }
            // one view per value, then per row (a dictionary's rows share theirs)
            let mut views = Vec::with_capacity(d.ends.len());
            let mut start = 0usize;
            for &e in &d.ends {
                let v = &d.bytes[start..e];
                let mut w = [0u8; 16];
                w[..4].copy_from_slice(&(v.len() as u32).to_le_bytes());
                if v.len() <= 12 {
                    w[4..4 + v.len()].copy_from_slice(v);
                } else {
                    w[4..8].copy_from_slice(&v[..4]);
                    w[12..16].copy_from_slice(&(start as u32).to_le_bytes());
                }
                views.push(u128::from_le_bytes(w));
                start = e;
            }
            if let Some(codes) = &d.codes {
                views = codes.iter().map(|&c| views[c as usize]).collect();
            }
            if views.len() != rows {
                return None;
            }
            ArrayData::builder(dt).len(rows).add_buffer(Buffer::from_vec(views)).add_buffer(Buffer::from_vec(d.bytes))
        }
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use datafusion::arrow::array::*;

    fn tmp(tag: &str) -> PathBuf {
        let d = std::env::temp_dir().join(format!("spb_file_{tag}_{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&d);
        std::fs::create_dir_all(&d).unwrap();
        d
    }

    fn sample(start: i64, n: usize) -> RecordBatch {
        let schema = Arc::new(Schema::new(vec![
            Field::new("i", DataType::Int64, false),
            Field::new("s", DataType::Int16, true),
            Field::new("u", DataType::UInt64, false),
            Field::new("b", DataType::Boolean, true),
            Field::new("ts", DataType::Timestamp(TimeUnit::Second, Some("UTC".into())), false),
            Field::new("d", DataType::Date32, false),
            Field::new("f", DataType::Float64, true),
            Field::new("t", DataType::Utf8, true),
            Field::new("tv", DataType::Utf8View, false),
            Field::new("bin", DataType::Binary, true),
        ]));
        let r = start..start + n as i64;
        RecordBatch::try_new(
            schema,
            vec![
                Arc::new(Int64Array::from_iter_values(r.clone().map(|i| i * 3 - 1_000_000))),
                Arc::new(Int16Array::from_iter(r.clone().map(|i| (i % 7 != 0).then_some((i % 300) as i16 - 150)))),
                Arc::new(UInt64Array::from_iter_values(r.clone().map(|i| (i as u64).wrapping_mul(0x9E37_79B9_7F4A_7C15)))),
                Arc::new(BooleanArray::from_iter(r.clone().map(|i| (i % 5 != 0).then_some(i % 3 == 0)))),
                Arc::new(TimestampSecondArray::from_iter_values(r.clone().map(|i| 1_700_000_000 + i / 10)).with_timezone("UTC")),
                Arc::new(Date32Array::from_iter_values(r.clone().map(|i| 19_000 + (i / 70_000) as i32))),
                Arc::new(Float64Array::from_iter(r.clone().map(|i| (i % 11 != 0).then_some(i as f64 / 8.0)))),
                Arc::new(StringArray::from_iter(r.clone().map(|i| (i % 13 != 0).then(|| format!("https://site{}.example/p/{}", i % 50, i))))),
                Arc::new(StringViewArray::from_iter_values(r.clone().map(|i| ["short", "a somewhat longer value", "ü", ""][(i % 4) as usize]))),
                Arc::new(BinaryArray::from_iter(r.map(|i| (i % 9 != 0).then(|| (i as u32).to_le_bytes().to_vec())))),
            ],
        )
        .unwrap()
    }

    /// A part being read can be deleted, renamed and made anew, on every system: merges do.
    #[test]
    fn open_part_survives_delete_and_rename() {
        let d = std::env::temp_dir().join(format!("spb-src-{}", std::process::id()));
        std::fs::create_dir_all(&d).unwrap();
        let (a, b) = (d.join("a"), d.join("b"));
        let bytes = |x: u8| vec![x; 3 << 20];
        std::fs::write(&a, bytes(1)).unwrap();
        let first = Source::open(&a).unwrap();
        #[cfg(any(target_os = "linux", windows))]
        assert!(matches!(first, Source::Map { .. }));
        std::fs::rename(&a, &b).unwrap();
        std::fs::remove_file(&b).unwrap();
        std::fs::write(&b, bytes(2)).unwrap();
        let second = Source::open(&b).unwrap();
        second.advise(0, 3 << 20);
        assert!(first.range(4096, 2 << 20).unwrap().get().iter().all(|&x| x == 1));
        assert!(second.range(100, 2 << 20).unwrap().get().iter().all(|&x| x == 2));
        assert!(first.range(3 << 20, 1).is_err());
        drop((first, second));
        std::fs::remove_dir_all(&d).unwrap();
    }

    #[test]
    fn footer_index_opens_parts_as_their_own_footers_do() {
        let dir = tmp("idx");
        let mut paths = Vec::new();
        for (i, n) in [70_000usize, 3, 65_536].into_iter().enumerate() {
            let p = dir.join(format!("part_{i:05}.spb"));
            let mut w = Writer::create(&p, sample(0, 1).schema()).unwrap();
            w.write(&sample(i as i64 * 100_000, n)).unwrap();
            w.finish().unwrap();
            paths.push(p);
        }
        let all: Vec<usize> = (0..10).collect();
        let read = |fs: &[PartFile]| -> Vec<(u64, Vec<u32>, Vec<RecordBatch>)> { fs.iter().map(|f| (f.rows, f.block_rows.clone(), (0..f.blocks()).map(|b| f.read_batch(b, &all, &f.schema).unwrap()).collect())).collect() };
        let want = read(&paths.iter().map(|p| PartFile::open(p).unwrap()).collect::<Vec<_>>());
        // no index yet: each part from its own footer
        assert_eq!(read(&open_parts(Some(&dir), &paths).unwrap()), want);
        write_index(&dir, &paths).unwrap();
        let bytes = std::fs::read(dir.join(INDEX)).unwrap();
        assert_eq!(read_index(&bytes).unwrap().len(), 3);
        assert_eq!(read(&open_parts(Some(&dir), &paths).unwrap()), want);
        // a damaged index is not used
        let mut bad = bytes.clone();
        bad[20] ^= 1;
        assert!(read_index(&bad).is_none());
        std::fs::write(dir.join(INDEX), &bad).unwrap();
        assert_eq!(read(&open_parts(Some(&dir), &paths).unwrap()), want);
        // a part rewritten after the index: its own footer is read (the size differs)
        std::fs::write(dir.join(INDEX), &bytes).unwrap();
        let mut w = Writer::create(&paths[1], sample(0, 1).schema()).unwrap();
        w.write(&sample(5, 9)).unwrap();
        w.finish().unwrap();
        let fs = open_parts(Some(&dir), &paths).unwrap();
        assert_eq!(fs[1].rows, 9);
        assert_eq!(read(&fs[1..2]), read(&[PartFile::open(&paths[1]).unwrap()]));
        // a part whose index entry does not match its file is refused, not misread
        let fake = IndexEntry { size: std::fs::metadata(&paths[1]).unwrap().len(), modified: 1, foff: 64, crc: 0, footer: &[] };
        assert!(PartFile::parse(&paths[1], Source::open(&paths[1]).unwrap(), fake.foff, fake.crc, fake.footer).is_err());
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn parts_round_trip_every_kind() {
        let dir = tmp("rt");
        let p = dir.join("a.spb");
        let batches = [sample(0, 70_000), sample(70_000, 1), sample(70_001, 65_535), sample(135_536, 10)];
        let mut w = Writer::create(&p, batches[0].schema()).unwrap();
        batches.iter().for_each(|b| w.write(b).unwrap());
        assert_eq!(w.rows(), 135_546);
        w.finish().unwrap();
        assert!(!p.with_extension("spb.tmp").exists());
        let f = PartFile::open(&p).unwrap();
        assert_eq!(f.rows, 135_546);
        assert_eq!(f.blocks(), 3);
        assert_eq!(f.schema.fields(), batches[0].schema().fields());
        let all: Vec<usize> = (0..f.schema.fields().len()).collect();
        let got: Vec<RecordBatch> = (0..f.blocks()).map(|b| f.read_batch(b, &all, &f.schema).unwrap()).collect();
        let want = datafusion::arrow::compute::concat_batches(&f.schema, &batches).unwrap();
        let got = datafusion::arrow::compute::concat_batches(&f.schema, &got).unwrap();
        for c in 0..want.num_columns() {
            assert_eq!(got.column(c).to_data(), want.column(c).to_data(), "column {}", f.schema.field(c).name());
        }
        // statistics: integers exact over the valid values, floats too
        let e = f.entry(0, 0);
        assert!(e.has_stats() && e.min == -1_000_000 && e.max == 65_535 * 3 - 1_000_000);
        let e = f.entry(0, 1);
        assert!(e.nulls > 0 && e.min == -150 && e.max == 149);
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn damaged_parts_are_refused() {
        let dir = tmp("bad");
        let p = dir.join("a.spb");
        let mut w = Writer::create(&p, sample(0, 1).schema()).unwrap();
        w.write(&sample(0, 5000)).unwrap();
        w.finish().unwrap();
        let good = std::fs::read(&p).unwrap();
        assert!(PartFile::open(&p).is_ok());
        let n = good.len();
        for (at, why) in [(0, "header"), (n - 1, "tail"), (n - 40, "footer"), (n - 12, "version")] {
            let mut b = good.clone();
            b[at] ^= 0x55;
            std::fs::write(&p, &b).unwrap();
            assert!(PartFile::open(&p).is_err(), "{why}");
        }
        std::fs::write(&p, &good[..n / 2]).unwrap();
        assert!(PartFile::open(&p).is_err(), "cut short");
        // a damaged block is refused when read, the rest still reads
        let mut b = good.clone();
        b[64..64 + 128].iter_mut().for_each(|x| *x ^= 0xFF);
        std::fs::write(&p, &b).unwrap();
        let f = PartFile::open(&p).unwrap();
        assert!((0..f.schema.fields().len()).any(|c| f.read(0, c).is_err() || f.read(0, c).unwrap().to_data() != sample(0, 5000).column(c).to_data()));
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn a_new_version_only_for_parts_with_new_types() {
        let dir = tmp("ver");
        let p = dir.join("a.spb");
        let version = |b: RecordBatch| {
            let mut w = Writer::create(&p, b.schema()).unwrap();
            w.write(&b)?;
            w.finish()?;
            let bytes = std::fs::read(&p).unwrap();
            let f = PartFile::open(&p)?;
            assert_eq!(f.read(0, 0)?.to_data(), b.column(0).to_data());
            Ok::<_, String>(u32::from_le_bytes(bytes[bytes.len() - 12..bytes.len() - 8].try_into().unwrap()))
        };
        assert_eq!(version(sample(0, 100)).unwrap(), 3);
        let one = |a: Decimal128Array| RecordBatch::try_from_iter([("d", Arc::new(a) as ArrayRef)]).unwrap();
        let dec = |v: Vec<i128>, p, s| one(Decimal128Array::from(v).with_precision_and_scale(p, s).unwrap());
        assert_eq!(version(dec(vec![1, -2], 18, 2)).unwrap(), 4);
        assert_eq!(version(dec(vec![1, i128::MIN], 38, -2)).unwrap(), 4);
        // more digits than the type allows: refused, not cut off
        assert!(version(dec(vec![1, i64::MAX as i128 + 1], 18, 2)).unwrap_err().contains("more digits"));
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn unsupported_types_are_named() {
        let s = Schema::new(vec![Field::new("x", DataType::new_list(DataType::Dictionary(Box::new(DataType::Int8), Box::new(DataType::Utf8)), true), true)]);
        assert!(supports(&s).unwrap_err().contains("column x"));
    }
}

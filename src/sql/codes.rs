// Text stored as numbers (V2, Sprints 2 and 3).
//
// `import` gives every text column whose values repeat a hidden column of codes (`<name>#code`,
// UInt32, in the same Vortex parts, so row for row) and one dictionary file for the table
// (`_text_<i>.dict`: code -> text). Equal texts have equal codes, so GROUP BY, COUNT(DISTINCT)
// and tests against '' work on the codes, and texts are read for the final rows only.
//
//   - Code 0 is always the empty text; the others are given in order of appearance.
//   - A NULL text has a NULL code.
//   - Columns where more than a quarter of the values differ get no dictionary.
//   - `_text_codes` lists the parts (name, size) and dictionaries, and is written last. A table
//     whose parts are not exactly those listed is read without codes, never with wrong ones.
//
// `rewrite` changes a plan whose aggregate reads one such table (through filters only):
//   - text group keys become codes, and codes become texts again above the LIMIT. Only when at
//     most FEW rows are left there (or the dictionary is small): turning 18M codes back into
//     texts costs what grouping by codes saved;
//   - COUNT(DISTINCT text), COUNT(text): of the codes;
//   - `text = ''`, `text <> ''`: a test of the code;
//   - other tests and functions of one text column alone, when they use a regular expression or
//     the column has few different texts: computed once per different text, then each row looks
//     its code's answer up. Nothing is kept for later queries. (`worth` has the measurements.)
// Everything else stays as it was. SPEEDYDB_TEXT_CODES=off ignores codes in queries.

use datafusion::arrow::array::{Array, ArrayRef, AsArray, BooleanArray, RecordBatch, StringArray, StringViewArray, StringViewBuilder, UInt32Array};
use datafusion::arrow::buffer::{BooleanBuffer, NullBuffer, OffsetBuffer, ScalarBuffer};
use datafusion::arrow::compute::cast;
use datafusion::arrow::datatypes::{DataType, Field, Schema, SchemaRef, UInt32Type};
use datafusion::catalog::{Session, TableProvider};
use datafusion::common::tree_node::{Transformed, TreeNode};
use datafusion::common::{Column, DFSchema, DataFusionError, Result as DFResult, ScalarValue};
use datafusion::datasource::{provider_as_source, source_as_provider};
use datafusion::logical_expr::expr::AggregateFunction;
use datafusion::logical_expr::utils::{conjunction, split_conjunction_owned};
use datafusion::logical_expr::{Aggregate, ColumnarValue, Expr, FetchType, LogicalPlan, LogicalPlanBuilder, Operator, ScalarUDF, TableProviderFilterPushDown, TableType, Volatility, create_udf, lit};
use datafusion::physical_plan::ExecutionPlan;
use datafusion::prelude::SessionContext;
use hashbrown::{HashMap, HashTable};
use rayon::prelude::*;
use std::hash::BuildHasher;
use std::io::Write;
use std::path::Path;
use std::sync::atomic::{AtomicBool, AtomicU64, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex, OnceLock};

pub const SUFFIX: &str = "#code";
const MANIFEST: &str = "_text_codes";
/// Dictionaries written before 29 December 2026: blocks of BLOCK_V2 texts, each zstd on its own.
const MAGIC_V2: &[u8; 8] = b"SPDTXT02";
const BLOCK_V2: usize = 4096;
/// Blocks of BLOCK texts compressed with one zstd dictionary (ZDICT_BYTES) trained on the
/// file's first TRAIN_BYTES of texts. Turning a code back into text unpacks one block: a
/// 4096-text block took 0.35-0.8 ms (ClickBench Q39 spent half its time so, for 10 codes); a
/// 256-text block takes 20-45 us. Without the trained dictionary 256-text blocks were 1.15-1.33x
/// bigger; with it the ClickBench table's dictionaries are 5.6% bigger than 4096-text blocks
/// (URL +12%, trained on its first URLs only; Referer, Title and SearchPhrase about level or
/// smaller). Zstd's dictionary mode is made for small records (RocksDB compresses its blocks so).
/// Blocks are compressed with the dictionary attached, not copied into each block's context
/// (244 against 160 MB/s on URLs, same size; plain zstd 340 MB/s): import takes about 15% more
/// CPU, 2-5% more time. Level 2 imported as fast as the old layout but made the dictionaries 9%
/// bigger; training on 16 MB took 0.75 s against 0.2 s for 4 MB, for files 1% smaller.
/// SPEEDYDB_TEXT_ZDICT=off writes the old layout.
const MAGIC: &[u8; 8] = b"SPDTXT03";
const BLOCK: usize = 256;
const ZDICT_BYTES: usize = 256 << 10;
const TRAIN_BYTES: usize = 4 << 20;
/// Texts per piece of a pass over every text (see `Dict::per_piece`).
const PIECE: usize = 4096;
/// Bytes after the blocks' list: texts, blocks, bytes of text, dictionary offset and length,
/// crc32 (u64 each), magic.
const TRAILER: u64 = 56;

fn zdict_enabled() -> bool {
    static ON: OnceLock<bool> = OnceLock::new();
    *ON.get_or_init(|| !matches!(std::env::var("SPEEDYDB_TEXT_ZDICT").as_deref(), Ok("off") | Ok("0")))
}

/// Rows that may be turned back into texts from a big dictionary.
const FEW: usize = 10_000;
/// A dictionary with at most this many bytes of text is kept in memory once used.
const SMALL: u64 = 64 << 20;

/// Queries answered with codes (tests).
pub static ANSWERED: AtomicU64 = AtomicU64::new(0);

fn err(e: impl std::fmt::Display) -> DataFusionError {
    DataFusionError::Execution(e.to_string())
}

pub fn enabled() -> bool {
    static ON: OnceLock<bool> = OnceLock::new();
    *ON.get_or_init(|| !matches!(std::env::var("SPEEDYDB_TEXT_CODES").as_deref(), Ok("off") | Ok("0")))
}

fn is_text(t: &DataType) -> bool {
    matches!(t, DataType::Utf8 | DataType::Utf8View | DataType::LargeUtf8)
}

// ---- the dictionary file ---------------------------------------------------------------------

/// Code -> text, in compressed blocks read as they are needed.
pub struct Dict {
    /// None: only in memory (`all`), made by a query for that query.
    file: Option<std::fs::File>,
    /// Where the block list (and the zstd dictionary before it) is: read with one pread when the
    /// table is opened, checked by the crc (a damaged one: the column is read as text).
    lazy: Lazy,
    loaded: OnceLock<Result<Loaded, String>>,
    /// Texts per block.
    block: usize,
    /// Decompression contexts with the zstd dictionary loaded, kept for reuse.
    dctx: Mutex<Vec<zstd::bulk::Decompressor<'static>>>,
    pub n: usize,
    /// Bytes of text.
    raw: u64,
    /// Every text, for small dictionaries.
    all: OnceLock<ArrayRef>,
    /// The `.order` file next to the dictionary (written by the import), if there is one.
    order_path: Option<std::path::PathBuf>,
    /// (rank by code, code by rank), read once used.
    order: OnceLock<Option<(ArrayRef, ArrayRef)>>,
}

/// The end of a dictionary file, as `Dict::open` found it: where to read the rest from.
#[derive(Default)]
struct Lazy {
    path: std::path::PathBuf,
    /// Offset of the zstd dictionary, its length, then the block list right after it.
    zat: u64,
    zlen: u64,
    nb: u64,
    crc: u64,
    /// The trailer's bytes the crc covers.
    head: Vec<u8>,
}

struct Loaded {
    /// (offset, compressed bytes, crc32) of each block.
    blocks: Vec<(u64, u32, u32)>,
    /// The zstd dictionary the blocks were compressed with, if any.
    zdict: Option<Vec<u8>>,
}

/// Each dictionary's texts in sorted order: `_text_<i>.order` holds the rank of every code (u32
/// each), then texts (u64), crc32 of the ranks (u64) and ORDER_MAGIC. Codes are given in order
/// of appearance, so the order is kept beside them instead of in them (Binnig et al., SIGMOD
/// 2009, give codes in text order; this needs no re-encoding and works for dictionaries that
/// grow). With it, ORDER BY text and MIN/MAX(text) work on u32 ranks: no text is read until the
/// final rows. Texts compare by their bytes, as DataFusion compares them.
/// SPEEDYDB_TEXT_ORDER=off: not used.
const ORDER_MAGIC: &[u8; 8] = b"SPDORD01";

fn order_enabled() -> bool {
    static ON: OnceLock<bool> = OnceLock::new();
    *ON.get_or_init(|| !matches!(std::env::var("SPEEDYDB_TEXT_ORDER").as_deref(), Ok("off") | Ok("0")))
}

fn order_path_of(dict: &Path) -> std::path::PathBuf {
    dict.with_extension("order")
}

/// Writes the sort order of the dictionary at `path` (see ORDER_MAGIC). Returns its bytes.
pub fn write_order(path: &Path) -> Result<u64, String> {
    let d = Dict::open(path)?;
    // block by block: one array of every text can pass Arrow's 2 GB offsets (URL, Referer)
    let nb = d.loaded().map_err(|e| e.to_string())?.blocks.len();
    let blocks: Vec<StringArray> = (0..nb).into_par_iter().map(|b| d.block(b)).collect::<DFResult<_>>().map_err(|e| e.to_string())?;
    let bs = d.block;
    let text = |c: u32| blocks[c as usize / bs].value(c as usize % bs).as_bytes();
    let mut by_rank: Vec<u32> = (0..d.n as u32).collect();
    by_rank.par_sort_unstable_by(|&a, &b| text(a).cmp(text(b)));
    let mut rank = vec![0u32; d.n];
    for (r, &c) in by_rank.iter().enumerate() {
        rank[c as usize] = r as u32;
    }
    let mut out: Vec<u8> = Vec::with_capacity(d.n * 4 + 24);
    for r in &rank {
        out.extend_from_slice(&r.to_le_bytes());
    }
    let crc = crc32fast::hash(&out) as u64;
    out.extend_from_slice(&(d.n as u64).to_le_bytes());
    out.extend_from_slice(&crc.to_le_bytes());
    out.extend_from_slice(ORDER_MAGIC);
    crate::gtable::write_atomic_pub(&order_path_of(path), &out)?;
    Ok(out.len() as u64)
}

/// Writes the order of every dictionary of the table in `dir` that has none yet; returns how
/// many it wrote. (`speedydb text-order DIR` for tables imported before orders existed.)
pub fn add_orders(dir: &Path) -> Result<usize, String> {
    let text = std::fs::read_to_string(dir.join(MANIFEST)).map_err(|e| format!("{}: {e}", dir.display()))?;
    let mut n = 0;
    for l in text.lines() {
        let mut w = l.splitn(3, '\t');
        if let (Some("text"), Some(file)) = (w.next(), w.next()) {
            let p = dir.join(file);
            if !order_path_of(&p).exists() {
                write_order(&p)?;
                n += 1;
            }
        }
    }
    Ok(n)
}

impl std::fmt::Debug for Dict {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "Dict({} texts)", self.n)
    }
}

fn read_at(f: &std::fs::File, buf: &mut [u8], mut at: u64) -> std::io::Result<()> {
    let mut done = 0;
    while done < buf.len() {
        #[cfg(windows)]
        let n = std::os::windows::fs::FileExt::seek_read(f, &mut buf[done..], at)?;
        #[cfg(unix)]
        let n = std::os::unix::fs::FileExt::read_at(f, &mut buf[done..], at)?;
        if n == 0 {
            return Err(std::io::ErrorKind::UnexpectedEof.into());
        }
        done += n;
        at += n as u64;
    }
    Ok(())
}

impl Dict {
    /// Layout: blocks; the zstd dictionary (MAGIC only, may be empty); (offset u64, bytes u32,
    /// crc u32) per block; then the trailer: texts, blocks, bytes of text, (MAGIC only: the
    /// dictionary's offset and length), crc32 of the block list, the dictionary and these (u64
    /// each), magic. MAGIC_V2 files have no dictionary and a 40-byte trailer.
    fn open(path: &Path) -> Result<Dict, String> {
        let bad = |e: &dyn std::fmt::Display| format!("{}: {e}", path.display());
        let file = std::fs::File::open(path).map_err(|e| bad(&e))?;
        let len = file.metadata().map_err(|e| bad(&e))?.len();
        if len < 40 {
            return Err(bad(&"too short"));
        }
        let mut magic = [0u8; 8];
        read_at(&file, &mut magic, len - 8).map_err(|e| bad(&e))?;
        let (tl, block) = match &magic {
            m if m == MAGIC && len >= TRAILER => (TRAILER, BLOCK),
            m if m == MAGIC_V2 => (40, BLOCK_V2),
            _ => return Err(bad(&"not a text dictionary, or damaged")),
        };
        let mut t = vec![0u8; tl as usize];
        read_at(&file, &mut t, len - tl).map_err(|e| bad(&e))?;
        let u = |i: usize| u64::from_le_bytes(t[i * 8..i * 8 + 8].try_into().unwrap());
        let (n, nb, raw) = (u(0), u(1), u(2));
        let (zat, zlen, crc) = if tl == TRAILER { (u(3), u(4), u(5)) } else { (0, 0, u(3)) };
        let head = tl as usize - 16;
        if nb.checked_mul(16).is_none_or(|b| b > len - tl) || n.div_ceil(block as u64) != nb || zat.checked_add(zlen).is_none_or(|e| e > len - tl - nb * 16) {
            return Err(bad(&"not a text dictionary, or damaged"));
        }
        // MAGIC: the block list follows the zstd dictionary
        let list = len - tl - nb * 16;
        if tl == TRAILER && zat + zlen != list {
            return Err(bad(&"not a text dictionary, or damaged"));
        }
        let zat = if tl == TRAILER { zat } else { list };
        let lazy = Lazy { path: path.to_path_buf(), zat, zlen, nb, crc, head: t[..head].to_vec() };
        let order_path = Some(order_path_of(path)).filter(|p| p.exists());
        let d = Dict { file: Some(file), lazy, loaded: OnceLock::new(), block, dctx: Mutex::default(), n: n as usize, raw, all: OnceLock::new(), order_path, order: OnceLock::new() };
        let _ = d.loaded();
        Ok(d)
    }

    /// The block list and zstd dictionary: one read, checked by the crc.
    fn loaded(&self) -> DFResult<&Loaded> {
        let l = self.loaded.get_or_init(|| {
            let z = &self.lazy;
            let bad = |e: &dyn std::fmt::Display| format!("{}: {e}", z.path.display());
            let f = self.file.as_ref().ok_or_else(|| bad(&"no file"))?;
            let mut b = vec![0u8; (z.zlen + z.nb * 16) as usize];
            read_at(f, &mut b, z.zat).map_err(|e| bad(&e))?;
            let (zd, idx) = b.split_at(z.zlen as usize);
            let mut h = crc32fast::Hasher::new();
            h.update(idx);
            h.update(zd);
            h.update(&z.head);
            if h.finalize() as u64 != z.crc {
                return Err(bad(&"damaged block list"));
            }
            let blocks = idx.chunks_exact(16).map(|c| (u64::from_le_bytes(c[..8].try_into().unwrap()), u32::from_le_bytes(c[8..12].try_into().unwrap()), u32::from_le_bytes(c[12..].try_into().unwrap()))).collect();
            Ok(Loaded { blocks, zdict: (!zd.is_empty()).then(|| zd.to_vec()) })
        });
        l.as_ref().map_err(|e| err(e))
    }

    /// Whether the block list reads and checks (a damaged one: the column is read as text).
    fn usable(&self) -> bool {
        self.loaded().map_err(|e| eprintln!("text codes not used: {e}")).is_ok()
    }

    fn nblocks(&self) -> usize {
        self.loaded().map(|l| l.blocks.len()).unwrap_or(0)
    }

    /// Blocks per piece: passes over every text (a function or test of each, ClickBench Q29's
    /// regex) evaluate PIECE texts at a time. Evaluating 256-text blocks one by one cost Q29 9%:
    /// an expression has a cost per call (a regex is prepared per call).
    fn per_piece(&self) -> usize {
        (PIECE / self.block).max(1)
    }

    fn pieces(&self) -> usize {
        self.nblocks().div_ceil(self.per_piece())
    }

    /// The texts of piece `p`: its blocks one after the other, read with one pread when they lie
    /// one after the other in the file (as written since blocks are written in order).
    fn piece(&self, p: usize) -> DFResult<StringArray> {
        let k = self.per_piece();
        let range = p * k..((p + 1) * k).min(self.nblocks());
        let list = &self.loaded()?.blocks;
        let at = list.get(range.start).ok_or_else(|| err("text code out of range"))?.0;
        let mut end = at;
        let together = list[range.clone()].iter().all(|&(o, l, _)| {
            let ok = o == end;
            end = o + l as u64;
            ok
        });
        let bs: Vec<StringArray> = if together && range.len() > 1 {
            let mut buf = vec![0u8; (end - at) as usize];
            read_at(self.file.as_ref().ok_or_else(|| err("no such block"))?, &mut buf, at)?;
            range.map(|b| {
                let (o, l, crc) = list[b];
                self.unpack(b, &buf[(o - at) as usize..(o - at) as usize + l as usize], crc)
            }).collect::<DFResult<_>>()?
        } else {
            range.map(|b| self.block(b)).collect::<DFResult<_>>()?
        };
        if bs.len() == 1 {
            return Ok(bs.into_iter().next().unwrap());
        }
        let a = datafusion::arrow::compute::concat(&bs.iter().map(|b| b as &dyn Array).collect::<Vec<_>>())?;
        Ok(a.as_string::<i32>().clone())
    }

    /// Unpacks a compressed block: with the file's zstd dictionary (in contexts kept for reuse,
    /// each holding the dictionary digested once) or without.
    fn unzstd(&self, c: &[u8]) -> DFResult<Vec<u8>> {
        let Some(zd) = &self.loaded()?.zdict else { return Ok(zstd::decode_all(c)?) };
        let size = zstd::zstd_safe::get_frame_content_size(c).ok().flatten().filter(|&s| s <= i32::MAX as u64).ok_or_else(|| err("damaged text dictionary block"))?;
        let mut d = match self.dctx.lock().unwrap().pop() {
            Some(d) => d,
            None => zstd::bulk::Decompressor::with_dictionary(zd)?,
        };
        let out = d.decompress(c, size as usize);
        self.dctx.lock().unwrap().push(d);
        let out = out?;
        if out.len() as u64 != size {
            return Err(err("damaged text dictionary block"));
        }
        Ok(out)
    }

    /// The texts of block `b` (codes from `b * self.block`).
    fn block(&self, b: usize) -> DFResult<StringArray> {
        let &(at, len, crc) = self.loaded()?.blocks.get(b).ok_or_else(|| err("text code out of range"))?;
        let mut c = vec![0u8; len as usize];
        read_at(self.file.as_ref().ok_or_else(|| err("no such block"))?, &mut c, at)?;
        self.unpack(b, &c, crc)
    }

    /// The texts of block `b` from its compressed bytes `c`.
    fn unpack(&self, b: usize, c: &[u8], crc: u32) -> DFResult<StringArray> {
        if crc32fast::hash(c) != crc {
            return Err(err("damaged text dictionary block"));
        }
        let mut raw = self.unzstd(c)?;
        let k = self.block.min(self.n - b * self.block);
        if raw.len() < (k + 1) * 4 {
            return Err(err("damaged text dictionary block"));
        }
        let text = raw.split_off((k + 1) * 4);
        let ends: Vec<i32> = raw.chunks_exact(4).map(|c| i32::from_le_bytes(c.try_into().unwrap())).collect();
        if ends[0] != 0 || ends.windows(2).any(|w| w[0] > w[1]) {
            return Err(err("damaged text dictionary block"));
        }
        Ok(StringArray::try_new(OffsetBuffer::new(ScalarBuffer::from(ends)), text.into(), None)?)
    }

    fn in_memory(texts: ArrayRef) -> Dict {
        Dict { file: None, lazy: Lazy::default(), loaded: OnceLock::from(Ok(Loaded { blocks: Vec::new(), zdict: None })), block: BLOCK, dctx: Mutex::default(), n: texts.len(), raw: 0, all: OnceLock::from(texts), order_path: None, order: OnceLock::new() }
    }

    /// Whether the sort order is in memory, or small enough to read now (`SPEEDYDB_MINMAX_RANK_MAX`
    /// texts, default 2M: an 8 MB file). MIN/MAX use ranks only then: a large order file (URL's
    /// is 73 MB) cost a first run 1.1 s on a hard disk and saved nothing on repeats against
    /// comparing the texts (ClickBench Q22).
    fn order_cheap(&self) -> bool {
        static MAX: OnceLock<usize> = OnceLock::new();
        let max = *MAX.get_or_init(|| std::env::var("SPEEDYDB_MINMAX_RANK_MAX").ok().and_then(|v| v.parse().ok()).unwrap_or(2_000_000));
        self.order.get().is_some_and(|o| o.is_some()) || self.n <= max
    }

    /// (rank by code, code by rank), from the `.order` file. None: no file, a damaged one, or
    /// switched off.
    fn order(&self) -> Option<(ArrayRef, ArrayRef)> {
        if !order_enabled() {
            return None;
        }
        let p = self.order_path.as_ref()?;
        self.order
            .get_or_init(|| {
                let read = || -> Result<(ArrayRef, ArrayRef), String> {
                    let b = std::fs::read(p).map_err(|e| e.to_string())?;
                    let n = self.n;
                    if b.len() != n * 4 + 24 || &b[b.len() - 8..] != ORDER_MAGIC {
                        return Err("not a text order file".into());
                    }
                    let u = |i: usize| u64::from_le_bytes(b[i..i + 8].try_into().unwrap());
                    if u(n * 4) != n as u64 || u(n * 4 + 8) != crc32fast::hash(&b[..n * 4]) as u64 {
                        return Err("damaged text order file".into());
                    }
                    let rank: Vec<u32> = b[..n * 4].chunks_exact(4).map(|c| u32::from_le_bytes(c.try_into().unwrap())).collect();
                    let mut by_rank = vec![u32::MAX; n];
                    for (c, &r) in rank.iter().enumerate() {
                        if r as usize >= n || by_rank[r as usize] != u32::MAX {
                            return Err("damaged text order file".into());
                        }
                        by_rank[r as usize] = c as u32;
                    }
                    Ok((Arc::new(UInt32Array::from(rank)) as ArrayRef, Arc::new(UInt32Array::from(by_rank)) as ArrayRef))
                };
                read().map_err(|e| eprintln!("{}: {e}; texts are sorted as texts", p.display())).ok()
            })
            .clone()
    }

    /// `e`, a function of the one column `c`, of every text: its values by code, or for a
    /// function with text values their codes in a dictionary of their own. None: a NULL text
    /// does not give NULL, or the function gives nearly as many texts as it gets.
    fn map(&self, ctx: &SessionContext, e: &Expr) -> DFResult<Option<(ArrayRef, Option<Dict>)>> {
        let schema = Arc::new(Schema::new(vec![Field::new("c", DataType::Utf8, true)]));
        let phys = ctx.state().create_physical_expr(e.clone(), &DFSchema::try_from(schema.clone())?)?;
        let eval = |a: StringArray| -> DFResult<ArrayRef> {
            let b = RecordBatch::try_new(schema.clone(), vec![Arc::new(a)])?;
            phys.evaluate(&b)?.into_array(b.num_rows())
        };
        if !eval(StringArray::from(vec![None::<&str>]))?.is_null(0) {
            return Ok(None);
        }
        let to = phys.data_type(&schema)?;
        let join = |v: Vec<ArrayRef>| datafusion::arrow::compute::concat(&v.iter().map(|a| a.as_ref()).collect::<Vec<_>>());
        if to.is_numeric() || to == DataType::Boolean {
            let v: Vec<ArrayRef> = (0..self.pieces()).into_par_iter().map(|p| eval(self.piece(p)?)).collect::<DFResult<_>>()?;
            return Ok(if v.is_empty() { None } else { Some((join(v)?, None)) });
        }
        if !is_text(&to) || self.nblocks() == 0 {
            return Ok(None);
        }
        // text values: does the function bring texts together at all? Asked of a few pieces.
        let look: Vec<usize> = (0..8).map(|i| i * self.pieces() / 8).collect();
        let (mut seen, mut of) = (hashbrown::HashSet::new(), 0);
        for p in look.into_iter().collect::<std::collections::BTreeSet<_>>() {
            let v = cast(&eval(self.piece(p)?)?, &DataType::Utf8View)?;
            of += v.len();
            seen.extend(v.as_string_view().iter().flatten().map(str::to_string));
        }
        if of > 1000 && seen.len() * 2 > of {
            return Ok(None);
        }
        let shards: Vec<Mutex<HashMap<String, u32>>> = (0..64).map(|_| Mutex::default()).collect();
        let (hash, next) = (hashbrown::DefaultHashBuilder::default(), std::sync::atomic::AtomicU32::new(1));
        shards[(hash.hash_one("") >> 58) as usize].lock().unwrap().insert(String::new(), 0);
        let v: Vec<ArrayRef> = (0..self.pieces())
            .into_par_iter()
            .map(|p| {
                let v = cast(&eval(self.piece(p)?)?, &DataType::Utf8View)?;
                // each text once per piece, then the shared tables
                let mut here: HashMap<&str, u32> = HashMap::new();
                let codes: UInt32Array = v
                    .as_string_view()
                    .iter()
                    .map(|t| {
                        t.map(|t| {
                            *here.entry(t).or_insert_with(|| {
                                let mut m = shards[(hash.hash_one(t) >> 58) as usize].lock().unwrap();
                                if let Some(&c) = m.get(t) {
                                    return c;
                                }
                                let c = next.fetch_add(1, Ordering::Relaxed);
                                m.insert(t.to_string(), c);
                                c
                            })
                        })
                    })
                    .collect();
                Ok(Arc::new(codes) as ArrayRef)
            })
            .collect::<DFResult<_>>()?;
        let mut all = vec![String::new(); next.load(Ordering::Relaxed) as usize];
        for m in shards {
            m.into_inner().unwrap().into_iter().for_each(|(t, c)| all[c as usize] = t);
        }
        Ok(Some((join(v)?, Some(Dict::in_memory(Arc::new(StringViewArray::from_iter_values(all)))))))
    }

    fn small(&self) -> bool {
        self.raw <= SMALL
    }

    fn whole(&self) -> DFResult<ArrayRef> {
        if let Some(a) = self.all.get() {
            return Ok(a.clone());
        }
        let parts: Vec<StringArray> = (0..self.loaded()?.blocks.len()).into_par_iter().map(|b| self.block(b)).collect::<DFResult<_>>()?;
        let a = datafusion::arrow::compute::concat(&parts.iter().map(|p| p as &dyn Array).collect::<Vec<_>>())?;
        let a = cast(&a, &DataType::Utf8View)?;
        Ok(self.all.get_or_init(|| a).clone())
    }

    #[cfg(test)]
    pub fn texts_of(&self, codes: &ArrayRef) -> DFResult<ArrayRef> {
        self.texts(codes.as_primitive())
    }

    /// The texts of `codes`.
    fn texts(&self, codes: &UInt32Array) -> DFResult<ArrayRef> {
        if codes.iter().flatten().any(|c| c as usize >= self.n) {
            return Err(err("text code out of range"));
        }
        if self.small() && self.n > 0 {
            return Ok(datafusion::arrow::compute::take(&self.whole()?, codes, None)?);
        }
        let bs = self.block;
        let mut need: Vec<usize> = codes.iter().flatten().map(|c| c as usize / bs).collect();
        need.sort_unstable();
        need.dedup();
        let got: HashMap<usize, StringArray> = need.into_par_iter().map(|b| Ok((b, self.block(b)?))).collect::<DFResult<Vec<_>>>()?.into_iter().collect();
        let mut out = StringViewBuilder::with_capacity(codes.len());
        for c in codes.iter() {
            out.append_option(c.map(|c| got[&(c as usize / bs)].value(c as usize % bs)));
        }
        Ok(Arc::new(out.finish()))
    }

    /// Which texts make `e` (over the one column `c`) true, a bit per code; and its value for a
    /// NULL text.
    fn matches(&self, ctx: &SessionContext, e: &Expr) -> DFResult<(Vec<u64>, Option<bool>)> {
        let schema = Arc::new(Schema::new(vec![Field::new("c", DataType::Utf8, true)]));
        let phys = ctx.state().create_physical_expr(e.clone(), &DFSchema::try_from(schema.clone())?)?;
        let eval = |a: StringArray| -> DFResult<BooleanArray> {
            let b = RecordBatch::try_new(schema.clone(), vec![Arc::new(a)])?;
            let v = phys.evaluate(&b)?.into_array(b.num_rows())?;
            v.as_any().downcast_ref::<BooleanArray>().cloned().ok_or_else(|| err("not a condition"))
        };
        let null = eval(StringArray::from(vec![None::<&str>]))?;
        let words: Vec<Vec<u64>> = (0..self.pieces())
            .into_par_iter()
            .map(|p| {
                let m = eval(self.piece(p)?)?;
                let mut w = vec![0u64; (self.per_piece() * self.block).div_ceil(64)];
                (0..m.len()).filter(|&i| m.is_valid(i) && m.value(i)).for_each(|i| w[i / 64] |= 1 << (i % 64));
                Ok(w)
            })
            .collect::<DFResult<_>>()?;
        Ok((words.concat(), null.is_valid(0).then(|| null.value(0))))
    }
}

// ---- codes given at import -------------------------------------------------------------------

const SHARDS: usize = 256;

/// The end of a dictionary being written: the block its next texts go to, and those done.
struct Tail {
    file: std::fs::File,
    /// Texts given a code so far.
    n: usize,
    /// End of each text of the open block, and their bytes.
    ends: Vec<u32>,
    text: Vec<u8>,
    raw: u64,
}

struct Written {
    /// Bytes in the file.
    at: u64,
    /// (offset, bytes, crc32) by block.
    blocks: Vec<(u64, u32, u32)>,
    /// Blocks are written in their order, so a pass over every text reads the file from start to
    /// end (written as they were compressed, out of order, a cold pass over Referer's 77,000
    /// blocks took 28% longer on a hard disk): compressed blocks that came early wait here.
    next: usize,
    early: std::collections::BTreeMap<usize, (Vec<u8>, u32)>,
}

/// Blocks (number, bytes) waiting for the zstd dictionary, their bytes, and whether it is being
/// trained (writers keep adding blocks meanwhile).
#[derive(Default)]
struct Pending {
    blocks: Vec<(usize, Vec<u8>)>,
    bytes: usize,
    training: bool,
}

/// One column's dictionary while it is imported. Texts go to disk as they first appear; memory
/// holds 96 bits of a keyed hash (SipHash, random keys) and the code of each. Two of 100 million
/// different texts share those bits with a chance of about 1 in 10^13; the shard takes 8 more
/// bits of the same hash, so they are not counted.
pub struct Builder {
    pub name: String,
    path: std::path::PathBuf,
    /// (first 64 bits, next 32 bits, code)
    #[allow(clippy::type_complexity)]
    shards: Vec<Mutex<HashTable<(u32, u32, u32, u32)>>>,
    keys: [std::hash::RandomState; 2],
    tail: Mutex<Tail>,
    done: Mutex<Written>,
    rows: AtomicUsize,
    texts: AtomicUsize,
    off: AtomicBool,
    failed: Mutex<Option<String>>,
    /// Blocks being compressed in the background.
    busy: AtomicUsize,
    /// Texts per block (BLOCK, or BLOCK_V2 for the old layout).
    block: usize,
    /// Full blocks kept until the zstd dictionary is trained.
    pending: Mutex<Pending>,
    /// The trained dictionary (None inside: none); set once trained, or at once for the old layout.
    zdict: OnceLock<Option<Vec<u8>>>,
    /// Compression contexts with the dictionary loaded, kept for reuse.
    cctx: Mutex<Vec<zstd::bulk::Compressor<'static>>>,
}

fn spread(h: u32) -> u64 {
    (h as u64).wrapping_mul(0x9E37_79B9_7F4A_7C15)
}

/// Memory of one text while importing: a 16-byte entry in tables about 60% full.
const ENTRY: usize = 27;

impl Builder {
    fn new(name: &str, path: std::path::PathBuf) -> std::io::Result<Builder> {
        Self::with_layout(name, path, zdict_enabled())
    }

    fn with_layout(name: &str, path: std::path::PathBuf, zdict: bool) -> std::io::Result<Builder> {
        let file = std::fs::File::create(&path)?;
        Ok(Builder {
            name: name.into(),
            path,
            shards: (0..SHARDS).map(|_| Mutex::default()).collect(),
            keys: Default::default(),
            // code 0: the empty text
            tail: Mutex::new(Tail { file, n: 1, ends: vec![0, 0], text: Vec::new(), raw: 0 }),
            done: Mutex::new(Written { at: 0, blocks: Vec::new(), next: 0, early: Default::default() }),
            rows: AtomicUsize::new(0),
            texts: AtomicUsize::new(1),
            off: AtomicBool::new(false),
            failed: Mutex::new(None),
            busy: AtomicUsize::new(0),
            block: if zdict { BLOCK } else { BLOCK_V2 },
            pending: Mutex::default(),
            zdict: if zdict { OnceLock::new() } else { OnceLock::from(None) },
            cctx: Mutex::default(),
        })
    }

    fn bytes(&self) -> usize {
        if self.off.load(Ordering::Relaxed) { 0 } else { self.texts.load(Ordering::Relaxed) * ENTRY }
    }

    fn stop(&self) {
        self.off.store(true, Ordering::SeqCst);
        for s in &self.shards {
            *s.lock().unwrap() = HashTable::new();
        }
    }

    /// Compresses block `b` and appends it to the file; until the zstd dictionary is trained,
    /// keeps it (training once TRAIN_BYTES are kept).
    fn write_block(&self, b: usize, ends: &[u32], text: &[u8]) -> std::io::Result<()> {
        let mut raw = Vec::with_capacity(ends.len() * 4 + text.len());
        ends.iter().for_each(|e| raw.extend_from_slice(&e.to_le_bytes()));
        raw.extend_from_slice(text);
        if self.zdict.get().is_none() {
            let mut p = self.pending.lock().unwrap();
            if self.zdict.get().is_none() {
                p.bytes += raw.len();
                p.blocks.push((b, raw));
                if p.bytes < TRAIN_BYTES || p.training {
                    return Ok(());
                }
                // train outside the lock; then write what waited, here
                p.training = true;
                let samples: Vec<Vec<u8>> = p.blocks.iter().map(|(_, r)| r.clone()).collect();
                drop(p);
                self.train(&samples);
                return self.flush_pending();
            }
        }
        self.put(b, &raw)
    }

    /// Trains the zstd dictionary on `samples` (none when they are too few to learn from).
    fn train(&self, samples: &[Vec<u8>]) {
        let bytes: usize = samples.iter().map(|r| r.len()).sum();
        let size = ZDICT_BYTES.min(bytes / 16);
        let d = (size >= 4096 && samples.len() >= 8).then(|| zstd::dict::from_samples(samples, size).ok()).flatten();
        let _ = self.zdict.set(d);
    }

    /// Writes the blocks that waited for the dictionary (training it first if that has not
    /// happened: at the end of the texts).
    fn flush_pending(&self) -> std::io::Result<()> {
        let v = std::mem::take(&mut self.pending.lock().unwrap().blocks);
        if self.zdict.get().is_none() {
            self.train(&v.iter().map(|(_, r)| r.clone()).collect::<Vec<_>>());
        }
        v.iter().try_for_each(|(b, raw)| self.put(*b, raw))
    }

    /// Compresses a block's bytes and appends them to the file.
    fn put(&self, b: usize, raw: &[u8]) -> std::io::Result<()> {
        // zstd: 2.8-5.5x smaller on hits' texts, LZ4 1.7-3.1x (it reads 3-4x faster, but few blocks
        // are read: those of the final rows)
        let c = match self.zdict.get() {
            Some(Some(zd)) => {
                let mut z = match self.cctx.lock().unwrap().pop() {
                    Some(z) => z,
                    None => {
                        let mut z = zstd::bulk::Compressor::with_dictionary(3, zd)?;
                        z.set_parameter(zstd::stream::raw::CParameter::ForceAttachDict(zstd::zstd_safe::DictAttachPref::ForceAttach))?;
                        z
                    }
                };
                let c = z.compress(raw);
                self.cctx.lock().unwrap().push(z);
                c?
            }
            _ => zstd::bulk::compress(raw, 3)?,
        };
        let crc = crc32fast::hash(&c);
        let mut d = self.done.lock().unwrap();
        d.early.insert(b, (c, crc));
        let mut f = &self.tail.lock().unwrap().file.try_clone()?;
        while let Some((c, crc)) = { let n = d.next; d.early.remove(&n) } {
            f.write_all(&c)?;
            let (n, at) = (d.next, d.at);
            if d.blocks.len() <= n {
                d.blocks.resize(n + 1, (0, 0, 0));
            }
            d.blocks[n] = (at, c.len() as u32, crc);
            d.at += c.len() as u64;
            d.next += 1;
        }
        Ok(())
    }

    fn code(self: &Arc<Self>, t: &[u8]) -> std::io::Result<u32> {
        if t.is_empty() {
            return Ok(0);
        }
        let (h, g) = (self.keys[0].hash_one(t), self.keys[1].hash_one(t) as u32);
        let (h0, h1) = (h as u32, (h >> 32) as u32);
        let mut s = self.shards[h1 as usize % SHARDS].lock().unwrap();
        if let Some(e) = s.find(spread(h0), |e| (e.0, e.1, e.2) == (h0, h1, g)) {
            return Ok(e.3);
        }
        let (c, full) = self.push_text(t)?;
        s.insert_unique(spread(h0), (h0, h1, g, c), |e| spread(e.0));
        drop(s);
        self.texts.fetch_add(1, Ordering::Relaxed);
        self.store(full)?;
        Ok(c)
    }

    /// Gives `t` the next code, without looking for it first (texts known to differ).
    fn append(self: &Arc<Self>, t: &[u8]) -> std::io::Result<u32> {
        let (c, full) = self.push_text(t)?;
        self.texts.fetch_add(1, Ordering::Relaxed);
        self.store(full)?;
        Ok(c)
    }

    /// Adds `t` to the open block: its code, and the block if that filled it.
    #[allow(clippy::type_complexity)]
    fn push_text(&self, t: &[u8]) -> std::io::Result<(u32, Option<(usize, Vec<u32>, Vec<u8>)>)> {
        let mut w = self.tail.lock().unwrap();
        let c = w.n;
        w.n += 1;
        w.text.extend_from_slice(t);
        w.raw += t.len() as u64;
        let end = w.text.len();
        if end > i32::MAX as usize {
            return Err(std::io::Error::other("texts too long for one dictionary block"));
        }
        w.ends.push(end as u32);
        let full = (w.ends.len() == self.block + 1).then(|| (c / self.block, std::mem::replace(&mut w.ends, vec![0]), std::mem::take(&mut w.text)));
        Ok((c as u32, full))
    }

    /// Writes a full block, in the background unless many are waiting.
    #[allow(clippy::type_complexity)]
    fn store(self: &Arc<Self>, full: Option<(usize, Vec<u32>, Vec<u8>)>) -> std::io::Result<()> {
        if let Some((b, ends, text)) = full {
            if self.busy.load(Ordering::Relaxed) > 32 {
                self.write_block(b, &ends, &text)?; // enough waiting
            } else {
                self.busy.fetch_add(1, Ordering::SeqCst);
                let me = self.clone();
                rayon::spawn(move || {
                    if let Err(e) = me.write_block(b, &ends, &text) {
                        *me.failed.lock().unwrap() = Some(format!("{}: {e}", me.path.display()));
                    }
                    me.busy.fetch_sub(1, Ordering::SeqCst);
                });
            }
        }
        Ok(())
    }

    fn encode(self: &Arc<Self>, a: &StringViewArray) -> std::io::Result<UInt32Array> {
        let n = a.len();
        if self.off.load(Ordering::Relaxed) {
            return Ok(UInt32Array::new_null(n));
        }
        let mut out = Vec::with_capacity(n);
        let mut last: Option<(&str, u32)> = None;
        for i in 0..n {
            if a.is_null(i) {
                out.push(0);
                continue;
            }
            let t = a.value(i);
            let c = match last {
                Some((l, c)) if l == t => c,
                _ => self.code(t.as_bytes())?,
            };
            last = Some((t, c));
            out.push(c);
        }
        let rows = self.rows.fetch_add(n - a.null_count(), Ordering::Relaxed) + n;
        let d = self.texts.load(Ordering::Relaxed);
        // nearly every value differs, or codes run out
        if (rows > 4_000_000 && d * 10 > rows * 7) || d > u32::MAX as usize / 2 {
            self.stop();
        }
        Ok(UInt32Array::new(out.into(), a.nulls().cloned()))
    }

    /// Completes the dictionary (its texts and bytes); None: given up, or not worth having.
    fn finish(&self) -> Result<Option<(usize, u64)>, String> {
        while self.busy.load(Ordering::SeqCst) > 0 {
            std::thread::sleep(std::time::Duration::from_millis(1));
        }
        let n = self.texts.load(Ordering::SeqCst);
        if let Some(e) = self.failed.lock().unwrap().take() {
            return Err(e);
        }
        if self.off.load(Ordering::SeqCst) || (n > 1000 && n * 4 > self.rows.load(Ordering::SeqCst)) {
            if !self.off.load(Ordering::SeqCst) {
                eprintln!(
                    "text codes: column {} skipped ({} distinct / {} rows > 25%)",
                    self.name,
                    n,
                    self.rows.load(Ordering::SeqCst)
                );
            }
            std::fs::remove_file(&self.path).map_err(|e| format!("{}: {e}", self.path.display()))?;
            return Ok(None);
        }
        self.finish_file().map(Some)
    }

    /// Writes the last block, the dictionary, the block list and the trailer (see Dict::open).
    /// Returns texts and bytes.
    fn finish_file(&self) -> Result<(usize, u64), String> {
        while self.busy.load(Ordering::SeqCst) > 0 {
            std::thread::sleep(std::time::Duration::from_millis(1));
        }
        if let Some(e) = self.failed.lock().unwrap().take() {
            return Err(e);
        }
        let n = self.texts.load(Ordering::SeqCst);
        let e = |e: std::io::Error| format!("{}: {e}", self.path.display());
        let (ends, text, raw) = {
            let mut w = self.tail.lock().unwrap();
            (std::mem::take(&mut w.ends), std::mem::take(&mut w.text), w.raw)
        };
        if ends.len() > 1 {
            self.write_block((n - 1) / self.block, &ends, &text).map_err(e)?;
        }
        self.flush_pending().map_err(e)?;
        let zd = self.zdict.get().cloned().flatten().unwrap_or_default();
        let old = self.block == BLOCK_V2;
        let mut d = self.done.lock().unwrap();
        if !d.early.is_empty() || d.next != n.div_ceil(self.block) {
            return Err(format!("{}: dictionary blocks missing", self.path.display()));
        }
        let zat = d.at;
        if !zd.is_empty() {
            self.tail.lock().unwrap().file.write_all(&zd).map_err(e)?;
            d.at += zd.len() as u64;
        }
        let mut index = Vec::with_capacity(d.blocks.len() * 16);
        for (at, len, crc) in &d.blocks {
            index.extend_from_slice(&at.to_le_bytes());
            index.extend_from_slice(&len.to_le_bytes());
            index.extend_from_slice(&crc.to_le_bytes());
        }
        let mut t = Vec::new();
        let mut head = vec![n as u64, d.blocks.len() as u64, raw];
        if !old {
            head.extend([zat, zd.len() as u64]);
        }
        head.iter().for_each(|x| t.extend_from_slice(&x.to_le_bytes()));
        let mut h = crc32fast::Hasher::new();
        h.update(&index);
        h.update(&zd);
        h.update(&t);
        t.extend_from_slice(&(h.finalize() as u64).to_le_bytes());
        t.extend_from_slice(if old { MAGIC_V2 } else { MAGIC });
        let mut f = &self.tail.lock().unwrap().file;
        f.write_all(&index).and_then(|_| f.write_all(&t)).and_then(|_| f.sync_all()).map_err(e)?;
        Ok((n, d.at + index.len() as u64 + t.len() as u64))
    }
}

/// Rewrites the dictionary at `path` in the current layout (SPEEDYDB_TEXT_ZDICT), keeping every
/// code's text; its sort order stays valid. Returns false when it already has that layout.
pub fn rewrite_dict(path: &Path) -> Result<bool, String> {
    let d = Dict::open(path)?;
    let want = if zdict_enabled() { BLOCK } else { BLOCK_V2 };
    let has_zdict = d.loaded().map_err(|e| e.to_string())?.zdict.is_some();
    if d.block == want && (want == BLOCK_V2 || has_zdict || d.n < 1000) {
        return Ok(false);
    }
    let tmp = path.with_extension("dict.new");
    let w = Arc::new(Builder::new("", tmp.clone()).map_err(|e| format!("{}: {e}", tmp.display()))?);
    let e = |e: &dyn std::fmt::Display| format!("{}: {e}", path.display());
    for b in 0..d.nblocks() {
        let a = d.block(b).map_err(|x| e(&x))?;
        for i in 0..a.len() {
            let c = b * d.block + i;
            if c == 0 {
                if !a.value(0).is_empty() {
                    return Err(e(&"code 0 is not the empty text"));
                }
                continue;
            }
            w.append(a.value(i).as_bytes()).map_err(|x| e(&x))?;
        }
    }
    let (n, _) = w.finish_file()?;
    if n != d.n {
        return Err(e(&"texts lost while rewriting"));
    }
    drop(w);
    std::fs::rename(&tmp, path).map_err(|x| e(&x))?;
    if let Some(dir) = path.parent()
        && let Ok(f) = std::fs::File::open(dir)
    {
        let _ = f.sync_all();
    }
    Ok(true)
}

/// Rewrites every dictionary of the table in `dir` in the current layout (`speedydb text-dicts
/// DIR`). Returns how many it rewrote.
pub fn rewrite_dicts(dir: &Path) -> Result<usize, String> {
    let text = std::fs::read_to_string(dir.join(MANIFEST)).map_err(|e| format!("{}: {e}", dir.display()))?;
    let mut n = 0;
    for l in text.lines() {
        let mut w = l.splitn(3, '\t');
        if let (Some("text"), Some(file)) = (w.next(), w.next()) {
            n += rewrite_dict(&dir.join(file))? as usize;
        }
    }
    Ok(n)
}

impl Builder {
}

/// One partition of an import, with a code column after the others for each text column.
struct Encoding {
    input: Arc<dyn ExecutionPlan>,
    partition: usize,
    schema: SchemaRef,
    /// (position in the input, dictionary)
    texts: Arc<Vec<(usize, Arc<Builder>)>>,
    cap: usize,
}

impl std::fmt::Debug for Encoding {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "Encoding({})", self.partition)
    }
}

fn encode_batch(b: &RecordBatch, schema: &SchemaRef, texts: &[(usize, Arc<Builder>)], cap: usize) -> DFResult<RecordBatch> {
    // columns side by side: each has its own dictionary
    let codes: Vec<ArrayRef> = texts
        .par_iter()
        .map(|(i, d)| {
            let a = cast(b.column(*i), &DataType::Utf8View)?;
            Ok(Arc::new(d.encode(a.as_string_view())?) as ArrayRef)
        })
        .collect::<DFResult<_>>()?;
    if texts.iter().map(|(_, b)| b.bytes()).sum::<usize>() > cap
        && let Some((_, big)) = texts.iter().max_by_key(|(_, b)| b.bytes())
    {
        eprintln!("text codes: column {} given up, it has too many different texts for this memory", big.name);
        big.stop();
    }
    Ok(RecordBatch::try_new(schema.clone(), b.columns().iter().cloned().chain(codes).collect())?)
}

impl datafusion::physical_plan::streaming::PartitionStream for Encoding {
    fn schema(&self) -> &SchemaRef {
        &self.schema
    }
    fn execute(&self, ctx: Arc<datafusion::execution::TaskContext>) -> datafusion::execution::SendableRecordBatchStream {
        use futures::StreamExt;
        let (schema, texts, cap) = (self.schema.clone(), self.texts.clone(), self.cap);
        let out = match self.input.execute(self.partition, ctx) {
            Ok(s) => s.map(move |b| encode_batch(&b?, &schema, &texts, cap)).boxed(),
            Err(e) => futures::stream::once(async { Err(e) }).boxed(),
        };
        Box::pin(datafusion::physical_plan::stream::RecordBatchStreamAdapter::new(self.schema.clone(), out))
    }
}

/// `input` with a code column for each text column, and the dictionaries it writes to `dir` as
/// it runs. Together they take at most `cap` bytes of memory: past it the largest is given up.
/// None: no text columns.
#[allow(clippy::type_complexity)]
pub fn add_codes(input: Arc<dyn ExecutionPlan>, dir: &Path, cap: usize) -> DFResult<Option<(Arc<dyn TableProvider>, Vec<Arc<Builder>>)>> {
    use datafusion::physical_plan::ExecutionPlanProperties;
    let from = input.schema();
    let mut fields = from.fields().to_vec();
    let mut texts = Vec::new();
    for (i, f) in from.fields().iter().enumerate().filter(|(_, f)| is_text(f.data_type())) {
        fields.push(Arc::new(Field::new(format!("{}{SUFFIX}", f.name()), DataType::UInt32, true)));
        texts.push((i, Arc::new(Builder::new(f.name(), dir.join(format!("_text_{}.dict", texts.len())))?)));
    }
    if texts.is_empty() {
        return Ok(None);
    }
    let all = texts.iter().map(|t| t.1.clone()).collect();
    let (schema, texts) = (Arc::new(Schema::new(fields)), Arc::new(texts));
    let parts = (0..input.output_partitioning().partition_count())
        .map(|partition| Arc::new(Encoding { input: input.clone(), partition, schema: schema.clone(), texts: texts.clone(), cap }) as Arc<dyn datafusion::physical_plan::streaming::PartitionStream>)
        .collect();
    Ok(Some((Arc::new(datafusion::catalog::streaming::StreamingTable::try_new(schema, parts)?), all)))
}

fn parts_of(dir: &Path) -> Result<Vec<String>, String> {
    let mut v = Vec::new();
    for e in std::fs::read_dir(dir).map_err(|e| format!("{}: {e}", dir.display()))? {
        let e = e.map_err(|e| e.to_string())?;
        if e.path().extension().is_some_and(|x| x == "vortex" || x == crate::spb::file::EXT) {
            v.push(format!("part\t{}\t{}", e.file_name().to_string_lossy(), e.metadata().map_err(|e| e.to_string())?.len()));
        }
    }
    v.sort();
    Ok(v)
}

/// Writes the dictionaries, then the list that makes them valid. Returns their bytes.
pub fn finish(dir: &Path, all: &[Arc<Builder>], rows: u64) -> Result<u64, String> {
    let (mut lines, mut bytes) = (parts_of(dir)?, 0);
    lines.push(format!("rows\t{rows}"));
    for (i, b) in all.iter().enumerate() {
        let file = format!("_text_{i}.dict");
        if let Some((_, len)) = b.finish()?
            && !b.name.contains(['\t', '\n', '\r'])
        {
            bytes += len + write_order(&dir.join(&file))?;
            lines.push(format!("text\t{file}\t{}", b.name));
        }
    }
    lines.push("end".into());
    crate::gtable::write_atomic_pub(&dir.join(MANIFEST), (lines.join("\n") + "\n").as_bytes())?;
    Ok(bytes)
}

/// The dictionaries of the table in `dir`, by column, and its rows. None: it has none, or its parts are not
/// the ones the codes were written with.
pub fn open(dir: &Path) -> Option<(HashMap<String, Arc<Dict>>, usize)> {
    let text = std::fs::read_to_string(dir.join(MANIFEST)).ok()?;
    let lines: Vec<&str> = text.lines().collect();
    let parts: Vec<&str> = lines.iter().copied().filter(|l| l.starts_with("part\t")).collect();
    if lines.last() != Some(&"end") || parts_of(dir).ok()? != parts {
        eprintln!("{}: its parts changed since the import; text codes are not used", dir.display());
        return None;
    }
    let rows = lines.iter().find_map(|l| l.strip_prefix("rows\t"))?.parse().ok()?;
    let mut m = HashMap::new();
    for l in lines {
        let mut w = l.splitn(3, '\t');
        if let (Some("text"), Some(file), Some(name)) = (w.next(), w.next(), w.next()) {
            match Dict::open(&dir.join(file)) {
                Ok(d) => {
                    m.insert(name.to_string(), Arc::new(d));
                }
                Err(e) => eprintln!("text codes of {name} not used: {e}"),
            }
        }
    }
    (!m.is_empty()).then_some((m, rows))
}

/// `schema` without the code columns (and the SPB lengths columns).
pub fn visible(schema: &SchemaRef) -> SchemaRef {
    let hidden = |f: &Field| [SUFFIX, crate::spb::table::LEN_SUFFIX].iter().any(|s| f.name().strip_suffix(s).is_some_and(|n| schema.index_of(n).is_ok()));
    Arc::new(Schema::new_with_metadata(schema.fields().iter().filter(|f| !hidden(f)).cloned().collect::<Vec<_>>(), schema.metadata().clone()))
}

/// A table of Vortex parts with codes: `plain` is what queries see, `full` has the codes too.
#[derive(Debug)]
pub struct CodedTable {
    pub plain: Arc<dyn TableProvider>,
    pub full: Arc<dyn TableProvider>,
    pub dicts: HashMap<String, Arc<Dict>>,
    pub rows: usize,
}

#[async_trait::async_trait]
impl TableProvider for CodedTable {
    fn schema(&self) -> SchemaRef {
        self.plain.schema()
    }
    fn table_type(&self) -> TableType {
        TableType::Base
    }
    fn supports_filters_pushdown(&self, filters: &[&Expr]) -> DFResult<Vec<TableProviderFilterPushDown>> {
        self.plain.supports_filters_pushdown(filters)
    }
    async fn scan(&self, state: &dyn Session, projection: Option<&[usize]>, filters: &[Expr], limit: Option<usize>) -> DFResult<Arc<dyn ExecutionPlan>> {
        self.plain.scan(state, projection, filters, limit).await
    }
    fn statistics(&self) -> Option<datafusion::common::Statistics> {
        self.plain.statistics()
    }
}

// ---- queries ---------------------------------------------------------------------------------

fn text_udf(d: &Arc<Dict>, to: &DataType) -> ScalarUDF {
    let (d, t) = (d.clone(), to.clone());
    create_udf("speedydb_text", vec![DataType::UInt32], to.clone(), Volatility::Immutable, Arc::new(move |a: &[ColumnarValue]| {
        let a = a[0].to_array(1)?;
        Ok(ColumnarValue::Array(cast(&d.texts(a.as_primitive::<UInt32Type>())?, &t)?))
    }))
}

fn match_udf(bits: Vec<u64>, null: Option<bool>) -> ScalarUDF {
    create_udf("speedydb_text_matches", vec![DataType::UInt32], DataType::Boolean, Volatility::Immutable, Arc::new(move |a: &[ColumnarValue]| {
        let a = a[0].to_array(1)?;
        let c = a.as_primitive::<UInt32Type>();
        let v = c.values();
        // NULLs hold any code: their answer comes from `null`
        let hit = |i: usize| bits.get(v[i] as usize / 64).is_some_and(|w| w >> (v[i] % 64) & 1 == 1);
        let out = match (c.nulls(), null) {
            (None, _) => BooleanArray::new(BooleanBuffer::collect_bool(c.len(), hit), None),
            (Some(n), None) => BooleanArray::new(BooleanBuffer::collect_bool(c.len(), hit), Some(NullBuffer::clone(n))),
            (Some(n), Some(x)) => BooleanArray::new(BooleanBuffer::collect_bool(c.len(), |i| if n.is_valid(i) { hit(i) } else { x }), None),
        };
        Ok(ColumnarValue::Array(Arc::new(out)))
    }))
}

/// The value of `by_code` for each code.
fn lookup_udf(by_code: ArrayRef) -> ScalarUDF {
    create_udf("speedydb_of_text", vec![DataType::UInt32], by_code.data_type().clone(), Volatility::Immutable, Arc::new(move |a: &[ColumnarValue]| {
        let a = a[0].to_array(1)?;
        let c = a.as_primitive::<UInt32Type>();
        let n = by_code.len();
        // NULL slots hold any value: only valid ones are checked
        let bad = match c.nulls() {
            None => c.values().iter().fold(0u32, |m, &x| m.max(x)) as usize >= n && n > 0 || (n == 0 && !c.is_empty()),
            Some(v) => c.values().iter().enumerate().any(|(i, &x)| v.is_valid(i) && x as usize >= n),
        };
        if bad {
            return Err(err("text code out of range"));
        }
        // u32 by code (ranks, codes): a plain gather, NULLs kept
        if let Some(by) = by_code.as_primitive_opt::<UInt32Type>()
            && by.null_count() == 0
        {
            let by = by.values();
            let out: Vec<u32> = c.values().iter().map(|&x| by.get(x as usize).copied().unwrap_or(0)).collect();
            return Ok(ColumnarValue::Array(Arc::new(UInt32Array::new(out.into(), c.nulls().cloned()))));
        }
        Ok(ColumnarValue::Array(datafusion::arrow::compute::take(&by_code, c, None)?))
    }))
}

/// `e` over a column named `c`.
fn over_c(e: &Expr) -> DFResult<Expr> {
    Ok(e.clone().transform(|e| Ok(if matches!(&e, Expr::Column(_)) { Transformed::yes(Expr::Column(Column::from_name("c"))) } else { Transformed::no(e) }))?.data)
}

/// A column of a rewritten plan that holds codes where the original held texts.
type Coded = Option<(Arc<Dict>, DataType)>;

struct Out {
    plan: LogicalPlan,
    cols: Vec<Coded>,
    /// At most FEW rows.
    few: bool,
}

struct Rewrite<'a> {
    ctx: &'a SessionContext,
    /// Group by codes (off: only what is below the aggregate).
    keys: bool,
    /// The plan sorts by a coded text with a sort order: filters over the table are read as
    /// codes too (`base`), so the sort can work on ranks.
    scans: bool,
}

/// The coded texts that have a sort order, by column name, of the tables `plan` reads.
fn ordered_texts(plan: &LogicalPlan) -> HashMap<String, Arc<Dict>> {
    let mut m = HashMap::new();
    let _ = plan.apply(|n| {
        if let LogicalPlan::TableScan(t) = n
            && let Ok(p) = source_as_provider(&t.source)
            && let Some(ct) = p.downcast_ref::<CodedTable>()
        {
            for (k, d) in &ct.dicts {
                m.insert(k.clone(), d.clone());
            }
        }
        Ok(datafusion::common::tree_node::TreeNodeRecursion::Continue)
    });
    m
}

/// Filters (and an alias) over a table with codes.
fn is_scan(p: &LogicalPlan) -> bool {
    match p {
        LogicalPlan::Filter(f) => is_scan(&f.input),
        LogicalPlan::SubqueryAlias(s) => matches!(s.input.as_ref(), LogicalPlan::TableScan(_)) && is_scan(&s.input),
        LogicalPlan::TableScan(t) => source_as_provider(&t.source).is_ok_and(|p| p.downcast_ref::<CodedTable>().is_some()),
        _ => false,
    }
}

/// Whether `plan` sorts by a coded text column whose dictionary has a sort order (then the
/// codes rewrite, not late materialization, takes the top-k).
pub fn sorts_by_text(plan: &LogicalPlan) -> bool {
    if !enabled() || !order_enabled() {
        return false;
    }
    let mut names = Vec::new();
    let _ = plan.apply(|n| {
        if let LogicalPlan::Sort(s) = n {
            for e in &s.expr {
                if let Expr::Column(c) = &e.expr {
                    names.push(c.name.clone());
                }
            }
        }
        Ok(datafusion::common::tree_node::TreeNodeRecursion::Continue)
    });
    if names.is_empty() {
        return false;
    }
    let dicts = ordered_texts(plan);
    names.iter().any(|n| dicts.get(n).is_some_and(|d| d.order().is_some()))
}

fn code_of(c: &Column) -> Expr {
    Expr::Column(Column::new(c.relation.clone(), format!("{}{SUFFIX}", c.name)))
}

/// Tests: use the dictionary whenever it is possible.
#[cfg(test)]
static ALWAYS: AtomicBool = AtomicBool::new(false);

/// Whether computing `e` once per text of `d` beats computing it for each of `rows` rows.
/// Measured on 100M rows of hits, columns of 6-20M texts: regular expressions 1.2-1.8x faster
/// by text (6x with 10,000 texts); LIKE 2-5x slower, as Vortex searches the compressed column
/// itself; octet_length between 0.7x and 1.2x.
fn worth(e: &Expr, d: &Dict, rows: usize) -> DFResult<bool> {
    #[cfg(test)]
    if ALWAYS.load(Ordering::Relaxed) {
        return Ok(true);
    }
    let regex = e.exists(|e| {
        Ok(match e {
            Expr::ScalarFunction(f) => f.name().starts_with("regexp"),
            Expr::SimilarTo(_) => true,
            Expr::BinaryExpr(b) => matches!(b.op, Operator::RegexMatch | Operator::RegexIMatch | Operator::RegexNotMatch | Operator::RegexNotIMatch),
            _ => false,
        })
    })?;
    Ok(d.n.saturating_mul(if regex { 4 } else { 10_000 }) <= rows)
}

fn is_empty_text(e: &Expr) -> bool {
    matches!(e, Expr::Literal(ScalarValue::Utf8(Some(s)) | ScalarValue::Utf8View(Some(s)) | ScalarValue::LargeUtf8(Some(s)), _) if s.is_empty())
}

/// `c = ''` / `c <> ''` as (column, operator).
fn empty_test(e: &Expr) -> Option<(&Column, Operator)> {
    let Expr::BinaryExpr(b) = e else { return None };
    if !matches!(b.op, Operator::Eq | Operator::NotEq) {
        return None;
    }
    match (b.left.as_ref(), b.right.as_ref()) {
        (Expr::Column(c), l) | (l, Expr::Column(c)) if is_empty_text(l) => Some((c, b.op)),
        _ => None,
    }
}

fn code_test(code: Expr, op: Operator) -> Expr {
    datafusion::logical_expr::binary_expr(code, op, lit(0u32))
}

impl Rewrite<'_> {
    /// `e` over the columns of `o`: codes tested or turned into texts. None: too many texts.
    fn above(&self, e: &Expr, o: &Out) -> DFResult<Option<Expr>> {
        let coded = |c: &Column| o.plan.schema().maybe_index_of_column(c).and_then(|i| o.cols[i].clone());
        let mut ok = true;
        let out = e.clone().transform_down(|x| {
            if let Some((c, op)) = empty_test(&x)
                && coded(c).is_some()
            {
                return Ok(Transformed::new(code_test(Expr::Column(c.clone()), op), true, datafusion::common::tree_node::TreeNodeRecursion::Jump));
            }
            if let Expr::Column(c) = &x
                && let Some((d, t)) = coded(c)
            {
                ok &= o.few || d.small();
                return Ok(Transformed::new(text_udf(&d, &t).call(vec![x]), true, datafusion::common::tree_node::TreeNodeRecursion::Jump));
            }
            Ok(Transformed::no(x))
        })?;
        Ok(ok.then_some(out.data))
    }

    fn plan(&self, p: &LogicalPlan) -> DFResult<Option<Out>> {
        Ok(match p {
            LogicalPlan::Aggregate(a) => self.aggregate(a)?,
            LogicalPlan::Limit(l) => {
                let Some(o) = self.plan(&l.input)? else { return Ok(None) };
                let few = o.few || matches!(l.get_fetch_type()?, FetchType::Literal(Some(n)) if n <= FEW);
                Some(Out { plan: p.with_new_exprs(p.expressions(), vec![o.plan])?, few, ..o })
            }
            LogicalPlan::SubqueryAlias(s) => {
                let Some(o) = self.plan(&s.input)? else { return Ok(None) };
                Some(Out { plan: LogicalPlanBuilder::from(o.plan).alias(s.alias.clone())?.build()?, ..o })
            }
            LogicalPlan::Sort(s) => {
                let Some(o) = self.plan(&s.input)? else { return Ok(None) };
                let mut by = Vec::new();
                for e in &s.expr {
                    // a coded text with a sort order: by its rank
                    if let Expr::Column(c) = &e.expr
                        && let Some(i) = o.plan.schema().maybe_index_of_column(c)
                        && let Some((d, _)) = &o.cols[i]
                        && let Some((rank, _)) = d.order()
                    {
                        by.push(e.with_expr(lookup_udf(rank).call(vec![e.expr.clone()])));
                        continue;
                    }
                    let Some(x) = self.above(&e.expr, &o)? else { return Ok(None) };
                    by.push(e.with_expr(x));
                }
                Some(Out { plan: LogicalPlanBuilder::from(o.plan).sort_with_limit(by, s.fetch)?.build()?, ..o })
            }
            LogicalPlan::Filter(_) | LogicalPlan::TableScan(_) if self.scans && is_scan(p) => self.base(p)?,
            LogicalPlan::Filter(f) => {
                let Some(o) = self.plan(&f.input)? else { return Ok(None) };
                let Some(e) = self.above(&f.predicate, &o)? else { return Ok(None) };
                Some(Out { plan: LogicalPlanBuilder::from(o.plan).filter(e)?.build()?, ..o })
            }
            LogicalPlan::Projection(j) => {
                let Some(o) = self.plan(&j.input)? else { return Ok(None) };
                let (mut es, mut cols) = (Vec::new(), Vec::new());
                for (e, (q, f)) in j.expr.iter().zip(j.schema.iter()) {
                    let mut bare = e;
                    while let Expr::Alias(a) = bare {
                        bare = &a.expr;
                    }
                    let c = if let Expr::Column(c) = bare { o.plan.schema().maybe_index_of_column(c).and_then(|i| o.cols[i].clone()) } else { None };
                    if c.is_some() {
                        es.push(e.clone());
                    } else {
                        let Some(x) = self.above(e, &o)? else { return Ok(None) };
                        es.push(if x == *e { x } else { x.alias_qualified(q.cloned(), f.name()) });
                    }
                    cols.push(c);
                }
                Some(Out { plan: LogicalPlanBuilder::from(o.plan).project(es)?.build()?, cols, few: o.few })
            }
            _ => None,
        })
    }

    /// Filters over a table with codes, read as codes: each coded text column comes out as its
    /// codes under its own name. Only tests of '' on coded texts, or tests of other columns.
    fn base(&self, p: &LogicalPlan) -> DFResult<Option<Out>> {
        let (mut tests, mut q, mut alias) = (Vec::new(), p, None);
        let scan = loop {
            match q {
                LogicalPlan::Filter(f) => {
                    tests.extend(split_conjunction_owned(f.predicate.clone()));
                    q = &f.input;
                }
                LogicalPlan::SubqueryAlias(s) if alias.is_none() && matches!(s.input.as_ref(), LogicalPlan::TableScan(_)) => {
                    alias = Some(s.alias.clone());
                    q = &s.input;
                }
                LogicalPlan::TableScan(t) if t.projection.is_none() && t.filters.is_empty() && t.fetch.is_none() => break t,
                _ => return Ok(None),
            }
        };
        let provider = source_as_provider(&scan.source)?;
        let Some(table) = provider.downcast_ref::<CodedTable>() else { return Ok(None) };
        let coded = |c: &Column| table.dicts.get(&c.name).filter(|d| d.usable()).cloned();
        for t in &mut tests {
            if let Some((c, op)) = empty_test(t)
                && coded(c).is_some()
            {
                *t = code_test(code_of(c), op);
                continue;
            }
            if t.column_refs().iter().any(|c| coded(c).is_some()) || t.is_volatile() {
                return Ok(None);
            }
        }
        let mut b = LogicalPlanBuilder::scan(scan.table_name.clone(), provider_as_source(table.full.clone()), None)?;
        if let Some(n) = alias {
            b = b.alias(n)?;
        }
        if let Some(f) = conjunction(tests) {
            b = b.filter(f)?;
        }
        let (mut es, mut cols) = (Vec::new(), Vec::new());
        for (q, f) in p.schema().iter() {
            let c = Column::new(q.cloned(), f.name());
            match coded(&c) {
                Some(d) => {
                    es.push(code_of(&c).alias_qualified(q.cloned(), f.name()));
                    cols.push(Some((d, f.data_type().clone())));
                }
                None => {
                    es.push(Expr::Column(c));
                    cols.push(None);
                }
            }
        }
        Ok(Some(Out { plan: b.project(es)?.build()?, cols, few: false }))
    }

    fn aggregate(&self, a: &Aggregate) -> DFResult<Option<Out>> {
        // the input: filters over a table with codes
        let (mut tests, mut p, mut alias) = (Vec::new(), a.input.as_ref(), None);
        let scan = loop {
            match p {
                LogicalPlan::Filter(f) => {
                    tests.extend(split_conjunction_owned(f.predicate.clone()));
                    p = &f.input;
                }
                LogicalPlan::SubqueryAlias(s) if alias.is_none() && matches!(s.input.as_ref(), LogicalPlan::TableScan(_)) => {
                    alias = Some(s.alias.clone());
                    p = &s.input;
                }
                LogicalPlan::TableScan(t) if t.projection.is_none() && t.filters.is_empty() && t.fetch.is_none() => break t,
                _ => return Ok(None),
            }
        };
        let provider = source_as_provider(&scan.source)?;
        let Some(table) = provider.downcast_ref::<CodedTable>() else { return Ok(None) };
        let coded = |c: &Column| table.dicts.get(&c.name).filter(|d| d.usable()).cloned();
        let mut changed = false;
        // `octet_length(c)` from the stored lengths, where the table keeps them (SPB: `c#len`)
        let full_schema = table.full.schema();
        let in_schema = a.input.schema().clone();
        let lens = |e: &Expr| -> DFResult<Option<Expr>> {
            use datafusion::logical_expr::ExprSchemable;
            let mut hit = false;
            let out = e
                .clone()
                .transform(|x| {
                    if let Expr::ScalarFunction(f) = &x
                        && f.name() == "octet_length"
                        && let [Expr::Column(c)] = &f.args[..]
                        && full_schema.index_of(&format!("{}{}", c.name, crate::spb::table::LEN_SUFFIX)).is_ok()
                    {
                        let t = x.get_type(&in_schema)?;
                        let col = Expr::Column(Column::new(c.relation.clone(), format!("{}{}", c.name, crate::spb::table::LEN_SUFFIX)));
                        hit = true;
                        return Ok(Transformed::yes(if t == DataType::Int32 { col } else { datafusion::logical_expr::cast(col, t) }));
                    }
                    Ok(Transformed::no(x))
                })?
                .data;
            Ok(hit.then_some(out))
        };

        // only tests of texts: where another column's test keeps few rows, testing every text of
        // the dictionary could cost more than testing those rows
        let text_only = tests.iter().all(|t| t.column_refs().iter().all(|c| coded(c).is_some()));
        for t in &mut tests {
            if let Some((c, op)) = empty_test(t) {
                if coded(c).is_some() {
                    *t = code_test(code_of(c), op);
                    changed = true;
                }
                continue;
            }
            let refs = t.column_refs();
            let (Some(&c), 1) = (refs.iter().next(), refs.len()) else { continue };
            let Some(d) = coded(c) else { continue };
            // `=`, IN and ranges skip blocks by their min and max; keep those
            let search = t.exists(|e| Ok(matches!(e, Expr::Like(_) | Expr::SimilarTo(_) | Expr::ScalarFunction(_)) || matches!(e, Expr::BinaryExpr(b) if matches!(b.op, Operator::RegexMatch | Operator::RegexIMatch | Operator::RegexNotMatch | Operator::RegexNotIMatch))))?;
            let subquery = t.exists(|e| Ok(matches!(e, Expr::ScalarSubquery(_) | Expr::InSubquery(_) | Expr::Exists(_) | Expr::Placeholder(_))))?;
            if !search || subquery || !text_only || t.is_volatile() || !worth(t, &d, table.rows)? {
                continue;
            }
            let c = c.clone();
            let (bits, null) = d.matches(self.ctx, &over_c(t)?)?;
            *t = match_udf(bits, null).call(vec![code_of(&c)]);
            changed = true;
        }

        for t in &mut tests {
            if let Some(x) = lens(t)? {
                *t = x;
                changed = true;
            }
        }

        // a function of one text column alone: its values by code
        let of_text = |e: &Expr| -> DFResult<Option<(Column, ArrayRef, Option<Dict>)>> {
            let refs = e.column_refs();
            let (Some(&c), 1) = (refs.iter().next(), refs.len()) else { return Ok(None) };
            let Some(d) = coded(c) else { return Ok(None) };
            let plain = !e.exists(|e| Ok(matches!(e, Expr::ScalarSubquery(_) | Expr::InSubquery(_) | Expr::Exists(_) | Expr::Placeholder(_) | Expr::AggregateFunction(_) | Expr::WindowFunction(_))))?;
            if !matches!(e, Expr::ScalarFunction(_)) || !plain || !text_only || e.is_volatile() || !worth(e, &d, table.rows)? {
                return Ok(None);
            }
            Ok(d.map(self.ctx, &over_c(e)?)?.map(|(v, t)| (c.clone(), v, t)))
        };
        let (mut keys, mut cols) = (Vec::new(), Vec::new());
        for (i, g) in a.group_expr.iter().enumerate() {
            // `GROUP BY k` of `length(s) AS k` keeps the alias; names come from the schema below
            let mut g = g;
            while let Expr::Alias(x) = g {
                g = &x.expr;
            }
            if self.keys
                && let Some((c, v, t)) = of_text(g)?
            {
                cols.push(t.map(|t| (Arc::new(t), a.schema.field(i).data_type().clone())));
                keys.push(lookup_udf(v).call(vec![code_of(&c)]));
                changed = true;
                continue;
            }
            // `CASE WHEN t THEN s ELSE '' END` (or no ELSE): the code of s, or code 0 (the empty
            // text) or NULL; t tests other columns, s is a coded text
            if self.keys
                && let Expr::Case(cs) = g
                && cs.expr.is_none()
                && let [(when, then)] = &cs.when_then_expr[..]
                && let Expr::Column(c) = then.as_ref()
                && let Some(d) = coded(c)
                && cs.else_expr.as_deref().is_none_or(is_empty_text)
                && !when.column_refs().iter().any(|w| coded(w).is_some())
                && !when.is_volatile()
            {
                let other = match &cs.else_expr {
                    Some(_) => lit(0u32),
                    None => lit(ScalarValue::UInt32(None)),
                };
                cols.push(Some((d, a.input.schema().qualified_field_from_column(c)?.1.data_type().clone())));
                keys.push(Expr::Case(datafusion::logical_expr::expr::Case { expr: None, when_then_expr: vec![(when.clone(), Box::new(code_of(c)))], else_expr: Some(Box::new(other)) }));
                changed = true;
                continue;
            }
            match g {
                Expr::GroupingSet(_) => return Ok(None),
                Expr::Column(c) if self.keys && coded(c).is_some() => {
                    cols.push(Some((coded(c).unwrap(), a.input.schema().qualified_field_from_column(c)?.1.data_type().clone())));
                    keys.push(code_of(c));
                    changed = true;
                }
                g => {
                    cols.push(None);
                    match lens(g)? {
                        Some(x) => {
                            keys.push(x);
                            changed = true;
                        }
                        None => keys.push(g.clone()),
                    }
                }
            }
        }
        let mut aggs = Vec::new();
        // MIN/MAX of a coded text with a sort order: of its ranks, turned back into codes after
        let mut by_rank: Vec<Option<ArrayRef>> = Vec::new();
        for (j, e) in a.aggr_expr.iter().enumerate() {
            let mut e = e.clone();
            while let Expr::Alias(al) = e {
                e = *al.expr;
            }
            if let Expr::AggregateFunction(AggregateFunction { func, params }) = &mut e
                && matches!(func.name(), "min" | "max")
                && params.filter.is_none()
                && let [Expr::Column(c)] = &params.args[..]
                && let Some(d) = coded(c)
                && d.order_cheap()
                && let Some((rank, back)) = d.order()
            {
                params.args = vec![lookup_udf(rank).call(vec![code_of(c)])];
                changed = true;
                by_rank.push(Some(back));
                cols.push(Some((d, a.schema.field(a.group_expr.len() + j).data_type().clone())));
                aggs.push(e);
                continue;
            }
            by_rank.push(None);
            if let Expr::AggregateFunction(AggregateFunction { func, params }) = &mut e
                && func.name() == "count"
                && params.order_by.is_empty()
                && let [Expr::Column(c)] = &params.args[..]
                && coded(c).is_some()
            {
                params.args = vec![code_of(c)];
                changed = true;
            }
            if let Expr::AggregateFunction(AggregateFunction { params, .. }) = &mut e {
                for arg in params.args.iter_mut() {
                    if let Some(x) = lens(arg)? {
                        *arg = x;
                        changed = true;
                    }
                }
            }
            if let Expr::AggregateFunction(AggregateFunction { params, .. }) = &mut e
                && let [arg] = &params.args[..]
                && let Some((c, v, None)) = of_text(arg)?
            {
                params.args = vec![lookup_udf(v).call(vec![code_of(&c)])];
                changed = true;
            }
            aggs.push(e);
            cols.push(None);
        }
        if !changed {
            return Ok(None);
        }
        let mut b = LogicalPlanBuilder::scan(scan.table_name.clone(), provider_as_source(table.full.clone()), None)?;
        if let Some(n) = alias {
            b = b.alias(n)?;
        }
        if let Some(f) = conjunction(tests) {
            b = b.filter(f)?;
        }
        let plan = b.aggregate(keys, aggs)?.build()?;
        if plan.schema().fields().len() != a.schema.fields().len() {
            return Ok(None);
        }
        // the aggregate's own column names, codes under the names of their texts
        let ng = a.group_expr.len();
        let names: Vec<Expr> = plan
            .schema()
            .columns()
            .into_iter()
            .zip(a.schema.iter())
            .enumerate()
            .map(|(i, (c, (q, f)))| {
                let x = match i.checked_sub(ng).and_then(|j| by_rank[j].clone()) {
                    Some(back) => lookup_udf(back).call(vec![Expr::Column(c)]),
                    None => Expr::Column(c),
                };
                x.alias_qualified(q.cloned(), f.name())
            })
            .collect();
        Ok(Some(Out { plan: LogicalPlanBuilder::from(plan).project(names)?.build()?, cols, few: a.group_expr.is_empty() }))
    }
}

/// `plan` working on codes instead of texts, same columns and rows. None: nothing to change.
pub fn rewrite(ctx: &SessionContext, plan: &LogicalPlan) -> DFResult<Option<LogicalPlan>> {
    let has = plan.exists(|n| Ok(matches!(n, LogicalPlan::TableScan(t) if source_as_provider(&t.source).is_ok_and(|p| p.downcast_ref::<CodedTable>().is_some()))))?;
    if !enabled() || !has {
        return Ok(None);
    }
    let trace = std::env::var_os("SPEEDYDB_CODES_DEBUG").is_some();
    let scans = sorts_by_text(plan);
    for keys in [true, false] {
        let r = Rewrite { ctx, keys, scans };
        let Some(o) = r.plan(plan)? else {
            if trace {
                eprintln!("codes: keys={keys}: nothing to rewrite");
            }
            continue;
        };
        if o.cols.iter().flatten().any(|(d, _)| !o.few && !d.small()) {
            if trace {
                eprintln!("codes: keys={keys}: too many rows to turn back into texts");
            }
            continue;
        }
        let out = if o.cols.iter().any(|c| c.is_some()) {
            let es: Vec<Expr> = o.plan.schema().iter().zip(&o.cols).map(|((q, f), c)| {
                let x = Expr::Column(Column::from((q, f)));
                match c {
                    Some((d, t)) => text_udf(d, t).call(vec![x]).alias_qualified(q.cloned(), f.name()),
                    None => x,
                }
            }).collect();
            LogicalPlanBuilder::from(o.plan).project(es)?.build()?
        } else {
            o.plan
        };
        ANSWERED.fetch_add(1, Ordering::Relaxed);
        return Ok(Some(out));
    }
    Ok(None)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::catalog::Role;
    use crate::sql::{SqlEngine, files, text_rows};

    fn rows(e: &SqlEngine, q: &str) -> Vec<Vec<Option<String>>> {
        let mut r = text_rows(&e.execute(q, Role::Reader).unwrap_or_else(|x| panic!("{q}: {x:?}"))).unwrap();
        if !q.contains("ORDER BY") {
            r.sort();
        }
        r
    }

    #[test]
    fn text_dicts_old_and_new_layouts_hold_the_same_texts() {
        let dir = std::env::temp_dir().join(format!("speedydb-dicts-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&dir);
        std::fs::create_dir_all(&dir).unwrap();
        // enough text (about 20 MB) that the dictionary is trained part way through
        let text = |i: u64| format!("http://site{}.example/path/{}/page-{}?id={}&q=é{}", i % 977, i * 7919 % 10_007, i % 31, i, i % 13);
        let n = 360_000u64;
        let (old, new) = (dir.join("old.dict"), dir.join("new.dict"));
        for (p, z) in [(&old, false), (&new, true)] {
            let b = Arc::new(Builder::with_layout("u", p.clone(), z).unwrap());
            for i in 1..n {
                assert_eq!(b.append(text(i).as_bytes()).unwrap() as u64, i);
            }
            assert_eq!(b.finish_file().unwrap().0 as u64, n);
        }
        let check = |p: &Path, block: usize, zd: bool| {
            let d = Dict::open(p).unwrap();
            assert_eq!((d.n as u64, d.block, d.loaded().unwrap().zdict.is_some()), (n, block, zd));
            let codes = UInt32Array::from((0..n as u32).step_by(97).chain([n as u32 - 1]).collect::<Vec<_>>());
            let got = d.texts(&codes).unwrap();
            let got = got.as_string_view();
            for (i, c) in codes.values().iter().enumerate() {
                assert_eq!(got.value(i), if *c == 0 { String::new() } else { text(*c as u64) }, "code {c}");
            }
            std::fs::metadata(p).unwrap().len()
        };
        let (a, b) = (check(&old, BLOCK_V2, false), check(&new, BLOCK, true));
        assert!(b < a * 11 / 10, "new layout {b} bytes, old {a}");
        // the old layout rewritten in the new one: the same texts; then nothing left to rewrite
        assert!(rewrite_dict(&old).unwrap());
        check(&old, BLOCK, true);
        assert!(!rewrite_dict(&old).unwrap());
        // a damaged dictionary or trailer is refused
        let mut bytes = std::fs::read(&new).unwrap();
        let d = Dict::open(&new).unwrap();
        let zat = d.loaded().unwrap().blocks.iter().map(|b| b.0 + b.1 as u64).max().unwrap() as usize;
        bytes[zat + 100] ^= 1;
        std::fs::write(dir.join("bad.dict"), &bytes).unwrap();
        assert!(Dict::open(&dir.join("bad.dict")).is_ok_and(|d| d.loaded().is_err() && !d.usable()));
        let at = bytes.len() - 45;
        bytes[zat + 100] ^= 1;
        bytes[at] ^= 1;
        std::fs::write(dir.join("bad.dict"), &bytes).unwrap();
        assert!(Dict::open(&dir.join("bad.dict")).is_err() || Dict::open(&dir.join("bad.dict")).is_ok_and(|d| !d.usable()));
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn high_cardinality_dictionary_is_dropped() {
        let dir = std::env::temp_dir().join(format!("speedydb-hcard-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&dir);
        std::fs::create_dir_all(&dir).unwrap();
        let make = |name: &str, distinct: usize, total: usize| {
            let p = dir.join(format!("{name}.dict"));
            let b = Arc::new(Builder::new(name, p.clone()).unwrap());
            for i in 0..distinct {
                b.append(format!("v{i}").as_bytes()).unwrap();
            }
            b.rows.store(total, Ordering::SeqCst);
            let res = b.finish().unwrap();
            (res, p.exists())
        };
        // 35% distinct (like bls_data.series_id at 38%): dropped and file removed
        let (hi, hi_exists) = make("hi", 3_500, 10_000);
        assert!(hi.is_none() && !hi_exists, "35% distinct must be dropped");
        // 20% distinct (like ClickBench URL/Referer at 18-20%): kept
        let (lo, lo_exists) = make("lo", 2_000, 10_000);
        assert!(lo.is_some() && lo_exists, "20% distinct must be kept");
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn codes_give_the_same_answers() {
        let _alone = crate::sql::intgroup::TESTING.lock().unwrap_or_else(|e| e.into_inner());
        let dir = std::env::temp_dir().join(format!("speedydb-codes-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&dir);
        std::fs::create_dir_all(&dir).unwrap();
        // s: 20,000 texts with empty, NULL and non-ASCII ones; u: different in every row
        let mut csv = String::from("id,g,s,t,u\n");
        for i in 0..200_000u64 {
            let r = i.wrapping_mul(0x9E37_79B9_7F4A_7C15) >> 40;
            let s = match r % 10 { 0 => "\"\"".into(), 1 => String::new(), _ => format!("text é {}", r % 20_011) };
            csv += &format!("{i},{},{s},{},only {i}\n", r % 7, ["red", "green", "blue", "\"\""][(r % 4) as usize]);
        }
        std::fs::write(dir.join("in.csv"), csv).unwrap();
        let e = SqlEngine::new(Some(1024)).unwrap();
        let sel = Some("SELECT id, g, CASE WHEN id % 11 = 0 THEN '' WHEN id % 13 = 0 THEN NULL ELSE s END AS s, t, u FROM src");
        e.rt.block_on(files::import_with(&dir.join("in.csv"), &dir.join("a"), sel, 16, true)).unwrap();
        e.rt.block_on(files::import_with(&dir.join("in.csv"), &dir.join("b"), sel, 16, false)).unwrap();
        // from a table with codes to another
        e.rt.block_on(files::import(&dir.join("a"), &dir.join("c"), None, 16)).unwrap();
        for t in ["a", "b", "c"] {
            e.register_files(t, &dir.join(t)).unwrap();
        }
        let d = open(&dir.join("a")).unwrap().0;
        assert!(d.contains_key("s") && d.contains_key("t") && !d.contains_key("u"), "{d:?}");
        assert!(!dir.join("b").join(MANIFEST).exists());
        e.intgroup.min_rows.store(0, Ordering::Relaxed);
        ALWAYS.store(true, Ordering::Relaxed);
        for (q, coded) in [
            ("SELECT * FROM @ ORDER BY id LIMIT 5", false),
            ("SELECT s, COUNT(*) AS c FROM @ GROUP BY s ORDER BY c DESC, s LIMIT 20", true),
            ("SELECT s, COUNT(*) AS c FROM @ GROUP BY s", true),
            ("SELECT s, COUNT(*) AS c FROM @ WHERE s <> '' GROUP BY s ORDER BY c DESC, s LIMIT 20", true),
            ("SELECT t, g, s, COUNT(*), SUM(id) FROM @ WHERE s <> '' GROUP BY t, g, s ORDER BY 5 DESC LIMIT 9", true),
            ("SELECT g, t, COUNT(DISTINCT s) AS n FROM @ GROUP BY g, t ORDER BY g, t", true),
            ("SELECT t, COUNT(DISTINCT s) AS n FROM @ GROUP BY t ORDER BY n DESC, t", true),
            ("SELECT COUNT(DISTINCT s) FROM @", true),
            ("SELECT COUNT(DISTINCT t), COUNT(DISTINCT s), COUNT(s), COUNT(*) FROM @", true),
            ("SELECT COUNT(*) FROM @ WHERE s = ''", true),
            ("SELECT COUNT(*) FROM @ WHERE s LIKE '%7%'", true),
            ("SELECT COUNT(*) FROM @ WHERE s NOT LIKE '%7%'", true),
            ("SELECT COUNT(*) FROM @ WHERE NOT (s LIKE '%7%' OR s LIKE '% 1%')", true),
            ("SELECT COUNT(*) FROM @ WHERE s LIKE '%7%' AND t <> ''", true),
            ("SELECT COUNT(*) FROM @ WHERE s LIKE '%7%' AND g = 3", false),
            ("SELECT COUNT(*) FROM @ WHERE coalesce(s, 'none') = 'none'", true),
            ("SELECT COUNT(*) FROM @ WHERE length(s) > 9", true),
            ("SELECT COUNT(*) FROM @ WHERE regexp_like(s, '1.*2')", true),
            ("SELECT COUNT(*) FROM @ WHERE s = 'text é 7'", false),
            ("SELECT s AS name, c FROM (SELECT s, COUNT(*) AS c FROM @ GROUP BY s) AS x WHERE c > 5 AND name_ok(s) ORDER BY c DESC, s LIMIT 9", true),
            ("SELECT upper(s) AS x, COUNT(*) AS c FROM @ GROUP BY s HAVING COUNT(*) > 5 AND s <> '' ORDER BY c DESC, x LIMIT 9", true),
            ("SELECT x.t, COUNT(*) AS c, MIN(x.s) FROM @ AS x GROUP BY x.t ORDER BY x.t DESC", true),
            ("SELECT s, t, id % 3 AS m, COUNT(*) AS c FROM @ GROUP BY s, t, m ORDER BY c DESC, s, t, m LIMIT 12", true),
            ("SELECT s, COUNT(*) AS c, AVG(id), MAX(g) FROM @ WHERE g > 100 GROUP BY s", true),
            ("SELECT a1.t, COUNT(*) FROM @ AS a1 JOIN @ AS a2 ON a1.id = a2.id GROUP BY a1.t ORDER BY a1.t", false),
            ("SELECT DISTINCT t FROM @", false),
            ("SELECT SUM(id), AVG(g), COUNT(*), SUM(g + 3), MIN(id), COUNT(g) FROM @", false),
            ("SELECT AVG(octet_length(s)), SUM(length(s)), MIN(length(s)), COUNT(length(s)) FROM @", true),
            ("SELECT g, AVG(length(s)) AS l FROM @ WHERE s <> '' GROUP BY g HAVING COUNT(*) > 10 ORDER BY g", true),
            ("SELECT regexp_replace(s, '^.* ([0-9]).*$', '\\1') AS k, COUNT(*) AS c, AVG(length(s)), MIN(s) FROM @ GROUP BY k ORDER BY c DESC, k LIMIT 15", true),
            ("SELECT regexp_replace(s, '^.* ([0-9]).*$', '\\1') AS k, AVG(octet_length(s)) AS l, COUNT(*) AS c, MIN(s) FROM @ WHERE s <> '' GROUP BY k HAVING COUNT(*) > 100 ORDER BY l DESC, k LIMIT 15", true),
            ("SELECT length(s) AS k, COUNT(*) AS c FROM @ GROUP BY k ORDER BY k NULLS FIRST", true),
            ("SELECT coalesce(t, 'none') AS k, COUNT(*) AS c FROM @ GROUP BY k ORDER BY k", false),
            ("SELECT upper(s) AS k, COUNT(*) AS c FROM @ GROUP BY k ORDER BY c DESC, k LIMIT 5", false),
            ("SELECT nullif(t, 'red') AS k, COUNT(*) AS c FROM @ GROUP BY k ORDER BY k", true),
            ("SELECT length(u) AS l, COUNT(*) FROM @ GROUP BY l ORDER BY l", false),
            // a CASE choosing a coded text or '' (or NULL): codes, with code 0 or NULL
            ("SELECT g % 3 AS m, CASE WHEN g % 2 = 0 THEN s ELSE '' END AS k, COUNT(*) AS c FROM @ GROUP BY m, k ORDER BY c DESC, m, k LIMIT 20", true),
            ("SELECT CASE WHEN id > 50 AND g < 900 THEN t END AS k, COUNT(*) AS c FROM @ GROUP BY k ORDER BY k NULLS FIRST", true),
            ("SELECT CASE WHEN g > 10 THEN s ELSE 'x' END AS k, COUNT(*) AS c FROM @ GROUP BY k ORDER BY c DESC, k LIMIT 5", false),
            // sorts, MIN and MAX of texts by their ranks (bytes order, non-ASCII included)
            ("SELECT s FROM @ WHERE s <> '' ORDER BY s LIMIT 10", true),
            ("SELECT s, id FROM @ ORDER BY s DESC NULLS LAST, id LIMIT 12", true),
            ("SELECT s, id FROM @ ORDER BY s NULLS FIRST, id LIMIT 12", true),
            ("SELECT id, s, t FROM @ WHERE g = 3 AND t <> '' ORDER BY t, s, id LIMIT 7", true),
            ("SELECT s FROM @ WHERE s LIKE '%7%' ORDER BY s LIMIT 5", false),
            ("SELECT MIN(s), MAX(s), MIN(t), MAX(t) FROM @", true),
            ("SELECT t, MIN(s) AS lo, MAX(s) AS hi, COUNT(*) FROM @ GROUP BY t ORDER BY t", true),
        ] {
            let q = q.replace("name_ok(s)", "s LIKE '%1%'");
            let want = rows(&e, &q.replace('@', "b"));
            for t in ["a", "c"] {
                let before = ANSWERED.load(Ordering::Relaxed);
                assert_eq!(rows(&e, &q.replace('@', t)), want, "{q} on {t}");
                assert_eq!(ANSWERED.load(Ordering::Relaxed) > before, coded, "with codes: {q}");
            }
        }
        // the same with a dictionary too big to keep: only the final rows become texts
        let texts = d["s"].texts(&UInt32Array::from(vec![Some(0), None, Some(1), Some(d["s"].n as u32 - 1)])).unwrap();
        assert_eq!((texts.len(), texts.null_count()), (4, 1));
        assert!(d["s"].texts(&UInt32Array::from(vec![d["s"].n as u32])).is_err());
        // damaged dictionary: that column is read as text
        let f = std::fs::read_dir(dir.join("c")).unwrap().flatten().map(|f| f.path()).find(|p| p.to_string_lossy().ends_with(".dict")).unwrap();
        let mut bytes = std::fs::read(&f).unwrap();
        let at = bytes.len() - 45;
        bytes[at] ^= 1;
        std::fs::write(&f, bytes).unwrap();
        assert!(open(&dir.join("c")).is_none_or(|m| m.0.len() < d.len() || m.0.values().any(|x| !x.usable())));
        let e3 = SqlEngine::new(Some(1024)).unwrap();
        e3.register_files("c", &dir.join("c")).unwrap();
        let q = "SELECT s, COUNT(*) AS c FROM @ GROUP BY s ORDER BY c DESC, s LIMIT 20";
        assert_eq!(rows(&e3, &q.replace('@', "c")), rows(&e, &q.replace('@', "b")), "a damaged dictionary is read as text");
        // parts added since: no codes at all, right answers
        for part in std::fs::read_dir(dir.join("b")).unwrap().flatten().map(|f| f.path()).filter(|p| p.extension().is_some_and(|x| x == "vortex" || x == crate::spb::file::EXT)) {
            std::fs::copy(&part, dir.join("a").join(format!("zz_{}", part.file_name().unwrap().to_string_lossy()))).unwrap();
        }
        assert!(open(&dir.join("a")).is_none());
        let e2 = SqlEngine::new(Some(1024)).unwrap(); // (an engine remembers a directory's files)
        e2.register_files("a2", &dir.join("a")).unwrap();
        let twice = rows(&e2, "SELECT COUNT(*), COUNT(DISTINCT s) FROM a2");
        assert_eq!(twice, rows(&e, "SELECT 2 * COUNT(*), COUNT(DISTINCT s) FROM b"));
        drop((e, e2, d));
        let _ = std::fs::remove_dir_all(&dir);
    }
}

// General-schema tables: any columns, stored as Vortex files and queried through DataFusion.
//
// * `import`: Parquet / CSV / Vortex in, a directory of `.vortex` part files out. The writer
//   rolls to a new part once a part reaches `part_mb`, so memory is bounded by roughly
//   (parallel parts x part size) instead of the whole table (the V1 spike's single-file COPY
//   peaked at 12.26 GB on hits).
// * `register`: a table name for a `.vortex` file, a directory of them, or a Parquet file /
//   directory. Only the operator registers files (CLI flags); SQL still cannot name a path.

use datafusion::datasource::file_format::{FileFormatFactory, format_as_file_type};
use datafusion::datasource::listing::{ListingOptions, ListingTable, ListingTableConfig, ListingTableUrl};
use datafusion::execution::SessionStateBuilder;
use datafusion::execution::context::SessionState;
use datafusion::execution::runtime_env::RuntimeEnv;
use datafusion::logical_expr::LogicalPlanBuilder;
use datafusion::prelude::{CsvReadOptions, ParquetReadOptions, SessionConfig, SessionContext};
use std::collections::HashMap;
use std::path::Path;
use std::sync::Arc;
use vortex_datafusion::VortexFormatFactory;

/// A session state that can read (and, for the importer, write) Vortex files.
pub fn session_state(config: SessionConfig, runtime: Arc<RuntimeEnv>) -> SessionState {
    // Parquet files from other tools often store text as BINARY (ClickBench's hits does).
    let config = config.set_bool("datafusion.execution.parquet.binary_as_string", true);
    let mut builder = SessionStateBuilder::new()
        .with_config(config)
        .with_runtime_env(runtime)
        .with_default_features()
        .with_analyzer_rules(std::iter::once(Arc::new(super::decimals::ExactDecimals) as _).chain(datafusion::optimizer::Analyzer::new().rules).chain(std::iter::once(Arc::new(super::checked::CheckedSums) as _)).collect())
        .with_physical_optimizer_rule(Arc::new(super::scanpick::PickVortexScan))
        .with_physical_optimizer_rule(Arc::new(super::spread::SpreadFilteredScans))
        .with_physical_optimizer_rule(Arc::new(crate::spb::agg::SpbAggregate))
        .with_physical_optimizer_rule(Arc::new(crate::spb::table::SpbTopKOrder))
        .with_physical_optimizer_rule(Arc::new(super::transfer::JoinFilters::default()));
    if let Some(formats) = builder.file_formats() {
        formats.push(Arc::new(VortexFormatFactory::new()));
    }
    builder.build()
}

/// The Vortex format for reading tables, with scan options from the environment (for measuring
/// them): SPEEDYDB_VORTEX_PROJECTION=1 (projection pushdown), SPEEDYDB_VORTEX_CONCURRENCY=n (row
/// splits in flight per file). V1 or V2 scan is picked per scan by `scanpick`.
pub fn vortex_reader() -> VortexFormatFactory {
    let on = |k: &str| std::env::var(k).is_ok_and(|v| v == "1");
    let mut opts = vortex_datafusion::VortexTableOptions::default();
    opts.projection_pushdown = on("SPEEDYDB_VORTEX_PROJECTION");
    opts.scan_concurrency = std::env::var("SPEEDYDB_VORTEX_CONCURRENCY").ok().and_then(|v| v.parse().ok());
    VortexFormatFactory::new().with_options(opts)
}

/// Absolute path as a DataFusion table URL; directories get a trailing separator so they are
/// read (or written) as a collection of files.
fn table_url(path: &Path, dir: bool) -> Result<String, String> {
    let abs = std::path::absolute(path).map_err(|e| format!("{}: {e}", path.display()))?;
    let mut s = abs.to_string_lossy().replace('\\', "/");
    if dir && !s.ends_with('/') {
        s.push('/');
    }
    Ok(s)
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum FileKind {
    Vortex,
    /// SpeedyDB's own part files (src/spb)
    Spb,
    Parquet,
    Csv,
}

/// The kind of a file, or of the files in a directory (by extension).
pub fn detect_kind(path: &Path) -> Result<FileKind, String> {
    let ext_of = |p: &Path| p.extension().and_then(|e| e.to_str()).map(str::to_ascii_lowercase);
    let ext = if path.is_dir() {
        std::fs::read_dir(path)
            .map_err(|e| format!("{}: {e}", path.display()))?
            .filter_map(|e| e.ok())
            .find_map(|e| ext_of(&e.path()).filter(|x| matches!(x.as_str(), "vortex" | "spb" | "parquet" | "csv")))
    } else {
        ext_of(path)
    };
    match ext.as_deref() {
        Some("vortex") => Ok(FileKind::Vortex),
        Some("spb") => Ok(FileKind::Spb),
        Some("parquet") => Ok(FileKind::Parquet),
        Some("csv") => Ok(FileKind::Csv),
        _ => Err(format!("{}: expected .vortex, .spb, .parquet or .csv (or a directory of them)", path.display())),
    }
}

/// Register `path` as table `name` in `ctx`.
pub async fn register(ctx: &SessionContext, name: &str, path: &Path) -> Result<FileKind, String> {
    if !path.exists() {
        return Err(format!("{}: not found", path.display()));
    }
    let kind = detect_kind(path)?;
    let url = table_url(path, path.is_dir())?;
    match kind {
        FileKind::Parquet => ctx
            .register_parquet(name, &url, ParquetReadOptions::default())
            .await
            .map_err(|e| e.to_string())?,
        FileKind::Csv => ctx
            .register_csv(name, &url, CsvReadOptions::new().has_header(true))
            .await
            .map_err(|e| e.to_string())?,
        FileKind::Vortex => {
            let state = ctx.state();
            let format = vortex_reader()
                .create(&state, &HashMap::new())
                .map_err(|e| e.to_string())?;
            let table_url = ListingTableUrl::parse(&url).map_err(|e| e.to_string())?;
            let options = ListingOptions::new(format).with_file_extension(".vortex");
            let schema = options.infer_schema(&state, &table_url).await.map_err(|e| e.to_string())?;
            // The order `import` wrote the parts in. Not declared to DataFusion: it keeps a file
            // order only where files don't overlap on every sort column, which they do on hits
            // (five keys), so declaring it changed no plan. The spread rule reads it instead.
            if path.is_dir() {
                if let Some(key) = read_sort_key(path, &schema)? {
                    super::spread::note_sort_key(path, &key[0]);
                }
            }
            // text columns stored as numbers too (codes.rs): hidden from queries, used by them
            let plain = super::codes::visible(&schema);
            let dicts = if path.is_dir() && plain != schema { super::codes::open(path) } else { None };
            // the statistics cache, as DataFusion's own register_parquet attaches: without it
            // every query read every file's statistics again (2-3 ms of planning on hits)
            let table = |schema| -> Result<Arc<dyn datafusion::catalog::TableProvider>, String> {
                let config = ListingTableConfig::new(table_url.clone()).with_listing_options(options.clone()).with_schema(schema);
                Ok(Arc::new(ListingTable::try_new(config).map_err(|e| e.to_string())?.with_cache(state.runtime_env().cache_manager.get_file_statistic_cache())))
            };
            let mut t = table(plain)?;
            if let Some((dicts, rows)) = dicts {
                t = Arc::new(super::codes::CodedTable { plain: t, full: table(schema)?, dicts, rows });
            }
            ctx.register_table(name, t).map_err(|e| e.to_string())?;
        }
        FileKind::Spb => {
            let paths = if path.is_dir() { crate::spb::table::part_paths(path)? } else { vec![path.to_path_buf()] };
            // with each text's lengths as a hidden column too (codes.rs reads them for octet_length)
            let full = crate::spb::table::SpbTable::open_in(path.is_dir().then_some(path), &paths)?.with_lengths();
            let schema = datafusion::catalog::TableProvider::schema(&full);
            if path.is_dir() {
                if let Some(key) = read_sort_key(path, &schema)? {
                    super::spread::note_sort_key(path, &key[0]);
                }
            }
            let plain = super::codes::visible(&schema);
            let dicts = if path.is_dir() && plain != schema { super::codes::open(path) } else { None };
            let t: Arc<dyn datafusion::catalog::TableProvider> = match dicts {
                Some((dicts, rows)) => Arc::new(super::codes::CodedTable { plain: Arc::new(full.with_schema(plain)?), full: Arc::new(full), dicts, rows }),
                None if plain != schema => {
                    let rows = full.rows() as usize;
                    Arc::new(super::codes::CodedTable { plain: Arc::new(full.with_schema(plain)?), full: Arc::new(full), dicts: Default::default(), rows })
                }
                None => Arc::new(full),
            };
            ctx.register_table(name, t).map_err(|e| e.to_string())?;
        }
    }
    Ok(kind)
}

/// Writes `df` (in its order, one stream) as Vortex parts through Vortex's own writer, with
/// data blocks of `block_kb` KB uncompressed (0: one block per 8192-row zone) instead of the
/// default 1 MB (SPEEDYDB_IMPORT_BLOCK_KB; off by default). A zone map prunes 8192-row zones,
/// but a block holding any kept zone is decoded whole. Measured on sorted hits with 8192-row
/// blocks (24 Dec): same size on disk, but slower: Q20 59 vs 39 ms, geomean of the 43 queries
/// 405 vs 362 ms (more blocks, more per-block overhead). Kept for block-size experiments.
/// Parts roll at `part_bytes / 100` rows (about `part_bytes` on disk for 100-byte rows).
pub(crate) async fn write_parts(df: datafusion::dataframe::DataFrame, out_dir: &Path, part_bytes: usize, block_kb: u64) -> Result<u64, String> {
    use futures::StreamExt;
    use vortex::arrow::ArrowSessionExt;
    use vortex::file::{WriteOptionsSessionExt, WriteStrategyBuilder};
    use vortex::VortexSessionDefault;
    let session = vortex::session::VortexSession::default();
    let schema: datafusion::arrow::datatypes::SchemaRef = Arc::new(df.schema().as_arrow().clone());
    let dtype = session.arrow().from_arrow_schema(&schema).map_err(|e| e.to_string())?;
    let mut stream = df.execute_stream().await.map_err(|e| e.to_string())?;
    // ~2.5M rows per 256 MB part on ClickBench's hits (about 100 compressed bytes a row)
    let part_rows = (part_bytes / 100).max(8192);
    let (mut rows, mut n) = (0u64, 0usize);
    loop {
        let (mut batches, mut bytes) = (Vec::new(), 0usize);
        while bytes < part_rows {
            let Some(b) = stream.next().await else { break };
            let b = b.map_err(|e| e.to_string())?;
            // by rows: Arrow sizes count the shared buffers a sliced batch (or a string view)
            // points into, and rolled a part every 1-3 MB
            bytes += b.num_rows();
            rows += b.num_rows() as u64;
            batches.push(b);
        }
        if batches.is_empty() {
            break;
        }
        let (s2, sch) = (session.clone(), schema.clone());
        let arrays = futures::stream::iter(batches.into_iter().map(move |b| s2.arrow().from_arrow_record_batch(b, &sch)));
        let strategy = WriteStrategyBuilder::from_session(&session)
            .with_data_block_target_bytes((block_kb > 0).then_some(block_kb << 10))
            .build();
        let mut buf: Vec<u8> = Vec::new();
        session
            .write_options()
            .with_strategy(strategy)
            .write(&mut buf, vortex::array::stream::ArrayStreamAdapter::new(dtype.clone(), arrays))
            .await
            .map_err(|e| e.to_string())?;
        std::fs::write(out_dir.join(format!("part_{n:05}.vortex")), buf).map_err(|e| e.to_string())?;
        n += 1;
    }
    Ok(rows)
}

/// The part format `import` was told to write (SPEEDYDB_IMPORT_FORMAT=spb|vortex). None, the
/// default: SPB, or Vortex for a table with a column type SPB does not store.
pub fn import_format() -> Option<FileKind> {
    match std::env::var("SPEEDYDB_IMPORT_FORMAT").as_deref() {
        Ok("spb") => Some(FileKind::Spb),
        Ok("vortex") => Some(FileKind::Vortex),
        _ => None,
    }
}

/// The type a column of type `t` is imported as, when that is another one:
/// - Decimal32 and Decimal64 as Decimal128: the same digits and scale, the same bytes on disk,
///   and the decimal type DataFusion compares right with every other type (see decimals.rs);
/// - text inside lists, structs and maps as views, as text columns already are: rows then share
///   one copy of a repeated value when read.
fn imported_as(t: &datafusion::arrow::datatypes::DataType) -> Option<datafusion::arrow::datatypes::DataType> {
    use datafusion::arrow::datatypes::{DataType::{self, *}, Field, FieldRef};
    fn inner(t: &DataType) -> DataType {
        let field = |f: &FieldRef| -> FieldRef { Arc::new(Field::clone(f).with_data_type(inner(f.data_type()))) };
        match t {
            Utf8 => Utf8View,
            Binary => BinaryView,
            Decimal32(p, s) | Decimal64(p, s) => Decimal128(*p, *s),
            List(f) => List(field(f)),
            LargeList(f) => LargeList(field(f)),
            FixedSizeList(f, n) => FixedSizeList(field(f), *n),
            Struct(fs) => Struct(fs.iter().map(field).collect()),
            Map(f, sorted) => Map(field(f), *sorted),
            other => other.clone(),
        }
    }
    let to = match t {
        Utf8 | Binary => return None,
        t => inner(t),
    };
    (to != *t && datafusion::arrow::compute::can_cast_types(t, &to)).then_some(to)
}

/// Writes `df` (in its order, one stream) as SPB parts of about `part_bytes / 100` rows
/// (whole 65,536-row blocks). Each block's columns are encoded in parallel.
pub(crate) async fn write_spb_parts(df: datafusion::dataframe::DataFrame, out_dir: &Path, part_bytes: usize) -> Result<u64, String> {
    use futures::StreamExt;
    let block = crate::spb::ints::BLOCK_ROWS as u64;
    let part_rows = ((part_bytes as u64 / 100).div_ceil(block) * block).max(block);
    let schema: datafusion::arrow::datatypes::SchemaRef = Arc::new(df.schema().as_arrow().clone());
    crate::spb::file::supports(&schema)?;
    // Three stages that overlap, as a parallel Parquet writer's do: the input is read on its
    // own task (up to 64 batches ahead), blocks are encoded here, and a finished part is written
    // and synced by a helper while the next one is encoded (one part at a time, in order).
    let mut stream = df.execute_stream().await.map_err(|e| e.to_string())?;
    let (tx, mut rx) = tokio::sync::mpsc::channel::<datafusion::error::Result<datafusion::arrow::array::RecordBatch>>(64);
    let reader = tokio::spawn(async move {
        while let Some(b) = stream.next().await {
            if tx.send(b).await.is_err() {
                break;
            }
        }
    });
    let (mut rows, mut n) = (0u64, 0usize);
    let mut w: Option<crate::spb::file::Writer> = None;
    let mut writing: Option<tokio::task::JoinHandle<Result<u64, String>>> = None;
    let result: Result<(), String> = async {
        while let Some(b) = rx.recv().await {
            let mut b = b.map_err(|e| e.to_string())?;
            while b.num_rows() > 0 {
                if w.is_none() {
                    w = Some(crate::spb::file::Writer::create(&out_dir.join(format!("part_{n:05}.{}", crate::spb::file::EXT)), schema.clone())?);
                    n += 1;
                }
                let cur = w.as_mut().unwrap();
                let take = ((part_rows - cur.rows()) as usize).min(b.num_rows());
                let piece = b.slice(0, take);
                // encoding runs on rayon: keep it off the async workers' backs
                tokio::task::block_in_place(|| cur.write(&piece))?;
                rows += take as u64;
                b = b.slice(take, b.num_rows() - take);
                if cur.rows() >= part_rows {
                    if let Some(prev) = writing.take() {
                        prev.await.map_err(|e| e.to_string())??;
                    }
                    let done = w.take().unwrap();
                    writing = Some(tokio::task::spawn_blocking(move || done.finish()));
                }
            }
        }
        Ok(())
    }
    .await;
    drop(rx);
    let _ = reader.await;
    if let Some(prev) = writing.take() {
        prev.await.map_err(|e| e.to_string())??;
    }
    result?;
    if let Some(done) = w {
        tokio::task::block_in_place(|| done.finish())?;
    }
    Ok(rows)
}

/// Sort key of a table directory's parts: one `column ASC|DESC NULLS FIRST|LAST` per line.
pub const SORT_KEY_FILE: &str = "_sort_key";

/// The ORDER BY at the top of an import's plan (through projections and limits) when every key
/// is a plain column, as text for `SORT_KEY_FILE`.
fn sort_key_of(plan: &datafusion::logical_expr::LogicalPlan) -> Option<String> {
    use datafusion::logical_expr::{Expr, LogicalPlan};
    let mut p = plan;
    loop {
        match p {
            LogicalPlan::Projection(x) => {
                // the sort columns must come out under the same names
                p = x.input.as_ref();
            }
            LogicalPlan::Limit(x) => p = x.input.as_ref(),
            LogicalPlan::Sort(s) => {
                let out = plan.schema();
                let mut lines = Vec::new();
                for e in &s.expr {
                    let Expr::Column(c) = &e.expr else { return None };
                    out.field_with_unqualified_name(&c.name).ok()?;
                    lines.push(format!("{} {} {}", c.name, if e.asc { "ASC" } else { "DESC" }, if e.nulls_first { "NULLS FIRST" } else { "NULLS LAST" }));
                }
                return (!lines.is_empty()).then(|| lines.join("\n") + "\n");
            }
            _ => return None,
        }
    }
}

/// The columns of `SORT_KEY_FILE` in `dir` (None: no file, or a column it names is gone).
fn read_sort_key(dir: &Path, schema: &datafusion::arrow::datatypes::SchemaRef) -> Result<Option<Vec<String>>, String> {
    let Ok(text) = std::fs::read_to_string(dir.join(SORT_KEY_FILE)) else { return Ok(None) };
    let mut order = Vec::new();
    for line in text.lines().filter(|l| !l.trim().is_empty()) {
        let w: Vec<&str> = line.split_whitespace().collect();
        let [name, _, _, _] = w[..] else { return Err(format!("{SORT_KEY_FILE}: bad line {line:?}")) };
        if schema.index_of(name).is_err() {
            return Ok(None);
        }
        order.push(name.to_string());
    }
    Ok((!order.is_empty()).then_some(order))
}

#[derive(Debug)]
pub struct ImportReport {
    pub rows: u64,
    pub parts: usize,
    pub bytes: u64,
    pub ms: f64,
}

/// Convert `input` into a directory of parts at `out_dir`. `select` is an optional
/// query over the input table `src` (e.g. to fix column types); default `SELECT * FROM src`.
#[cfg(test)]
pub async fn import(input: &Path, out_dir: &Path, select: Option<&str>, part_mb: usize) -> Result<ImportReport, String> {
    import_with(input, out_dir, select, part_mb, true).await
}

/// `import`, with (`codes`) or without text columns stored as numbers too (codes.rs).
#[cfg(test)]
pub async fn import_with(input: &Path, out_dir: &Path, select: Option<&str>, part_mb: usize, codes: bool) -> Result<ImportReport, String> {
    import_as(input, out_dir, select, part_mb, codes, import_format()).await
}

/// `import_with`, writing parts of `format` (Vortex or SPB; None: see `import_format`).
pub async fn import_as(input: &Path, out_dir: &Path, select: Option<&str>, part_mb: usize, codes: bool, format: Option<FileKind>) -> Result<ImportReport, String> {
    if out_dir.exists() && std::fs::read_dir(out_dir).map_err(|e| e.to_string())?.next().is_some() {
        return Err(format!("{}: output directory is not empty", out_dir.display()));
    }
    std::fs::create_dir_all(out_dir).map_err(|e| format!("{}: {e}", out_dir.display()))?;
    let config = SessionConfig::new()
        .set_usize("datafusion.execution.soft_max_bytes_per_output_file", part_mb.max(16) << 20)
        .set_usize("datafusion.execution.minimum_parallel_output_files", 1);
    // Bounded memory (SPEEDYDB_IMPORT_MEMORY_MB, default 4096): an ORDER BY in `select` (for a
    // sort key the parts' zone maps can prune on) spills to disk past it.
    let mb = std::env::var("SPEEDYDB_IMPORT_MEMORY_MB").ok().and_then(|v| v.parse::<usize>().ok()).unwrap_or(4096);
    let env = datafusion::execution::runtime_env::RuntimeEnvBuilder::new()
        .with_memory_pool(crate::gtable::budget::BudgetPool::new(mb << 20))
        .build_arc()
        .map_err(|e| e.to_string())?;
    let config = config.set_usize("datafusion.execution.sort_spill_reservation_bytes", 16 << 20);
    // Fewer sorting partitions give each a bigger share of the pool (wide string rows).
    let config = match std::env::var("SPEEDYDB_IMPORT_PARTITIONS").ok().and_then(|v| v.parse::<usize>().ok()) {
        Some(n) if n > 0 => config.with_target_partitions(n),
        // a sorted table copied as it is: one stream, so it stays sorted
        _ if select.is_none() && input.join(SORT_KEY_FILE).exists() => config.with_target_partitions(1),
        _ => config,
    };
    let ctx = SessionContext::new_with_state(session_state(config, env));
    register(&ctx, "src", input).await?;
    let t0 = std::time::Instant::now();
    let df = ctx.sql(select.unwrap_or("SELECT * FROM src")).await.map_err(|e| e.to_string())?;
    let format = format.unwrap_or_else(|| match crate::spb::file::supports(df.schema().as_arrow()) {
        Ok(()) => FileKind::Spb,
        Err(e) => {
            eprintln!("import: {e}; writing Vortex parts");
            FileKind::Vortex
        }
    });
    let sort_key = sort_key_of(df.logical_plan()).or_else(|| if select.is_none() { std::fs::read_to_string(input.join(SORT_KEY_FILE)).ok() } else { None });
    let df = if df.schema().fields().iter().any(|f| imported_as(f.data_type()).is_some()) {
        use datafusion::logical_expr::{cast, ident};
        let cols = df.schema().fields().iter().map(|f| match imported_as(f.data_type()) {
            Some(t) => cast(ident(f.name()), t).alias(f.name()),
            None => ident(f.name()),
        });
        let cols: Vec<_> = cols.collect();
        df.select(cols).map_err(|e| e.to_string())?
    } else {
        df
    };
    // the texts' dictionaries: at most 40% of memory (SPEEDYDB_IMPORT_TEXT_MB)
    let cap = std::env::var("SPEEDYDB_IMPORT_TEXT_MB").ok().and_then(|v| v.parse::<usize>().ok()).map_or(crate::gtable::budget::ram_bytes() / 5 * 2, |mb| mb << 20);
    let (df, dicts) = if codes {
        let plan = df.clone().create_physical_plan().await.map_err(|e| e.to_string())?;
        match super::codes::add_codes(plan, out_dir, cap).map_err(|e| e.to_string())? {
            Some((t, d)) => (ctx.read_table(t).map_err(|e| e.to_string())?, d),
            None => (df, Vec::new()),
        }
    } else {
        (df, Vec::new())
    };
    let block_kb = std::env::var("SPEEDYDB_IMPORT_BLOCK_KB").ok().and_then(|v| v.parse::<u64>().ok());
    let rows = if format == FileKind::Spb {
        write_spb_parts(df, out_dir, part_mb.max(16) << 20).await?
    } else if let Some(kb) = block_kb {
        write_parts(df, out_dir, part_mb.max(16) << 20, kb).await?
    } else {
        let plan = LogicalPlanBuilder::copy_to(
            df.logical_plan().clone(),
            table_url(out_dir, true)?,
            format_as_file_type(Arc::new(VortexFormatFactory::new())),
            HashMap::new(),
            vec![],
        )
        .and_then(|b| b.build())
        .map_err(|e| e.to_string())?;
        let out = ctx.execute_logical_plan(plan).await.map_err(|e| e.to_string())?;
        let batches = out.collect().await.map_err(|e| e.to_string())?;
        batches
            .first()
            .and_then(|b| b.column(0).as_any().downcast_ref::<datafusion::arrow::array::UInt64Array>().map(|a| a.value(0)))
            .unwrap_or(0)
    };
    if format == FileKind::Spb {
        // every part's footer in one file: opening the table reads it instead of each part's
        crate::spb::file::write_index(out_dir, &crate::spb::table::part_paths(out_dir)?)?;
    }
    let text_bytes = if dicts.is_empty() { 0 } else { super::codes::finish(out_dir, &dicts, rows)? };
    let ms = t0.elapsed().as_secs_f64() * 1e3;
    if let Some(k) = sort_key {
        // read back by `register`: each part is in this order (the ORDER BY of `select`)
        crate::gtable::write_atomic_pub(&out_dir.join(SORT_KEY_FILE), k.as_bytes())?;
    }
    let mut parts = 0;
    let mut bytes = text_bytes;
    for e in std::fs::read_dir(out_dir).map_err(|e| e.to_string())?.filter_map(|e| e.ok()) {
        if e.path().extension().is_some_and(|x| x == "vortex" || x == crate::spb::file::EXT) {
            parts += 1;
            bytes += e.metadata().map(|m| m.len()).unwrap_or(0);
        }
    }
    Ok(ImportReport { rows, parts, bytes, ms })
}

#[cfg(test)]
mod tests {
    use super::*;
    use datafusion::arrow::array::{Float64Array, Int64Array, StringArray};
    use datafusion::arrow::datatypes::{DataType, Field, Schema};
    use datafusion::arrow::record_batch::RecordBatch;

    fn rt() -> tokio::runtime::Runtime {
        tokio::runtime::Builder::new_multi_thread().enable_all().build().unwrap()
    }

    /// Writes a Parquet file through DataFusion (the importer's input in production).
    /// SPB is the default; a column type it does not store makes the import write Vortex.
    #[test]
    fn imports_write_spb_or_vortex_for_types_spb_lacks() {
        let rt = tokio::runtime::Builder::new_multi_thread().enable_all().build().unwrap();
        rt.block_on(async {
            let dir = std::env::temp_dir().join(format!("speedydb-import-default-{}", std::process::id()));
            let _ = std::fs::remove_dir_all(&dir);
            std::fs::create_dir_all(&dir).unwrap();
            let pq = write_parquet(&dir, 100_000).await;
            for (out, select, kind) in [
                ("plain", "SELECT * FROM src", FileKind::Spb),
                ("decimal", "SELECT id, CAST(amount AS DECIMAL(12, 2)) AS amount FROM src", FileKind::Spb),
                ("narrow", "SELECT id, arrow_cast(id % 90, 'Decimal32(7, 2)') AS a, arrow_cast(id, 'Decimal64(12, 1)') AS b FROM src ORDER BY id", FileKind::Spb),
                ("wide", "SELECT id, CAST(amount AS DECIMAL(38, 9)) * 10000000000000000000 AS amount FROM src", FileKind::Spb),
                ("list", "SELECT id, make_array(id, id + 1) AS l FROM src", FileKind::Spb),
                ("struct", "SELECT id, named_struct('a', id, 'b', make_array(name)) AS s FROM src", FileKind::Spb),
                ("dictionary", "SELECT id, arrow_cast(name, 'Dictionary(Int32, Utf8)') AS l FROM src", FileKind::Vortex),
            ] {
                let out = dir.join(out);
                import_as(&pq, &out, Some(select), 16, true, None).await.unwrap();
                let ctx = SessionContext::new_with_state(session_state(SessionConfig::new(), Arc::new(RuntimeEnv::default())));
                assert_eq!(register(&ctx, "t", &out).await.unwrap(), kind, "{select}");
                register(&ctx, "src", &pq).await.unwrap();
                let left = ctx.sql(&format!("SELECT COUNT(*) FROM (SELECT * FROM t EXCEPT {select})")).await.unwrap().collect().await.unwrap();
                let rows = ctx.sql("SELECT COUNT(*) FROM t").await.unwrap().collect().await.unwrap();
                let n = |b: &[RecordBatch]| b[0].column(0).as_any().downcast_ref::<Int64Array>().unwrap().value(0);
                assert_eq!((n(&left), n(&rows)), (0, 100_000), "{select}");
            }
            let e = import_as(&pq, &dir.join("asked"), Some("SELECT arrow_cast(name, 'Dictionary(Int32, Utf8)') AS a FROM src"), 16, true, Some(FileKind::Spb)).await.unwrap_err();
            assert!(e.contains("does not store column a"), "{e}");
            let _ = std::fs::remove_dir_all(&dir);
        });
    }

    /// `tests/data/spb_v3`: a table imported by the build of 30 December 2026, before SPB had
    /// decimals. Every later build must open it and give these answers.
    #[test]
    fn a_table_of_an_earlier_build_still_opens() {
        rt().block_on(async {
            let dir = Path::new(env!("CARGO_MANIFEST_DIR")).join("tests/data/spb_v3");
            let ctx = SessionContext::new_with_state(session_state(SessionConfig::new(), Arc::new(RuntimeEnv::default())));
            assert_eq!(register(&ctx, "t", &dir).await.unwrap(), FileKind::Spb);
            let n = |q: &'static str| {
                let ctx = ctx.clone();
                async move { ctx.sql(q).await.unwrap().collect().await.unwrap()[0].column(0).as_any().downcast_ref::<Int64Array>().unwrap().value(0) }
            };
            assert_eq!(n("SELECT COUNT(*) FROM t").await, 5000);
            assert_eq!(n("SELECT SUM(id) FROM t").await, 4999 * 2500);
            // every column of every row, by the rule it was made with
            let right = "SELECT COUNT(*) FROM t WHERE s IS NOT DISTINCT FROM CASE WHEN id % 7 <> 0 THEN id % 300 - 150 END
                AND u = id * 1000003 AND b = (id % 3 = 0) AND d = DATE '2024-01-01' + CAST(id / 100 AS INT)
                AND ts = to_timestamp_seconds(1704067200 + id * 60) AND f IS NOT DISTINCT FROM CASE WHEN id % 11 <> 0 THEN id / 8.0 END
                AND t IS NOT DISTINCT FROM CASE WHEN id % 13 <> 0 THEN concat('site ', id % 50) END AND url = concat('https://example.com/page/', id)";
            assert_eq!(n(right).await, 5000);
        });
    }

    async fn write_parquet(dir: &Path, rows: i64) -> std::path::PathBuf {
        let schema = Arc::new(Schema::new(vec![
            Field::new("id", DataType::Int64, false),
            Field::new("name", DataType::Utf8, true),
            Field::new("amount", DataType::Float64, true),
        ]));
        let ids: Vec<i64> = (0..rows).collect();
        let names: Vec<Option<String>> =
            ids.iter().map(|i| if i % 7 == 0 { None } else { Some(format!("n{}", i % 13)) }).collect();
        let amounts: Vec<f64> = ids.iter().map(|i| (*i as f64) * 0.5).collect();
        let batch = RecordBatch::try_new(
            schema,
            vec![
                Arc::new(Int64Array::from(ids)),
                Arc::new(StringArray::from(names)),
                Arc::new(Float64Array::from(amounts)),
            ],
        )
        .unwrap();
        let ctx = SessionContext::new();
        let path = dir.join("in.parquet");
        ctx.read_batch(batch)
            .unwrap()
            .write_parquet(&table_url(&path, false).unwrap(), Default::default(), None)
            .await
            .unwrap();
        path
    }

    /// Result values as text, row by row (headers differ between the two spellings).
    async fn values(ctx: &SessionContext, sql: &str) -> Vec<Vec<String>> {
        rows_of(ctx.sql(sql).await.unwrap().collect().await.unwrap())
    }

    fn rows_of(batches: Vec<RecordBatch>) -> Vec<Vec<String>> {
        use datafusion::arrow::util::display::{ArrayFormatter, FormatOptions};
        let mut out = Vec::new();
        for b in batches {
            let fmts: Vec<_> = b.columns().iter().map(|c| ArrayFormatter::try_new(c.as_ref(), &FormatOptions::default()).unwrap()).collect();
            for r in 0..b.num_rows() {
                out.push(fmts.iter().map(|f| f.value(r).to_string()).collect());
            }
        }
        out
    }

    #[test]
    fn spb_import_with_text_codes_answers_as_parquet_does() {
        rt().block_on(async {
            let dir = std::env::temp_dir().join(format!("spdb_spb_{}", std::process::id()));
            let _ = std::fs::remove_dir_all(&dir);
            std::fs::create_dir_all(&dir).unwrap();
            let pq = write_parquet(&dir, 300_000).await;
            let out = dir.join("t.spb");
            // 16 MB parts of 100-byte rows: 196,608 rows (3 blocks) a part, so two parts
            let rep = import_as(&pq, &out, Some("SELECT * FROM src ORDER BY name, id"), 16, true, Some(FileKind::Spb)).await.unwrap();
            assert_eq!((rep.rows, rep.parts), (300_000, 2));
            assert!(out.join("_text_codes").exists() && out.join(SORT_KEY_FILE).exists());
            let ctx = SessionContext::new_with_state(session_state(SessionConfig::new(), Arc::new(RuntimeEnv::default())));
            assert_eq!(register(&ctx, "s", &out).await.unwrap(), FileKind::Spb);
            register(&ctx, "p", &pq).await.unwrap();
            // the codes are hidden; text filters and groups go through them
            let cols: Vec<String> = ctx.table("s").await.unwrap().schema().fields().iter().map(|f| f.name().clone()).collect();
            assert_eq!(cols, ["id", "name", "amount"]);
            for q in [
                "SELECT COUNT(*), SUM(id), MIN(name), MAX(name), SUM(amount) FROM {}",
                "SELECT name, COUNT(*), SUM(amount) FROM {} GROUP BY name ORDER BY name NULLS FIRST",
                "SELECT COUNT(*) FROM {} WHERE name = 'n5'",
                "SELECT COUNT(*) FROM {} WHERE name LIKE '%1%'",
                "SELECT id, name FROM {} WHERE id BETWEEN 1000 AND 1010 ORDER BY id",
                "SELECT COUNT(*) FROM {} WHERE name IS NULL",
                "SELECT id FROM {} WHERE name <> '' ORDER BY amount DESC LIMIT 5",
                // octet_length from the stored lengths (hidden name#len)
                "SELECT name, AVG(octet_length(name)), COUNT(*) FROM {} WHERE name <> '' GROUP BY name ORDER BY name NULLS FIRST",
                "SELECT id % 7 AS k, SUM(octet_length(name)), MAX(octet_length(name)), COUNT(*) FROM {} GROUP BY id % 7 ORDER BY k",
                "SELECT COUNT(*), SUM(id) FROM {} WHERE octet_length(name) > 2",
                "SELECT octet_length(name) AS l, COUNT(*) FROM {} GROUP BY octet_length(name) ORDER BY l NULLS FIRST",
            ] {
                assert_eq!(values(&ctx, &q.replace("{}", "s")).await, values(&ctx, &q.replace("{}", "p")).await, "{q}");
            }
            let _ = std::fs::remove_dir_all(&dir);
        });
    }

    #[test]
    fn import_rolls_parts_and_queries_match_parquet() {
        rt().block_on(async {
            let dir = std::env::temp_dir().join(format!("spdb_vx_{}", std::process::id()));
            let _ = std::fs::remove_dir_all(&dir);
            std::fs::create_dir_all(&dir).unwrap();
            let rows = 400_000;
            let pq = write_parquet(&dir, rows).await;
            let out = dir.join("t.vx");
            // 16 MB parts (the minimum) on ~5 MB of data: one part; the roll itself is covered
            // by vortex-datafusion's own tests. What matters here: rows and answers survive.
            // (Vortex: its late materialization is tested below)
            let rep = import_as(&pq, &out, Some("SELECT id, name, amount * 2 AS amount2 FROM src"), 16, true, Some(FileKind::Vortex)).await.unwrap();
            assert_eq!(rep.rows, rows as u64);
            assert!(rep.parts >= 1 && rep.bytes > 0);
            assert!(import(&pq, &out, None, 16).await.unwrap_err().contains("not empty"));

            let state = session_state(SessionConfig::new(), Arc::new(RuntimeEnv::default()));
            let ctx = SessionContext::new_with_state(state);
            assert_eq!(register(&ctx, "v", &out).await.unwrap(), FileKind::Vortex);
            assert_eq!(register(&ctx, "p", &pq).await.unwrap(), FileKind::Parquet);
            // Late materialization: the two-phase top-k returns exactly the plain plan's rows.
            let mut by_ids = 0;
            for (q, applies) in [
                ("SELECT * FROM v WHERE name LIKE '%1%' ORDER BY amount2 LIMIT 10", true),
                ("SELECT * FROM v ORDER BY name DESC, id LIMIT 25 OFFSET 5", true),
                ("SELECT id, amount2 FROM v WHERE id % 3 = 1 ORDER BY name NULLS FIRST, id DESC LIMIT 70", true),
                ("SELECT * FROM v WHERE amount2 > 5 ORDER BY amount2 DESC LIMIT 3", true),
                ("SELECT * FROM v WHERE id < 5 ORDER BY id LIMIT 10", true), // fewer rows than k
                ("SELECT amount2 AS k__0, name, id FROM v WHERE name <> '' ORDER BY k__0 DESC LIMIT 10", true),
                ("SELECT name FROM v WHERE name <> '' ORDER BY name LIMIT 10", false), // not wide
                ("SELECT * FROM v ORDER BY id % 10, id LIMIT 10", false),             // not a column
            ] {
                let df = ctx.sql(q).await.unwrap();
                let tk = crate::sql::latemat::match_topk(df.logical_plan());
                assert_eq!(tk.is_some(), applies, "{q}\n{}", df.logical_plan().display_indent());
                let want = values(&ctx, q).await;
                if let Some(tk) = tk {
                    let got = match crate::sql::latemat::rewrite(&ctx, &tk).await.unwrap() {
                        Some(p2) => rows_of(datafusion::prelude::DataFrame::new(ctx.state(), p2).collect().await.unwrap()),
                        None => want.clone(),
                    };
                    assert_eq!(got, want, "{q}");
                    // by row ids: the same rows, or declined (ties at the k-th key, NULLs)
                    if let Some(got) = crate::sql::latemat::by_row_ids(&ctx, &tk, df.logical_plan()).await.unwrap() {
                        assert_eq!(rows_of(got), want, "by row ids: {q}");
                        by_ids += 1;
                    }
                }
            }
            // over SPB files: every one of them by row places, ties and later keys included
            let spb = dir.join("spb");
            import_as(&pq, &spb, Some("SELECT id, name, amount * 2 AS amount2 FROM src"), 16, true, Some(FileKind::Spb)).await.unwrap();
            for threads in [1, 4] {
                let c = SessionContext::new_with_state(session_state(SessionConfig::new().with_target_partitions(threads), Arc::new(RuntimeEnv::default())));
                register(&c, "v", &spb).await.unwrap();
                for q in [
                    "SELECT * FROM v WHERE name LIKE '%1%' ORDER BY amount2 LIMIT 10",
                    "SELECT * FROM v ORDER BY name DESC, id LIMIT 25 OFFSET 5",
                    "SELECT id, amount2 FROM v WHERE id % 3 = 1 ORDER BY name NULLS FIRST, id DESC LIMIT 70",
                    "SELECT * FROM v WHERE amount2 > 5 ORDER BY amount2 DESC LIMIT 3",
                    "SELECT * FROM v WHERE id < 5 ORDER BY id LIMIT 10",
                    "SELECT * FROM v WHERE id < 0 ORDER BY id LIMIT 10",
                    "SELECT amount2 AS k__0, name, id FROM v WHERE name <> '' ORDER BY k__0 DESC, id LIMIT 10",
                    "SELECT name, id FROM v ORDER BY id DESC LIMIT 5000",
                ] {
                    let tk = crate::sql::latemat::match_topk(c.sql(q).await.unwrap().logical_plan()).unwrap();
                    let p = crate::sql::latemat::by_places(&c, &tk).await.unwrap().expect("by row places");
                    assert_eq!(rows_of(datafusion::prelude::DataFrame::new(c.state(), p).collect().await.unwrap()), values(&ctx, q).await, "by places, {threads} threads: {q}");
                }
            }
            assert!(by_ids >= 3, "row-id top-k used on {by_ids} queries");
            // the same with the file split into byte ranges (as big parts are): phase 1 is then
            // bounded by the k-th key found first, and must still return exactly these rows
            let split = SessionConfig::new().with_target_partitions(4).set_usize("datafusion.optimizer.repartition_file_min_size", 1);
            let sctx = SessionContext::new_with_state(session_state(split, Arc::new(RuntimeEnv::default())));
            register(&sctx, "v", &out).await.unwrap();
            let mut by_ids_split = 0;
            for q in [
                "SELECT * FROM v WHERE name LIKE '%1%' ORDER BY amount2 LIMIT 10",
                "SELECT * FROM v ORDER BY name DESC, id LIMIT 25 OFFSET 5",
                "SELECT id, amount2 FROM v WHERE id % 3 = 1 ORDER BY name NULLS FIRST, id DESC LIMIT 70",
                "SELECT * FROM v WHERE amount2 > 5 ORDER BY amount2 DESC LIMIT 3",
                "SELECT * FROM v WHERE id < 5 ORDER BY id LIMIT 10",
            ] {
                let df = sctx.sql(q).await.unwrap();
                let tk = crate::sql::latemat::match_topk(df.logical_plan()).unwrap();
                let want = values(&ctx, q).await;
                if let Some(got) = crate::sql::latemat::by_row_ids(&sctx, &tk, df.logical_plan()).await.unwrap() {
                    assert_eq!(rows_of(got), want, "split, by row ids: {q}");
                    by_ids_split += 1;
                }
            }
            // declined (then the two-phase rewrite runs): fewer than k rows, a NULL k-th key
            assert!(by_ids_split >= 2, "row-id top-k on split files used on {by_ids_split} queries");
            for (a, b) in [
                ("SELECT COUNT(*), SUM(amount2), COUNT(name), COUNT(DISTINCT name) FROM v",
                 "SELECT COUNT(*), SUM(amount * 2), COUNT(name), COUNT(DISTINCT name) FROM p"),
                ("SELECT name, COUNT(*) c FROM v WHERE id % 3 = 0 GROUP BY name ORDER BY name NULLS FIRST",
                 "SELECT name, COUNT(*) c FROM p WHERE id % 3 = 0 GROUP BY name ORDER BY name NULLS FIRST"),
                ("SELECT v.id FROM v JOIN p ON v.id = p.id WHERE p.amount > 199990 ORDER BY v.id",
                 "SELECT id FROM p WHERE amount > 199990 ORDER BY id"),
            ] {
                assert_eq!(values(&ctx, a).await, values(&ctx, b).await, "{a}");
            }
            let _ = std::fs::remove_dir_all(&dir);
        });
    }

    #[test]
    fn sorted_import_records_its_key_and_spreads_filtered_aggregates() {
        rt().block_on(async {
            let dir = std::env::temp_dir().join(format!("spdb_vxs_{}", std::process::id()));
            let _ = std::fs::remove_dir_all(&dir);
            std::fs::create_dir_all(&dir).unwrap();
            let pq = write_parquet(&dir, 300_000).await;
            let sorted = dir.join("s.vx");
            let plain = dir.join("u.vx");
            // Vortex: its scans have fixed shares, so filtered rows are spread over the threads
            // (an SPB scan drops blocks before it shares them out: spb/share.rs)
            import_as(&pq, &sorted, Some("SELECT name, id, amount FROM src ORDER BY name, id DESC"), 16, true, Some(FileKind::Vortex)).await.unwrap();
            import_as(&pq, &plain, None, 16, true, Some(FileKind::Vortex)).await.unwrap();
            assert_eq!(std::fs::read_to_string(sorted.join(SORT_KEY_FILE)).unwrap(), "name ASC NULLS LAST\nid DESC NULLS FIRST\n");
            assert!(!plain.join(SORT_KEY_FILE).exists());
            // an expression key is not a column order: nothing recorded
            let expr = dir.join("e.vx");
            import(&pq, &expr, Some("SELECT * FROM src ORDER BY id % 10"), 16).await.unwrap();
            assert!(!expr.join(SORT_KEY_FILE).exists());

            // small files split in 4 byte ranges, as big ones are
            let config = SessionConfig::new().with_target_partitions(4).set_usize("datafusion.optimizer.repartition_file_min_size", 1);
            let ctx = SessionContext::new_with_state(session_state(config, Arc::new(RuntimeEnv::default())));
            register(&ctx, "s", &sorted).await.unwrap();
            register(&ctx, "u", &plain).await.unwrap();
            register(&ctx, "p", &pq).await.unwrap();
            let spread = |q: &'static str| {
                let ctx = ctx.clone();
                async move {
                    let plan = ctx.sql(q).await.unwrap().create_physical_plan().await.unwrap();
                    datafusion::physical_plan::displayable(plan.as_ref()).indent(false).to_string().contains("RoundRobinBatch(4), input_partitions=4")
                }
            };
            // filter on the leading key of a sorted table: spread; others: left alone
            let q = "SELECT id % 5, COUNT(*) FROM s WHERE name = 'n3' GROUP BY 1";
            if !spread(q).await {
                let plan = ctx.sql(q).await.unwrap().create_physical_plan().await.unwrap();
                panic!("not spread; sorted dirs {:?}; plan:\n{}", super::super::spread::sorted_dirs(), datafusion::physical_plan::displayable(plan.as_ref()).indent(false));
            }
            assert!(!spread("SELECT id % 5, COUNT(*) FROM s WHERE amount > 10 GROUP BY 1").await);
            assert!(!spread("SELECT id % 5, COUNT(*) FROM u WHERE name = 'n3' GROUP BY 1").await);
            // V2 scans (with the top-k's dynamic bound) only under a top-k or on the sorted key
            let scan_line = |q: &'static str| {
                let ctx = ctx.clone();
                async move {
                    let plan = ctx.sql(q).await.unwrap().create_physical_plan().await.unwrap();
                    let text = datafusion::physical_plan::displayable(plan.as_ref()).indent(false).to_string();
                    text.lines().find(|l| l.contains("DataSourceExec")).unwrap_or_default().to_string()
                }
            };
            assert!(scan_line("SELECT name FROM u WHERE amount > 1 ORDER BY id DESC LIMIT 5").await.contains("DynamicFilter"));
            assert!(!scan_line("SELECT COUNT(*) FROM u WHERE amount > 1").await.contains("DynamicFilter"));
            for (a, b) in [
                ("SELECT name, id FROM u WHERE amount > 1 ORDER BY id DESC LIMIT 5", "SELECT name, id FROM p WHERE amount > 1 ORDER BY id DESC LIMIT 5"),
                ("SELECT id, amount FROM s WHERE name = 'n5' ORDER BY amount, id LIMIT 7", "SELECT id, amount FROM p WHERE name = 'n5' ORDER BY amount, id LIMIT 7"),
            ] {
                assert_eq!(values(&ctx, a).await, values(&ctx, b).await, "{a}");
            }
            for t in ["s", "u"] {
                let got = values(&ctx, &format!("SELECT id % 5 k, COUNT(*), SUM(amount) FROM {t} WHERE name = 'n3' GROUP BY 1 ORDER BY 1")).await;
                let want = values(&ctx, "SELECT id % 5 k, COUNT(*), SUM(amount) FROM p WHERE name = 'n3' GROUP BY 1 ORDER BY 1").await;
                assert_eq!(got, want, "{t}");
            }
            let _ = std::fs::remove_dir_all(&dir);
        });
    }
}

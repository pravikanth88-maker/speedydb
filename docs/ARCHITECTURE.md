# SpeedyDB — Architecture, Code and Benchmarks

> **Versions.** V1 is git tag `v1.0.0` (25 December 2026). V2 is the line on branch `v2`. **Section 0 describes V2 as of 28 December 2026** (our own storage format SPB, text stored as numbers, live tables on either format) and §9.0 holds its latest benchmarks. Sections 1-11 describe V1 and stay as history where V2 has not changed them. Plans and results: [`PLAN_PHASE2_STORAGE.md`](PLAN_PHASE2_STORAGE.md), [`PLAN_PHASE3_FASTEST.md`](PLAN_PHASE3_FASTEST.md), [`SPRINT_PLAN_V2.md`](SPRINT_PLAN_V2.md), [`EXPERIMENTS.md`](EXPERIMENTS.md).

*As of 2026-12-24, branch `feat/live-demo`. **B6 (December 24) retired the `.spdb` engine**: a `.spdb` file is now imported once and served as general table `t`; the CPU/GPU kernels, cube tiles, cost planner, `.spdb` SQL provider and fast path, `storage::Table` writer and the kernel CLI tools are deleted (still in git history at `7c9590a`). Sections below that describe them are kept as history and marked. Companion to `PROJECT_STATUS.md`, which holds the history, review findings and phase plans.*

SpeedyDB is an analytics engine built to remove bottlenecks between **ingesting time-series data and drawing it on a dashboard**. It is not a new kind of database; it combines known techniques (columnar storage, zone maps, lossless float compression, GPU compute, MVCC) and points them at one job: answering "filter by time and value, group by category, bucket into a cube" faster than general engines, with ACID ingest, and feeding a grid that never builds a huge DOM. Since V2 it also holds general-schema tables (any columns, as Vortex files) and runs full SQL on them through Apache DataFusion; since December 23 those tables also take durable live ingest and get the dashboard index (stored totals per granule), trading operators (ASOF JOIN, OHLC, LATEST BY) and multi-user limits (§5.6–5.7, §6).

Diagrams are [Mermaid](https://mermaid.js.org/); GitHub and most Markdown viewers render them.

---

## 0. V2 today (28 December 2026)

V2 is a general analytics database: any schema, full SQL through Apache DataFusion 56 (parsing, planning and most operators), with SpeedyDB's own storage and the operators that matter most for speed written here. CPU only. A table is a directory of immutable part files in one of two formats:

- **SPB** parts (`.spb`, `src/spb/`): SpeedyDB's own format (the name is short for **SP**eedyd**B**; not to be confused with V1's `.spdb` files), the default since 30 December 2026.
- **Vortex** parts (`.vortex`, the `vortex` crate 0.97): V2's first format, retired by the maintainer's decision (`PLAN_PHASE2_STORAGE.md`, S6). Still read, for old tables and comparisons; written only when asked for, or for a column type SPB does not store (dictionary, union, run-end and list-view columns).

A reader takes either format, and one table may hold both.

```mermaid
flowchart TB
    subgraph In[Data in]
        IMP[speedydb import<br/>Parquet / Vortex / CSV]
        ING[HTTP, ILP, Arrow ingest<br/>live tables]
    end
    subgraph Live[Live tables, src/gtable]
        WAL[WAL + group commit<br/>save points]
        TAIL[tail in memory]
        FOLD[fold: tail to a part]
        MERGE[merge: k-way, sorted]
        DASH[dash index: granules,<br/>totals, blooms, n-grams]
    end
    subgraph Store[Part files]
        SPB[SPB parts .spb<br/>+ _footers index]
        VX[Vortex parts .vortex]
        CODES[text codes: name#code columns<br/>+ _text_i.dict, .order]
    end
    subgraph Query[Query, DataFusion 56]
        REW[plan rewrites: text codes,<br/>integer GROUP BY, DISTINCT,<br/>late materialization]
        SCAN[SpbScanExec: block skipping,<br/>filters inside the scan,<br/>read-ahead helpers]
        AGG[SpbAggExec: totals<br/>from encoded blocks]
    end
    IMP --> SPB & VX & CODES
    ING --> WAL --> TAIL --> FOLD --> SPB & VX
    FOLD --> DASH
    SPB & VX --> MERGE --> SPB & VX
    SPB --> SCAN --> REW
    SPB --> AGG --> REW
    VX --> REW
    CODES --> REW
    DASH --> REW
```

### 0.1 The SPB part file (`src/spb/file.rs`)

```text
[header "SPBPART1", 56 zero bytes]
[column blocks, 64-byte aligned: all of column 0's blocks, then column 1's, ...]
[footer: rows, columns, blocks; per column name, Arrow type, nullable, kind;
         per block its rows; per block and column a 48-byte entry:
         offset, length, validity offset, NULLs, encoding, bits, flags, min, max]
[tail, 32 bytes: footer offset, footer length, CRC-32 of the footer, version 3 (4 with a decimal, list, struct or other column type an older build does not know), "SPBTAIL1"]
```

- **Blocks of 65,536 rows.** Each column of a block is encoded on its own and carries its min, max and NULL count, so scans skip blocks and simple aggregates need no reading.
- **A column's blocks sit together**, as in ClickHouse's wide parts and Parquet's column chunks: a scan of a few columns reads a few long stretches, which a hard disk streams.
- **Integers** (`ints.rs`): the smallest of CONST, FOR (bit-packed in FastLanes-style lanes, vectorized), RLE (cascaded: run lengths and run values packed, values as a dictionary when smaller) and DICT (sorted distinct values plus packed codes, only when it saves 10%).
- **Decimals**: up to 18 digits as whole numbers (`12.34` with two digits is 1234), with the integer encodings, statistics, filters on packed codes and totals from blocks. A constant with other digits is brought to the column's scale first, between two values if it has more digits. More than 18 digits (`wide.rs`): the block's minimum and packed distances if those fit 64 bits, else its 64-bit words as integer blocks; no statistics, so filters decode. A value with more digits than its type allows is refused. Files without a decimal keep version 3, which older builds read.
- **Types made of parts** (`nested.rs`): lists (empty and missing lists stay different), structs, maps, UUIDs and other fixed-size binary, intervals, Float16, NULL columns, nested to any depth up to 32. A block holds the lists' lengths as integers and the items (or each struct field) as an array of their own, with the encodings a column of that type gets. Text inside is imported as views, so repeated values are read once. A query that looks at some fields of a struct decodes only those; one that keeps few rows decodes only those rows' items. There are no statistics inside lists and structs, so filters on them skip no blocks. Live tables take list columns by SQL `INSERT` (not by CSV ingest); the SQL parser has no `STRUCT<..>` in `CREATE TABLE`, so struct columns come with imported tables.
- **Top-k by row places** (`latemat.rs by_places`): `SELECT * .. ORDER BY k LIMIT n` first finds the best n rows' places reading only the filter and sort columns, then reads just those rows. `SPEEDYDB_TOPK_ROW_IDS=off` turns it off.
- **Constants beside decimals** (`sql/decimals.rs`): `rate = 8.3` compares with 8.3. DataFusion reads it as a double and would compare with 8.300000000000001, which finds nothing.
- **Floats** (`alp.rs`): doubles with ALP (Afroozeh, Kuffó, Boncz, SIGMOD 2024, as in DuckDB and Vortex): a decimal exponent and factor per block chosen from a sample, integers packed as above, exceptions kept exactly. Bit-exact; blocks that do not shrink stay raw.
- **Text** (`text.rs`): PLAIN (lengths, then bytes) or a block DICT (when it takes at most 80%), with the bytes OnPair-compressed (arXiv 2508.02280) when smaller. Lengths and a per-value code count stay separate, so `octet_length`, searches and single rows need no full decode.
- **Footer index** (`_footers`): every part's footer in one file, so opening a 38-part table is one read instead of 38 seeks (cold open 4.7 s to 3.55 s on the hard disk). A part whose size or time differs from its entry is read from its own footer.
- **Writes** go to a temporary name, are fsynced and renamed, so a part is whole or absent. Live tables skip the per-file fsync and publish parts with their own syncs and save points.

### 0.2 Reading (`src/spb/table.rs`, `file.rs`)

- **Block skipping** from footer statistics for comparisons, BETWEEN and IN, and from DataFusion's dynamic filters (a top-k's cut-off, a join's bounds) while the query runs.
- **Filters inside the scan**, before other columns are decoded (late materialization): integer tests on the encoded blocks first, then other filters on their own columns; the remaining columns are decoded only for blocks with rows left.
- **Read-ahead helpers** (`SPEEDYDB_SPB_READERS`, default 4): a few threads read the stretches scans will need, in order and in 4 MB `pread`s through a handle with the kernel's read-around off (ClickHouse's `pread_threadpool` scheme). Scans start with a few short stretches (`SPEEDYDB_SPB_PROBE_BLOCKS`), so a selective query does not wait for a long one.
- **Exact statistics** go to DataFusion (rows, NULLs, min, max), so `COUNT(*)`, `MIN` and `MAX` can be answered without a scan.
- **`SpbAggExec`** (`agg.rs`): aggregates with no GROUP BY over integer-like columns are computed per block on the encoded data (sums of runs, min and max from statistics).
- **Top-k block order**: for `ORDER BY x LIMIT k`, blocks are read in order of their min or max so the cut-off tightens early.
- **Row choices from live tables' index**: `with_kept_rows` turns the dash index's chosen rows into block masks.
- **`SpbSorted`**: a provider that declares each file's sort order, so merges stream through DataFusion's sort-preserving merge instead of one big sort.

### 0.3 Text stored as numbers (`src/sql/codes.rs`)

`import` gives each repeating text column a hidden `<name>#code` column (UInt32) and one table-level dictionary `_text_<i>.dict` (plus a sort order `.order`). GROUP BY, COUNT(DISTINCT), `= ''` and regular-expression tests run on codes, and texts are looked up only for the rows left at the end. MIN/MAX use the sort order only when it is in memory or small (since 28 December). Imported tables only; live tables do not have codes yet. Since 29 December a dictionary is stored in blocks of 256 texts compressed with one zstd dictionary trained on its first 4 MB of texts (`SPDTXT03`; older `SPDTXT02` files with 4,096-text blocks are still read, `speedydb text-dicts DIR` rewrites them): turning a code back into text unpacks 256 texts instead of 4,096 (20-45 us instead of 0.35-0.8 ms), passes over every text work 4,096 texts at a time, and blocks lie in order in the file.

### 0.4 Other query paths

- **Integer GROUP BY** (`sql/intgroup.rs`): adaptive radix grouping (§10.1).
- **COUNT(DISTINCT)** (`sql/distinct.rs`), **late materialization for top-k** (`sql/latemat.rs`), **trading operators** (`sql/trading.rs`, `gtable/asof_stream.rs`, `window_join.rs`), **SAMPLE BY** (`sql/sample_by.rs`).
- **Tuning** (`src/tune.rs`, `speedydb tune`): measures the machine on generated data and saves settings (partitions, threads, local groups) only when clearly faster twice and slower on none. `SPEEDYDB_SETTINGS=off` ignores them.

### 0.5 Live tables (`src/gtable/`)

A WAL with group commit and save points (deferred fsync), a tail in memory, folds that write the tail as a part plus a dash index (granules with stored totals, blooms, n-grams), and merges that join sorted parts with a streaming k-way merge. Recovery replays the WAL over the last MANIFEST. Folds and merges write SPB parts; readers take both formats, so a table can change format part by part. Kill tests with SPB parts: 20, 300, 8 at 100x data and 100 at 100x data passed; 1,000 kills reached 583 with every row recovered before one request timed out while the disk was writing a 12 GB import (to rerun).

### 0.6 Switches for comparisons

| Switch | Effect |
| :--- | :--- |
| `SPEEDYDB_IMPORT_FORMAT=vortex` | `import` writes Vortex parts |
| `SPEEDYDB_PART_FORMAT=vortex` | live tables write Vortex parts |
| `SPEEDYDB_SPB_SHARE=off` | fixed shares of blocks per thread (else a thread that is done takes over part of another's) |
| `SPEEDYDB_SPB_READERS=n` | read-ahead helpers (0: ask the kernel instead) |
| `SPEEDYDB_SPB_ALP=off` | write doubles raw |
| `SPEEDYDB_SPB_AGG=off` | no aggregates from blocks |
| `SPEEDYDB_TEXT_CODES=off`, `SPEEDYDB_IMPORT_CODES=off` | ignore or do not write text codes |
| `SPEEDYDB_MINMAX_RANK_MAX=n` | largest text dictionary whose sort order MIN/MAX may load (2M) |
| `SPEEDYDB_SETTINGS=off` | ignore tuned settings |

### 0.7 Tried and removed (measured below their stop lines)

Own loops for totals (Sprint 4, at most 1.2x against 1.5x), striping scans across helpers, `MADV_POPULATE_READ` (read 3-7x the bytes), **zstd on whole SPB blocks** (28 December): files 26% smaller, but cold ClickBench 15% slower and warm Q21 2.3x slower, because a whole-block frame must be unpacked every time any part of the block is touched; **SPARSE integer blocks** (29 December: a fill value plus the others' positions; the table 1% smaller, cold target queries 2.8% faster against 10%); and **WAL segments written ahead** (29 December: overwriting in place instead of appending, so fdatasync skips ext4's journal commit; ingest 13% faster but p99 worse, against 1.3x). Details: `PLAN_PHASE3_FASTEST.md`, `EXPERIMENTS.md`.

### 0.8 V2 code map (additions to §3)

| Path | Lines | Role |
| :--- | ---: | :--- |
| `src/spb/file.rs` | 1,569 | SPB layout, writer, reader, footer index, read-ahead helpers |
| `src/spb/table.rs` | 1,701 | DataFusion table and scan over SPB parts, `SpbSorted` |
| `src/spb/ints.rs`, `text.rs`, `alp.rs` | 881 / 674 / 252 | Integer, text and float block encodings |
| `src/spb/agg.rs` | 602 | Aggregates from encoded blocks |
| `src/sql/codes.rs` | 1,482 | Text stored as numbers: import, plan rewrite, dictionaries |
| `src/sql/intgroup.rs`, `distinct.rs` | 2,119 / 693 | Integer GROUP BY, COUNT(DISTINCT) |
| `src/sql/files.rs` | 654 | Import (Vortex or SPB), table registration |
| `src/gtable/` | ~14,000 | Live tables: WAL, tail, folds, merges, index, SQL, HTTP, ILP, backup, transactions |
| `src/tune.rs` | 513 | `speedydb tune` |

---

## 1. At a glance

| | |
| :--- | :--- |
| Language | Rust 2024 (engine, server), WGSL (GPU), TypeScript (grid), Python (importer, tests, prototypes) |
| Key crates | `datafusion` 56 (SQL, Parquet reader), `vortex` / `vortex-datafusion` 0.97 (general-schema tables), `wgpu` 24 (GPU via Vulkan / DX12 / Metal), `rayon` (CPU parallelism), `tokio` (SQL runtime), `mimalloc` (allocator), `flate2` (gzip), `getrandom` (tokens), `crc32fast`, `bytemuck` |
| Data model | **Dashboard table** `.spdb` = 4 columns (`ts` u32, `series_id` u32, `region_id` u32 < 64, `val` f32) with zone maps, per-granule totals, GPU kernels and live rows. **File tables**: any schema, a directory of Vortex parts (or Parquet/CSV), registered with `--table name=path`, queried with SQL (§5.5). **General live tables**: any schema with declared time / value / group roles, live durable ingest, Vortex parts + a dashboard index, SQL and dashboard endpoints (§5.6) |
| Size | ~45k lines tracked, of which ~10.8k Rust |
| Tests | 60 Rust, 22 pytest (incl. differential vs DuckDB and 6k-query SQL fuzz, both over general tables), server kill tests for general tables and for a `.spdb` served as one; (before B6: 84 Rust, 32 pytest, 200-iteration storage crash test) side-by-side scorecard vs DuckDB and ClickHouse in §9; the suite as of the Windows port also passed natively on Windows (§8) |
| Platforms | Linux and native Windows (GPU through Vulkan or DX12, `WGPU_BACKEND`); macOS untested |
| Interfaces | CLI, HTTP + WebSocket (JSON, gzip, Arrow IPC), Postgres wire protocol, Python client returning Arrow (`python/`), browser (WebGPU page, wasm32 core, canvas grid) |

---

## 2. System overview

```mermaid
flowchart LR
    subgraph Sources
        P[Parquet / CSV<br/>NYC Taxi, GHCN, BLS, ClickBench hits]
        S[Live writers]
        OLD[.spdb files<br/>SPDB0001/3/4 + old .live/]
    end

    subgraph Ingest
        IMP[tools/import_dataset.py<br/>DuckDB read, map, sort]
        VIMP[speedydb import<br/>any table to Vortex parts]
        GIMP[import-spdb / serve file.spdb<br/>one-time import]
        LIVE[POST /t/name/ingest, /ingest<br/>WAL fsync, tail, fold]
    end

    subgraph Storage
        VX[Vortex parts<br/>any schema]
        GT[General table dir<br/>MANIFEST, parts + .dash index, WAL]
    end

    subgraph Execution
        IDX[Index: stored totals per granule,<br/>top-k, grid permutation]
        DF[DataFusion SQL<br/>+ index rewrite]
    end

    subgraph Serving
        CLI[CLI]
        HTTP[HTTP / WebSocket]
        PG[pgwire]
    end

    subgraph Clients
        GRID[Canvas grid / dashboard]
        PSQL[psql / BI tools, Python]
    end

    P --> IMP --> OLD --> GIMP --> GT
    P --> VIMP --> VX --> DF
    S --> LIVE --> GT
    GT --> IDX & DF
    IDX --> DF
    IDX --> HTTP
    DF --> CLI & HTTP & PG
    HTTP --> GRID
    PG --> PSQL
```

---

## 3. Code map

```mermaid
flowchart TB
    main[main.rs<br/>CLI: serve, sql, sql-batch,<br/>import, import-spdb, token]
    server[server.rs<br/>HTTP, WS, auth checks]
    pgwire[pgwire.rs<br/>Postgres v3 protocol]
    catalog[catalog.rs<br/>roles, tokens, origins]
    sql[sql/<br/>mod, files, latemat, sample_by]
    gt[gtable/<br/>tables, index, grid, sql, http]
    met[metrics.rs<br/>latency histograms]
    storage[storage/<br/>wal, manifest, read_live_store]
    format[format.rs<br/>SPDB0001 reader]
    enc[encoding/<br/>codecs, v2, v4 readers]

    main --> server & pgwire & sql & gt
    server --> sql & gt & catalog & met
    pgwire --> sql & catalog
    sql --> gt
    gt --> storage & enc & format
    storage --> format & enc
    enc --> format
```

| Path | Lines | Role | Status |
| :--- | ---: | :--- | :--- |
| `src/main.rs` | 462 | CLI: `serve`, `sql`, `sql-batch`, `import`, `import-spdb`, `token`; a `.spdb` argument opens the file as general table `t` (imported once into `<file>.table/`) | Wired |
| `src/format.rs` | 584 | `ColumnTable`, SPDB0001 reader (CRC footer), `fsync_dir`/`fsync_parent`; the writer is test-only since B6 | Import only |
| `src/*.wgsl` | — | The GPU shaders (cube passes, G-ALP decode, hash agg, radix sort); their Rust host code was deleted in B6 and returns over `.dash` blocks in N4 | Browser copy in `webgpu_proto.html` checked by test |
| `src/encoding/mod.rs` | 350 | FOR + bit-pack, Delta-FOR, RLE, ALP (bit-exact floats) | Wired |
| `src/encoding/v2.rs`, `v4.rs` | 380 / 521 | SPDB0003 / SPDB0004 readers (`load_any`); encoders test-only since B6 | Import only |
| `src/storage/` | 810 | WAL records and group commit (used by general tables), manifest reader, `read_live_store` (reads an old `<file>.live/` at import); the `Table` writer and deletion vectors were deleted in B6 | Wired |
| `src/sql/` | 1,527 | DataFusion `SqlEngine` (roles, plan cache, the general-table index rewrite), `files.rs` (Vortex import, table registration), `latemat.rs` (top-k late materialization), `sample_by.rs` | Wired, fuzz-tested |
| `src/server.rs` | 935 | `/`, `/health`, `/sql`, `/metrics`, `/ws`, `/tables`, `/t/<name>/...`; `/viewport`, `/brush`, `/ingest` answer over the default table (B6) | Wired, token auth |
| `src/gtable/` | 3,810 | General live tables: `mod.rs` (schema roles, WAL-backed commit, tail, fold to Vortex parts + `.dash`, merge, MANIFEST, recovery, adoption of existing Vortex files), `index.rs` (granules with stored totals, agg/cube, top-k, find, OHLC, latest), `sql.rs` (TableProvider, index fast path, `asof_join`), `http.rs` (`/t/<name>/...`), `tests.rs` | Wired, kill-tested |
| `src/metrics.rs` | 307 | Per-endpoint latency histograms, slow-request ring, process and machine memory (Linux, Windows) | Wired |
| `src/pgwire.rs` | 356 | Startup, cleartext password = token, simple query protocol | Wired |
| `src/catalog.rs` | 196 | `Role`, `AuthConfig`, token file (0600 on Unix), OS-random tokens, constant-time compare | Wired |
| `grid/speedy_grid.ts` | 336 | Canvas2D virtual grid + hidden ARIA table | Library; server data source with token |
| `wasm/` | ~180 | wasm32 columnar table + OPFS persistence bridge | Prototype |
| `webgpu_proto.html` | 1,188 | In-browser WebGPU cube + grid demo | Demo |
| `speedydb_core.py` | 375 | Python prototypes: metadata control plane, epoch cache, tiering plan, incremental cube, ML features | Prototype |
| `python/` | ~150 | `speedydb` Python client: SQL answers as `pyarrow.Table` over Arrow IPC, Arrow ingest, general-table endpoints | Wired |
| `tools/` | ~450 | `fetch_datasets.sh`/`.ps1`, `import_dataset.py` (DuckDB → `.spdb` + `.duckdb`) | Wired |
| `bench/` | — | `fair_sql.py` (dashboard SQL vs DuckDB, answers checked; run by `run_fair_all.sh`/`.ps1`), dashboard same-work (`demo_fair.py`), ClickBench, ingest and TAQ comparisons, `run.py`/`round.sh` runners | Wired |
| `demo/` | — | `dashboard.html` (served at `/`), `aggrid_compare.html`, `run_demo.sh`/`.ps1` | Demo |
| `scripts/` | — | `test_all.sh`/`.ps1`, `home_pc_run.ps1` (one-shot Windows run) | Wired |
| `tests/` | — | Differential and fuzz vs DuckDB, importer, kill tests, shader sync, core | Run by `scripts/test_all.sh` / `.ps1` |

---

## 4. Storage

### 4.1 File formats

```text
SPDB0001  (format.rs)                      SPDB0004  (encoding/v4.rs)
+---------------------------+              +-----------------------------------+
| "SPDB0001"         8 B    |              | "SPDB0004"                        |
| row_count u64             |              | row_count u64, series u32, zones  |
| series_count u32          |              | zones      32 B x zone_count      |
| zone_count u32            |              | directory  16 B x zone_count      |
+---------------------------+              |   (offset u64, len u32, crc32)    |
| zones   32 B x zone_count |              | dir_crc u32  (checked first)      |
|  ts_min ts_max            |              +-----------------------------------+
|  val_min val_max ...      |              | granule blobs, read lazily:       |
+---------------------------+              |  ts:  Const / RLE / FOR / Delta   |
| ts        u32 x n         |              |  series, region: Const/RLE/FOR    |
| series_id u32 x n         |              |  val: 1,024-value ALP sub-blocks, |
| region_id u32 x n         |              |       raw bits if >25% exceptions |
| val       f32 x n         |              +-----------------------------------+
+---------------------------+
| "SPDBCRC1" crc32 0u32     |   All writes: <path>.tmp -> fsync -> rename -> fsync(dir)
+---------------------------+
```

- A **granule** is 8,192 rows. Each has a zone map (min/max of `ts`, `val`, and so on). Every engine skips granules whose zone cannot match before touching the data.
- All compression is **lossless**: `f32::to_bits()` round-trips exactly, including NaN payloads, ±inf, -0.0 and subnormals.
- SPDB0003 (`encoding/v2.rs`) is the earlier compressed format with a per-granule offset directory and parallel decode. `encoding::v2::load_any` opens any of the three.

### 4.2 Table directory and write path

```text
table_dir/
  CURRENT                   -> name of the live manifest
  manifest-<epoch>.json     parts, row counts, WAL high-water mark, delete vectors
  parts/part-<id>.spdb      immutable SPDB0004 parts
  wal/seg-<seq>.log         [len u32][crc32 u32][txn u64][columnar batch]
```

```mermaid
sequenceDiagram
    participant W as Writer thread
    participant T as Table
    participant L as WAL writer
    participant F as Flusher thread
    participant D as Delta buffer
    participant R as Reader

    W->>T: append_async(batch)
    T->>T: take delta write lock
    T->>L: append(batch)
    L->>L: under next_txn lock: patch txn id into record, send, txn++
    T->>D: push(txn, batch)
    T-->>W: CommitTicket
    F->>F: group commit: write, fsync as soon as the queue is empty<br/>(records that arrive during an fsync share the next one)
    F->>F: durable_txn = highest fsynced txn
    F-->>W: ticket.wait() returns
    R->>T: snapshot()
    T-->>R: parts + delta segments with txn <= durable_txn
```

- **Durability rule:** a batch is acknowledged only after `fsync`; readers only see batches with `txn <= durable_txn`, so nobody ever reads data that could vanish in a crash.
- **Ordering fix (review):** txn ids are assigned under the same lock as the send, so fsync order equals txn order.
- **Compaction:** the delta is written as a sorted SPDB0004 part (in commit order for the live-row store, §4.3) (tmp, fsync, rename), a new manifest epoch is published atomically via `CURRENT`, then WAL segments at or below that epoch are deleted. The delta write lock is held across WAL append + push, which closed a race that could lose acknowledged rows.
- **Recovery:** load `CURRENT`, replay WAL records after the high-water mark; a torn tail record (bad CRC at the end) is ignored, a bad CRC in the middle is a hard error.
- **MVCC:** a `Snapshot { epoch, parts, delta_upto }` is pinned by readers; parts are immutable.
- **Group commit (December 2026):** the flusher used to wait a fixed 5 ms before each fsync; it now syncs as soon as its queue is empty, which halved a lone writer's ack time (6.5 → 3.4 ms) and still batches concurrent writers.

### 4.3 Live rows: retired (B6, December 2026)

`live.rs` (rows ingested into a served `.spdb`, folded into segments, durable in `<file>.spdb.live/`) is gone. `speedydb serve <file.spdb>` now opens the file as the general table `t` (§5.6): on first start it is imported into `<file>.spdb.table/` together with the rows of the old live store, which is then renamed `<file>.spdb.live.imported`; later starts open the table directly (0.2 s for 100M rows). `POST /ingest` appends to that table (WAL, tail, folds, merges as for any general table). `--live-dir` and `--memory-live` are accepted and ignored; `--memory-tables` turns durability off.

Checked on the 100M-row hits file with the pre-B6 binary as the reference: it took 30,000 rows through `/ingest` and was killed; the new binary imported file + live rows in 20 s and gave the same answers to SQL totals and per-region counts, the brush, and sorted pages at four offsets in both directions. The two server kill tests pass (8 kills each, every acknowledged batch present and whole).

---

## 5. Query execution

### 5.1 The kernel query shape (retired in B6; history)

```text
SELECT region_id, COUNT(*), SUM(val)               -- 64 region bins
       [, cube cells: row bucket x col bucket]     -- up to 128 cells
FROM t
WHERE ts BETWEEN ts_lo AND ts_hi AND val >= val_min
GROUP BY region_id
```

Cube layouts (`CubeSpec`): rows are region band (`region >> 3`, 8), time bucket (10), or `region & 15` (16); columns are time bucket (8), region band (`region >> 4`, 4), or none. Time buckets are spread evenly between `ts_origin` and the table's maximum `ts`.

### 5.2 CPU (`cpu_engine.rs`, deleted in B6; history)

```mermaid
flowchart LR
    Z[All granule zones] --> P{zone overlaps<br/>ts range and<br/>val_max >= val_min?}
    P -- no --> SKIP[skip 8,192 rows<br/>without reading]
    P -- yes --> SPLIT[rayon work-stealing<br/>over active granules]
    SPLIT --> T1[thread-local u64 counts<br/>f64 sums, cube cells]
    T1 --> M[merge] --> R[QueryResult]
```

The old engine never matched NaN rows in a `val >=` filter. Since B6 every query follows SQL's rule (Arrow's total order, as in DuckDB and PostgreSQL): NaN sorts above every number, so `val >= x` holds on NaN and `val < x` does not. The general table's granule pruning and index follow that rule (fixed in B6b, found by the ported differential test).

### 5.3 GPU (`gpu_engine.rs` deleted in B6; shaders kept for N4; history)

```mermaid
flowchart TB
    START[GpuRunner::new] --> B{table fits in<br/>SPEEDYDB_VRAM_BUDGET_MB<br/>default 6,144?}
    B -- yes --> PIN[Pinned: upload columns once,<br/>chunked to the adapter's<br/>max binding size]
    B -- no --> STR[Streaming: two ping-pong windows,<br/>upload window N+1 while<br/>window N computes]
    PIN --> P1
    STR --> P1
    P1[Pass 1: one workgroup per active granule<br/>writes a private partial block<br/>no global atomics] --> P2
    P2[Pass 2: reduce partials into 192 bins<br/>64 regions + 128 cube cells<br/>96-bit fixed-point exact sums] --> RES[QueryResult, identical to CPU]
```

- Sums are exact: values are converted to 96-bit fixed point in the shader, so GPU and CPU agree to ≤ 8.7e-16 relative error on every real dataset.
- The same WGSL runs in the browser (`webgpu_proto.html`); `tests/test_shader_sync.py` fails if the copies drift.

### 5.4 SQL (`src/sql/`)

```mermaid
flowchart TB
    Q[SQL text] --> PARSE[DFParser, Postgres dialect<br/>exactly one statement]
    PARSE --> ROLE{role from statement<br/>query/EXPLAIN = reader<br/>INSERT/UPDATE/DELETE = writer<br/>else admin}
    ROLE -- COPY, CREATE EXTERNAL,<br/>SET, too low --> DENY[refused]
    ROLE -- ok --> PLAN[DataFusion logical plan<br/>+ optimizer]
    PLAN --> FP{fastpath.rs:<br/>Aggregate COUNT/SUM/AVG<br/>by region_id or none,<br/>over ts/val ranges,<br/>NaN-free .spdb table?}
    FP -- yes --> K[run CPU or GPU kernel<br/>replace subtree with Values]
    FP -- no --> KEEP[leave subtree]
    K --> EXEC
    KEEP --> EXEC[DataFusion execution<br/>ORDER BY, HAVING, joins,<br/>windows, everything else]
    EXEC --> SCAN[SpeedyTable scan:<br/>base + live segments + live blocks,<br/>zero-copy, pruned by ts/val]
    EXEC --> OUT[Arrow batches -> JSON or pgwire rows]
```

- `provider.rs` exposes a loaded `.spdb` as a DataFusion table without copying (Arrow buffers point into the `ColumnTable`, kept alive by an `Arc`). Filters on `ts` and `val` are pushed down as "inexact": they prune granules, and DataFusion still re-checks rows.
- Live rows (§4.3) are part of table `t` on a server: each query reads one snapshot of them, and the fast path adds them to the kernel result (segments from stored totals).
- `predicate.rs` turns `ts`/`val` comparisons, `BETWEEN` and conjunctions into the kernel's `ts_lo, ts_hi, val_min`, exactly (e.g. `val > 2.0` becomes the next f32 above 2.0). If any term can't be represented exactly, the fast path isn't used.
- `fastpath.rs` also follows DataFusion's shared `CAST(val AS DOUBLE)` projections, and refuses a column merely renamed to `val`.
- Engine limits: `SPEEDYDB_SQL_MEMORY_MB` (default: 75% of physical RAM, the hardware-aware default; DuckDB uses 80%) bounds operator memory; past it, big GROUP BYs spill to disk. The old fixed 4 GB made ClickBench Q33 take 22 s instead of 5.7 s. (There is no `--device` flag since B6: no query runs on the GPU.)
- `COUNT(DISTINCT x)` of integers, with no GROUP BY or one integer group column (`src/sql/distinct.rs`): each input partition puts every (g, x) pair, packed in a u128, into one of 64 hash sets chosen by g; the sets of all inputs merge in parallel and count their own groups. Exact; strings, NULL groups, several groups and other aggregates in the same query stay with DataFusion; past `SPEEDYDB_DISTINCT_MEMORY_MB` (4 GB) the query goes back to DataFusion, which can spill.
- Time-ordered projection: a general-table part ordered by (group, time), whose granules each span most of its time range, can get `part-N.dash.t`, the same index rows ordered by time. It is built in the background once 3 queries (`SPEEDYDB_PROJECTION_AFTER`) would have read at most half the rows from it; an existing file is opened when the part opens. It is kept by the MANIFEST sweep and trashed with its part. `agg` uses it per part when it reads at most half the rows; the table info's `workload` shows queries wanting and using projections.
- Wide top-k over Vortex files (`SELECT * ... ORDER BY k LIMIT n`): each file's best n positions come from a scan with Vortex's `row_index()`, the filter and a top-k sort; the query then reads only those rows. Ties at the n-th key with later sort keys, or a NULL n-th key, fall back to the two-phase rewrite.
- DataFusion settings can be set with `DATAFUSION_*` variables (e.g. `DATAFUSION_EXECUTION_BATCH_SIZE`). 
- Late materialization (`latemat.rs`): `… ORDER BY <column> LIMIT n` (n + offset up to 10,000) over a file table that reads more columns than the filter and sort key runs in two phases: the n-th key from the narrow columns, then the query with `key <= v` (`>=` for DESC, `OR key IS NULL` when NULLs sort first) pushed into the scan. That filter keeps a superset of the top rows, ties included, so the answer is exact; off with `SPEEDYDB_LATE_MATERIALIZE=0`.
- Plan cache (A2): repeated statements skip parsing and planning; fast-path plans are cached as a ready kernel call. DDL and table registration invalidate it; `now()`-style volatile plans are never cached.

### 5.5 General-schema tables (V2, `src/sql/files.rs`)

```mermaid
flowchart LR
    IN[Parquet / CSV / Vortex] --> IMP["speedydb import<br/>--select (fix types)<br/>--part-mb 256"]
    IMP --> PARTS["dir of .vortex parts<br/>new part every ~256 MB<br/>(bounded memory)"]
    PARTS --> REG["--table name=path<br/>(operator only)"]
    PQ[Parquet / CSV as is] --> REG
    REG --> LT[DataFusion ListingTable<br/>VortexFormat: column pruning,<br/>filter pushdown, statistics]
    LT --> DF[same SqlEngine:<br/>roles, plan cache, /sql, pgwire]
```

- `speedydb import <in> <out_dir> [--select "<SQL over src>"] [--part-mb N]` streams the input through DataFusion into Vortex parts; the writer rolls to a new part at the size limit. On ClickBench `hits` (100M rows, 105 columns, 14.8 GB Parquet) that is 44 parts, 12.8 GB, 2.3-2.6 min, **peak 6.0 GB** of memory, against 12.3 GB for the V1 spike's single-file COPY.
- `--table name=path` on `serve`, `sql` and `sql-batch` registers a `.vortex` file, a directory of parts, or Parquet/CSV. SQL still cannot name a path (`CREATE EXTERNAL TABLE` and `COPY` stay refused), so only the operator decides which files are exposed.
- Everything DataFusion does applies: any types, joins, strings, regex, dates, windows. The `.spdb` fast path, GPU kernels and per-granule totals do not apply to these tables yet.
- Feature `vortex` (default on). On Linux one Vortex dependency (`custom-labels`) needs clang/libclang to build; Windows does not.

### 5.6 General live tables (`src/gtable/`, `handoff/general_tables.md`)

Any Arrow schema with declared roles: one **time** column (integer, date or timestamp in any unit), **value** columns (numeric) and **group** columns (any type, any cardinality, dictionary-encoded to u32). `--gtable 'name=DIR;time=..;value=..;group=..;schema=..'` opens or creates one (`schema=` omitted adopts the `.vortex` files already in `DIR`); with `--data-dir`, `POST /t/<name>/create` makes new ones.

```mermaid
flowchart LR
    B[CSV or Arrow IPC batch] --> C[cast to the table schema<br/>index columns: t i64, v f64, g u32]
    C --> W[WAL record: Arrow IPC<br/>group commit, fsync]
    W --> T[in-memory tail<br/>visible to SQL and endpoints]
    T --> ACK[200 OK]
    T -- 2M rows or 2 s idle --> F[fold workers, pipelined:<br/>sort by group then time,<br/>Vortex part + part-N.dash<br/>+ dictionaries + MANIFEST]
    F -- 4+ small parts --> M[merge thread:<br/>streaming k-way merge]
    F --> P[WAL segments before<br/>the boundary deleted]
```

- **Bounded memory:** the tail holds at most `SPEEDYDB_MAX_TAIL_ROWS` (16M) rows; past that, ingest answers 503 "busy" until a fold catches up (clients retry). Folding takes only `Arc` clones under the state lock. The 500M-row run keeps RSS at 2.2–2.5 GB (§9.12).
- **Pipelined folds** (`SPEEDYDB_FOLD_WORKERS`, default a quarter of the cores, 1 to 4; worker w of N folds only when w/N of the tail limit waits unclaimed, so extra folds make large parts, §9.12): a fold claims the tail rows after those earlier folds claimed, sorts and writes without locks (the `.dash` index is written while the Vortex file is), then publishes in claim order, so parts stay in commit order. If one fails, the folds claimed after it abort and the rows are claimable again. Dictionaries are persisted at publish, one writer at a time. Fold, merge, sort and write threads run at nice 10 (`SPEEDYDB_BG_NICE`) so queries win busy cores.
- **Sorted parts:** each part is ordered by (first group column, time) in the group's *value* order (NULL first, numbers by value, strings by bytes; `key_ranks` maps dictionary ids to that order), so a part's Vortex rows and index rows are in the same order. Merges are therefore a **streaming k-way merge**: one ordered scan per part file, unioned, planned by DataFusion as `SortPreservingMergeExec` with no full sort (a test checks the plan). Parts written before this change (sorted by dictionary id) only make a merged file less ordered, never wrong; nothing maps index rows to Vortex rows.
- **Tail totals:** a full 65,536-row tail chunk builds its granule totals on first use (it never changes after), so aggregates during ingest read the tail's totals as they do a part's and scan only the last, partial chunk.
- **Recovery:** parts from `MANIFEST` (written to a temporary file, fsynced, renamed), files not in it deleted, WAL records after its high-water mark replayed. Kill-tested (§8).
- **The index** (`.dash` per part; granule *k* must describe the rows at granule *k*'s place in the part's file, as scans skip by it. So files are read back in one partition and with a declared order, without which scans return batches as they finish; and where a merge left rows of equal group and time on both sides of a border, which index and file may split differently, `DashPart::tied` makes a match keep both sides): 65,536-row granules with time range, per-value sum/min/max/NaN count, and per-group totals when a granule holds ≤ 4,096 groups; then a block directory and the index columns, one compressed block per granule and column (format v2, `SPDASH2`): integers (time, dictionary ids) and floats that are exact decimals (`price` = cents / 100) become frame-of-reference or delta offsets, whichever is smaller: byte-aligned (0, 1, 2, 4 or 8 bytes, lz4 on top only for 4- and 8-byte offsets) or, when it saves at least 15%, **bit-packed** (codec 5: 1–56 bits a value after dividing by the offsets' common divisor, so microsecond timestamps in nanoseconds or prices on a 0.25 tick pack tightly; unpacked with one unaligned 8-byte load per value); other floats keep their bits the same way. Blocks are read with positional reads and decoded in one pass straight into the scan's vectors, which is faster than v1's raw columns from the page cache; a bounded cache of decoded blocks (`SPEEDYDB_DASH_CACHE_MB`, default 256) serves single-row lookups. v1 files (raw columns) are still read. Only granule tables stay in RAM. `agg` (grouped totals over time and `value >= x`, up to two time bucketings = the cube), `viewport` (sorted pages), `find`, `ohlc`, `latest` use it.
- **ASOF from the index:** `asof_join('left', 'right', 'time', 'by')` between two general tables whose `by` is their first group column and whose other needed columns are Float64 value columns reads time, values and group ids straight from both indexes (no Vortex decode, no string hashing; group ids map across the two dictionaries), searches each sorted part's per-key runs in place (the 8 largest; other sources go through one counting sort) and gathers the right columns by match. Tables with NULL or NaN values, other column types, or a projected key column take the column path.
- **SQL:** `GTableProvider` = the Vortex parts (DataFusion ListingTable, filters pushed into the scan) unioned with the tail, at one snapshot. Aggregates the index can answer (COUNT, SUM/MIN/MAX/AVG of one value column, GROUP BY nothing or one group column, WHERE time ranges, `value >=/> x` including after an exact widening cast, `group = k`, `IN`) are replaced by its result (`gtable::sql::rewrite_plan`); NaN/NULL values or integer sums ≥ 2^53 keep the DataFusion plan. Since S2 the rewrite also takes several value columns and `a*x+b` of them (SUM = a·sum + b·count, MIN/MAX swapped for a < 0), `COUNT(col)`, VAR/STDDEV (`.dash` v3 stores each granule's mean and M2, merged with Chan's formula), `COUNT(DISTINCT g)` on a group column, and `GROUP BY date_bin(INTERVAL, time[, origin])` with or without the group column (origin-aligned time buckets). Aggregations pick a dense array, one hash map or 64 hash partitions merged in parallel by cell count, and give the query back to DataFusion past the memory budget.
- **Scans skip granules** (`Pruning` in `gtable/sql.rs`): time comparisons, group keys (=, IN, OR) and value ranges are checked against each granule's statistics, plus optional per-granule Bloom filters (`bloom=col`, equality) and trigram Blooms (`ngram=col`, `LIKE`) kept as side files (`<part>.c<col>.bloom|ngram`, built in the background, rebuilt per new file). A part with no possible match is dropped; when at least half of a part's granules go, the rest are read as a Roaring row selection (Vortex `VortexAccessPlan`). `SPEEDYDB_NO_PRUNE=1` turns it off.
- **SAMPLE BY** (`src/sql/sample_by.rs`): `SAMPLE BY n{U,T,s,m,h,d} [FILL(NULL|PREV|LINEAR|const, …)] [ALIGN TO CALENDAR]` on a general table becomes `GROUP BY date_bin(.., epoch)` with the other selected columns as keys; the fill runs on the result per key, then ORDER BY / LIMIT. `vwap(p, s)`, `first(x)`, `last(x)` are macros (sum(p·s)/sum(s), first_value/last_value by time).
- **EXPLAIN:** `POST /sql?explain=1` (and `EXPLAIN-JSON` lines in `sql-batch`) return how a query ran: index answers with granule counts, `.dash` bytes, block-cache hits, granules skipped and the physical plan with metrics.

### 5.7 Trading operators

- `SELECT ... FROM asof_join('left', 'right', 'time' [, 'by'])`: every left row with the last right row of the same key at or before its time (NULLs when none; NULL keys or times match nothing; clashing right names get `right_`). Reads only the projected columns, maps keys in parallel, groups the right side with a parallel counting sort and binary-searches per left row.
- OHLC (`SAMPLE BY`) and LATEST BY through `/t/<n>/ohlc` and `/t/<n>/latest` (index), or SQL (`date_bin`, `first_value/last_value ... ORDER BY ts`).
- Binary ingest: `POST /t/<n>/ingest` with `Content-Type: application/vnd.apache.arrow.stream`; timestamps in ns are i64 end to end.

---

## 6. Serving and security

```mermaid
flowchart LR
    REQ[HTTP request] --> H{Host header is<br/>the bound loopback<br/>address?}
    H -- no --> E421[421]
    H -- yes --> O{Origin on<br/>allow-list<br/>or absent?}
    O -- no --> E403[403]
    O -- yes --> OPT{OPTIONS?} -- yes --> CORS[CORS preflight]
    OPT -- no --> A{bearer token<br/>maps to a role?<br/>/ws: ?token=}
    A -- no, and not /health --> E401[401]
    A -- yes --> CAP{connection<br/>cap ok?}
    CAP -- no --> E503[refused]
    CAP -- yes --> ROUTE["route: / /health /viewport /find /sql /brush /ingest /metrics /ws"]
```

- Tokens come from the OS random generator into `<file>.tokens` (mode 0600 on Unix; the maintainer profile's permissions on Windows) on first `serve`, one per role (reader < writer < admin), at least 32 characters, compared in constant time. A role is never taken from a client-supplied header.
- `serve` listens on loopback only unless `--allow-remote` is given. That turns TLS on for HTTP, WebSocket, pgwire and the line protocol (`src/net.rs`, rustls): unencrypted connections from other computers are refused, programs on the same computer may connect either way. The certificate is made on first use next to the tokens (`speedydb-cert.pem`, its key readable by the owner only), or given with `--tls-cert`/`--tls-key`; `--no-tls` is for a private tunnel or a TLS proxy in front. `--allow-origin` must list each origin; `*` is refused.
- Limits: 64 HTTP connections, 64 WebSocket clients, 32 pgwire connections, 15 s HTTP socket timeouts, 10 s pgwire handshake timeout, 8 KiB header lines, 64 headers.
- pgwire asks for a cleartext password (= token) and checks the role per statement through `SqlEngine`.

| Endpoint | Does |
| :--- | :--- |
| `GET /` | The dashboard page (`demo/dashboard.html`, embedded), with a strict CSP |
| `GET /health` | Liveness, no auth; `rows` and `tail_rows` of all tables, `tables`, `default_table`, `durable` |
| `GET /viewport?offset&limit[&sort=val\|ts\|<column>][&desc=1]` | The default table's rows for the grid's window, in its column order: storage order, or sorted at any offset from the table's grid (a cached sort permutation over its parts merged with the newer parts and the tail, `gtable/grid.rs`) |
| `GET /find` | 410 Gone (it returned row positions of the retired engine); use `/t/<name>/find` or SQL |
| `POST /sql` | One SQL statement → JSON `{columns, rows, fast_path_aggregates, tag}` |
| `POST /brush` | `ts_lo,ts_hi,val_min,bins` → the default table's `/t/<name>/brush` (per-part histograms cached), broadcast to `/ws` and `/t/<name>/ws` |
| `POST /ingest` (admin) | The default table's `/t/<name>/ingest`: CSV in its column order, durable before the answer, all-or-nothing per batch; ingest notices coalesced to `/ws` every 50 ms |
| `GET /metrics` | Per-endpoint requests, errors, mean/p50/p95/p99/max, slow requests, memory, ingest totals |
| `GET /ws` | WebSocket: live tile updates (crossfilter) and ingest events |
| `GET /tables`, `/t/<name>/info` | General tables: rows, parts, tail, granules, group counts, folds, merges |
| `POST /t/<name>/create` (admin), `POST /t/<name>/ingest` (admin) | Create a general table (`--data-dir`); append a CSV (`?header=1`) or Arrow IPC batch, durable before the answer; 503 when the tail is full |
| `GET /t/<name>/agg`, `viewport`, `find`, `ohlc`, `latest` | Dashboard operations from the general table's index (§5.6–5.7); `viewport` takes `sort=none` (storage order) and pages past row 100,000 from the grid |

**Several users (Sprint 6).**

| Setting | Default | Effect |
| :--- | :--- | :--- |
| `SPEEDYDB_QUERY_TIMEOUT_MS` | 300,000 (0 = none) | Query cancelled with `query cancelled after ...` |
| `SPEEDYDB_MAX_HEAVY_QUERIES` | half the cores | Queries DataFusion must execute wait for a slot; index and fast-path answers never wait |
| `SPEEDYDB_MAX_QUERIES_PER_USER` | 16 | In-flight `/sql` and `/t/...` reads per user (429 beyond); ingest is not counted |
| `SPEEDYDB_MAX_JSON_ROWS` | 1,000,000 | Larger answers must ask for Arrow |
| `SPEEDYDB_MAX_EXPORT_MB` | 8,192 | Largest answer (bytes of the rows) |
| `SPEEDYDB_SQL_MEMORY_MB` | 75% of RAM | Operator memory; big GROUP BYs spill |

- Per-user tokens: the token file holds `<role> <token> [user]`; `speedydb token add <file> <role> <user>` prints a new token, `speedydb token revoke <file> <user>` removes them (restart to apply).
- Answers are gzipped when the client sends `Accept-Encoding: gzip` (≥ 1 KB); `/sql` with `Accept: application/vnd.apache.arrow.stream` streams Arrow IPC. The Python client (`pip install ./python`) uses both.
- Remote access without opening a port: Tailscale (`tailscale serve`) or Cloudflare Tunnel with Cloudflare Access in front; see `handoff/general_tables.md`.

---

## 7. Browser side

```mermaid
flowchart LR
    subgraph Browser
        G[SpeedyGrid canvas<br/>ratio-mapped virtual scroll<br/>beyond ~16M px]
        A[hidden table role=grid<br/>visible rows only, for<br/>screen readers]
        WG[WebGPU page<br/>same WGSL kernels]
        WA[wasm32 core + OPFS]
    end
    G -- fetchViewport offset, limit --> V["/viewport"]
    G -- Ctrl+F --> FI["/find"]
    WG -- brush --> BR["/brush"] --> WS["/ws broadcast"]
    G --- A
```

The grid draws only visible rows on a canvas and asks the engine for exactly those rows, which is how it avoids the DOM cost of AG Grid / DevExpress-style grids on 10M–100M-row tables.

---

## 8. Testing

| Suite | What it proves | Latest result |
| :--- | :--- | :--- |
| `cargo test --release` | Codecs and readers, WAL, auth, SQL roles and plan cache, metrics, Vortex import answers = Parquet answers, late materialization = plain plans, general tables (ingest, fold, reopen, merge, SQL vs a reference, index operations vs brute force, ASOF JOIN vs brute force, NULL keys, NaN under value filters, adoption, grid pages vs a full sort), server endpoints over the default table | 60 / 60 (B6b, December 24) |
| `tests/test_differential.py` | The same SQL through SpeedyDB (index rewrite and `--no-fast-path`) and DuckDB on awkward data: NaN, negatives, huge sums, 1 row, granule + 1; the `.spdb` served as general table `t` | Pass (5 datasets × 20 queries) |
| `tests/test_sql_fuzz.py` | Random SQL three ways: index rewrite, pure DataFusion, DuckDB, over the general table | 6,000 / 6,000 agree (2k per dataset), ~38% from the index (December 24) |
| `tests/live_crash_test.py` | `serve <file.spdb>` killed with SIGKILL while clients `POST /ingest` (the default table); after restart, through SQL: every acknowledged batch present and whole, nothing invented, `/health` = SQL | 8 / 8 kills (525k rows, December 24) |
| `tests/gtable_crash_test.py` | `serve --data-dir` killed with SIGKILL while clients ingest into a general table (6 columns, small fold thresholds so folds and merges happen); after restart: per-batch counts and sums through SQL, `/info` and `/agg` totals | 8 / 8 kills (605k rows, 81 folds, 15 merges, December 24); earlier 20 / 20 and `--scale 100` 8 / 8 |
| `tests/fault_test.py` (R1) | Exact faults through `src/fault.rs`: aborts before/after a WAL fsync, between a fold's files and its dictionaries / MANIFEST / WAL pruning, between a merge's files and its MANIFEST, inside `CREATE TABLE` and `DROP TABLE`; injected EIO/ENOSPC on WAL fsync, WAL write, MANIFEST and part writes; zeros and garbage after the last WAL record; a real full disk (`--full-dir` on a 48 MB tmpfs). Writes go through `/ingest` and SQL `INSERT`; after each fault: every acknowledged batch present and whole, index totals = SQL totals, writes continue | 18 / 18 scenarios (December 24); two more inside `ALTER TABLE` since December 31 |
| `tests/test_importer.py`, `test_core.py`, `test_shader_sync.py` | Importer output through SpeedyDB SQL = DuckDB, Python prototypes, shader copies identical | Pass |

`tests/crash_test.py` (the `storage::Table` writer killed during `ingest`) was retired with that writer in B6b; `gtable_crash_test.py` covers durability of the engine that remains.

Everything runs in the `speedydb-test` Docker image (Rust + clang + DuckDB): `scripts/test_all.sh`.

**Native Windows** (laptop, cross-built with mingw-w64, run natively, before the live-row work; not re-run since): 68/68 Rust tests with the GPU required (Intel integrated GPU), 32/32 pytest, crash test 50/50 with a portable kill, GPU = CPU answers on DX12 and Vulkan, server with live ingest and `/metrics`. `scripts/test_all.ps1` runs the suite; `scripts/home_pc_run.ps1` runs suite + all benchmarks on the home PC.

---

## 9. Benchmarks

### 9.0 V2 on the home PC (28 December 2026)

Ryzen 7 5700X (8 cores, 16 threads), Docker with 15.6 GB, data on a 5,400 rpm SMR hard disk (Seagate ST4000DM004, 63-104 MB/s through Docker's disk image). ClickBench, 43 queries, 99,997,497 rows sorted by ClickBench's key, all with text codes. Every answer checked against DuckDB: **no wrong answers** in any run. Results: `bench_results/v2/desktop-5700x/`.

**Warm repeats** (best of two repeats in one long process; each format run alone, taking turns):

| Run | SPB | Vortex | DuckDB | SPB faster than Vortex on | than DuckDB on |
| :--- | ---: | ---: | ---: | ---: | ---: |
| `fair_run1` (round 4) | **53.1 ms** | 112.8 ms | | 43 | |
| `fair_run2` (+ live SPB parts, ALP) | **54.2 ms** | 109.6 ms | | 43 | |
| `fair_run3` (+ MIN/MAX change) | **56.3 ms** | 114.9 ms | 109.4 ms | 40 | 35 |

SPB is about **2.0x faster than Vortex and 1.9x faster than DuckDB** warm, no query more than 20% slower than Vortex. Still behind DuckDB warm: Q8, Q38, Q42. `fair_run3` used a quick build (no LTO) by mistake; both formats ran on it.

**Cold first runs** (ClickBench's rule: a fresh process, page cache dropped before each query; each arm twice, taking turns, best kept):

| Run | SPB | Vortex | Ratio | SPB faster on | >20% slower |
| :--- | ---: | ---: | ---: | ---: | :--- |
| `round4/cold3` (round 4) | 4,760 ms | 6,596 ms | 1.39x | 40 | |
| `round4/cold_final` (quick build) | 3,139 ms | 3,749 ms | 1.19x | 37 | none |
| **`round4/cold_zstd`** (optimized build, reference) | **2,935 ms** | 3,863 ms | **1.32x** | 38 | none (slower at all: Q13, Q14, Q15, Q31, Q33, by 1.5-7%) |

On this disk cold time follows bytes read (bytes ratio 1.22, time ratio 1.19 in `cold_final`): SPB reads 15-20% fewer bytes on most queries and 1.6-3.2x fewer on top-10 queries (Q24-Q27). The same setting moves about 20% between runs, so cold figures need two runs. About 41-56 MB of every cold query is the program's own code, the same for both formats.

**First runs inside one long process** (`fair_run`): 1.29x, 1.54x and 1.61x over three runs. Which queries miss changes with the order of runs (what the queries before left in a cache smaller than the table), so the bar's first-run rule is judged by the cold test above.

**Size and ingest:**

| | SPB | Vortex |
| :--- | ---: | ---: |
| ClickBench table on disk | 15 GB (1.004x) | 15 GB |
| Live ingest, rows/s, pairs taking turns (`gtable_ingest_compare`) | 863K, 902K, 807K, 799K, 674K; 919K at 10M rows | 979K, 965K, 832K, 477K, 240K; 896K |
| Fold write, 2.08M rows | 123-188 ms | 221-240 ms |

Ingest is level within this disk's fsync noise. Import time has not been compared yet.

**Against the retire bar on this PC:** repeats pass (2.0x, slower on 3 of 43, the most the bar allows). Cold first runs pass the 1.3x and the 20% rules (1.32x, none more than 20% slower) but **not "at most 3 slower"**: 5 queries are 1.5-7% slower (the SearchPhrase group-bys Q13-Q15, and Q31 and Q33), and 1.32x is close enough to the line that a second run is needed. Files pass, ingest is about level, suites pass with SPB live parts. Open: the laptop run, the 1,000-kill rerun, import time, and the retire steps (`speedydb convert`, SPB as default).

**29 December update** (`round5/`): a third cold run gave 1.22x, faster on 38 and slower on a different five (Q9, Q10, Q12, Q15, Q31), so "at most 3 slower" is still open and partly decided by this disk's noise (the same arm moves up to 20% between runs). The **1,000-kill run passes** with SPB live parts (1,000 kills, 9,466 acknowledged batches, every row present), as do 100 kills at 100x data, the fault suite and the Python suite with 2,000 random queries. **Import:** the SPB writer now encodes up to 8 blocks at once in the background while the input is read on its own task and finished parts are written by a helper: the full import takes **412 s against Vortex's 414 s** on a rested disk (803 s before), with the same answers. Ingest stays level. Open: the laptop run, the cold "at most 3 slower" rule, and SPB as default.

**29 December, evening** (`round6/`): the top-k cut and the new text-dictionary layout (§0.3) are kept: warm Q39 1.41x and Q25 1.37x faster, the seven queries DuckDB still won warm 1.22x faster together, all 43 queries 48.3 to 46.3 ms; cold level on text queries once both layouts were written the same way. Costs: dictionaries 5.6% bigger (table 1.1%), import 2-5% slower. Details: `PLAN_PHASE3_FASTEST.md`, Round 5 item 3.

Earlier home PC runs (V2 on Vortex against DuckDB, 26 December): V2 147 and 171 ms against DuckDB 104 and 110 ms (`run1`, `run2`); Phase 3 run 4: SPB 56.7, DuckDB 122.4, Vortex 117.3 ms (`phase3_run4`).

### V1 benchmarks (§9.1-9.15)

All on an Intel Core Ultra 7 255U laptop (31.5 GB RAM), Docker Linux (15 GB VM), hot runs. Every SpeedyDB result is verified against DuckDB (1.5.3 for the kernel tests, 2.0.1 for ClickBench and TAQ). GPU numbers here are software Vulkan (`llvmpipe`) and are **not** reported as GPU speed; the RX 580 run (`scripts/home_pc_run.ps1`) is pending.

**Scorecard: SpeedyDB, DuckDB and ClickHouse side by side** (laptop, Docker, December 23, after `PLAN_BEST.md` P1–P6). DuckDB 2.0.1 (1.5.3 for the older dashboard rows), ClickHouse 25.8 in its own container on the same laptop; ClickHouse's numbers are from its runs earlier the same week (it was not re-run after P1–P6), the others from today. Every SpeedyDB answer is checked against DuckDB (and ClickHouse where it ran); none differ. Lower is better unless marked ↑.

*Dashboards and grids*

| Workload | SpeedyDB | DuckDB | ClickHouse | Best |
| :--- | ---: | ---: | ---: | :--- |
| hits 100M rows, full scan + group, stored totals (§9.1, §9.9) | **1.95–3.5 ms** | 316–346 ms | 716 ms | SpeedyDB, 100–300× |
| Same, plain row scan, no stored totals (§9.9) | **65.7 ms** | 316 ms | 716 ms | SpeedyDB, 5–11× |
| Same through SQL, plan cache (§9.2) | **39.3 ms** | 258 ms | — | SpeedyDB, 6.6× |
| 10% / 1% time slice (§9.9) | **0.34 / 0.15 ms** | 32.3 / 12.4 ms | 102.5 / 42.3 ms | SpeedyDB |
| Cube year × band / by region (§9.9) | **3.5 / 2.2 ms** | 371 / 217 ms | 743 / 415 ms | SpeedyDB |
| Concurrent dashboard queries, 16 clients ↑ (§9.11) | **2,543 QPS** | — | 8.7 QPS | SpeedyDB |
| Grid page at row 1M, sorted (§9.7) | **0.74 ms** | 954 ms | — | SpeedyDB |
| Grid over 100M rows in the browser, JS heap (§9.8) | **1.5 MB** | (AG Grid: 1,971 MB at 5M rows) | — | SpeedyDB |

*General SQL: ClickBench, 43 queries, full 105-column hits (§9.6)*

| | SpeedyDB, sorted by CH's key | SpeedyDB, unsorted | DuckDB (Parquet) | ClickHouse (MergeTree) | Best |
| :--- | ---: | ---: | ---: | ---: | :--- |
| Geometric mean, hot | **307 ms** | 390 ms | 574 ms | 419 ms | SpeedyDB |
| Fastest of the three on (of 43) ↑ | **22** | | 8 | 13 | SpeedyDB |
| Storage | **11.4 GB** (+ 0.44 GB index if a general table) | 12.8 GB | 14.8 GB | 14.5 GB | SpeedyDB |

ClickHouse still wins: UserID point lookup (Q20, 12 vs 57 ms), `LIKE '%google%'` + GROUP BY (Q22, 0.28 vs 1.08 s), plain full-column sums (Q2–Q4, Q30, 1.4–1.7×), `COUNT(DISTINCT UserID)` (Q5, 0.78 vs 1.03 s). DuckDB wins a few of the largest GROUP BYs and `SELECT *` top-10.

*Ingest (durable means fsync before the acknowledgment)*

| Workload | SpeedyDB (fsync) | DuckDB | ClickHouse, fsync | ClickHouse, default (no fsync) | Best |
| :--- | ---: | ---: | ---: | ---: | :--- |
| Short bursts, 16 clients × 10k rows ↑ (§9.11) | **13.6M rows/s** | — | 2.04M | 5.96M | SpeedyDB |
| Small batches, 16 clients × 100 rows ↑ (§9.11) | **355k rows/s** | — | 25k | 109k | SpeedyDB |
| Sustained 150M rows, 4-column table ↑ (§9.11) | **9.64M rows/s** | — | 1.10M | 3.23M | SpeedyDB |
| Sustained 500M rows, 5-column general table, sorted parts ↑ (§9.12) | 1.8–3.4M rows/s | — | 1.10M | 2.47M | SpeedyDB vs fsync; mixed vs no fsync |
| Insert p99 in that run | 0.26–0.89 s | — | **0.28 s** | **0.17 s** | ClickHouse |
| Dashboard query during that ingest, p50 / p99 | 53–61 / 290–459 ms | — | **36 / 156 ms** | 138 / 401 ms | ClickHouse (fsync) |
| Peak memory in that run | 3.0–4.5 GB | — | **2.2 GB** | **2.2 GB** | ClickHouse |
| Disk for those 500M synthetic rows | 1.0–1.5 GB | — | **0.07 GB** | **0.08 GB** | ClickHouse (data repeats 8 bodies) |
| Arrow ingest, quotes / trades ↑ (§9.13) | 1.47–1.84M / 1.55–2.38M | — | — | **2.01M / 2.82M** | ClickHouse (without fsync) |
| Restart after a kill | 1.5 s, every acknowledged row (kill tests 20/20, 8/8 at 100x) | — | — | — | |

*Trading: 5M trades × 20M quotes, 500 symbols (§9.13)*

| Workload | SpeedyDB | DuckDB | ClickHouse | Best |
| :--- | ---: | ---: | ---: | :--- |
| ASOF JOIN + 5 aggregates | **375 ms** | 2,259–2,826 ms | 849 ms | SpeedyDB, 2.3× over ClickHouse |
| OHLC per minute, one symbol | **6.3 ms** | 27–35 ms | 14.9 ms | SpeedyDB |
| LATEST BY symbol | **2.7–5.2 ms** | 327–401 ms | 168 ms | SpeedyDB |

*Other*

| Workload | SpeedyDB | Notes |
| :--- | ---: | :--- |
| Dashboard p99 while 12 clients run heavy ClickBench queries (§9.14) | 59–62 ms | dashboard queries never queue behind heavy ones |
| 100M rows to Python as Arrow (§9.14) | 2.8 s | 35.8M rows/s, no JSON |

**Latest full run (24 December 2026):** ClickBench unsorted **370 vs 606 ms** geomean (SpeedyDB faster on 30 of 43); both sorted by the same key, **DuckDB leads 207 vs 315 ms** (DuckDB faster on 36); fair_sql over general tables faster on 15 of 25; dashboard gate passed (all answers equal; brush p99 1.7 ms). Details in §9.2 and §9.6.

**Where it stands.** SpeedyDB is fastest on dashboards, grids, trading operators, short and small-batch durable ingest, and now on ClickBench overall (geomean and most first places), with the smallest storage on real data. ClickHouse still leads in long sustained ingest into the sorted general table: steadier insert latency, lower query p99 while ingesting, less memory, and far less disk on the repetitive synthetic set. It also leads on point lookups, `LIKE` over URLs, plain column sums and `COUNT(DISTINCT)`. DuckDB wins a few of the largest GROUP BYs. QuestDB is not measured yet (P7). GPU numbers are software Vulkan and not reported as GPU speed.

### 9.1 Kernel vs DuckDB native (fair methodology, `bench_results/fair/`, `bench_results/a1/`)

DuckDB is timed on a query that returns exactly what SpeedyDB returns (region totals + cube cells, one pass).

**With per-granule totals (A1, current):** a granule fully inside the query range answers from its stored per-region count and sum (~784 B per granule, 9.1 MiB for 100M rows), so only the edge granules are read.

| hits, 99.997M rows | Full scan | 10% slice | 1% slice | High-value | Year × band cube | Region cube |
| :--- | ---: | ---: | ---: | ---: | ---: | ---: |
| SpeedyDB (A1) | **1.95 ms** | **0.24** | **0.11** | 31.6 | **3.26** | **2.03** |
| DuckDB native | 345.5 | 35.8 | 13.9 | 139.3 | 352.2 | 198.1 |
| Speed-up | 177× | 147× | 131× | 4.4× | 108× | 98× |

The other datasets show the same pattern (NYC Taxi full scan 0.065 vs 10.2 ms, GHCN 0.31 vs 54.3, BLS 0.20 vs 25.7; `bench_results/a1/`). `high_val` (`val >= 1`) is the exception: almost no granule is fully inside a value filter, so it scans rows (4.4×). These are cache-friendly queries by design; the lead is the stored totals plus zone maps, not raw scan speed.

**Before A1 (row scans only), for reference:**

| Dataset | Rows | Full scan | 10% slice | 1% slice | High-value | Year × band cube | Region cube |
| :--- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| NYC Taxi Jan 2023 | 3.07M | 4.63 vs 12.90 ms (2.8×) | 1.26 vs 9.60 (7.6×) | 0.26 vs 5.72 (22×) | 2.03 vs 6.77 (3.3×) | 3.97 vs 10.59 (2.7×) | 2.88 vs 4.97 (1.7×) |
| GHCN 2023–24 TMAX | 8.81M | 10.30 vs 38.41 (3.7×) | 1.56 vs 4.69 (3.0×) | 0.16 vs 5.39 (34×) | 3.55 vs 9.82 (2.8×) | 6.80 vs 38.49 (5.7×) | 5.64 vs 12.22 (2.2×) |
| BLS AllCESSeries | 8.01M | 5.62 vs 21.27 (3.8×) | 1.11 vs 8.15 (7.3×) | 0.12 vs 5.70 (48×) | 5.15 vs 11.19 (2.2×) | 6.52 vs 22.82 (3.5×) | 5.23 vs 12.43 (2.4×) |
| ClickBench hits | 99.997M | 45.7 vs 258.1 (5.6×) | 7.90 vs 30.49 (3.9×) | 5.18 vs 11.22 (2.2×) | 33.7 vs 122.8 (3.6×) | 61.3 vs 295.8 (4.8×) | 47.2 vs 154.1 (3.3×) |

```mermaid
xychart-beta
    title "ClickBench hits 100M rows: ms, lower is better (SpeedyDB kernel vs DuckDB native)"
    x-axis ["full", "10%", "1%", "high_val", "cube year", "cube region"]
    y-axis "ms" 0 --> 300
    bar [45.7, 7.9, 5.18, 33.7, 61.3, 47.2]
    bar [258.1, 30.49, 11.22, 122.8, 295.8, 154.1]
```

Reading it honestly: without stored totals the lead was 2–6× on dashboard filter + group + cube queries and about 1.5× on plain aggregates; the 20–48× figures on tiny slices mostly measure DuckDB's fixed per-query cost.

### 9.2 The same queries through SQL (`bench_results/fair/sql_overhead.json`)

**Latest (24 December 2026, LTO build, `bench_results/fair/20261224/`)**: SQL over the general tables (`.spdb` imported as general tables), median of 5, ms, SpeedyDB / DuckDB, all answers equal; time projections warmed first (`SPEEDYDB_PROJECTION_AFTER=1`, 300 query rounds), as a dashboard would after its first minutes.

| Dataset | Full scan | 10% slice | 1% slice | High-value | Year × band cube | Region cube |
| :--- | ---: | ---: | ---: | ---: | ---: | ---: |
| NYC Taxi | **5.0** / 6.0 | 7.0 / **4.3** | 4.1 / **2.8** | 7.7 / **4.1** | **3.6** / 8.8 | **2.2** / 4.8 |
| GHCN | **16.6** / 24.5 | **2.7** / 3.9 | **2.4** / 2.5 | 13.2 / **8.4** | **18.9** / 24.6 | **2.2** / 12.4 |
| BLS | 22.7 / **13.7** | **2.4** / 3.8 | 2.6 / **2.5** | 19.6 / **8.9** | 22.3 / **14.4** | **1.9** / 10.6 |
| hits 100M | **12.7** / 322 | **11.6** / 39.8 | **5.8** / 14.1 | **66** / 153 | **31** / 314 | **3.0** / 176 |

(GHCN 0.1% slice: 2.4 vs **1.9**.) Faster on 15 of 25. Time projections were built for GHCN (2 of 2 parts) and BLS (1 of 2); they took the BLS 10% slice from 16.4 to 2.4 ms and the GHCN 1% slice from 5.9 to 2.4 ms. NYC (one part already in time order) and hits got none, by the cost rule. DuckDB still wins NYC slices, value filters on the three small sets, and BLS full scan and year cube: those scan every row of a 3–9M-row table, where DuckDB's vectorised scan is 1.5–2× faster than the general table's granule decode.

**Earlier (kernel shape through SQL):**

Median of 15. "SQL + fast path" includes parsing, planning, the rewrite and Arrow output.

| Dataset | Query | Kernel | SQL + fast path | DataFusion only | DuckDB |
| :--- | :--- | ---: | ---: | ---: | ---: |
| NYC Taxi | full | 4.63 | 4.81 | 8.44 | 12.90 |
| NYC Taxi | 1% slice | 0.26 | 1.02 | 2.91 | 5.72 |
| GHCN | full | 10.30 | 7.32 | 22.30 | 38.41 |
| GHCN | 0.1% slice | 0.05 | 1.10 | 2.56 | 2.30 |
| BLS | full | 5.62 | 5.91 | 18.13 | 21.27 |
| BLS | 1% slice | 0.12 | 0.79 | 2.63 | 5.70 |
| hits | full | 45.69 | 39.60 | 275.84 | 258.05 |
| hits | high_val | 33.66 | 33.36 | 163.85 | 122.78 |

SQL through SpeedyDB beats DuckDB on all 17 dashboard queries measured; the fast path is 1.9–7× faster than DataFusion alone.

**With the plan cache (A2, current, `bench_results/a2/`):** repeated statements skip parsing and planning. hits full scan 39.3 ms (DuckDB 258.1, 6.6×); NYC Taxi 1% slice 0.16 ms (DuckDB 5.72, 36×); GHCN 0.1% slice 0.054 ms (DuckDB 2.30, 43×). The fixed SQL cost on a cache hit is now below 0.1 ms.

### 9.3 Compression (lossless, 4 columns)

| Dataset | Rows | SPDB0001 raw | Compressed | Ratio |
| :--- | ---: | ---: | ---: | ---: |
| NYC Taxi Jan 2023 | 3,066,766 | 46.8 MB | 8.0 MB (SPDB0003) | 5.83× |
| GHCN 2023–24 | 8,805,569 | 134.4 MB | 51.0 MB (SPDB0003) | 2.64× |
| BLS AllCESSeries | 8,005,586 | 122.2 MB | 65.9 MB (SPDB0003) | 1.85× |
| ClickBench hits (mapped) | 99,997,497 | 1,526.2 MB | 198.2 MB (SPDB0004) | 7.70× |

Parquet zstd is still 1.4–1.7× smaller on the three smaller datasets. Decode runs at 0.7–1.2 GB/s with CRC checks.

### 9.4 Ingest durability

Crash test (SIGKILL during `ingest --ack`, 400k rows, random batch sizes): 200/200 iterations, 6,533 acknowledged batches verified in the latest run; an uninterrupted ingest of 400k rows with fsync takes about 150–220 ms. Durable live rows through the server have their own kill test and numbers (§9.10, §9.11).

### 9.5 GPU kernels (software GPU only so far, `bench_results/k1/`)

Radix sort of a whole column, GPU (lavapipe) vs CPU (rayon): NYC Taxi 3.07M rows 862 vs 21 ms; hits 100M rows CPU 259 ms (`ts`) / 791 ms (`val`), GPU refused by lavapipe's 128 MB binding limit. A software GPU says nothing about the RX 580; (`kernels-bench`, retired in B6, reported both.)

### 9.6 ClickBench: 43 queries on the full hits table (`bench_results/clickbench/`)

**Latest run (25 December 2026, after the adaptive radix GROUP BY; `laptop-ultra7-docker-20261225*`, `laptop-ultra7-native-20261225.json`).** All three engines in Docker on the same laptop the same night; DuckDB in its own table sorted like SpeedyDB's parts; ClickHouse 25.8 MergeTree (ClickBench's table, 5 parts). Best of the night's two runs per engine (a no-LTO and an LTO SpeedyDB build gave the same geomean, 260 vs 261 ms). SpeedyDB answers: 0 different.

| | SpeedyDB | DuckDB 2.0.1 (sorted table) | ClickHouse 25.8 |
| :--- | ---: | ---: | ---: |
| Geometric mean | 249 ms | **194 ms** | 348 ms |
| Total | 57.6 s | **56.1 s** | 106.4 s |
| Fastest of the three on | 10 | **29** | 4 |

- **DuckDB is still ahead, about 1.28× on the geomean.** Since 24 December SpeedyDB went 315 → 260 ms in Docker (−17%); DuckDB stayed at about 205 ms.
- **The radix GROUP BY (§10.1) turned Q16 and Q36 into wins:** Q16 1177 → 739 ms (DuckDB 943), Q36 1317 → 737 ms (DuckDB 757). Measured on and off the same night: Q16 ~870 vs ~1380 ms, Q36 ~670 vs ~1160 ms.
- **SpeedyDB wins:** string filters (Q21 487 vs 1363 ms, Q29 regex 8.5 vs 14.2 s), Q7, Q15, Q16, Q26, Q32, Q33, Q36, Q39.
- **DuckDB wins by 2× or more:** point lookup Q20 (36 vs 9 ms), top-k `SELECT *` Q24 (243 vs 58 ms), small queries Q2, Q8, Q27, Q38, Q41 (scan and decode cost: `AVG(UserID)` spends 80 of its 94 ms reading the column, even with no cast). Large GROUP BYs on (integer, string) keys, Q17–Q19: 1.3–1.9×.
- **Against ClickHouse:** SpeedyDB is faster on 30 of 43. ClickHouse here runs in a 15 GB Docker VM; on server hardware it would do better, so this is not a general ranking.
- **Native Windows, SPB, 31 December 2026** (laptop, plugged in, Docker closed; `bench_results/v2/laptop-ultra7/windows/`). SPB files are mapped into memory on Windows too, as on Linux (`SPEEDYDB_SPB_MAP=off` reads them with copies): repeats 63.8 to 51.9 ms (1.23x, stop line 1.1x), first runs 84.5 to 76.9, `LIKE` scans up to 3x. Eight queries looked over 10% slower in that run; with both ways side by side none was. DuckDB: 206.5 ms with a fresh process per query, 387.9 in one long process (it slows down as the process gets older, as noted below). SpeedyDB faster on 43 of 43; answers equal in the side-by-side run. Joins, side by side: TPC-H 197.4 against 233.1 ms (sum 8.15 against 6.81 s: Q18 3.1 against 1.2), JOB 70.3 against 109.2.
- **QuestDB 10.4.0, native Windows** (`questdb_1`, `questdb_2`): the table is in the README. Misses to work on, in this order: `LATEST ON` over a whole table (55x), top 20 by time behind a filter (5-8x), `SAMPLE BY 1h` totals (3x), GROUP BY of two text keys with a computed value (2x). SpeedyDB also closes the HTTP connection after every answer (about 0.5 ms a request); QuestDB keeps it.
- **Native Windows, earlier, on Vortex** (SpeedyDB LTO build, no Docker): geomean **185 ms**. DuckDB 2.0.1 could not be measured fairly natively: in one Python process it slows down query after query (Q21: 0.84 s in a fresh process, 12 s mid-run; Q34 7.4 → 11.0 → 12.7 s on three repeats with nothing else running, no CPU throttling, no paging). So the cross-engine comparison above is the Docker one.
- Q24 in detail (native): finding the 10th EventTime with DataFusion's dynamic top-k filter takes 65–120 ms, the bounded row-ID pass ~30 ms, fetching the 10 rows' 105 columns ~35–40 ms. Without the bound, phase 1 takes 0.9–1.3 s. Leaving files with no selected row out of phase 2 saved nothing (the cost is decoding the selected rows' chunks), so it was not kept.
- Docker suites the same night: 25 Python tests, every fault scenario (disk_full passes alone; inside the full run it timed out while a 20-minute LTO build shared the CPU), 20 + 8 kill tests: all pass. Native: 95 tests pass.

**Previous run (24 December 2026, LTO build, after COUNT(DISTINCT) sets, row-ID top-k, sub-granule zones and time projections; `laptop-ultra7-docker-20261224*`).** Answers: 0 different in both runs.

| | SpeedyDB | DuckDB 2.0.1 |
| :--- | ---: | ---: |
| **Unsorted** (SpeedyDB Vortex import, DuckDB on Parquet): geometric mean | **370 ms** | 606 ms |
| Unsorted: total / faster on | **62.2 s** / **30** | 75.7 s / 13 |
| **Both sorted by ClickHouse's key** (DuckDB in its own sorted table, `--duckdb-sorted-db`): geometric mean | 315 ms | **207 ms** |
| Sorted: total / faster on | 57.2 s / 7 | **54.2 s** / **36** |

The sorted comparison is the fair one for sorted data, and **DuckDB wins it**. Its sorted native table prunes `CounterID = 62` with row-group statistics, answers Q1 from metadata (0.8 ms) and fetches top-k rows cheaply (Q24 67 vs 287 ms, Q27 29 vs 91 ms, Q20 point lookup 8 vs 76 ms, Q37–Q43 2–5×). The earlier "sorted SpeedyDB 307 ms vs DuckDB 574 ms" compared sorted SpeedyDB with unsorted DuckDB. SpeedyDB still wins sorted on string filters (Q21 `LIKE` 388 vs 1118 ms, Q29 regex 8.2 vs 13.0 s), Q7, Q11, Q14, Q22 and Q32. The large GROUP BYs (Q16–Q19, Q34–Q36: 1.1–2×) and `COUNT(DISTINCT)` (Q5, Q6, Q9, Q10: 1.3–1.5×) stay DuckDB's in both layouts. The sorted run's first attempt stopped after Q32 with no error (most likely memory: both engines' 100M-row tables in a 15 GB Docker VM); Q33–Q43 were rerun alone with the same binary.

Changes since 23 December, unsorted: Q5 `COUNT(DISTINCT UserID)` 1118 → 851 ms (integer sets, §5.4), Q24 1950 → 1444 ms, Q26 and Q27 a little faster (row-ID top-k). A first radix GROUP BY was built and dropped (Q16 2.3× slower than DataFusion's); the adaptive one that replaced it is in use (§10.1).

**Earlier runs:**

The official 43 queries (ClickBench's own DataFusion and DuckDB query files, unchanged) on all 105 columns and 99,997,497 rows. SpeedyDB reads its Vortex import; DuckDB reads the same `hits.parquet` through ClickBench's view. ClickBench timing: 3 runs, best of runs 2–3. Both engines use all cores and the data is in the OS file cache.

| | SpeedyDB (Vortex + DataFusion) | DuckDB 2.0.1 (Parquet) |
| :--- | ---: | ---: |
| Queries run | 43 / 43 | 43 / 43 |
| Geometric mean | **393 ms** | 555 ms |
| Total | **65.3 s** | 75.8 s |
| Faster on | **29** | 14 |
| Storage | 12.8 GB | 14.8 GB |

**Sorted by ClickHouse's key** (`--order-by '"CounterID", "EventDate", "UserID", "EventTime", "WatchID"'`, the `ORDER BY` of ClickBench's ClickHouse table; `laptop-ultra7-docker-sorted.json`): the import sorts with bounded memory (8 GB pool, spilling; 15.7 min, peak RSS 5.0 GB) and the parts take **11.4 GB**, so Vortex's zone maps prune the `CounterID = 62` queries. Same binary, same day:

| | SpeedyDB, sorted | SpeedyDB, unsorted | DuckDB (Parquet) | ClickHouse 25.8 (earlier run, same laptop) |
| :--- | ---: | ---: | ---: | ---: |
| Geometric mean | **307 ms** | 390 ms | 574 ms | 419 ms |
| Fastest of the three on | **22** / 43 | | 8 | 13 |
| Storage | **11.4 GB** | 12.8 GB | 14.8 GB | 14.5 GB |

Answers are the same as before (0 different). ClickHouse is still faster on a UserID point lookup (Q20: 57 vs 12 ms), `LIKE '%google%'` with a GROUP BY (Q22: 1.08 s vs 0.28 s), plain full-column sums (Q2–Q4, Q30: 1.4–1.7×) and `COUNT(DISTINCT UserID)` (Q5: 1.03 s vs 0.78 s).

(December 23 run, `laptop-ultra7-docker-latemat.json`, with late materialization. The earlier run without it, `laptop-ultra7-docker.json`: geomean 477 vs 655 ms, faster on 25; both engines vary about ±15% between runs on this laptop.)

Answers: 34 equal, 8 equal up to ties (LIMIT cuts through rows with the same ORDER BY value; keys match position by position and every non-tied row matches), 1 where any rows are valid (Q18, LIMIT without ORDER BY), **0 different**.

```mermaid
xychart-beta
    title "ClickBench selected queries: ms, lower is better (SpeedyDB vs DuckDB)"
    x-axis ["Q1 count", "Q7 min/max", "Q21 LIKE", "Q23", "Q29 regex", "Q5 distinct", "Q9 distinct", "Q24 SELECT *"]
    y-axis "ms" 0 --> 22000
    bar [2.9, 2.8, 532, 2507, 7280, 1118, 1538, 1950]
    bar [38.8, 62.2, 2349, 4803, 20604, 789, 926, 1138]
```

- **SpeedyDB wins** on statistics-answered queries (Q1, Q7: 17–24×), string filters (Q21 `LIKE` 4.3×, Q29 regex 2.3×) and most filters and small GROUP BYs (1.2–2.9×).
- **Late materialization** (`src/sql/latemat.rs`) took Q24 (`SELECT * … WHERE URL LIKE '%google%' ORDER BY EventTime LIMIT 10`) from 9.4 s to 1.95 s (1.5 s alone): it first finds the 10th key reading only the filter and sort columns, then reruns the query with `EventTime <= <that key>` pushed into the Vortex scan, so the 105 columns are decoded only for rows that can still win. DuckDB is still faster there (1.14 s).
- **DuckDB wins** Q24 (1.7×), `COUNT(DISTINCT)` (Q5, Q6, Q9, Q10: 1.4–1.7×) and the largest GROUP BYs (Q16–Q19, Q33–Q36: 1.1–1.5×). Those are DataFusion's operators; nothing SpeedyDB-specific runs there yet.
- Import: 2.3–2.6 min, peak memory 6.0 GB (§5.5).

### 9.7 Dashboard operations, same work (`bench_results/demo/`)

| Same work, hits 100M rows | SpeedyDB | DuckDB | Answers |
| :--- | ---: | ---: | :--- |
| 25 rows at row 1,000,000 | 0.47 ms | 2.40 ms | equal |
| 25 rows at position 1M sorted by `val` desc | 0.74 ms | 954 ms | equal |
| … first sort of the column (once, then cached) | 1,844 ms | — | |
| First 50 row ids with `val >= 1` | 0.48 ms | 2.48 ms | equal |
| Brush: count + sum + 64-bin histogram, new filter | 58.9 ms | 90.7 ms | equal |
| Region totals through each SQL layer | 4.45 ms | 148.6 ms | equal |

Live ingest while the dashboard is open (`--simulate-ingest`): at 500k rows/s, the next sorted page costs 7–16 ms with 8–25.5M live rows; polling 4×/s gives p50 22 ms, p99 214 ms (the tail is re-sorting the recent run; a background merge is the fix).

### 9.8 Browser grid vs AG Grid Community (client-side row model)

| | AG Grid, 1M rows | AG Grid, 5M rows | SpeedyDB grid, 103.8M rows |
| :--- | ---: | ---: | ---: |
| Load | 1.8 s fetch + 2.2 s build | 9.7 s + 7.0 s | 84 ms connect |
| Sort by `val` | 3.0 s | 7.1 s | 1.7 s once on the server, then 8–10 ms per page |
| JS heap | 318 MB | 1,971 MB | 1.5 MB |
| DOM nodes | 347 | 347 | 54 |

The rows live in the server (about 1.6 GB for hits plus cached sort orders); the tab holds only the visible rows. Each scroll is a request (8–10 ms locally, plus network latency remotely).

### 9.9 ClickHouse, same work (`bench_results/clickhouse/`, `handoff/clickhouse_compare.md`)

ClickHouse 25.8 in its own container. **Dashboard queries:** the same 4 columns in MergeTree `ORDER BY ts`, merged to one part; each timed query returns exactly SpeedyDB's outputs; all 25 queries on 4 datasets give equal answers in all three engines.

| hits, 100M rows (ms) | SpeedyDB | SpeedyDB scan only | DuckDB | ClickHouse (server) |
| :--- | ---: | ---: | ---: | ---: |
| Full scan + group | **3.46** | 65.7 | 316.2 | 716.0 |
| 10% time slice | **0.34** | 9.9 | 32.3 | 102.5 |
| 1% time slice | **0.15** | 4.2 | 12.4 | 42.3 |
| `val >= 1920` | 36–45 | 34.0 | 156.7 | 333.9 |
| Cube year × band | **3.51** | 83.7 | 370.7 | 743.4 |
| Cube by region | **2.18** | 48.1 | 217.1 | 415.2 |

Scan against scan, SpeedyDB is 5–11× faster than ClickHouse on these columns; with stored totals, 100–300×.

**ClickBench, 43 queries** (ClickBench's own ClickHouse table and queries, same Parquet, 14.5 GB after load):

| | ClickHouse | SpeedyDB | DuckDB |
| :--- | ---: | ---: | ---: |
| Geometric mean (hot) | **419 ms** | 477 ms | 727 ms |
| Total (hot) | 109.2 s | **81.7 s** | 90.6 s |
| Fastest on | **19** | 17 | 7 |

ClickHouse wins primary-key lookups (Q37–Q43) and simple aggregates; SpeedyDB wins string filters, regex and mid-size GROUP BYs; DuckDB wins `COUNT(DISTINCT)`, `SELECT *` top-10 and the largest GROUP BYs. One ClickHouse answer differs: Q4 `AVG(UserID)` overflows its Int64 sum (−5.59e10; DuckDB and SpeedyDB agree on 2.53e18). Not measured yet: concurrency, durable bulk ingest, merges under ingest, data larger than RAM.

### 9.10 Durable live ingest (`bench_results/live/`, `handoff/live_durable.md`)

HTTP CSV `/ingest`, WAL fsync before each ack, bls 8M-row base, Python clients:

| Clients × batch | Durable rows/s | Ack p50 / p99 ms | In memory rows/s |
| :--- | ---: | ---: | ---: |
| 1 × 10,000 | 2.77M | 3.4 / 8.1 | 6.26M |
| 4 × 10,000 | 5.09M | 7.4 / 20.4 | 10.2M |
| 16 × 10,000 | 6.84M | 22.1 / 52.6 | 10.1M |
| 1 × 100 | 58k | 1.6 / 3.1 | 244k |

Restart with 27.5M live rows: 0.96 s, all recovered. A SIGKILL test (25 kills, 4,771 acknowledged batches) lost nothing.

### 9.11 Ingest, merges and concurrency vs ClickHouse (`bench_results/ingest/`, `handoff/ingest_compare.md`)

Same CSV batches, same client, both over localhost, 8M-row base; every run's count and sum checked (21/21 equal).

| Rows/s (clients × batch) | SpeedyDB, fsync | ClickHouse, fsync | ClickHouse, default (no fsync) |
| :--- | ---: | ---: | ---: |
| 1 × 10,000 | **3.06M** | 0.53M | 1.94M |
| 16 × 10,000 | **13.6M** | 2.04M | 5.96M |
| 16 × 100 | **355k** | 25k | 109k (async insert: 9k) |

Merges were not a bottleneck in 6 s runs (≤ 28 parts, settled in 0.5 s). **Sustained, 150M rows with 16 clients:** SpeedyDB 9.64M rows/s (15.6 s), ClickHouse with fsync 1.10M (136 s), default 3.23M (46.5 s, dropping from 5.2M as merges start); the dashboard query during that ingest: SpeedyDB 11.5 ms p50, ClickHouse 151 ms (fsync) and 330 ms (default, p99 1 s). Short runs: A dashboard query during ingest slows from 2 to 40 ms p50 on SpeedyDB (live rows are scanned) and from 23 to 69 ms on ClickHouse. Concurrent dashboard queries on 100M-row hits: SpeedyDB 2,543 QPS at 16 clients (stored totals) vs ClickHouse 8.7 QPS (scans; no projection set up). Distributed queries are out of scope (single node).

### 9.12 General live tables (`bench_results/gtable/`)

**Dashboard queries on all of hits as a general table** (`bench/gtable_dash_bench.py`): the 105-column Vortex import adopted as is, roles time = `EventDate`, value = `ResolutionWidth`, group = `RegionID` (9,040 regions, no 64 limit). Answers rolled up to `RegionID % 64` equal the 4-column table's for all 6 queries, through `/agg` and through SQL. Median ms, client round trip, December 23 (the laptop was hot after hours of benchmarks; the same binary varied up to ±30% between runs):

| Query | general `/agg` | 4-column `.spdb` SQL | general SQL, no buckets (index) | DataFusion on the parts |
| :--- | ---: | ---: | ---: | ---: |
| full_scan (+ 8 time buckets) | 621 | 601 | 101 | 721 |
| slice_10pct | 182 | 84 | 228 | 220 |
| slice_1pct | 83 | 32 | 124 | 88 |
| high_val (`val >= 1920`) | 268 | 248 | 209 | 337 |
| cube_year_band (10 × 8 cells) | 785 | 633 | 103 | 900 |
| cube_reg_none (all from stored totals) | 40 | 3.4 | 103 | 108 |

Granules answer from stored totals when they sit inside the range, fall into one cube cell and pass the value filter; whole-range aggregates do that (1,544 of 1,544 granules). hits is ordered by CounterID, not by date, so every granule spans the whole date range: time slices scan, and the time-sorted 4-column table is 2.5–3x faster on them. New parts are now sorted by (first group column, time) at fold and merge (below); the adopted hits files keep their order until they are merged.

**Compressed index (`.dash` v2).** On hits the 44 `.dash` files take 527 MB instead of 2.0 GB (time 1 B/row, `ResolutionWidth` and `RegionID` 2 B/row each, against 8 + 8 + 4 raw). Same binary, v1 and v2 files of the same data, two rounds each, `/agg` ms:

| Query | v1 raw | v2 compressed |
| :--- | ---: | ---: |
| full_scan | 887 / 1028 | 727 / 704 |
| slice_10pct | 210 / 227 | 181 / 213 |
| slice_1pct | 106 / 94 | 84 / 108 |
| high_val | 365 / 331 | 315 / 349 |
| cube_year_band | 781 / 831 | 809 / 805 |

Measured on the way there: zstd over byte-shuffled columns made the files 15x smaller (136 MB) but scans 1.5–3x slower; lz4 over 2-byte offsets (155 MB) 1.3–1.9x slower. Decoding is now one pass from 1–2-byte offsets, 0.03–0.05 ms per 65,536-row granule column on one core.

**Kill test** (`tests/gtable_crash_test.py`): 20 / 20 SIGKILLs during ingest, folds and merges, and 8 / 8 at 100x scale; every acknowledged batch present and whole.

**Sustained ingest, 500M rows** (`bench/gtable_ingest_compare.py`, `laptop-ultra7-docker-ingest-500m.json`): 16 client processes POST 10k-row CSV batches of a 5-column trades schema (`ts` ns, `sym` 500 values, `venue`, `price`, `size`), a dashboard query (`sym IN (3 keys)`, per-symbol COUNT/SUM) every 250 ms, memory and parts sampled every second.

| | SpeedyDB (fsync) | ClickHouse, fsync | ClickHouse, default (no fsync) |
| :--- | ---: | ---: | ---: |
| Rows/s | **2.24M** (2.37M with v1 `.dash`) | 1.10M | 2.47M |
| Insert p50 / p99 | 27 ms / 2.0 s (503 retries while folds catch up) | 132 / 276 ms | 58 / 173 ms |
| Dashboard query p50 / p99 during ingest | 119 / 280 ms | 36 / 156 ms | 138 / 401 ms |
| Server memory | 2.2–2.75 GB throughout | 1.0–2.2 GB | 1.3–2.2 GB |
| Disk | 8.86 GB (19.9 GB with v1 `.dash`) | 0.07 GB | 0.08 GB |
| Answers after the run | equal | equal | equal |

Restart after the run: 2.0 s, every row back. Before the Sprint 3 fixes (glibc malloc, a CSV reader sized for 1M rows per request, the tail index copied under the lock) the same run reached 1.74M rows/s with RSS growing to 8.6 GB. ClickHouse's disk advantage is real on this data: sorted by (sym, ts) and very repetitive, it compresses about 250:1. In arrival order, where 16 clients interleave symbols and timestamps, the Vortex parts took 7.2 B/row and the compressed `.dash` 9.9 B/row (32 raw in v1).

**Parts sorted by (group, time)** (`SPEEDYDB_SORT_PARTS=group`, the default; `time`, `off`). A fold orders the tail by (dictionary id, time) before writing: a counting sort by group, each group's run sorted by time, then the batches gathered column by column, on a sort pool of its own (a third of the cores, 2 to 8) so queries do not queue behind it. A merge sorts its Vortex rows by (group column, time) in DataFusion (memory capped by `SPEEDYDB_MERGE_MEMORY_MB`, default 1024, spilling past it) and its index by (id, time). Same binary, back to back, 500M rows:

| | arrival order | sorted |
| :--- | ---: | ---: |
| Disk | 8.91 GB | **2.56 GB** (Vortex 0.2 B/row, `.dash` 4.2 B/row) |
| Rows/s | 2.20M | 1.78M |
| Dashboard query p50 / p99 during ingest | 122 / 283 ms | 155 / 463 ms |
| Peak RSS | 2.70 GB | 3.15 GB |
| Answers, restart | equal, 2.1 s | equal, 1.5 s |

A fold of 8.5M rows spends about 0.7 s ordering and 1.1 s copying on top of 1.5 s writing Vortex, and the single fold thread then limits ingest. ClickHouse's 0.08 GB comes from one sort order per table plus heavier codecs on the remaining `.dash` columns (time, price); `topk` ties now break by earlier time, then storage position.

**After `PLAN_BEST.md` P1–P6** (December 23, `laptop-ultra7-docker-ingest-500m-p1p6.json`): parts sorted in key order and merged by streaming, bit-packed index blocks, full tail chunks answered from totals, background work at nice 10. Same 500M-row run, every row checked and recovered on restart in each:

| | before (sorted, above) | 1 fold worker (default), 2 runs | 1 worker, Arrow, 2 runs | 2 workers, fold every 2M | 2 workers, extra one on backlog | ClickHouse fsync | ClickHouse default |
| :--- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| Rows/s | 1.78M | **3.43M** / 1.81M | 2.01M* / 1.84M | 1.43M | 1.63M | 1.10M | 2.47M |
| Insert p99 | 2.0 s | 0.89 / 0.76 s | 1.85* / 0.26 s | 2.8 s | 0.28 s | 276 ms | 173 ms |
| Dashboard query p50 / p99 during ingest | 155 / 463 ms | 53 / 290, 61 / 459 ms | 30 / 438 ms | 87 / 949 ms | 43 / 499 ms | 36 / 156 ms | 138 / 401 ms |
| Peak RSS | 3.15 GB | 3.0 / 4.5 GB | 3.7 GB | 6.3 GB | 4.5 GB | 2.2 GB | 2.2 GB |
| Disk | 2.56 GB | 1.30 / 1.47 GB | 1.15 GB | 1.42 GB | 0.96 GB | 0.07 GB | 0.08 GB |
| Folds / merges | | 59 / 0, 75 / 8 | 118 / 22 | 111 / 16 | 115 / 20 | | |

(*a test build ran alongside.) One worker was the default then: on this laptop it ranges 1.8–3.4M rows/s between runs, depending on how the fold sizes fall (the fast run folded 59 full 8.5M-row parts and never merged). Two workers that fold every 2M rows make small parts, merge alongside and hold two folds' copies (6.3 GB); a second worker that starts only on a backlog is better (1.63M, p99 0.5 s) but not faster than one. Proper parallel folds (a shared memory budget, part size by backlog, merges kept off the ingest path) are still to design (`SPEEDYDB_FOLD_WORKERS`). The 50M-row disk probe: Vortex 0.4 B/row, `.dash` 1.8 B/row. The generator repeats 8 request bodies, which is why sorted data shrinks so far on ClickHouse; on hits (real data), ClickHouse's table is 14.5 GB against our 11.4 GB sorted Vortex (12.8 unsorted) + 0.44 GB `.dash`.

On hits, the bit-packed codec takes the 44 `.dash` files from 527 to **442 MB**; per-granule decode is 0.07–0.09 ms per column, against 0.12–0.30 ms for v1's raw columns from the page cache; all 6 dashboard answers equal (`laptop-ultra7-docker-dash.json`). Kill tests after the change: 20 / 20 and 8 / 8 at 100x.

### 9.13 Trading: TAQ (`bench_results/taq/`, `bench/taq_bench.py`)

Synthetic quotes and trades: 500 symbols, 20M quotes (`ts` ns, `sym`, `bid`, `ask`, sizes), 5M trades, loaded into each engine as Arrow. Every answer is checked against DuckDB's (ASOF LEFT JOIN; `arg_min/arg_max` for OHLC and LATEST BY). Median of 5, ms.

| | SpeedyDB | DuckDB 2.0.1 | ClickHouse 25.8 |
| :--- | ---: | ---: | ---: |
| ASOF JOIN, every trade with its prevailing quote, then 5 aggregates | **375** (before P2: 1,064) | 2,259 | 849 |
| OHLC per minute, one symbol | **6.3** (SQL `date_bin`: 20.9; before: 16.3) | 27.2 | 14.9 |
| LATEST BY symbol (last bid/ask of 500 symbols) | **5.2** (earlier run: 2.7) | 327 | 168 |
| Arrow ingest, quotes / trades (rows/s) | 1.84M / 2.38M (fsync) | — | 2.01M / 2.82M (no fsync) |

ASOF now reads both sides from the general tables' indexes (time, values, group ids; §5.6) instead of decoding Vortex columns and hashing string keys: 375 ms. Before that it went from 2.9 s to 1.06 s by reading only the needed columns, mapping string keys in parallel and grouping the right side with a parallel counting sort. QuestDB was not available for this run.

### 9.14 Several users and Python (`bench_results/mixed/`, `bench/mixed_load_bench.py`)

4 dashboard clients (4-column hits, 10-day slices, every 20 ms) alone, then with 12 clients looping ClickBench GROUP BYs over the 105-column import, 60 s each:

| | Dashboard p50 / p99 | Heavy queries done | Server peak RSS |
| :--- | ---: | ---: | ---: |
| Dashboard alone | 1.1 / 3.0 ms | — | 1.7 GB |
| + 12 heavy clients, heavy limit 7 (default) | 4.6 / 62 ms | **25** | 12.3 GB |
| + 12 heavy clients, no limit | 3.6 / 59 ms | 13 | 13.8 GB |

Dashboard queries are answered by the kernel/index and never queue behind heavy ones, so their p99 stays bounded either way; the limit doubles heavy throughput and keeps memory lower (an earlier run without it reset connections near the VM's 15 GB). With `SPEEDYDB_QUERY_TIMEOUT_MS=300` a heavy query is cancelled after 427 ms and the server keeps answering. **Python:** `speedydb.connect(...).sql("SELECT ts, series_id, region_id, val FROM t")` returns all 99,997,497 rows (1.6 GB) as a `pyarrow.Table` in 2.8 s (35.8M rows/s), no JSON.

### 9.15 Earlier, superseded numbers

`PROJECT_STATUS.md` §4 and §12.2 hold the first benchmarks (synthetic 10M, ClickHouse 25.8 comparison on NYC Taxi). Their DuckDB timings included extra work (a second SUM and an `isnan` filter), so they are kept for history only; §9.1 above replaces them.

---

## 10. Limits today

- General tables: the 500M-trade benchmark's generator repeats 8 bodies, so sorted it compresses unrealistically well (ClickHouse 0.08 GB); on real data (hits) our Vortex + index is smaller than ClickHouse's table (§9.12). Merges stream the Vortex rows but still hold the merged index in memory (about 40 bytes a row), so by default only parts under 8M rows merge; adopted files keep their own order until merged, so time slices on them scan every granule.
- Folding writes about 3–4M rows/s; ingest faster than that is held back by 503 "busy" answers (insert p99 2.2 s in the 500M-row run).
- `asof_join` collects both sides into memory (from the index for general tables, as Arrow columns otherwise) when they fit in a quarter of the memory cap; larger joins (R6) sort both sides by (key, time) through DataFusion, which spills to disk, and merge the two streams in bounded memory, rows then in (key, time) order. `SPEEDYDB_ASOF_STREAM=always|never` overrides.
- Time buckets in GROUP BY come from the index as `date_bin` on timestamps or integer bucket numbers of the time column (`(t - o) / w`, `least(.., m)`, `CASE WHEN t < o THEN 0 ELSE .. END`); with them every `bench/fair_sql.py` query is answered from the index, faster than DuckDB on hits 100M and on per-region totals, but slower on narrow time slices of GHCN and BLS (2–5×). Sub-granule time zones (min/max per 256 rows) read only the rows a slice overlaps, which brought NYC's 1% slice to 4.1 ms (DuckDB 3.5). But parts ordered by (group, time) spread a slice over nearly every block of GHCN and BLS, so zones cannot skip that work; it needs a time-ordered projection (PLAN_NEXT §2). `.dash` blocks may hold f32 decimals (scale flag `0x40`), which binaries before this change cannot read.
- SQL writes (R1, December 24): with `--data-dir`, `CREATE TABLE` makes a durable general table (roles from `WITH (time = .., value = .., group = .., bloom = .., ngram = .., pin = ..)`, or the first timestamp/date, numeric and string columns); `INSERT` (and `CREATE TABLE .. AS SELECT`) commits all of a statement's rows as one fsynced WAL record, all or nothing, up to the tail limit (`SPEEDYDB_MAX_TAIL_ROWS`, 16M rows; larger statements are refused until multi-record transactions, R4); `DROP TABLE` removes the table and its files (the rename out of the data directory is the commit point). `CREATE TEMPORARY TABLE` and servers without `--data-dir` keep DataFusion's in-memory tables. Since R4: `DELETE`/`UPDATE` rewrite only the parts with matching rows; `BEGIN`/`COMMIT`/`ROLLBACK` make several INSERTs, over several tables of one data directory, visible all together or not at all; `primary_key=` refuses duplicate keys.
- `ALTER TABLE t ADD COLUMN [IF NOT EXISTS] name TYPE [, ADD COLUMN ..]` (December 31): the table closes and opens again with the new schema; replacing `schema.arrow` is the commit point. No part is rewritten: parts and logged rows from before read the column as NULL (SPB: a NULL block made in memory, `PartFile::with_columns`), and merges write it in. `NOT NULL` and `DEFAULT` are refused, so are tables with a materialized view. It waits up to 30 s for running statements and open transactions that use the table, then gives up and changes nothing; other statements wait meanwhile.
- `SPEEDYDB_MERGE_WRITE_MB` (default 0, no limit): megabytes a second that merges may write, all tables together, onto the disk every 16 MB instead of in one burst. The limit gives way when a table has over 32 parts or too many unsorted rows. For disks that stall under long writes.
- Memory (R1): one cap for the process (`SPEEDYDB_MEMORY_MB`, default 75% of RAM) shared by SQL operators, folds, merges and the index block cache; queries cannot take the last quarter (at most 2 GB, `SPEEDYDB_BACKGROUND_FLOOR_MB`), so folds keep running under heavy queries. Before, SQL had 75% and background work 50% of RAM, separately. The cap covers operator memory, not scan buffers in flight: with `SPEEDYDB_MEMORY_MB=3000`, ClickBench Q5/Q33/Q35 complete by spilling (Q33 5.7 → 21.7 s) at a peak RSS of 5.1 GB.
- WAL recovery (R1): in the last segment the first invalid record ends the log (zeros, a cut or damaged record, whole records after a torn one: never acknowledged); damage in an earlier, closed segment stops recovery with an error. Before, a zero-filled tail (what a power cut can leave) stopped the server from starting.
- Fault coverage: process crashes at every step, I/O errors and a full disk are tested (`tests/fault_test.py`); losing writes the OS had not flushed (a real power cut) is not, which needs a filesystem that drops unsynced pages (LazyFS).
- No GPU path since B6: the kernels' host code (in git history at `7c9590a`) returns over `.dash` blocks in N4.
- ClickBench gaps: `COUNT(DISTINCT)` on 64-bit and string keys, `LIKE '%..%'` over URLs and huge GROUP BYs on string or mixed keys go through DataFusion's generic hash tables and string kernels (one-integer-key GROUP BYs use the radix operator, §10.1); the dictionary-id bitmaps planned for them apply to general tables' group columns, not to ClickBench's plain Vortex table.
- No ClickHouse projection/materialized-view run for the concurrency test; distributed queries are out of scope.
- Token changes need a restart.
- `src/mcp.rs`: Model Context Protocol, tools only and reading only (every statement runs with the reader's role): `speedydb mcp` over standard input and output, `POST /mcp` in `serve`. Versions 2026-07-28 and the four before it.
- Index-path gaps (S2): no HyperLogLog sketches; `COUNT(DISTINCT)` of non-group columns, `first/last` and `twa` go through DataFusion; trigram skip indexes don't help common substrings; skip side files are held in RAM (≈190 MB for hits 100M) and take minutes to build; codecs 6/7 (double-delta, Gorilla) are never picked on hits or TAQ; time-only filters on group-sorted parts are 10–40% slower through the index than DataFusion over the same parts (the index decodes every granule's time column).
- Single node; no replication.

### 10.1 Integer GROUP BY: adaptive radix (R5, in use since 25 December)

**Goal.** ClickBench Q16–Q19 and Q34–Q36 group 100M rows by high-cardinality keys (UserID: 17.6M groups; ClientIP: 9.8M). There SpeedyDB uses DataFusion's hash aggregate, and DuckDB is faster. The R5 target is 1.2× of DuckDB.

**How DataFusion does it.** A partial aggregate on each of the 14 input partitions, then a hash repartition of the partial results by key, then a final aggregate where each key has exactly one owner partition.

**What was tried.** A separate operator, `src/sql/intgroup.rs`, for GROUP BY on one or two integer columns:
- Each input partition keeps 64 hash maps; the top 6 bits of a key's hash pick the map.
- The key and its row count are stored in the hash entry: 16 bytes for one key.
- Other aggregates (SUM, AVG, MIN, MAX, COUNT(x)) are kept in arrays by slot.
- At the end, map *i* of every partition is merged into one map, in parallel over the 64 maps, and turned into one output batch.
- Answers equal DataFusion's on 16 query shapes, including NULL keys, overflowing SUMs and unsigned types.

**Result (laptop, Core Ultra 7 255U, hits 100M sorted, warm).** Slower than DataFusion, so it's not in use:

| Query | DataFusion | intgroup v1 | intgroup v2 |
|---|---|---|---|
| `GROUP BY UserID` + COUNT(*) | 981 ms | 2,073 | 1,316 |
| `GROUP BY ClientIP, ClientIP-1, -2, -3` (Q36) | 813 | 1,731 | ~1,000–1,150 |
| `GROUP BY RegionID` (small) | 110 | 161 | – |

v2 phases for UserID: scan and insert 790–930 ms, merge and output 210–410 ms, everything after 6 ms.

**Why we think it lost.** The data is sorted by (CounterID, EventDate, UserID, …), so every input partition sees almost every UserID. Each of the 14 partitions therefore builds maps holding nearly all 17.6M keys, and the merge then repeats that work: about 14 × 17.6M inserts in all. DataFusion's partial aggregate also falls back to passing rows straight through when it isn't reducing them ("skip partial aggregation"), so its cost is about one insert per row, done once.

**Questions to ask.**
1. Should the rows be routed by hash to an owner thread *before* aggregating (radix partitioning, as DuckDB and ClickHouse do for large GROUP BYs) instead of merging maps afterwards?
2. Would a two-pass radix (hash → partition buffer, then one map per partition, sized from a cardinality estimate) beat DataFusion's repartition by enough to matter?
3. Is the remaining gap to DuckDB in hashing (DataFusion's `RawTable` with ahash), or in the 14-way repartition?
4. For sorted input, could runs of equal keys be counted before hashing? The average run length of UserID in this file has not been measured yet.

**Go/no-go probe (December 24, `src/sql/radix_probe.rs`).** A standalone radix GROUP BY COUNT(*): collapse runs of equal keys, scatter (key, run length) into 256 partitions by a 64-bit mix hash, then aggregate each partition alone in parallel. Input: the real column, loaded once into memory. DataFusion runs on the same in-memory batches, spread over the 14 threads. Answers checked equal, every group, before timing. Best of 3, laptop:

| Column | Groups | Rows per run | DataFusion | Radix | |
|---|---|---|---|---|---|
| UserID (i64) | 17.6M | 4.55 | 919 ms | **475 ms** | 1.9× faster |
| ClientIP (i32) | 9.8M | 4.34 | 728 ms | **233 ms** | 3.1× faster |
| RegionID (i32) | 9,040 | 4.85 | **71 ms** | 87 ms | 1.2× slower |

What it means:
- **Routing by hash first wins on many groups** (question 1): the gain over DataFusion is real, not a measurement artifact.
- **Few groups need a different path.** Radix scatters work that a small local table would absorb, so it loses on RegionID. A native operator has to start with a small cache-sized local table and switch to radix only when the keys don't reduce (Gemini's adaptive scheme).
- **Run collapsing helps** (question 4): sorted hits averages about 4.5 rows per run, so collapsing cuts the hashed entries about 4.5×. That's part of the gain, and it depends on the data being sorted.

**Built into queries (25 December, `src/sql/intgroup.rs`).** The operator replaces the parked one:
- Each input thread collapses runs of equal keys and aggregates into a small local table (16K groups). When it fills and keys repeat less than twice per group, the thread switches to scattering (key, rows, partial states) into 512 partitions by hash. Each partition is then aggregated alone, in parallel, in a table sized from its entry count.
- COUNT(*), COUNT, SUM, AVG, MIN, MAX of integer or float arguments, in 16-byte partial states. An integer SUM out of the i64 range hands the query back to DataFusion, which reports it.
- One integer key only. Two keys (packed in a u128) are kept behind `SPEEDYDB_INTGROUP_TWO_KEYS=on`: on (WatchID, ClientIP), 13M groups that barely repeat, they ran 790–890 ms against DataFusion's 750–840.
- Inputs known from statistics to have fewer than 1M rows stay with DataFusion and its plan cache.
- 256 vs 512 vs 1024 partitions: more partitions speed the partition phase and slow the scatter; 512 was the best of the three on UserID and ClientIP.

| Query (native, in-process, best of 3–5) | DataFusion | Radix |
|---|---|---|
| `GROUP BY UserID … ORDER BY COUNT(*) DESC LIMIT 10` | 1,130–1,300 ms | **450–700 ms** |
| `GROUP BY ClientIP, ClientIP-1, -2, -3` (Q36 shape) | 920–1,210 ms | **570–680 ms** |
| `GROUP BY RegionID` (9K groups) | 156–189 ms | 136–177 ms (even) |
| `AdvEngineID <> 0 GROUP BY AdvEngineID` | 25–32 ms | 30–32 ms (even) |

**String keys and later changes (25 December, afternoon).**
- Keys with strings (up to four integer and string keys) take a bytes path: each key encoded as bytes (integers 8 bytes, strings a 4-byte length and their bytes) in arenas, with the same local table, scatter and partitions. Group expressions not derived from the key columns become keys themselves (Q19's minute).
- `COUNT(*)` keeps no partial state (it is the group's row count): 16 bytes less per entry and per group. This alone took Q16 from 450–700 to 320–480 ms.
- Past 2% of a known row count, if memory so far scaled to every row passes the 4 GB cap, the query goes back to DataFusion at once. Before, URL keys (Q34, Q35) and Q19 reached the cap after most of the scan and lost that work (first runs 1.5–2.5 s slower). Now they cost about the same as DataFusion alone.
- Tried and dropped: merging scattered entries into shared per-partition tables as they come, to bound memory by groups instead of entries. Q17 went from 2.0 to 2.8–3.1 s (shared tables out of cache), and URL keys still passed 4 GB.

| Query | DataFusion | Radix | DuckDB (Docker) |
|---|---|---|---|
| Q16 `GROUP BY UserID` (native) | 1,110–1,240 ms | **320–480 ms** | |
| Q36 `GROUP BY ClientIP, …` (native) | 920–1,070 ms | **380–440 ms** | |
| Q17 `GROUP BY UserID, SearchPhrase … ORDER BY` (native) | 2.50–2.67 s | **1.89–2.33 s** | |
| Q18 same, `LIMIT` only (native) | 2.50–2.60 s | **1.89–2.24 s** | |
| Q16 (Docker, same session as DuckDB) | | **419 ms** | 791 ms |
| Q36 (Docker) | | **486 ms** | 786 ms |
| Q17 (Docker, 3 rounds) | 3.00 s | 2.46–3.39 s | **1.96 s** |
| Q18 (Docker, 3 rounds) | 3.09–3.20 s | 2.73–2.88 s | **1.48 s** |

Q16 and Q36 now beat DuckDB by 1.6–1.9×. Q17–Q19 still lose to DuckDB. Building the 24M groups' output columns takes 4.6–5.0 s of thread time (natively; about 1 s of wall time inside the partition phase) and varies a lot with memory contention; gathering strings in bulk instead of one by one did not change it. Q19, Q34 and Q35 have too many large entries for the 4 GB cap and stay with DataFusion.

**Filtered inputs (25 December, V1).** The full ClickBench run after the string-key change showed Q37 and Q38 about 1.8× slower. The operator reads the scan's streams directly; on data sorted by the filtered column, one stream holds nearly all matching rows, so one thread did the work. When a filter sits below the aggregate, batches are now spread round-robin over the threads. Docker, two rounds, DataFusion / before / after: Q37 54–78 / 81–114 / 53–69 ms, Q38 19–23 / 36–45 / 21–31 ms (still slightly behind DataFusion). Q13 and Q15 unchanged within noise. Without a filter the extra step made Q16 and Q17 slower, so it is not used there.

## 11. Where it goes next

```mermaid
flowchart LR
    DONE["Done: stored totals, plan cache, GPU kernels,<br/>live demo, Vortex tables, Windows port,<br/>ClickHouse comparisons, durable live rows,<br/>late materialization (S1), general live tables<br/>with index (S2/S3), trading (S5),<br/>multi-user + Python (S6)"] --> V0
    V0[RX 580 run, Windows<br/>then WSL2, Linux] --> CAL[calibrate cost model,<br/>hardware-aware planning]
    DONE --> NEXT[parallel folds with a shared<br/>memory budget; index streaming in merges;<br/>COUNT DISTINCT and LIKE kernels;<br/>QuestDB and ClickHouse on the home PC P7]
```

`PLAN_BEST.md` phases P1–P6 (bit-packed index codec, ASOF from the index, streaming merges, pipelined folds, tail totals and low-priority background work, sorted ClickBench import) are in; P7 (the other databases on the home PC) is next.

Optimize pass (December 24): grouped index answers 9× faster (no literal-row plans, bounded accumulators, reused decode buffers, sparse gathers); the dashboard gate for retiring `.spdb` passed in three runs (worst ratio 1.08×, all answers equal), see `PLAN_NEXT.md` §2.

S2 (December 24): C1 EXPLAIN, C2 value expressions, C3 variance, C4 granule pruning + Bloom/trigram skip indexes, C5 distinct group keys, C6 adaptive aggregation, C7 codecs, C8 SAMPLE BY are in; results and misses in `PLAN_NEXT.md` §2.

Sprints of December 23: S1 late materialization, S2 dashboard on any table, S3 live ingest into any table spilled to disk, S5 trading, S6 multi-user and Python are done; S0 (home PC run), S4 and S7 are set aside for now.

History, review findings and the earlier phase plans are in `PROJECT_STATUS.md`; per-step details in `docs/handoff/`.

# Phase 2: our own storage format (draft, 26 December 2026)

**Status: plan agreed; the retire bar in S6 was set by the maintainer on 26 December 2026.** Baseline
numbers come from the home PC's first measurements (`bench_results/v2/desktop-5700x/`).

## Goal

Write our own table format, compare it fairly with Vortex, and **retire Vortex only if ours is
clearly better** on both machines. If it is not, the new code comes out and Vortex stays (rule:
keep only what is measured to help).

## Why try

- **X0 (laptop):** summing a 2-byte column over 100M rows: the limit of the hardware is 5.5 ms,
  Vortex's own sum 15.8 ms, Vortex decoded to Arrow 20 ms, V1 36 ms. About a third of V1's time
  is the storage, and the rest sits above it.
- **Sprint 4** wrote our own loops and gained at most 1.2x, also when reading Vortex directly.
  So the engine-side loops alone do not reach the limit; the format is the next suspect.
- **Published:** Umbra is 6x faster on its own format than on Parquet (ClickBench, 31 against
  184 ms). Nobody fast has published on Vortex, so whether Vortex is the limit is unknown.
- **Our `.dash` blocks already use this design** (whole-byte offsets, 65,536-row blocks, min,
  max, sum per block) and scan and group 100M rows in 66 ms against DuckDB's 316 ms on the
  dashboard shape. They hold only time, value and group columns today.

## Where Vortex sits today

| File | Vortex lines | Role |
|---|---:|---|
| `src/gtable/mod.rs` | 56 | writes parts at fold and merge, reads them back, adopts existing files |
| `src/sql/files.rs` | 33 | DataFusion table over Vortex files |
| `src/sql/scanpick.rs`, `latemat.rs`, `codes.rs`, `intgroup.rs` | 29 | scan choice, late materialization, text codes, integer GROUP BY |
| `src/gtable/sql.rs`, `src/sql/mod.rs`, `src/main.rs` | 22 | wiring, `import` |

The crates are `vortex` and `vortex-datafusion` 0.97, behind the `vortex` feature (default on).

## Steps, each with its gate set beforehand

### S0. One seam, no speed change
- A `PartFormat` interface: write a part from Arrow batches; read chosen columns for chosen
  rows; give per-block statistics; evaluate simple filters where the format can.
- Vortex becomes its only implementation. Nothing else changes.
- **Gate:** all suites pass; ClickBench geomean within 2% of before on this PC.

### S1. Probe: is a block format faster here? (2-3 days)
- Our blocks for the number columns ClickBench scans most (the columns of Q2-Q4, Q8, Q20, Q30,
  Q41-Q43), written once from the same sorted rows.
- The same hand-written loops (sum, count, filter, min/max, small GROUP BY) over Vortex arrays
  and over our blocks: same rows, same threads, first run and repeats.
- **Stop line:** our blocks less than **1.5x** faster (geomean of the probe), or files more than
  **1.3x** Vortex's. Then stop here, remove the probe, record the miss.

**Result (home PC, 26 December 2026): passed in round 2.** `speedydb probe-storage`, run by
`scripts/v2/probe_storage.sh` on 10 number columns of the sorted 100M rows (`/work/hits_codes`).
Ops: exact sum, count of one value, min and max. Threads: 1, 4 and 16. Best of 5 repeats.
Answers were equal on both paths every time. The Vortex side is the engine's path today:
`SELECT col` through DataFusion, then the same loop over the Arrow arrays. Raw output is in
`bench_results/v2/desktop-5700x/probe_*`.

| | Files against Vortex | Repeats, geomean (slowest case) | First runs, geomean |
|---|---|---|---|
| Round 1: whole-byte offsets only | **2.10x** (miss; CounterID 49x) | 4.3-4.8x (1.6x) | 0.23-0.60x |
| Round 2: one value, exact-bit packing, runs, dictionary | **0.98x** | 12-16x (2.4x) | 1.2-2.4x |

- **Round 1 missed on size.** It had no runs and no dictionaries. Its first runs were slower
  because its files were twice Vortex's on a slow disk.
- **Round 2** chooses the smallest of four encodings for each block:
  - one value for the whole block;
  - bit-packing at the exact width, in 1,024-value lane groups (FastLanes' layout), which the
    compiler vectorizes;
  - runs of a repeated value;
  - a sorted block dictionary, used only when it saves 10%.

  The stop line was not changed between rounds.
- **Size per column:**
  - smaller than Vortex: CounterID 0.10x, AdvEngineID 0.46x, ClientIP 0.79x, UserID 0.85x,
    IsRefresh 0.93x;
  - about the same: WatchID 1.00x, EventTime 1.08x;
  - larger: RegionID 1.20x, ResolutionWidth 1.24x, **SearchEngineID 1.39x** (the one column
    over 1.3x). These three pick dictionary or runs blocks; Vortex probably nests the
    encodings (runs of codes).
- **Where the speed comes from:** much of it is working on encoded data. Sums over runs,
  counts that skip blocks whose dictionary lacks the value, min/max from the ends of a sorted
  dictionary. The slowest cases are plain bit-packed columns, at 2.4-4x: WatchID, EventTime,
  IsRefresh min/max.
- **Not measured:**
  - text columns (most ClickBench queries touch them);
  - filters on one column feeding another;
  - GROUP BY;
  - first runs on a quiet disk: Windows defrag was running on D: throughout, so the first-run
    numbers are rough.

  S2-S5 have to show these. The probe is evidence for building the format, not for retiring
  Vortex.
- **Decision (Claude, under the maintainer's delegation):** go on to S0 and S2. The probe code
  stays until S2 replaces it.

### S2. The format, version 1
- Parts are immutable; new rows stay in the WAL-backed tail until a part is written (as today).
- Blocks of 65,536 rows (also measure 262,144: the 5700X has 32 MB of L3, the laptop 12 MB).
- Per block and column, the cheapest of these (S1 round 2 measured the first four):
  - one value for the whole block;
  - offset from the minimum, bit-packed at the exact width in 1,024-value lane groups;
  - runs;
  - a sorted dictionary with bit-packed codes;
  - to try next: runs of dictionary codes, for the three columns S1 left above 1.2x;
  - delta for sorted columns;
  - decimal scaling for floats (from `.dash`), raw otherwise.
- Text: one dictionary per part plus codes (folds Sprint 2-3's table dictionaries into the
  format); long, mostly unique text stored raw with offsets, light compression only if measured
  to help scans.
- Per block: min, max, null count, and sum where it applies (reported as precomputed, X7).
- Footer with offsets and CRC; written with `write_atomic` (tmp, fsync, rename, directory fsync);
  a format version in every file.
- **Tests:** every encoding against a plain decode, including NULLs, overflow and empty blocks;
  random data round trips; the SQL fuzz against DuckDB.

#### S2 text compression, chosen by research and measurement (26 December 2026)

First full import: 22 GB against Vortex's 15 GB (1.47x), almost all in text. One cause was a
bug: the FSST compressor was rebuilt from all 255 symbol slots, empty ones included. The user
then asked to research the best current method before changing anything.

What others do:
- **Vortex 0.97** (its source, `vortex-btrblocks`): per chunk, compresses a sample with each
  scheme and keeps the smallest: a dictionary (values and codes compressed again), FSST,
  OnPair, Zstd. Lengths and offsets go through its integer cascade.
- **OnPair** (Gargiulo and Venturini, arXiv 2508.02280, 2025; Rust crate `onpair`, Apache-2.0,
  by Vortex's authors): a dictionary of up to 2^12-2^16 frequent substrings, fixed-width
  codes, decoding by gather-copy, search on the codes without decoding. Ratios near BPE's at
  FSST-like speed. Its authors advise a value dictionary first on low-cardinality columns,
  then OnPair over the distinct values.
- **DuckDB**: picks per column segment among dictionary, FSST, RLE, bit packing and constant;
  DICT_FSST combines a dictionary with FSST on its values. **ClickHouse**: LZ4 or ZSTD over
  column blocks, LowCardinality for dictionaries; no per-row access.

Measured (`speedydb probe-text`, 5,242,880 sorted hits rows, 8 text columns, 1,525 MB plain,
`bench_results/v2/desktop-5700x/probe_text.txt`; MB stored, decode GB/s on one thread):

| method | MB | decode |
|---|---|---|
| SPB then (block dictionary when 20% smaller, FSST) | 259 (5.9x) | 2.1 |
| FSST per block, trained over the whole block | 778 (2.0x) | 2.2 |
| OnPair16 per block | 427 (3.6x) | 5.7 |
| OnPair16 per 16 blocks | 372 (4.1x) | 2.6 |
| **dictionary when 20% smaller, values OnPair16; else OnPair16** | **190 (8.0x)** | **4.1** |
| zstd 3 (reference; no row access) | 161 (9.5x) | 2.9 |

Per column alone against Vortex (`--sizes`, 2,621,440 rows, `probe_sizes.txt`): SPB 1.19x in
all, the text columns 1.26-2.23x and nearly all of the gap. Projected with the chosen method,
text is 113 MB against Vortex's 115.

**Chosen:** text blocks are a dictionary (when 20% smaller) whose values are OnPair16-compressed,
else OnPair16 over the rows; raw when that is not smaller. FSST goes. Integers next: runs whose
values and lengths are compressed again (BtrBlocks' cascade, as Vortex does), because
ResolutionWidth (1.60x), RegionID (1.26x) and similar run-heavy columns lead the remaining gap.

Result (`probe_text_onpair.txt`, `probe_sizes_cascade.txt`): SPB text blocks 187 MB on the
5.2M-row sample (8.1x; 259 MB before), URL now smaller than Vortex's. With runs cascaded, all
columns alone: **1.03x Vortex's** (1.19x before; bar 1.1x). ResolutionWidth 1.52x to 1.23x,
RegionID 1.24x to 1.08x, ClientTimeZone 0.90x. Left above 1.2x: OriginalURL 1.90x,
SearchPhrase 1.48x (mostly empty strings: a "most common value plus exceptions" scheme, as
BtrBlocks' Frequency and Vortex's sparse ones, would fit), a few timing columns. Text decodes
at 2.1 GB/s on one thread through SPB's path against 4.1 GB/s for OnPair's own loop: room
left in our decode path.

### S3. Reading it fast
- A DataFusion table over our parts: projection, block skipping from statistics, filters on the
  encoded bytes, late materialization.
- The common aggregates run as fused loops on the blocks (X6), with AVX2 and plain versions
  chosen at start (Sprint 7). DataFusion keeps parsing, planning and every rare query.
- Stop early with LIMIT using block min/max (Sprint 5) lands here, since it needs these stats.

#### S3 as built and measured (26 December 2026, home PC, same binary for both formats)
Built, each kept because it measured a gain (bench_results/v2/desktop-5700x/spb_*):
- **Column-major parts.** Block by block, 4 of 105 columns touched the whole file and
  read-ahead flooded the page cache: Q10 47 s, Q19 148 s, Q24 135 s. Each column's blocks
  together (ClickHouse wide parts, Parquet column chunks): 1.25 s, 2.2 s, 1.3 s.
- **Filters in the scan before other columns are decoded** (DuckDB filter pushdown, Parquet
  row filters), conjunct by conjunct, fewest columns first.
- **Dynamic filters** (top-k cut-off, join bounds) skip blocks by min/max through DataFusion's
  PruningPredicate: Q24 1343 to 240 ms, Q25 425 to 63 ms (Vortex 203), Q27 432 to 70 ms.
- **LIKE '%x%' on OnPair codes without decoding** (OnPair's substring automaton): Q21 1149 to
  401 ms (Vortex 443), Q22 1352 to 870 ms.
- **Text decoded only for the rows left** (a quarter of a block or fewer) and `= ''`/`<> ''`
  from the lengths: Q23 2175 to 967 ms (Vortex 1388), Q22 to 595 ms.
- Removed: filters evaluated once per distinct value of dictionary blocks (no gain measured).
- Removed: read-ahead hints (madvise WILLNEED on the next 4 blocks). Stop line: 10% faster cold
  first runs, repeats no slower. Got: all columns ahead 1274 to 1181 ms but Q24 7.9 to 29 s;
  filter columns only 1203 ms (6%), repeats 125 to 132 ms, Q20 16 to 111 ms. Q11/Q12 cold
  were 3.5x faster with it: a later try should read ahead with explicit reads on a thread
  (ClickHouse's pread_threadpool), not kernel hints.

Full ClickBench, two runs, repeats (geomean of 43): **SPB 133 / 125 ms, Vortex 156 / 158 ms,
DuckDB 115 / 110 ms**; no wrong answers. Cold first runs (page cache emptied before each
query, each format alone): **SPB 1274 ms, Vortex 2392 ms**. Files 15.4 GB against 15.8 GB;
full import 9.7 minutes. SPB slower than Vortex by more than 20% in both runs: Q11, Q12, Q14,
Q31 (grouping by text codes after `<> ''`), Q26 (ORDER BY text LIMIT 10), Q32.

Correction, same evening: those cold runs were partly warm (a live process keeps the pages it has mapped through `drop_caches`). With a fresh process per query, SPB 9.8 s and Vortex 9.7 s: a tie. See PLAN_PHASE3_FASTEST.md §6a.

Against the S6 bar: first runs tie (was reported as 1.9x), files pass, suites pass; repeats 1.17x/1.26x
(bar 1.3x) and too many slower queries fail; import and ingest not compared yet (S4 not
built). **Vortex stays for now.**

### S4. Ingest and durability
- Live tables fold and merge into our parts; WAL, MANIFEST and recovery unchanged.
- **Gate:** kill20, kill8x100, 1,000 crash iterations and 100 at scale 100 all pass; ingest
  rows/s not lower than with Vortex.

**Built (28 December, night), behind `SPEEDYDB_PART_FORMAT=spb` (default still Vortex):**
- Folds, merges, re-sorts and DELETE/UPDATE rewrites write SPB parts when the switch is on and
  SPB stores the schema (else Vortex). A file is closed past `SPEEDYDB_PART_SPB_MB` (512) of
  encoded blocks, as the writer holds a file's blocks until it ends. Publishing keeps its own
  fsyncs and save points; the writer's are skipped.
- Reads take Vortex, SPB or both (a union). Each part opens its SPB files once and keeps them
  while it lives (mmap: on Windows a merged part's file can be deleted only after the queries
  that hold it end; the tests run on Linux).
- Merges stay a streaming k-way merge: a sorted SPB file scans as one stream, declared sorted;
  an unsorted one as one stream, sorted on its own (several streams made DataFusion choose one
  big sort, caught by `general_table_ingest_fold_reopen_merge_and_sql`).
- The index's row choice (granules, blooms, n-grams) picks the SPB blocks to read; the filters
  still run on every row read.
- Not done: tables written with SPB parts are not readable by older builds (no format number
  change yet); `speedydb convert` for old tables.

Gate so far, all with SPB parts (`scripts/v2/s4_tests.sh`, `bench_results/v2/desktop-5700x/s4`):
unit tests, pytest and the fuzzer, kill20, kill300 (219 folds, 57 merges), kill8x100 pass;
fault: 13 of 17 passed in the run; the first 4 timed out while the SMR disk was rewriting
after the crash runs (fsync about 2 s; the container idle), and passed twice on a rerun,
taking turns with Vortex, which passed as well (`fault_rerun.txt`). Left: 1,000 crash
iterations, 100 at scale 100.

**Ingest** (`scripts/v2/ingest_ab.sh`: `gtable_ingest_compare.py`, 16 clients, 10K-row Arrow
batches, 20M rows, SPB and Vortex taking turns). First pairs: SPB 656K and 700K rows/s against
940K, files 2.5-3x Vortex's. Cause, from `spb-info` on a kept table: `price` (a double) was
24.4 of a part's 25 MB, stored raw; Vortex stores doubles with ALP. Built **ALP** in SPB
(`spb::alp`, Afroozeh, Kuffó, Boncz, SIGMOD 2024; what DuckDB and Vortex use): a block's doubles
as integers n with v == n * 10^f / 10^e bit for bit, the integers stored by `ints`, the rest
kept as exceptions; one (e, f) per block from a scattered sample (a fixed stride fell in step
with the test data's pattern), chosen again on the failures when over 1 in 8 fail; raw when it
saves under a tenth. `SPEEDYDB_SPB_ALP=off` writes raw; files with either read.
After ALP (`s4/ingest_alp`, `s4/ingest_alp2`): fold writes 123-188 ms against Vortex's
221-240 ms for 2.08M rows; parts smaller than Vortex's (176 MB against 233-253 MB on disk in
the first two pairs). Rows/s per pair, SPB/Vortex: 863/979, 902/965, 807/832, 799/477,
674/240 (K rows/s; the disk slowed through the last pairs, Vortex p99 commit up to 4.1 s), and
919/896 in a 10M-row run. Level within this disk's noise, not slower in the folds; to be
confirmed on the laptop's SSD. Answers equal in every run.

### S5. The full comparison, both machines
- ClickBench (first runs and repeats, two passes), import time, disk size, ingest rows/s, peak
  memory, 4 CPU / 8 GB and 2 CPU / 4 GB, 200,000 fuzz queries. Losses reported next to wins.

### S6. Retire Vortex, only if it wins

**Decided by the maintainer on 30 December 2026: Vortex is retired, and SPB is the default.** The bar was
not fully met, and the decision was made knowing that: on the laptop every line passed except "at
most 3 slower" in repeats (6 and 7 queries, 1-15%) and imports 2% slower; on the home PC "at most 3
slower" cold (5 queries, 1.5-7%), not yet run with the last build. What changed is at the end of this
file.

**The bar (set by the user, 26 December 2026):**
- ClickBench geomean at least **1.3x** faster than V2 on Vortex, in repeats **and** first runs,
  on both machines;
- no query more than 20% slower, and at most 3 slower at all;
- files at most 1.1x Vortex's; import and ingest not slower;
- all suites pass.

If it passes: new tables use our format; `speedydb convert` rewrites old tables (never deletes
the originals); the Vortex reader stays read-only for one release, then the dependency goes
(report build time and binary size). If it fails: our format is removed, Vortex stays.

## Optimizations in the same phase
Ordered after this PC's measurements, each with its own stop line from `SPRINT_PLAN_V2.md`:
fused loops (X6), stop early (Sprint 5), per-block totals (X7, its own result row), AVX2 and a
profile-guided build (Sprint 7), first runs of Q13, Q15, Q34.

## Risks
- Size of the work: text columns (URL has 18M distinct values) are the hard part.
- Correctness: a new format is a new place to lose data. Kill tests run on every step from S4.
- The home PC's data sits on a 5400 rpm SMR disk, so first runs here measure the disk. Compare
  formats within one run; confirm on the laptop's SSD before retiring anything.

## Order (decided by the user, 26 December 2026)
S1 starts right after the home PC's benchmarks, **before Sprint 5**. The maintainer handed day-to-day
decisions to Claude: the aim is the fastest engine this hardware allows, then the same build is
tested on the laptop.

## Open questions for the user
1. How long old Vortex tables stay readable.

## Vortex retired (30 December 2026)
- **Imports and live tables write SPB.** `SPEEDYDB_IMPORT_FORMAT`, `SPEEDYDB_PART_FORMAT` and
  `import --format` still take `vortex`, to compare.
- **Old tables open as before.** Merges of a live table's Vortex parts write SPB, so it changes over
  as it is used. `speedydb import OLD NEW` rewrites an imported table as SPB and keeps the old one.
- **Decimal, list and struct columns** went to Vortex at first. SPB stores them since the same day
  (step 1 of `PLAN_MIGRATION.md`).
- **Found while switching, and fixed:** opening an imported SPB folder as a live table saw no files;
  `GROUP BY` on text was sampled only on Vortex, so SPB tables always took DataFusion's general way;
  an SPB folder with a part added without text codes would not open.
- **Checked:** all suites pass with SPB as the default (133 unit tests, 26 Python, 20 kills, 8 kills at
  100x, 17 faults) and with Vortex parts (26, 20, 40 and 8 kills, faults). The 24 grouping queries,
  four rounds taking turns (`bench_results/v2/laptop-ultra7/retired`): 0.955x the time of the build before
  30 December (0.947 for the same queries in the morning: level), all faster than Vortex (0.68x).
- **Not checked:** the home PC with this build, and ingest speed with SPB parts on the laptop (it was
  level with Vortex on the home PC on 28-29 December).

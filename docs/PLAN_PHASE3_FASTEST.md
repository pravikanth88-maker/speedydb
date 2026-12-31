# Phase 3 plan: the fastest this hardware allows (26 December 2026)

Written during a planning pause (no code, no benchmarks). Builds on
[RESEARCH_TOP_ENGINES.md](RESEARCH_TOP_ENGINES.md) (25 December) and the Phase 2 results in
[PLAN_PHASE2_STORAGE.md](PLAN_PHASE2_STORAGE.md). Everything here follows the rules in
[EXPERIMENTS.md](EXPERIMENTS.md): no code for one query, no stored results between runs, a stop
line set before each step, code removed when it misses its stop line.

## 1. Goals, restated

1. **Query speed:** the fastest engine on the hardware it runs on, first on ClickBench's 43
   queries, then on general SQL (joins, sorts, windows).
2. **Ingest:** ClickHouse-class rows per second, with ACID durability (fsync before the ack).
3. **General purpose:** every speed-up must be a mechanism that works for any query of that shape,
   checked by the SQL fuzzer against DuckDB.
4. **CPU only**, small machines included (4 and 2 CPUs).
5. **Then** compare with ClickHouse and DuckDB on the same machine, in the same run.

## 2. Where we stand (home PC, same binary, 26 December)

| | SpeedyDB on SPB | SpeedyDB on Vortex | DuckDB |
|---|---:|---:|---:|
| ClickBench repeats, geometric mean of 43 | 125-133 ms | 156-158 ms | 110-115 ms |
| Cold first runs (cache emptied before each query) | 1274 ms | 2392 ms | not measured |
| Files | 15.4 GB (12.4 GB of columns, 3.0 GB of text dictionaries) | 15.8 GB | |
| Durable ingest (laptop, earlier) | 1.8-3.4M rows/s (5 columns), folds cap at 3-4M | | ClickHouse: 1.1M with fsync, 2.5M without |

Missing from the retire bar for Vortex: repeats 1.2x faster (bar 1.3x), six queries more than 20%
slower (Q11, Q12, Q14, Q26, Q31, Q32), S4 (live tables writing SPB) not built.

## 3. This PC's limits

| Part | What it is | What it allows |
|---|---|---|
| CPU | Ryzen 7 5700X: 8 Zen 3 cores, 16 threads, up to 4.6 GHz, AVX2 (no AVX-512), 32 MB L3, 512 KB L2 per core | about 0.5-1 billion simple operations per second per core, 8 times that in SIMD lanes |
| Memory | 2 x 16 GB DDR4 **running at 2133 MT/s**; the kit (F4-3200C16) is rated 3200 | 34 GB/s peak. **Measured: 29 GB/s read, 17 GB/s copy** (`membw.txt`). XMP on: 51 GB/s peak |
| Random memory reads | about 80-90 ns each | **measured: 357 million per second across all cores** (90 million on one), so a hash table bigger than the caches costs at least 2.8 ns per row |
| Data disk | Seagate ST4000DM004, 5400 rpm SMR hard disk (D:), holds Docker's disk image | **measured through Docker's disk image: 63-104 MB/s** reading whole files in order; about 10-20 ms per fsync |
| Fast disk | Samsung 960 EVO 250 GB NVMe (C:), nearly full | about 3 GB/s; can't hold the data now |
| Docker | 16 CPUs, 15.6 GB memory | the 100M-row table and its working memory fit |

**What follows from these limits:**

- **Hot runs depend on the CPU and memory, not the disk.** 100M rows is little work for one core
  per row. A plain scan of a small number column (AdvEngineID is 1.9 MB compressed) should take
  about 1-3 ms. What costs time is hash tables bigger than the caches (17.6M distinct UserIDs,
  100M WatchID groups), per-row text work, and fixed costs per query.
- **Cold runs are bounded by the hard disk.** Each query needs at least (bytes it reads) / 160
  MB/s. URL alone is 1.68 GB, so any query that reads URL needs at least about 10 s cold
  (Q21 now takes 19.9 s). Cold speed comes from reading fewer bytes: smaller columns, skipped
  blocks, reading only the needed columns, reading in order.
- **Durable ingest is bounded by the hard disk too.** A ClickBench row is about 700 bytes before
  compression, so an uncompressed write-ahead log tops out near 200k rows/s for wide rows.
  Narrow rows (5 columns, about 40 bytes) top out near 4M rows/s. Compressing the log (LZ4)
  raises both limits by its compression ratio. The 10-20 ms fsync means group commit is a must.
- **Two hardware changes for you (both your call, both your settings):**
  1. **Turn on XMP in the BIOS.** The memory you own is rated 3200, and it runs at 2133. That's
     about 50% more memory bandwidth for every engine, with no new hardware. Every engine
     benefits, so comparisons stay fair, but all earlier numbers from this PC must be measured
     again afterwards.
  2. **An SSD for the data** would make cold runs 10-20x faster. Not possible on the current C:
     drive (250 GB, nearly full).

### The practical target: Umbra on a c6a.4xlarge

ClickBench's reference machine, AWS c6a.4xlarge, has the same CPU generation and core count as
this PC: 8 Zen 3 cores, 16 threads, at lower clocks (about 3.6 GHz) but with more memory
bandwidth. So the best per-query times published for it are a fair estimate of what can be done
here. Umbra holds most of them (Umbra, CedarDB and Hyper are closed source; their ideas come from
their papers).

| Hot times, ms | SPB here | DuckDB here | Umbra (c6a) | ClickHouse (c6a) | SPB / Umbra |
|---|---:|---:|---:|---:|---:|
| Geometric mean of 43 | 125 | 110 | **31** | 133 | 4.0 |

Source: the raw result files in the ClickBench repository (Umbra 12 December 2026, ClickHouse 21
July 2026, DuckDB 12 December 2026). pgrust (open source, 15 ms) and elosdb (28 ms) are also
ahead, but young and weak on random queries (see RESEARCH_TOP_ENGINES.md §4).

**Targets, in stages,** each measured in one run here:
1. Faster than DuckDB here: under 100 ms.
2. ClickHouse class: under 65 ms (ClickHouse's 133 ms on c6a, scaled by how DuckDB's times
   differ between c6a and here, is roughly 70 ms here).
3. Umbra class: under 40 ms. That's the long-term goal of "the fastest this hardware allows".

## 4. Query by query: where the time goes and how the leaders do it

Query by query, our time against Umbra's (c6a) shows where the gaps are:

| Kind of query | Queries | SPB here, ms | Umbra c6a, ms | Gap |
|---|---|---|---|---:|
| Answers from block statistics | Q1, Q7 | 0.2, 0.3 | 1, 1 | none |
| Short number scans | Q2, Q3, Q4, Q8, Q30 | 10, 24, 25, 18, 33 | 4, 8, 13, 4, 9 | 2-4.5x |
| Point lookup | Q20 | 18 | 2 | 9x |
| COUNT(DISTINCT) big | Q5, Q9, Q10, Q11, Q12, Q14 | 691, 1112, 1292, 172, 228, 624 | 55, 143, 206, 21, 24, 288 | 2-13x |
| COUNT(DISTINCT) on codes | Q6 | 56 | 77 | we lead |
| GROUP BY text (codes) | Q13, Q15, Q34, Q35 | 157, 270, 863, 774 | 144, 159, 651, 645 | 1.1-1.7x |
| GROUP BY numbers, many groups | Q16, Q17, Q19, Q31, Q32, Q33, Q36 | 272, 978, 2485, 912, 959, 5832, 272 | 146, 301, 510, 68, 98, 663, 120 | 2-13x |
| GROUP BY with LIMIT, no ORDER BY | Q18 | 995 | 65 (pgrust 7, ClickHouse 8) | 15x |
| LIKE '%x%' | Q21, Q22, Q23 | 376, 552, 930 | 112, 54, 65 | 3-14x |
| Top-N by time or text | Q24, Q25, Q26, Q27 | 91, 70, 348, 74 | 23, 4, 9, 4 | 4-39x |
| Length and regex on text | Q28, Q29 | 1476, 5455 | 42, 426 | 13-35x |
| Filtered by the sort key | Q37-Q43 | 6-89 | 3-21 | 1.5-4x |

The biggest gaps are not in reading data. They are in four mechanisms: **hash aggregation with
many groups**, **work on text (once per distinct value instead of per row)**, **top-N (read the
best blocks first)**, and **LIMIT without ORDER BY**. Each is general and used by several leaders.

### A. Short number scans and fixed costs (Q2-Q4, Q8, Q30, Q37-Q43)

- **Limit:** the data is 2-260 MB compressed; a scan is 1-5 ms. What's left is the fixed cost
  of each query (planning, starting threads, DataFusion's operators) plus per-row decoding.
- **How the leaders do it:**
  - Umbra, CedarDB and pgrust compile scan, filter and sum into one loop per query.
  - ClickHouse and DuckDB use vectorized loops over blocks with SIMD.
  - All of them sum run-length runs as value × length without expanding them.
- **For us:**
  1. Measure the fixed cost per query first (Q1 takes 0.2 ms, so planning is cheap; Q2 takes 10
     ms for 1.9 MB of data).
  2. Sum and count straight from RLE and FOR blocks, with a mask built in SIMD. `spb/agg.rs`
     already answers aggregates without GROUP BY; extend it to filters on any block kind.
  3. **Algebraic rewrite:** `SUM(x + c)` becomes `SUM(x) + c * COUNT(x)` (Q30, and any
     dashboard with derived sums). ClickHouse has this rule
     (`optimize_arithmetic_operations_in_aggregate_functions`).
  4. For Q37-Q43, profile Q40 (89 ms against 21) first: the CASE over Referer is likely decoded
     for every row.

### B. Point lookups (Q20)

- **Limit:** UserID is 259 MB compressed. A full scan takes about 10 ms; Umbra needs 2 ms, so it
  skips blocks.
- **How the leaders do it:**
  - Min and max per block (all of them).
  - Data Blocks (Umbra's design) adds a small lookup table that narrows the range inside a block.
  - ClickHouse offers bloom-filter skip indexes.
- **For us:** a membership test per block, chosen at write time for columns with many distinct
  values. Options:
  - binary search in sorted block dictionaries, which SPB DICT blocks have;
  - a small xor or bloom filter per block for FOR and RLE blocks.

  This is general: every `WHERE id = x` benefits.

### C. COUNT(DISTINCT) (Q5, Q9-Q12, Q14)

- **Limit:** 17.6M distinct UserIDs. A set of that size is 140+ MB, far beyond the 32 MB L3. If
  every row probes a table in memory, the cost is about 100M random reads, at least 100 ms. With
  radix partitioning, each partition fits in L2 and the cost is mostly memory traffic: about
  40-60 ms. Umbra: 55 ms.
- **How the leaders do it:**
  - **ClickHouse** (from its source, `UniqExactSet`):
    - Each set starts with 16 inline cells, becomes a hash table, then splits into 256 buckets
      past 100,000 values. Buckets are merged in parallel, each worker claiming the next
      bucket from a shared counter.
    - Integers are stored as themselves, text as a 128-bit hash.
    - Consecutive rows with the same value are skipped without a branch.
    - It prefetches 16 rows ahead.
  - **ClickHouse top-K:** for `ORDER BY uniqExact(...) LIMIT n`, each bucket keeps only its own
    best n (`bucket_top_k`). That's exact, because a group outside its bucket's top n already
    has n groups ahead of it.
  - **DuckDB and Umbra** use thread-local tables, then radix partitions, then a merge per
    partition with no global table.
  - **Aggregation on compressed data:** a block's dictionary already holds its distinct values,
    and an RLE run holds one value. This is C-Store's "operate on compressed data" (Abadi 2006).
- **What we have:**
  - `sql/distinct.rs`: 64 partitioned sets, integers only, keys in a u128.
  - Text COUNT(DISTINCT) already runs on `#code` columns.
- **For us:**
  1. Profile Q5, Q9-Q12 and Q14 on SPB against the floor: which part costs the time (decoding,
     hashing, merging, or DataFusion's operators around them)?
  2. Feed the sets from compressed blocks. For DICT blocks, insert the block's dictionary
     values with no row loop (no GROUP BY), or (group, value) pairs deduplicated per block. For
     RLE blocks, insert one value per run.
  3. Per-bucket top-K for `ORDER BY COUNT(DISTINCT) LIMIT n` (Q9, Q11, Q12, Q14), using
     ClickHouse's exactness argument.
  4. Q11 and Q12 (text group keys after `<> ''`): group on the `#code` columns and decode only the
     10 winners. This is where SPB trails Vortex now.

### D. GROUP BY numbers with many groups (Q16, Q17, Q19, Q31-Q33, Q36)

- **Limit:** Q33 has about 100M groups. Its hash state is gigabytes, so the floor is memory
  traffic: partitioned writing and reading of about 3-5 GB, about 200-300 ms. Umbra: 663 ms.
  Q31 (about 13M rows after the filter, about 9M groups) should take under 100 ms; we take 912.
- **How the leaders do it:**
  - **ClickHouse** (from its source, `AggregatedDataVariants`) picks a hash table by key type:
    - 8- and 16-bit keys go into a plain array indexed by the key, with no hash.
    - One key of 32 or 64 bits gets a hash table on that integer.
    - Several fixed-width keys are packed into one 64-, 128- or 256-bit integer.
    - Text is split by length into four sub-tables (≤ 8, ≤ 16, ≤ 24 bytes as integers, longer
      as views).
    - Tables become two-level (256 buckets) at 100,000 keys or 50 MB, and the buckets are merged
      in parallel.
  - **DuckDB:**
    - Payload rows are kept separately from a pointer array that holds a few bits of the hash
      (the "salt"), so most failed probes never touch the row.
    - Each thread switches to radix partitions past 10,000 groups.
  - **pgrust:**
    - Equal neighbouring keys are counted in registers.
    - "Two passes for top groups": count by one key to get upper bounds, then compute the full
      aggregates only for keys whose bound can still reach the top n.
  - **Quickwit's agent team** found that half of Q33's time went to copying growing arrays, and
    switched to grow-only pages (5.9 s to 3.1 s).
- **What we have:**
  - `sql/intgroup.rs`: run collapse, a 16K-group local table, scatter into 512 partitions, one
    or two integer keys packed in u64 or u128, and expressions over keys computed after (Q36).
  - So part of this exists, but Q31-Q33 on SPB still take 0.9-5.8 s.
- **For us:**
  1. Profile first: does `intgroup` run at all on SPB plans (filters now sit inside the scan)?
     How much goes to decoding, scattering, merging, growing arrays and the final sort?
  2. Pick tables by key type as ClickHouse does: direct arrays for 8- and 16-bit keys and for
     dictionary codes with small dictionaries; packed u64 or u128 otherwise.
  3. Fused scan and aggregate: decode a block straight into the scatter step, without Arrow
     batches in between.
  4. Feed RLE runs as (key, count) and DICT codes through a per-block code-to-group map.
  5. Top-K per bucket for `ORDER BY COUNT(*) LIMIT n` (Q16, Q17, Q19, Q31-Q33), and pgrust's
     two passes where the key has many distinct values.
  6. Grow-only pages for aggregate state, so tables are never copied when they grow.

### E. GROUP BY with LIMIT and no ORDER BY (Q18)

- **Rule:** any n groups are a correct answer, but each one's aggregates must be complete.
- **How the leaders do it:**
  - pgrust and ClickHouse 26.10 read blocks in key order and stop when n groups are complete:
    Q18 in 7-8 ms, against Umbra's 65.
  - ClickHouse also has `group_by_overflow_mode = ANY`: a frozen set of kept keys shared by
    all streams.
- **For us:** when the input is sorted by the group keys, walk blocks in key order and stop early.
  Otherwise freeze the first n keys and make the rest of the scan a probe of an n-entry table.
  Both are exact.

### F. Text: LIKE, length, regex, CASE (Q21-Q23, Q28, Q29, Q40)

- **Limit:** URL is about 8 GB as plain text, so scanning it decoded takes at least 300 ms. The
  leaders take 54-112 ms, so they don't look at every row's text.
- **How the leaders do it:**
  - **Umbra, CedarDB and pgrust: once per distinct value.**
    - Each block or part has a sorted dictionary.
    - The matcher runs on each distinct value once and sets one bit per code.
    - Rows then only look up their bit.
    - pgrust also keeps that bit table between queries. We won't: it's a stored result (rule 2).
  - **CedarDB's string compression** (dictionary, then FSST on the dictionary entries) made cold
    runs of Q21-Q24 and Q28 up to 40% faster. Hot runs were up to 2.8x slower, because LIKE had
    to decompress nearly every string. Lesson: compressed text helps reading from disk and hurts
    work in memory unless the work runs on the compressed form or on distinct values.
  - ClickHouse's `%x%` is a plain substring search, as fast as `position()`. Regex functions use
    RE2.
- **What we have:**
  - `LIKE '%x%'` searched on OnPair-compressed text.
  - `= ''` and `<> ''` from the lengths.
  - Decoding of only the rows left.
  - An earlier per-distinct-value filter for DICT blocks gave no gain and was removed. The
    reason wasn't found; it must be found before trying again (maybe the dictionaries were
    nearly as large as the blocks, or the column was decoded anyway).
- **For us:**
  1. **Any deterministic expression on a dictionary column, evaluated once per distinct value per
     block.** Results are gathered by code. This covers LIKE, `octet_length`, `regexp_replace`,
     CASE and `lower` alike, so it is general. Turn it on only when the block's distinct count is
     well below its rows, a test that costs nothing (we know both).
  2. **Lengths without decoding:** store each value's decoded length in OnPair blocks (a small
     bit-packed list). Q28 then reads lengths, not text (1476 ms, Umbra 42).
  3. Q29 (`regexp_replace` on Referer): once per distinct value, plus a check that the `regex`
     crate takes its fast path (literal prefix, DFA).
  4. Measure hot and cold both, given CedarDB's lesson.

### G. Top-N (Q24-Q27)

- **Limit:** 10 rows are needed. With min/max per block and blocks read best-first, only a few
  blocks are touched: a few ms.
- **How the leaders do it:**
  - **ClickHouse 25.12:**
    - Blocks are read in order of their min (or max) of the sort column.
    - Blocks that can't beat the current 10th value are skipped: 5-10x faster, 10-100x less data.
    - Lazy materialization reads the other columns only for the final rows (Q24: `SELECT *`).
  - **pgrust:** ZoneWalk, the same idea, chosen by cost.
- **What we have:** dynamic filters skip blocks by min/max (Q25 425 to 70 ms). But blocks are
  read in file order, so the cut-off tightens slowly.
- **For us:**
  1. Order the block queue by min or max of the ORDER BY column, so the first blocks set a tight
     cut-off at once.
  2. Min and max for text blocks, so `ORDER BY SearchPhrase` (Q26: 348 ms, Umbra 9) skips too.
  3. True lazy materialization for `SELECT *` top-N: carry the row id, then read the other
     columns of 10 rows (Q24).

### H. GROUP BY text (Q13, Q15, Q34, Q35, Q37, Q38)

- **Status:** close to Umbra already (1.1-1.7x), because text is grouped on codes.
- **For us:** better table choice (section D) and decoding only the winners. Low priority.

### General SQL after the 43

The same classes cover most analytics. What ClickBench doesn't test:

- **Joins:** CedarDB's "simple, efficient and robust hash tables" paper, and DuckDB's
  partitioned joins.
- **Sorts:** DuckDB 1.4's k-way merge sort.
- **Window functions.**
- **Spilling to disk.**

Benchmarks for that stage: TPC-H (SF10), the H2O.ai group-by and join benchmark, and
ClickBench's randomized version. That phase gets its own plan when the 43 are done.

### Compiled queries, later

Umbra, CedarDB and pgrust compile each query to machine code. ClickHouse and DuckDB don't, and
ClickHouse is within 1.5x of Umbra on most aggregation queries. Rust generics give one
specialized loop per key and aggregate type at build time, which is most of the gain for these
shapes. Decision: **no compiler now.** Look again if fixed costs and loops are still the gap
after sections A-G.

## 5. Ingest: what to take from QuestDB

QuestDB reaches 11M rows/s (TSBS, 10 symbol and 10 integer columns, 32 vCPUs, loader on the same
box) and 19M rows/s with pre-encoded binary frames. Its write path, from its docs:

1. **Protocols:** line protocol (text) and QWP, a binary columnar protocol over WebSocket.
   Symbols are dictionary-encoded per session, so later frames send codes only.
2. **WAL per table and per connection**, so writers never block each other. A sequencer gives
   each commit a transaction number, and readers see only sequenced data.
3. **Apply in the background:** many WAL transactions are sorted and applied as one block to
   plain column files (one file per fixed-width column, two for text).
4. **Durability ("adaptive" mode):**
   - Each commit flushes only its WAL files, with group commit (a 50 ms window by default; 0
     means no acknowledged commit can be lost).
   - Table files are flushed at save points, once a minute or every 5M rows.
   - Recovery: the last save point, then the WAL after it. A failed fsync stops the server on
     purpose.
5. **Out-of-order rows:**
   - Late rows are radix-sorted by timestamp in memory, then split into the parts before, inside
     and after the existing data.
   - Since 10.3, a late commit appends new "pieces" to the affected partition instead of
     rewriting it. Compaction merges the pieces later.
6. **Symbols** (interned text), so rows store integers.
7. **Dedup** on chosen key columns (UPSERT or SKIP).

**What we already have:**
- WAL records in Arrow IPC with group commit and fsync before the ack.
- An in-memory tail, so readers see new rows at once.
- Folds into sorted Vortex parts, merges, and crash and fault tests.

**Our limits:**
- Folds sort and compress at 3-4M rows/s on the ingest path.
- The tail is capped at 16M rows, after which ingest answers 503.
- One WAL for all writers.
- Text codes only for imported tables.

**What to adopt, in order** (S4 of Phase 2 becomes this):

1. **Symbols for live tables:** a table-wide, append-only text dictionary assigned at ingest, so
   live tables get text as numbers too (an open Sprint 2-3 gap). SPB's `#code` columns then
   come for free.
2. **Two tiers, as QuestDB, Umbra and ClickHouse do:**
   - A fold writes a light SPB part: FOR or plain blocks, no OnPair, no sort beyond the time
     order it has.
   - Background merges re-encode and sort into full SPB.
   - This takes the compression cost off the ingest path. It is the main limit now.
3. **WAL per connection, with a sequencer:** parallel writers append without a shared lock;
   commit order comes from the sequencer.
4. **LZ4-compressed WAL records:** on this hard disk the WAL's write bandwidth is the limit for
   wide rows. Stop line: at least 1.5x more durable rows/s for ClickBench-wide rows.
5. **Save points:** fsync part files at save points instead of at every fold, with WAL replay on
   recovery. The crash and fault tests must keep passing unchanged.
6. **Out-of-order and dedup:** QuestDB's prefix/merge/suffix split and append-only pieces, for
   time-series tables. Later, if tests show the need.
7. **A binary streaming protocol** (Arrow over a long-lived connection, symbols sent once per
   session). Later: Arrow IPC over HTTP already avoids parsing.

**Ingest targets on this PC (durable, three runs, the median counts):**
- Narrow rows (5 columns): at least 5M rows/s.
- ClickBench-wide rows: at least the disk's limit with a compressed WAL.
- Insert p99 under 300 ms.

Compare with ClickHouse and with QuestDB (its Docker image) in the same run, both with fsync and
in their defaults.

## 6. Order of work

Each step: profile, research the best current method (standing rule), build, all suites, the SQL
fuzzer, then ClickBench against Vortex and DuckDB in one run. Results and misses go into
SPRINT_PLAN_V2.md.

| # | Step | Queries | Stop line (set now) |
|---|---|---|---|
| 0 | **Groundwork:** memory bandwidth test; a script giving each query's bytes, rows and distinct counts (its floor); a profile of every query over 2x its Umbra time | all | none (measurement only) |
| 1 | **Aggregation:** table chosen by key type, fused with the scan, fed by RLE and DICT blocks, top-K per bucket, LIMIT without ORDER BY | Q5, Q9-Q12, Q14, Q16-Q19, Q31-Q33, Q36 | geometric mean of these 16 at least 2x faster, nothing else 5% slower |
| 2 | **Text once per distinct value, lengths without decoding** | Q21-Q23, Q28, Q29, Q40 | these 6 at least 2x faster hot, cold no slower |
| 3 | **Top-N, best blocks first, text min/max, lazy columns** | Q24-Q27 | these 4 at least 3x faster |
| 4 | **Fixed costs, sums from RLE and FOR, SUM(x + c), block membership filters** | Q2-Q4, Q8, Q20, Q30, Q37-Q43 | these 13 at least 1.5x faster |
| 5 | **Ingest (S4):** symbols, light folds, WAL per connection, LZ4 WAL, save points | ingest tests | targets in section 5 |
| 6 | **Retire Vortex if the bar is met; compare with ClickHouse, DuckDB, QuestDB; laptop and small-machine tests** | all | the S6 bar |
| 7 | **General SQL plan** (joins, sorts, TPC-H, H2O, random ClickBench) | | own plan |

The first three are where 80% of the gap to Umbra is. If all four query steps hit their stop
lines, the estimate is 45-60 ms here: ClickHouse class, past DuckDB, on the way to Umbra class.

## 6a. Step 0 results (26 December 2026, evening)

Files in `bench_results/v2/desktop-5700x/`: `membw.txt`, `query_floors.txt`, `cold_fresh/`,
`profile_s3/`. Scripts: `scripts/v2/probe/membw.c`, `scripts/v2/query_floors.py`,
`scripts/v2/profile_queries.py`.

1. **Hardware, measured:** memory 29 GB/s read, 17 GB/s copy, 357M random reads/s on all
   cores; the data disk 63-104 MB/s through Docker's disk image.
2. **Earlier cold runs were partly warm.** `drop_caches` doesn't evict pages a live process has
   mapped, and the benchmark kept one SpeedyDB process (mmap) and one DuckDB connection (its own
   buffer pool) for all queries. `bench/clickbench.py --cold` now starts a fresh process and
   connection per query, then empties the cache, and records the disk megabytes each first run
   reads. **Truly cold: SPB 9.8 s, Vortex 9.7 s (geometric means): a tie, not the 1.9x
   reported before.** The S6 bar's cold line is open again.
3. **Why SPB reads more from disk cold (33.7 GB against 27.2 for the 43 queries):** WSL 2's
   kernel reads 8 MB ahead on every page fault (`read_ahead_kb = 8192`), and SPB reads through
   mmap. Q2 needs AdvEngineID (1.9 MB) and reads 392 MB: about 8 MB in each of 38 parts.
   Vortex reads exact ranges (82 MB). Fix to try: `MADV_RANDOM` on the mappings and explicit
   reads of exactly the column ranges a query needs (what pread-based engines do). The engine
   must not depend on the kernel's read-ahead setting. Stop line: cold geometric mean 1.3x
   better, repeats no slower.
4. **Hot: most slow queries are 30-180x above their read floor,** so the time goes to work per
   row, not reading (Q2 105x, Q5 77x, Q8 180x, Q9-Q10 99x, Q19 88x, Q29 96x, Q33 167x).
5. **Profiles of the queries over 2x Umbra's time:**
   - Q31-Q33 run in DataFusion's generic GROUP BY. Q33: 100M groups, about 60 s of CPU in the
     final aggregation across threads. Our `intgroup` handles two integer keys only with
     `SPEEDYDB_INTGROUP_TWO_KEYS=on` (off after a laptop measurement on Q32). Here, on: Q31 860
     to 532 ms, Q32 849 to 749, Q33 unchanged (it still falls back, probably the memory cap),
     Q36 no change. Step 1 starts from this.
   - Q29 decodes Referer for every row for `AVG(octet_length(Referer))` and `MIN(Referer)`
     (about 18 s of CPU). The regex itself already runs per code. Lengths without decoding,
     and MIN by sorted code, would remove most of it (step 2).
   - Our own operators (SPB scan, `intgroup`, `distinct`) report no timings to EXPLAIN. Add
     scan and aggregate metrics before step 1, so profiles show where time goes.

### Tried and removed: exact reads (26 December, evening)

`MADV_RANDOM` on SPB's mappings (no kernel read-ahead) and `MADV_WILLNEED` on each block range
before reading it, optionally 4 blocks ahead. Stop line: cold 1.3x better, repeats no slower.

| | Cold, geometric mean | Disk read, 43 queries | Hot |
|---|---:|---:|---:|
| Before (kernel read-ahead, 8 MB) | 9.8 s | 32.9 GB | 151 ms |
| Exact reads | 11.0 s | 21.7 GB | 156 ms |
| Exact reads, 4 blocks ahead | 11.9 s | 24.2 GB | |

A third fewer bytes, yet slower: on this hard disk the number of requests counts more than their
size, and 16 threads asking for small ranges make the head seek. Q24, Q25, Q27 and Q31 gained
(fewer bytes), Q37-Q43 lost 1-5 s each. Removed. Results: `exact_reads/`.

**Second and third tries (same evening), also removed:**

| | Cold | Disk read | Faster than before on |
|---|---:|---:|---:|
| Merged reads: filter columns (or all, unfiltered) per file, gaps under 1 MB merged, up to 16 MB, 2 units ahead | 9.2 s | 21.9 GB | 25 of 43 |
| The same, plus output columns once more than half the blocks pass | 11.5 s | 22.5 GB | 18 of 43 |

Hot runs were unchanged (134 against 137 ms, best of two). Merged reads helped Q24, Q31, Q35,
Q38 and Q43 by 2-3x, but every variant made the small filtered queries (Q7, Q8, Q39-Q42) 2-5x
slower although they read few bytes: something in them reads in tiny synchronous pieces once
read-ahead is off (not found yet). 1.07x at best, against a 1.3x stop line: removed. Results:
`merged_reads/`. On this disk the kernel's 8 MB read-ahead is a decent default; a real fix is
its own I/O layer (planned large `pread`s into a buffer pool, as ClickHouse and DuckDB do),
which is later work, measured against cold runs on both the hard disk and an SSD.

**The approach those tries were based on, from what pread-based engines do:** merge the ranges a scan will need into large
reads when the gap between them is small (ClickHouse `merge_tree_min_bytes_for_seek`, Arrow's
Parquet reader coalescing ranges within 1 MB), issue them in file order, a few at a time, and
keep `MADV_RANDOM` so stray faults don't pull 8 MB. Column-major parts make each column's
blocks in a part contiguous, so a whole scan of a part is one read per column. Same stop line.

### Step 1 groundwork: where GROUP BY time goes (26 December, late)

`SPEEDYDB_INTGROUP_DEBUG=1` traces, warm runs, two-key grouping on:
- Q16 (GROUP BY UserID, 17.6M groups): scan and local tables 223 ms, partitions 115 ms.
- Q31 (two keys, 5.7M groups from 13M rows): scan and local tables 597 ms, partitions 120 ms.
  The filter alone takes 29 ms, and scanning the four number columns with it 181 ms. So
  grouping costs about 440 ms for 13M rows, about 0.25 µs of CPU per row.
- Q33 declines: 100M groups project to 8-9 GB against a 4 GB cap (half the memory budget,
  at most 4 GB), so DataFusion runs it (6 s).

`perf` on five runs of Q31 (installed in a throwaway container):

| Share of CPU | Where |
|---:|---|
| 20% | libc (`memcpy`): per-row `extend_from_slice` of aggregate states whose count is only known at run time, plus vectors growing |
| 16% | `partials`: generic per-row aggregate code, a branch per value |
| 14% | `Tab::add`: the local hash table probe |
| 13% | `Worker::add`: keys built row by row |
| 6% | kernel zeroing new pages (fresh allocations every query) |
| 7% | decoding SPB blocks; plus Arrow casts of i16/i32 back to i64 |

Fewer partitions (512 down to 16) did not help Q31 and slowed Q16, so the 512 x 3 write streams
are not the main cost. The design is row-at-a-time and generic. **Next: the pgrust method.** A
hand-written program for this shape over SPB blocks:
- key columns decoded straight to integers, packed into one u64;
- rows split into cache-sized partitions;
- each partition aggregated in a table sized in advance;
- top-k per partition.

That measures what this PC can do for GROUP BY on numbers. The engine version follows only if
it is several times faster.

### Step 1 probe: hand-written GROUP BY over SPB (`speedydb probe-group`, `--features probe`)

`src/spb/probe_group.rs`: threads take blocks in order, decode keys and sums to i64, collapse
runs, pack keys into one u64/u128, write (key, rows, sums) rows into P partitions by hash; then
each partition is aggregated alone in an open-addressing table (only used slots cleared after)
and keeps its own top 10 by count. Answers equal the engine's. Warm times (third round):

| Shape | Engine | Probe, 256 parts, zeroed tables | Probe, 1024 parts, used slots cleared |
|---|---:|---:|---:|
| Q16, GROUP BY UserID (17.6M groups) | 272 ms | 256 ms | **129 ms** (scan 98, aggregate 31) |
| Q31, two keys, `SearchPhrase <> ''` (5.7M groups) | ~600 ms | 486 ms | 443 ms (scan 416, aggregate 27) |
| Q33, two keys, 100M groups | 5.8 s | 4.7-5.6 s | 2.8 s (scan 1.1, aggregate 1.7) |

Lessons, each pointing at a known technique:
1. **Partition tables must fit in cache.** 256 partitions left 6-40 MB tables; zeroing them
   per partition cost about 10 GB of writes on Q33. More partitions and clearing only used slots
   took Q16's aggregation from 160 to 31 ms. Partition count must follow the expected groups.
2. **Few distinct keys need a thread-local table first** (DuckDB): with one key column of 2
   values (IsRefresh), every row lands in 1-2 partitions and one thread does the work (218 ms).
3. **Decoding is the next limit:** each column costs 70-120 ms to scan alone, about 16 ns per
   value per thread, so Q31's five columns take 400 ms. Every block is decoded whole to i64,
   even 16-bit columns and when only 13% of rows pass. Fixes, in order of promise:
   - **work on runs, not rows:** most of these columns are RLE in the sorted table; joint runs
     across the key and sum columns aggregate with count = run length (C-Store's "operating on
     compressed data", Abadi et al. 2006);
   - decode only the rows the filter keeps;
   - decode into the column's own width.
4. Filters on text `<> ''` use the `#code` column (one integer compare), not text lengths.

### Step 1, first engine version (27 December): built, kept, stop line not reached yet

`src/sql/intgroup.rs`, integer keys, from the probe's lessons:
- fixed-size entries in our own open-addressing tables;
- keys packed a column at a time; buffers reused;
- partitions that grow in chunks (no regrowth copies);
- 128-bit keys as two u64 (24-byte entries, not 32);
- 8-byte states where no argument can be NULL;
- a merge with one table per thread, partitions split into 512 KB pieces;
- top-k per partition under `ORDER BY COUNT(..) LIMIT k`;
- `GROUP BY .. LIMIT k` without ORDER BY: the first k keys, then only those grouped;
- two integer keys on by default.

ClickBench repeats, SPB, same session, old and new binaries alternated, best of two (spread
between runs was large: 118-152 ms for the same binary), `as-clickhouse` paused:

| | Before | After |
|---|---:|---:|
| Geomean, 43 queries | 141 ms | 117 ms (1.21x) |
| Grouping queries (Q5, Q9-Q12, Q14, Q16-Q19, Q31-Q33, Q36) | | 1.33x |
| Q19 / Q31 / Q17 / Q15 / Q16 | 2771 / 1015 / 1010 / 307 / 309 | 1195 / 429 / 558 / 189 / 219 |
| Q18 (with LIMIT-only keys, measured after) | 760-880 | 285-290 |

Misses and limits:
- the first version was slower (Q16 275 to 369 ms): 32-byte entries, vectors regrown by
  copying, fresh zeroed tables per partition. Fixed before keeping it.
- Q33 (100M groups) fits the 4 GB cap with 40-byte entries, but ran 9.5 s against
  DataFusion's 6-15 s and pushed the table out of the page cache; the projection now counts a
  quarter more for the merge, so DataFusion keeps it.
- splitting partitions into pieces slows wide entries (Q31's merge 126 to 191 ms);
  `SPEEDYDB_INTGROUP_PIECE_KB` is there to measure the cut-off, not yet tuned.
- the stop line (these queries 2x) is not reached: 1.33x before the LIMIT change. Next limits:
  the scan path (Q16 scan 184 ms in the engine against 98 in the probe; Q31's filtered scan),
  COUNT(DISTINCT) (Q5, Q9-Q11 are distinct.rs) and text keys (Q14).
- `full_tail_queues_commits_until_a_fold_makes_room` failed once with all suites side by side
  and passed 3 of 3 alone (an ingest timing test, not this change).

### Steps 2-4 coded (27 December), measured only by quick single-query runs

Following the maintainer's order (code steps 2-7, then one profile and one benchmark), each piece was
checked by unit tests and a quick-build run of its own queries, warm, same session. Every piece
has a switch, so the final run can measure it alone. The stop lines are checked in that run.

| Piece | Switch | Queries, before to after (ms) | DuckDB |
|---|---|---|---:|
| COUNT(DISTINCT) in radix partitions; mixed aggregates split | `SPEEDYDB_DISTINCT=off` | answers equal on Q5, Q9-Q12, Q14, Q23 | |
| octet_length from stored lengths (`#len` columns) | | Q28 1644 to 303 | 391 |
| LIKE on SPB text: SIMD code-stream scan, codes in place | `SPEEDYDB_LIKE=dfa` | Q21 452 to 240, Q22 601 to 390, Q23 1557 to 1050 | 464 / 480 / 574 |
| Top-k: best blocks first, threshold as a row filter | `SPEEDYDB_TOPK_ORDER=off`, `SPEEDYDB_TOPK_ROWS=off` | Q24 76 to 46, Q25 68 to 20, Q27 71 to 21 | |
| Sums and counts from the encoding, `SUM(x + c)` | `SPEEDYDB_SPB_FAST_SUM=off` | Q2 11 to 2.5, Q3 34 to 12, Q30 30 to 17 | 3.6 / 20 / 23 |
| Equality skips blocks by their value lists | | Q20 17 to 5 | |
| `CASE WHEN t THEN s ELSE '' END` keys as codes | `SPEEDYDB_TEXT_CODES=off` | Q40 77 to 30 (all 426,328 groups equal) | |

Misses and open items:
- Q26 (ORDER BY a text) stays 320-380 ms against 78: sorting text needs order-preserving codes.
- Q29 is 5.0-5.3 s with codes, 4.5 s without: the regex over the dictionary and MIN(Referer).
- Q4 (`AVG(UserID)`) stays 24 ms, Q8 (`GROUP BY AdvEngineID` with a filter) 22 ms against 4.8.
- Q33 still declines to DataFusion (memory cap), 14.9 s against 3.2.
- The stored code counts (LIKE) need hits_spb imported again to take effect.

### Step 5: ingest (27 December)

Baseline on this PC (`bench/gtable_ingest_compare.py --modes speedydb --speedydb-format arrow`,
16 clients, 10K-row batches, five columns): 600-700K rows/s for the first 90 s, then near 0
for 100 s; p99 commit 6 s. Each fold spent 0.4 s writing and up to 11 s in 8-10 fsyncs (part
files, index files, dictionaries, MANIFEST, their directories). This SMR disk takes 80 ms per
fsync, and up to 1.8 s at p90. With those fsyncs switched off as a test: folds 0.2 s, a steady
690K rows/s, p99 0.7 s. What is left is the WAL's own fsync: 16 batches in flight per ~190 ms.

Built from that: **save points** (QuestDB's "adaptive" durability). Folds publish their files
without fsync and leave the MANIFEST and WAL alone. At most every `SPEEDYDB_SAVE_POINT_MS`
(default 10 s), and after 2 s of quiet, one save point fsyncs every pending file, writes the
dictionaries that grew and the MANIFEST, and prunes the WAL. Every MANIFEST write (merges,
DELETE, UPDATE) syncs what is pending first, so a durable MANIFEST never names a file that is
not. Recovery is unchanged: the last MANIFEST plus the WAL after it; unsaved parts' files are
orphans and are removed. `SPEEDYDB_SAVE_POINT_MS=0` restores an fsync at every fold.
On Linux a save point is one `syncfs` per filesystem instead of an fsync per file and
directory (PostgreSQL's `recovery_init_sync_method=syncfs`, for the same reason);
`SPEEDYDB_SYNCFS=off` goes back to per-file fsyncs.

Measured, 40M rows each, durable, answers equal and every row back after a restart each time.
This disk's speed swung 3x between runs, so the runs alternate:

| Pair | Old (fsync every fold), rows/s, p99 | Save points, rows/s, p99 |
|---|---|---|
| 1 | 411K, 3.7 s | 508K, 4.0 s (per-file fsync at the save point) |
| 2 | 265K, 3.5 s (70 s near 0) | 758K, 1.8 s |
| 3 | 464K, 3.4 s | 414K, 3.7 s (a miss) |
| syncfs on/off, save points both | | 837K, 0.5 s / 814K, 0.65 s |

Save points won 3 of 4 pairs (mean 1.65x); the long stalls happened only the old way. Kept.
The section 5 target (5M rows/s narrow) is not reached. What limits it now is the WAL's own
fsync: 16 clients of 10K rows wait about 150-170 ms per commit (p50) on this disk. More rows in
flight (bigger batches, more clients) is the only lever there. WAL per connection would not
help: ext4 commits its journal for all files at once. The WAL is already LZ4-compressed, and
group dictionaries already exist, so items 3 and 4 of section 5 are dropped or done.

### The one full run after steps 1-5 (27 December, afternoon)

Optimized build, hits_spb imported again (99,997,497 rows, 7.5 min). All suites passed first:
116 unit, 26 pytest, 16 fault scenarios, 28 crash kills. ClickBench, one run, SPB with DuckDB in
halves, then Vortex alone (`bench_results/v2/desktop-5700x/phase3_run1/compare.txt`). The
another WSL distro (ClickHouse and Python, about a quarter of a core) ran during
Q1-Q28 and was stopped after.

| | Vortex | SPB | DuckDB |
|---|---:|---:|---:|
| Geomean, repeats | 133.8 ms | **88.5 ms** | 115.0 ms |
| SPB faster on | 26 of 43 | | 24 of 43 |
| Wrong answers | | 0 | |

Stop lines:
- Step 1 (16 grouping queries 2x): not reached.
- Step 2 (6 text queries 2x): 5 of 6 pass. Q21 452 to 166, Q22 601 to 255, Q23 1557 to 739,
  Q28 1644 to 291, Q40 89 to 36. Q29 misses: 15.6 s in this run against 2.8 s warm on its own,
  most likely its 1 GB dictionary pushed out of memory by DuckDB in the same run.
- Step 3 (4 top-N queries 3x): Q25 (3.4x) and Q27 (3.2x) pass, Q24 1.85x, Q26 misses.
- Step 4 (13 queries 1.5x): Q2, Q3, Q20, Q30, Q37-Q42 pass; Q4 and Q8 miss.

Misses, next to fix in this order:
1. COUNT(DISTINCT) Q9-Q12, 2-3x behind DuckDB.
2. Q26 and text MIN/MAX: order-preserving codes.
3. Q29's dictionary under memory pressure.
4. Q39 (3.4x), Q8 (2.5x), Q33 (1.6x).

First runs in this run (SPB 1902 ms, Vortex 609) are not truly cold. Measure them with a fresh
process per query before reading anything into them.

Retire bar (S6): repeats 1.51x passes; "no query more than 20% slower" fails (Q10-Q12, Q14,
Q17, Q18, Q26, Q29, Q35). Vortex stays.

### Ingest against QuestDB (27 December, evening)

QuestDB 9 (`questdb/questdb:latest`), same rows as line protocol over HTTP into a WAL table,
same disk (`bench_results/v2/desktop-5700x/ingest_qdb/`):

| | Acknowledged | Durable at ack | Rows queryable |
|---|---|---|---|
| QuestDB default | 6.8M rows/s (40M in 5.9 s) | no (no fsync) | 108 s after the last ack: about 350K rows/s end to end |
| QuestDB `cairo.commit.mode=sync` | about 15K rows/s, stalled at 13.5M rows after 15 min | yes | |
| SpeedyDB, save points | 132K-837K rows/s across 9 runs today | yes (WAL fsync) | at once |

The disk's state decides most of our number: the same binary did 837K in the morning and
257-311K in the evening, with the optimized and quick builds alike. Stalls of 10-20 s (a 10 s
window under 20K rows/s) still happen: most likely a save point's `syncfs` flushing a merge's
output, with WAL commits queued behind it. Item 6 below.

## Round 2: the misses (27 December, evening)

Profiles with Linux perf (`scripts/v2/perf_queries.sh`, image `speedydb-test:perf`), optimized
build, `bench_results/v2/desktop-5700x/perf_misses*`. Start-up shows as kernel page zeroing in
short profiles; keeping freed memory in mimalloc (`MIMALLOC_PURGE_DELAY=-1`, eager commit) made
no difference to warm runs, so that is not a cost per query.

| Query | ms | Where the time goes |
|---|---:|---|
| Q9 | 753 | 50% one partition's merge: partitions are chosen by the group, and RegionID is lopsided, so one thread merges most pairs |
| Q10 | 1286 | the same, plus 25% in the other aggregates' GROUP BY |
| Q11, Q12 | 195, 252 | 20% decoding all of UserID although the filter keeps 6% of rows |
| Q26 | 373 | 40% checking and unpacking SearchPhrase texts to sort them |
| Q29 | 5103 | regex once per distinct value (needed), MIN on decoded texts, dictionary blocks unpacked |
| Q33 | 5666 | DataFusion's generic GROUP BY (ours declines two keys this large) |
| Q8 | 15-18 | 37% `x <> 0` computed per row on decoded values, 14% decoding them as i64 |
| Q38, Q39 | 9-12, 10-15 | the grouping loop; unpacking 4096-text dictionary blocks to read about 1,000 texts |

Research behind each item (sources at the end):
- **Lopsided groups in COUNT(DISTINCT):** partition by the hash of the (group, value) pair,
  then add up the counts per group (rudb's PR #849 for the same problem; DuckDB's distinct
  aggregates also dedupe in radix-partitioned tables before counting). Exact: the pairs of one
  partition never meet another's.
- **Order-preserving codes:** Binnig et al. (SIGMOD 2009): codes in text order let sorts, MIN,
  MAX and range tests run on the codes. Our codes are given in order of appearance, so the
  import also writes each dictionary's sort order (a rank per code), which needs no re-encoding
  and also works for dictionaries that grow.
- **Top groups by COUNT:** ClickHouse 2025-2026 (`bucket_top_k`, PR #128065 two passes, PR
  #128515 adaptive top-K: 1.8x geomean on its ClickBench queries). A group's count is bounded by
  the rows of any set holding it, so a partition's top n is exact. For near-unique keys (Q33)
  the useful pass is: count only, keep each partition's n best, then compute the other
  aggregates for those few keys.
- **Predicates on compressed blocks:** C-Store's "operate on compressed data" (Abadi 2006):
  one test per RLE run or per dictionary value, and comparisons on narrow offsets.
- **Smoothing write-back:** RocksDB's `bytes_per_sync` starts write-back of big files in
  pieces as they are written (`sync_file_range`), so the final flush has little left and does
  not hold up small commits.

Items, each with its switch and stop line, set before coding:

| # | Item | Switch | Stop line |
|---|---|---|---|
| 1 | COUNT(DISTINCT): partition by pair; pieces sized from this CPU's L2 | `SPEEDYDB_DISTINCT_BY_PAIR` | Q9 and Q10 1.5x faster; Q5, Q6, Q11, Q12, Q14 no more than 10% slower |
| 2 | Text sort order per dictionary: ORDER BY text and MIN/MAX(text) on ranks | `SPEEDYDB_TEXT_ORDER` | Q26 3x, Q29 1.5x; import at most 10% slower |
| 3 | Top groups by COUNT in two passes for big GROUP BY | `SPEEDYDB_TOPK_TWO_PASS` | Q33 1.5x; no query it applies to slower |
| 4 | Filters on compressed blocks, decoding at the column's own width | `SPEEDYDB_SPB_ENCODED_FILTER` | Q8 1.5x; Q7, Q20, Q37-Q43 no slower |
| 5 | Decode other columns only where the filter kept rows | `SPEEDYDB_SPB_SELECTIVE` | Q11 and Q12 1.3x |
| 6 | Write-back in pieces for folds and merges | `SPEEDYDB_WRITEBACK_MB` | insert p99 halved, rows/s not lower (alternating pairs) |

Results (quick build, best of 3-5 per process, A/B alternated twice, answers checked against
DuckDB where ties allow several):

| # | Result | Kept |
|---|---|---|
| 1 | Q9 735 to 315 ms, Q10 1251 to 785, Q11 201 to 103, Q12 221 to 125; Q5, Q6, Q14 within 3% (pair mode chosen when the first batch has at most one group per 8 rows; Q14 was 25% slower with it always on) | yes |
| 2 | Q26 363 to 56 ms, Q29 5245 to 3246, Q27 24 to 17; orders for hits' 28 columns in 39 s, 249 MB (9% of the import) | yes |
| 3 | Q33 5856 to 1444 ms, Q32 418 to 300, Q31 269 to 251 (also fixed: the top-k match missed `count(*) AS c`) | yes |
| 4 | Q8 18.1 to 10.2 ms, Q31 -24%, Q32 -21%, Q11 -22%, Q38 -20%, none slower | yes |
| 5 | Q11 78 to 45 ms, Q12 98 to 50, Q14 296 to 247, none slower | yes |
| 6 | 849 against 849K rows/s, 778 against 760K; p99 0.60/0.60 s and 0.64/0.44 s: no difference with the disk in a good state, and the stalls did not come back | no, removed |

Cold reads on a hard disk against an SSD (the laptop) are not in this round: the algorithms here
use the CPU and memory only, and partition sizes come from the machine's cache sizes, so they
carry over. Cold I/O gets its own round, measured on both disks.

### The full run after round 2 (27 December, night)

Optimized build. All suites passed first: 116 unit, 26 pytest, all fault scenarios, 28 crash
kills. Profile of all 43 (`perf_run2/`), then ClickBench in one run, SPB with DuckDB in halves
(Q1-21, Q22-43), then Vortex (`hits_codes`) alone, nothing else running
(`bench_results/v2/desktop-5700x/phase3_run2/compare.txt`). The engine-side items (1, 3)
help Vortex too.

| | Vortex | SPB | DuckDB |
|---|---:|---:|---:|
| Geomean, repeats | 112.8 ms | **68.3 ms** | 120.2 ms |
| SPB faster on | 31 of 43 | | 36 of 43 |
| Wrong answers | | 0 | |
| First runs (warm cache) | 543.5 ms | 791.9 ms | 1149.5 ms |

Against run 1: SPB 88.5 to 68.3 ms, faster than DuckDB on 24 to 36 queries. DuckDB had two slow
outliers in this run (Q29 7.0 s, Q33 12.6 s, against 3.5 s before); the geomean without them
moves little.

Still slower than DuckDB: Q8 1.7x, Q10 1.6x, Q38 2.0x, Q39 2.3x, Q41 1.1x, Q42 2.5x, Q43 1.2x.
The short ones (Q8, Q38, Q42; 6-15 ms) spend 30-45% of the profile on the kernel zeroing new
pages, much of it process start-up next to so short a query. Q39 took 39.5 ms here against
10-16 ms alone: to look into. Q10 is 912 ms against Vortex's 567 on the same engine.

Retire bar: repeats pass (1.65x), but SPB is more than 20% slower than Vortex on Q10 (1.61x),
Q13 (1.29), Q17 (1.40), Q18 (1.58), Q35 (1.47), Q38 (1.26), Q39 (1.82), and first runs are
slower. **Vortex stays.** Next round: why the same GROUP BY is slower over SPB than over Vortex
on Q13, Q17, Q18, Q35 and Q10 (scan cost per column or batch shape), Q39, and truly cold first
runs on the hard disk and the laptop's SSD.

## Round 3 (27 December, night)

1. **Grouping on cache-sized pieces.** Profiles of Q10, Q17 and Q18 over SPB against Vortex
   showed 12-22% in libc's memset and twice the time in key packing: SPB hands out 64K-row
   blocks (512 KB a column, a whole L2), so each pass of the grouping code read the batch from
   memory again. intgroup and COUNT(DISTINCT) now cut batches into 8,192-row slices
   (MonetDB/X100's cache-resident vectors; DuckDB uses 2,048). Q10 754 to 363 ms, Q17 604 to
   344, Q18 305 to 129, Q28 251 to 162; geomean of 43 60.8 to 53.5. 4,096 rows: level; 2,048:
   slower. Slicing in the scan instead made Q30 (90 SUMs) 1.8x slower, so it is in the
   operators. Decoding no longer zero-fills its buffer first (7% of Q18).
   `SPEEDYDB_GROUP_BATCH_ROWS=0`.
2. **Q39** was 40-70 ms inside the benchmark against 7-12 ms alone: the machine's memory and
   disk state, not a code path (no disk reads, no single earlier query to blame).
3. **Cold reads.** Cold runs (fresh process, page cache dropped) showed SPB reading 2-5x the
   bytes Vortex reads (Q2 352 MB against 79): WSL's disks have `read_ahead_kb` 8,192, so the
   first fault on a small column read 8 MB of other columns. Each range is now advised
   (MADV_WILLNEED) before it is touched, and scans ask ahead for the next stretch (64 MB) of
   each column they read for every block; output columns join once half the blocks keep rows.
   Cold A/B: Q10 11.3 to 6.4 s, Q31 11.7 to 7.4, Q12 9.9 to 6.2, Q13 5.0 to 2.7; warm level.
   `SPEEDYDB_SPB_PREFETCH=off`, `SPEEDYDB_SPB_PREFETCH_MB=0`.

### The full run after round 3

Optimized build. Suites: 115 of 116 unit tests, 26 pytest, all fault scenarios, 28 crash
kills passed; `sql_creates_inserts_and_drops_durable_tables` timed out waiting 10 s for a fold
on the shared hard disk, passed 3 of 3 alone (one took 15 s), and now waits up to 30 s.
Warm (`bench_results/v2/desktop-5700x/phase3_run3/compare.txt`):

| | Vortex | SPB | DuckDB |
|---|---:|---:|---:|
| Geomean, repeats | 111.9 ms | **56.6 ms** | 111.5 ms |
| SPB faster on | 40 of 43 | | 34 of 43 |
| Wrong answers | | 0 | |
| First runs (cache warm) | 474.2 ms | 518.9 ms | |

Cold, every query in a fresh process with the page cache dropped, SPB and Vortex taking turns
on each query, best of two (`phase3_run3/cold.txt`, `scripts/v2/cold_pair.py`):

| | Vortex | SPB |
|---|---:|---:|
| Geomean, first run from disk | 3,678 ms | **3,604 ms** |
| SPB faster on | | 24 of 43 |
| Bytes read | | fewer on all 43 |

Retire bar: repeats pass (1.98x). Warm, SPB is more than 20% slower than Vortex only on Q29
(10.5 s in this run against 3.2-3.5 s alone; DuckDB also slowed, 6.8 s against 3.5) and Q40
(45 against 33 ms). Cold, it is more than 20% slower on Q3, Q4, Q6, Q7, Q30, Q32, Q33, Q37,
Q38, and cache-warm first runs are 9% slower. **Vortex stays** for now. Q3, Q4 and Q30 are
answered from block totals (`spb::agg`), which does not ask ahead yet; that is the next fix.
Still behind DuckDB warm: Q8, Q25, Q29, Q38, Q39, Q42, Q43.

GPU: a standalone probe on the RX 580 (`experiments/gpu_probe/RESULTS.md`) found the card's
memory 6.5x faster than RAM and GROUP BY 3-7x faster on columns kept on the card, but PCIe
uploads at 6.4 GB/s cost more than the CPU's whole query. Only columns kept on the card across
many queries could pay; CPU only stays unless the maintainer decides otherwise.

## Second opinion: Antigravity's changes (27 December, night)

The maintainer asked another agent (Antigravity) to review the code; it made nine changes without
building or measuring them. Each was reviewed, then measured against a build of the code
before them (warm: all 43, alternated, rechecked with 6 runs x 3 rounds; cold: fresh process,
page cache dropped, alternated).

| Change | Review | Measured | Kept |
|---|---|---|---|
| `spb::agg` asks ahead for its columns' stretches | sound; it also asked for columns whose entries answer the query (no filter: counts, MIN, MAX), fixed to the columns it reads | cold Q3 3.5 to 1.5 s, Q4 6.7 to 3.5, Q30 2.9 to 1.4 | yes |
| No per-read advice (`madvise` per range) | undoes round 3 for reads the stretches do not cover | cold Q24 5.0 to 12.6 s (213 to 1,102 MB), Q25 1.8 to 3.6, Q27 1.9 to 4.1, Q40 1.2 to 2.2 | no (switch `SPEEDYDB_SPB_ADVISE_EACH=off` kept) |
| DICT codes checked in `Block::valid` | the gap is real (a damaged block's code past the dictionary read outside the table), but the check unpacked every code again on every read | replaced: the table has a slot for every code width (codes must be as narrow as the writer makes them, so at most 2k slots) | the safety, not the check |
| Validity bitmap length checked at open | correct | none (open only) | yes |
| Blocks for a top-k ordered by exact i128 keys, not f64 | correct (past 2^53 two blocks could swap places) | none | yes |
| `COUNT(DISTINCT)` decides pair mode only after 1,024 rows | wrong answers: a task filing pairs by group before another task switches the shared mode on leaves one pair in two partitions, counted twice (filtered batches are often small) | not run | no |
| Code lookup: bounds check per value, software prefetch | correct | Q26 1.18x slower, Q29 1.01 | no |
| Numeric top-k filters before text filters | correct | Q25 warm 1.05, cold 1.9 to 1.8 s: level | no |
| Grouping buffers allocated on first use | correct | Q8, Q38, Q39 level | no |

Full run with the kept changes (`phase3_run4`, same binary for all suites and both runs):
all suites passed (unit 116, pytest 26, fault, kill20, kill8x100), SQL fuzzer 0 wrong answers.
Warm repeats **SPB 56.7 ms, DuckDB 122.4, Vortex 117.3**; SPB faster than Vortex on 41 of 43,
than DuckDB on 38 (was 34); 0 wrong answers. Q29 3.0 s (10.5 s in run 3's long run; DuckDB
7.6). Q39 58 ms in the run, 7.4 ms alone (the long-run effect again). First runs: SPB 620 ms,
Vortex 463: still behind. Cold (fresh process, cache dropped, taking turns): **SPB 3,430 ms,
Vortex 3,670**, SPB faster on 26 of 43 (was 24); more than 20% slower only on Q32, Q33
(16.2/14.4 s against 11.7/11.0) and Q38, Q39 (about 1.0 s against 0.8). Q3, Q4, Q6, Q7, Q30, Q37
are off the list. Still behind DuckDB warm: Q8 (1.5x), Q38 (1.7x), Q42 and the first runs.

Its notes for later (smaller `.dict` blocks, fewer and larger parts with coalesced reads,
fused group and top-k operators over SPB, live tables in SPB) are in the list of next steps.

## Round 4 plan: what stops Vortex retiring, and fixes without regressions (27 December, night)

Researched while the PC was busy (code read, no timed runs). Bar status (`phase3_run4`):
warm 2.07x Vortex (bar 1.3x, met); files 1.004x (met); suites (met); first runs and cold 1.07x
(not met); cold Q32, Q33, Q38, Q39 >20% slower (not met); import and ingest not compared, live
tables cannot use SPB (not met); laptop not run.

### What the numbers say
- **Cold Q32/Q33 are I/O pattern, not bytes.** SPB reads 1,051 MB in 16.2 s (65 MB/s), Vortex
  1,095 MB in 11.7 s (94 MB/s); warm SPB takes 0.26 s, so compute is not it. A scan is cut into
  16 contiguous shares, one per thread: the disk serves 16 places at once, times 4 columns. Each
  share asks ahead with `MADV_WILLNEED`, which since Linux 3.15 starts only 512 pages (2 MB) per
  call and leaves the rest to the default window (LKML, January 2024), so the 64 MB window is
  shallower than intended.
- **Short cold queries (Q37-Q43, about 1 s each, 56 MB read) are open cost.** Opening the table
  reads, part by part on one thread, each part's header (offset 0), tail and footer (about 200
  KB: 40 blocks x 105 columns x 48 bytes): about 76 seeks over 38 parts before any data.
- **First runs in the full run are not comparable.** SPB's first runs ran taking turns with
  DuckDB (whose files push SPB's out of the cache), Vortex's alone: Q30 1,163 against 55 ms,
  Q36 3,724 against 206. The cold pairs, same conditions, put SPB ahead on 26 of 43.
- **Peak memory counts mapped file pages** (SPB maps its files; they show in RSS but are cache).
  The long-run slowdowns (Q29 3.0 to 10.5 s, Q39 7 to 58 ms) are not explained yet.

### Steps, each behind a switch, with its stop line set now
Every step: A/B against the previous binary (`ab_queries.py` with `BIN=`) on all 43 warm and
cold pairs, all suites, fuzzer; nothing kept that makes a query >5% slower warm or >10% cold
without a larger win elsewhere being explained.

0. **Fair measurement (no engine change).** First runs of SPB and Vortex each without DuckDB in
   between, taking turns by half; DuckDB in its own run. `sql-batch` reports major page faults
   per repeat (`getrusage`), so a slow repeat shows whether its pages were pushed out.
   Done when: first-run geomeans of both formats under the same conditions.
1. **Cheaper table open** (switch `SPEEDYDB_SPB_OPEN=plain`).
   (a) Parts opened in parallel (more requests in flight: the disk or SSD orders them).
   (b) No header read at open: the tail magic, version and footer CRC already check the part;
   `speedydb check` still reads the header.
   (c) A footer index `_footers` written with the parts (as `_text_codes` is): every footer
   and each part's name, size and footer CRC in one file, read sequentially; a part whose size
   differs falls back to its own footer. Same idea as Drill's metadata file and the Parquet
   footer caches DataFusion and Paimon describe.
   Stop line: cold Q37-Q43 at least 15% faster; table open time reported.
2. **One reading front per scan** (switch `SPEEDYDB_SPB_SHARED=off`). For scans with no order
   (not the top-k path), threads take the next block from one shared queue in file order
   (morsel-driven, Leis et al. 2014) instead of 16 fixed shares: the disk sees one advancing
   front, and threads stay balanced when filters thin some blocks out.
   Stop line: cold Q32/Q33 within 20% of Vortex, warm geomean not >2% worse.
3. **Read-ahead by helper threads** (switch `SPEEDYDB_SPB_READER=willneed`). One to a few
   helper threads run ahead of the front with `MADV_POPULATE_READ` (Linux 5.14+; guaranteed, not
   capped like WILLNEED), in file order and 4 MB pieces; the number of helpers comes from
   tuning at setup (hard disk: 1-2; SSD: 8-16). Pages already cached cost one quick call. Same
   shape as ClickHouse's default `pread_threadpool` (reads handed to a pool unless cached).
   Older kernels fall back to WILLNEED.
   Stop line: cold geomean at least 10% better here, not worse on the laptop.
4. **Long-run slowdowns**: decided from step 0's fault counts. If repeats fault, the pages
   are pushed out by the run's own memory use; if they do not, profile the slow repeat.
5. **Live tables in SPB (S4).** Parts are written at one place (`write_vortex_sorted`: folds,
   merges, rewrites); an SPB writer there, and the live scan reading SPB parts, with WAL,
   MANIFEST, recovery and copy-on-write DELETE/UPDATE unchanged. Deletion vectors (a
   compressed bitmap per part, merge-on-read, as Iceberg v3 and Delta) are a later step,
   measured on their own. Gate: kill20, kill8x100, 1,000 crash iterations, 100 at scale 100;
   ingest rows/s not lower than Vortex.
6. **Laptop** (SSD) with the same build, then the small machines.

Order: 0, 1, 2, 3 (the cold bar), 4, then 5 (the largest), then 6.

### Round 4 results (28 December, night; `bench_results/v2/desktop-5700x/round4`)

The maintainer's `as-clickhouse` container came back with Docker after a restart and ran through the
first cold runs (paused at 03:25): absolute cold times are higher than in `phase3_run4`, but
every comparison took turns under the same load. Cold single queries swing about +-30% on
this disk tonight (Q33, untouched by a change, moved 25% between arms); decisions use the
43-query geomean.

| Step | Result | Kept |
|---|---|---|
| 0. Fault counts, fair-run script | in place (`sql-batch` `majflt`, `fair_run.sh`) | yes |
| 1. Footer index, parallel open | correct (tests, answers); the cold test opens the table before dropping the cache, so its gain is not in these numbers yet | yes (no cost) |
| 2. Stripe dealing (`SPEEDYDB_SPB_STRIPE`) | no gain cold (Q3 12.2 s against 7.0 with 4 helpers, Q31 26.0 against 16.9) | off |
| 3a. Helpers with MADV_POPULATE_READ | 3-7x the bytes (Q3 97 to 710 MB): the fault path reads around each piece | replaced |
| 3b. Helpers with exact `pread` (read-around off on their own handle) | same bytes; Q33 17.8 to 12.9 s, Q10 9.2 to 7.3, Q38 1.2 to 0.6 | yes, 4 helpers |
| Short first stretches for filtered scans (`SPEEDYDB_SPB_PROBE_BLOCKS`, 4) | Q32 22.2 to 16.1 s, Q31 10.8 to 8.9 | yes |

**Cold, all 43 taking turns (same session): new SPB 4,760 ms, old SPB 5,998, Vortex 6,596.**
New SPB is 1.39x Vortex (bar 1.3x), faster on 40 of 43; only Q4 was >20% slower, and a
recheck had SPB ahead (4.8 against 5.7 s). New against old: 0.79, faster on 34.
Warm, all 43, old paths against new: 54.0 to 52.0 ms; Q2 and Q33 rechecked: level (Q33 swings
870-1,080 ms with either setting).

Suites: pytest 26, kill20, kill8x100, fuzzer (2,000 in the suite, 3 files) passed. Fault: 7
failed in the side-by-side run, 2 (the merge scenarios) alone; both pass on this build and on
the build before tonight's code once the PC is quiet (merges started in 10-20 s). Unit:
`full_tail_queues_commits_until_a_fold_makes_room` fails when a fold of 25,000 rows takes over
the 2 s admission wait on this disk; it fails and passes with the same build (not tonight's
code). The other failure passed alone.

Table open (process start through `SELECT 1`, cache dropped, `round4/open_time.txt`): 4.7 s
with each part's own footer, 3.55 s with the footer index.

### Fair runs after round 4 (SPB alone against Vortex alone, taking turns)

| Run | First runs SPB / Vortex | Faster on | >20% slower | Repeats SPB / Vortex | Faster on |
|---|---|---|---|---|---|
| `fair_run1` (round 4 build) | 496 / 641 ms, 1.29x | 29 | 1, 8, 15, 19, 22, 38, 40, 41, 43 | 53.1 / 112.8 ms, 2.12x | 43 |
| `fair_run2` (S4 + ALP build) | 405 / 623 ms, 1.54x | 31 | 1, 13, 22, 27, 39, 41 | 54.2 / 109.6 ms, 2.02x | 43 |
| `fair_run3` (MIN/MAX change, order fixed) | 311 / 501 ms, 1.61x | 29 | 1, 12, 15, 22, 34, 37, 39, 43 | 56.3 / 114.9 ms, 2.04x | 40 |

No wrong answers against DuckDB in either. First-run misses change places between runs
(Q38 1,127 then 63 ms; Q8 111 then 9; Q39 165 then 732): a first run in one long process
depends on what the queries before it left in a 15.6 GB cache for a 16 GB table. Two were
in both runs, and both came from the measurement or one plan choice:
- **Q1 and Q22 were the first query of each half, and SPB always ran first.** Its first
  query read the program's own pages (13 faults). Under the same conditions Q1 is faster on
  SPB: as the first statement, cold 168 against 199 ms, warm 3.5-4.3 against 5.7-6.3 ms.
  `fair_run.sh` now reads the binary in once first and changes which format goes first by
  half.
- **MIN/MAX of a coded text read the whole sort order** (`.order`, 4 bytes per distinct
  text; URL's is 73 MB) at planning, however few rows match; the Vortex table has none.
  Now ranks are used only when the order is in memory or has at most
  `SPEEDYDB_MINMAX_RANK_MAX` (2M) texts, otherwise the texts are compared. Cold, after the
  query before it (`round4/minmax_rank.txt`): Q22 first 3.05 and 2.68 s to 1.44 and 1.39 s,
  repeats unchanged (about 280 ms); Q23 first 19.9 and 20.2 s to 14.5 and 16.3 s, **repeats
  535-552 to 600-630 ms (13% slower; Vortex 1.87 s)**. Kept: the first-run gains are larger.

`fair_run3` shows the limit of first runs inside one long process: with Vortex now running
both halves back to back, its Q22 found Q21's URL pages still cached while SPB's had been
pushed out by two Vortex runs (SPB 4.5 s, against 1.4 s run on its own after Q21). Which
format a cache favours depends on the order, not the format. ClickBench's own rule for a
first run is a dropped page cache before each query (and engines run as a process per query,
such as DataFusion's CLI, start fresh): that is `cold_pair.py`, which the bar's first-run rule
is judged by from here on; the long-process first runs stay reported next to it.

## 7. Same-machine comparisons to add

- **CedarDB** (Umbra's successor) ships a free Docker image. Running it here would give a real
  same-machine top line instead of the c6a estimate. Needs a download (about 1 GB); I'll ask first.
- **Current ClickHouse** in its own container (not your `as-clickhouse`), so the "faster than
  ClickHouse" claim is measured on this PC with a current version. Done 30 December, below.
- **QuestDB** for ingest.

## Sources

- ClickBench raw results (c6a.4xlarge): `github.com/ClickHouse/ClickBench`, folders `umbra`,
  `clickhouse`, `duckdb`, `cedardb`, `hyper`, `datafusion`, `duckflight` (dated 2026-07 to 2026-12).
- ClickHouse source: `src/Interpreters/AggregatedDataVariants.h`, `Aggregator.h`,
  `src/Common/HashTable/{FixedHashMap,StringHashTable,TwoLevelHashTable}.h`,
  `src/AggregateFunctions/UniqExactSet.h`.
- ClickHouse blog: [lazy materialization](https://clickhouse.com/blog/clickhouse-gets-lazier-and-faster-introducing-lazy-materialization),
  [top-N skipping](https://clickhouse.com/blog/clickhouse-top-n-queries-granule-level-data-skipping);
  docs: [PREWHERE](https://clickhouse.com/docs/optimize/prewhere).
- DuckDB: [parallel aggregation](https://duckdb.org/2022/03/07/aggregate-hashtable.html),
  [1.4 LTS](https://duckdb.org/2025/09/16/announcing-duckdb-140.html),
  [top-N](https://duckdb.org/2024/10/25/topn.html),
  [dimension tables](https://duckdb.org/2026/10/02/dimension-tables.html).
- CedarDB: [German strings](https://cedardb.com/blog/german_strings/),
  [compilation](https://cedardb.com/blog/compilation/),
  [string compression](https://cedardb.com/blog/string_compression/).
- pgrust: [Programming at Light Speed](https://pgrust.com/blog/programming-at-light-speed/),
  [the query engine](https://pgrust.com/blog/how-we-made-postgres-hundreds-of-times-faster-the-query-engine/),
  [v0.4 beta](https://pgrust.com/blog/pgrust-v0-4-beta/).
- elosdb: [README](https://github.com/decster/elosdb).
- Quickwit agent team: [TabbyML post](https://www.tabbyml.com/blog/beating-clickbench-sota-with-a-team-of-agentic-systems-engineers/).
- QuestDB: [storage engine](https://questdb.com/docs/architecture/storage-engine/),
  [WAL](https://questdb.com/docs/concept/write-ahead-log/),
  [out-of-order data](https://questdb.com/docs/concepts/out-of-order-data/),
  [durability](https://questdb.com/docs/concepts/durability/),
  [merge-append partitions](https://questdb.com/docs/concepts/merge-append-partitions/),
  [deduplication](https://questdb.com/docs/concepts/deduplication/),
  [QWP vs ILP benchmark](https://questdb.com/blog/qwp-vs-ilp-ingestion-benchmark/).

### 28 December, morning: cold runs, helpers, zstd (rejected)

- **Build slip:** `fair_run3` and `round4/cold_final` ran on a quick build (no LTO, opt-level 2)
  by mistake. Both formats used the same binary, so the ratios hold. The reference cold run is
  `round4/cold_zstd.txt` (optimized build, three arms taking turns): **SPB 2,935 ms, Vortex
  3,863 ms (1.32x)**. The quick build's run gave 3,139 against 3,749 (1.19x, faster on 37,
  none >20% slower). Cold time on this disk follows bytes (bytes ratio 1.22, time ratio 1.19).
- **Read helpers:** 4 (default), 2, 1 and a 256 MB window were tried on 8 queries. One run
  favoured fewer helpers, but a rerun with the default in two positions gave 2,445 and
  2,400 ms against 2,650 for 2 helpers and 2,543 for the bigger window. Default kept; the same
  setting moves about 20% from run to run (`round4/cold_readers.txt`, `cold_order.txt`).
- **zstd on whole blocks, rejected.** Stop line: cold at least 10% better with no warm query
  more than 20% slower than Vortex. zlib on SPB blocks had promised text 0.71-0.75x and text
  codes 0.47-0.70x. Built (format 4, a flag per block, level 3, kept when it saved 10%) and
  imported (`hits_spbz`, column data 12.56 to 9.24 GB, import 996 s with a crash run beside
  it). Cold: **3,371 ms against 2,935 plain**, faster on 4 of 43, more than 20% slower on 14.
  Warm: Q21 423 against 181 ms, Q29 5,490 against 4,830, Q9 260 against 222. Why: zstd decodes
  about 0.9 GB/s per thread, and SPB often reads part of a block (a text column's lengths, a
  dictionary, a header); a whole-block frame must be unpacked every time it is touched (Q29
  unpacked Referer about 4 times a run). Code removed, table deleted. If tried again: compress
  only the text bytes and keep lengths, dictionaries and headers plain (as DuckDB and Vortex
  do), and decide per machine from its disk and decode speeds.
- **Each cold query also reads about 41-56 MB of the program's own code** (8 MB read-around
  in Docker's VM); the same for both formats.
- **Live tables with SPB parts:** 100 kills at 100x data passed (9.25M rows, SPB parts only).
  1,000 kills reached 583, every row recovered each time; at 584 the table's info request took
  longer than the test's 30 s while the zstd import was writing 12 GB to the same disk. To
  run again on a quiet disk.

## Round 5 plan (28 December, evening; stop lines set before any measurement)

The maintainer handed day-to-day decisions to Claude for the night again; the laptop run is the
user's. Order and stop lines:

0. **Baselines, on the optimized build (`/target/live`, LTO), quiet disk:** a second cold run
   (SPB against Vortex, 43 queries, taking turns), import time (SPB against Vortex from
   `hits_vx_sorted`, into new directories, taking turns, twice each), and the 1,000-kill run
   again (seed 52).
1. **Cold misses (Q13-Q15, Q31, Q33 slower than Vortex by 1.5-7%).** All but Q33 filter on
   `SearchPhrase <> ''`, so they read `SearchPhrase#code`, a column that is about 87% code 0.
   zlib still shrank it to 0.47x after SPB's encodings. Method: a **sparse integer block** (one
   fill value plus the positions and values of the others), as Vortex's Sparse and BtrBlocks'
   frequency encodings do, chosen like the others only when smallest. A filter on the fill
   value then reads positions only. **Stop line:** cold geomean of Q13-Q15, Q17-Q19, Q22, Q25-
   Q27, Q31 at least 10% better, the table not larger, no warm query more than 5% slower.
2. **Ingest.** Measure first where a durable batch's time goes (HTTP parse, WAL write and
   fsync, tail, folds, merges, save points), on narrow and ClickBench-wide rows. Then the
   matching item of section 5 (light folds, symbols, WAL per connection, the syncfs stalls).
   **Stop line:** at least 1.3x durable rows/s (median of three pairs), or the p99 halved, with
   crash and fault tests unchanged.
3. **Warm misses against DuckDB** (Q8, Q25, Q38, Q39, Q41-Q43: 5-48 ms against 4.5-12 ms).
   Profile first; look for a cost per query or per partition rather than per row. **Stop
   line:** geomean of those queries at least 15% better, no other query more than 5% slower.
4. **Retire steps:** `speedydb convert <table> [--to spb]` (rewrites a table's parts in the
   other format, codes kept), tests. The default stays Vortex until the laptop run.
5. **Close:** all suites, a fair run and a cold run, docs, commit, push.

Added during the night, after the import baseline (below):

6. **Import speed.** The SPB import loop is serial: read a batch, encode a block (its columns
   in parallel, so one block's URL column, OnPair-trained, leaves most threads idle), and at
   each part's end write ~400 MB and fsync while nothing else runs. Method, as DataFusion's
   parallel Parquet writer (row groups and columns encoded in parallel, written in order by
   their own stage, bounded queues): the writer queues up to 8 full blocks and encodes every
   column of all of them at once; the input is read on its own task; a finished part is
   written and synced by a helper while the next is encoded. **Stop line:** SPB import no
   slower than Vortex's (median of two pairs taking turns), parts unchanged in size, all
   suites pass.

### Round 5 results (29 December, night)

Results in `bench_results/v2/desktop-5700x/round5/`.

**This disk.** Two things spoiled timings during the night and are now checked before each
timed step: Windows' scheduled defrag (ran 23:30-00:56 and again from 01:16), and the SMR
drive itself: after about 30 GB of sustained writes it stalls for 20 minutes or more (writes
take 0.2-0.5 s each, Windows shows almost no bytes moving, fsync in the container waits). A
full import then took 1,590 s instead of 414. Write-heavy timings now wait for the drive to
rest, and code is also compared on a RAM disk.

**1. SPARSE integer blocks: rejected.** The table shrank 1% (12.56 to 12.43 GB of column
data; `SearchPhrase#code` 96 to 66 MB, `FetchTiming` 64 MB to almost nothing), and the target
queries read 5.6% fewer bytes cold, but their cold geomean improved 2.8% (stop line 10%).
Code removed; the format stays at version 3.

**Cold run 3 (optimized build, three arms taking turns, best of 2):** SPB 3,143 ms, Vortex
3,824 ms (1.22x), SPB faster on 38 of 43, slower on Q9, Q10, Q12, Q15, Q31 (Q12 by 20%).
The previous run had 1.32x and a different set of five. The same arm moves up to 20% between
runs on this disk (Q4 and Q11 read the same bytes in the SPARSE and SPB arms and differ by
19% and 26%), so "at most 3 slower" is decided by noise as much as by the format. Q10 is the
clearest real miss: SPB reads 11% fewer bytes and is still slower, so its reads are less
sequential there.

**6. Import speed: kept.** Baseline (rested disk, full table): Vortex 361 s, SPB 803 s.
Main-thread samples (gdb) showed encoding and reading the input taking turns. Changes: the
writer queues up to 8 blocks and encodes every column of all of them at once, in the
background while the next queue fills; the input is read on its own task, 64 batches ahead;
a finished part is written and synced by a helper while the next one is encoded. RAM disk,
8 fixed parts (about 22M rows), two runs each:

| | Vortex | SPB, old writer | SPB, new writer | new, queue of 1 |
|---|---:|---:|---:|---:|
| seconds | 22.3, 23.1 | 33.5, 34.2 | 24.8, 25.6 | 29.2, 29.9 |

Same CPU time for both formats (3 min 55 s user); the rest is the input stage both share
(Vortex decoding and text codes) plus SPB's last queue and part after the input ends. Full
table on disk, taking turns: **SPB 412 s, Vortex 414 s** with the drive rested; SPB 732 s,
Vortex 1,590 s in the pair that hit the drive's stall. Parts the same size (15.87 GB against
Vortex's 16.02 GB), and 18 ClickBench answers equal between the old and new writer. Stop
line (no slower than Vortex) met. `speedydb import ... --format spb|vortex` added.

**2. Ingest, WAL segments written ahead: rejected.** The fsync probe (`round4/fsync_probe.txt`)
showed fdatasync after an overwrite in place at about half the time of one after an append
(ext4 in ordered mode commits the journal, with other files' pending data, when a file grows),
so the WAL wrote its next segment ahead (zeros, synced) as PostgreSQL does, and cut each
segment to its records when leaving it. Unit tests passed, replay unchanged. Live ingest, 20M
rows, SPB parts, taking turns:

| pair | plain WAL | written ahead |
|---|---|---|
| 1 | 902K rows/s, p50 159 ms, p99 523 ms | 1,021K rows/s, p50 121 ms, p99 658 ms |
| 2 | 755K rows/s, p50 174 ms, p99 430 ms | 861K rows/s, p50 162 ms, p99 903 ms |
| 3 | 38K rows/s (the drive's stall) | not run |

13-14% more rows/s and a lower p50, but a higher p99; the stop line was 1.3x or p99 halved.
Code removed (kept aside for a faster disk, where the journal costs more relative to the
write). On this drive sustained ingest is bounded by the SMR stall itself: pair 3 fell to
16K rows/s for minutes once about 30 GB had been written in the hour.

**0. Suites on the night's build** (pipelined writer, SPB live parts): 1,000 kills **pass**
(seed 52; 9,466 acknowledged batches, 702 folds, 205 merges, every row present: the run that
timed out at 583 on 28 December is closed), 100 kills at 100x data pass, the fault suite
passes (fsync and write failures, torn tail, disk full), the Python suite passes with 2,000
random queries against DuckDB, and the 124 unit tests pass.

**3. Warm misses against DuckDB: kept** (`round6/`). Stop lines set beforehand: Q39 at least
1.3x faster and the seven warm misses (Q8, Q25, Q38, Q39, Q41-Q43) at least 15% faster
together; guards: no other query more than 5% slower, dictionaries at most 5% bigger, import
at most 3% slower, cold runs not slower.

- **Top-k cut** (`src/spb/table.rs`, `SPEEDYDB_TOPK_CUT=off`): under a top-k whose first key is
  an integer column of the scan, each block passes on only its rows at or better than its k-th
  best key (ties kept) before other columns are decoded. Q25 19.0 to 13.8 ms (1.37x), Q24 1.11x;
  answers unchanged; only Q24, Q25 and Q27 use it.
- **Text dictionaries in 256-text blocks with a trained zstd dictionary** (`src/sql/codes.rs`,
  `SPEEDYDB_TEXT_ZDICT=off` writes the old layout; both are read; `speedydb text-dicts DIR`
  rewrites a table's dictionaries). Q39 turned 10 codes into URLs from 10 different 4,096-text
  blocks, 0.35-0.8 ms each. Measured first on the real dictionaries (URL, Referer, Title,
  SearchPhrase): OnPair per text 1.7-2.2x compression (URL 1.8x bigger than today), plain zstd on
  256-text blocks 1.15-1.33x bigger, zstd with a 256 KB trained dictionary 0.94-1.07x the size,
  one lookup 20-45 us against 350-800 us. The newer per-text methods (OptFSST, 2026; OnPair, 2025)
  aim at memory, not files read from disk, and stay below zstd's ratio on URLs. Three costs found
  and fixed while measuring: regex passes over a whole dictionary ran per 256-text block (Q29 9%
  slower; now per 4,096 texts: 10% faster), compressing small blocks copied the dictionary's
  tables each time (attach mode: 160 to 244 MB/s; training on 4 MB instead of 16 MB, outside the
  writer's lock; import 20% slower became 2-5%), and blocks were written in the order they were
  compressed (a cold pass over Referer jumped around the disk; now written in order and read 16
  at a time).

| | Before | After |
| :--- | ---: | ---: |
| Q39 warm (best of 10) | 6.9-15.5 ms | **4.9-5.0 ms** |
| Seven warm misses, geomean | 7.97 ms | **6.54 ms (1.22x)** |
| All 43 warm, geomean | 48.3 ms | **46.3 ms** |
| Q29 warm (regex over Referer) | 5,002 ms | 4,538 ms |
| Cold, both layouts written fresh, both arm orders (Q11-Q15, Q21, Q29, Q37-Q41) | Q29 45.8 s, Q14 6.6 s | Q29 44.2 s, Q14 5.5 s; the rest level within this disk's noise: Q41 reads no text and both tables share the same data files, yet it took 240-1,750 ms by table and run |
| Dictionaries on disk (ClickBench) | 3.00 GB | 3.17 GB (+5.6%; table +1.1%) |
| Import, 18M rows on a RAM disk, best of 3 | 24.4-24.9 s | 25.3-25.6 s (+2-5%; CPU +15%) |

Kept: both main lines are met. Two guards are slightly missed and stay recorded: dictionaries
+5.6% (line 5%; URL +12% because the dictionary is trained on its first 4 MB of URLs only) and
import +2-5% (line 3%). Next if wanted: retrain the zstd dictionary every so many blocks, or
zstd's COVER trainer, for the URL gap.

## Laptop run (30 December 2026; `bench_results/v2/laptop-ultra7`)

Core Ultra 7 255U, NVMe SSD, Docker 15.4 GB, commit 93ed20d, optimized build, plugged in, nothing
else running. Two full runs of `test_and_measure.sh spb`. No wrong answers.

| S6 bar | Run 1 | Run 2 | |
| :--- | ---: | ---: | :--- |
| Repeats at least 1.3x | 65.8 against 115.8 ms, **1.76x** | 67.2 against 111.8, **1.66x** | met |
| Cold first runs at least 1.3x | 274 against 381 ms, **1.39x** | 268 against 366, **1.37x** | met |
| No query over 20% slower | none | repeats: Q10 1.43, Q13 1.23, Q26 1.21; cold: none | **missed in run 2** |
| At most 3 slower, cold | 1 (Q29) | 2 (Q11, Q29) | met |
| At most 3 slower, repeats | 6 (Q14, Q15, Q17, Q26, Q29, Q36) | 8 (Q10, Q13, Q14, Q17-Q19, Q26, Q29) | **missed** |
| Files at most 1.1x | 0.99x | | met |
| Import not slower | 217 and 223 s against 214 and 217, taking turns: **1.02x** | (first single imports: 191 against 171 s) | about level, strictly missed |
| All suites | pass, after a fix to a test (below) | | met |

**Are the slower repeats real?** `scripts/v2/slower_check.py` ran nine of them in six alternating
rounds, a fresh process each (`slower_check.txt`). Q10, Q13-Q15, Q17-Q19 and Q36 are 0.84-0.98x:
not slower. **Q26 is slower: 1.19x, in 6 of 6 rounds.** Q29 was not in this check; it was slower in
every full run (repeats 1.03 and 1.05, cold 1.06 and 1.12). This check was added after seeing the
results, so it explains the miss but does not turn it into a pass.

Against DuckDB, repeats: 69.9 against 168.8 ms and 67.0 against 166.0 (about 2.4x). SPB is slower on
Q8, Q20, Q41, Q42 in run 1 and Q8, Q42 in run 2.

**Verdict: the bar is not met, so Vortex stays the default.** The laptop's speed, size and cold lines
pass. Open: Q26 and Q29 here, the home PC's cold runs (5 slower; 1.32x and 1.22x), and a
"slower" rule that a single run's noise can decide.

**Fault test fixed:** `create_schema_written` and `create_spec_written` failed because the test gave
the crashed server 10 s to exit. WSL's crash capture holds it for 5-10 s on an idle laptop. It now
waits 60 s, as DROP TABLE's does; the crash must still happen. All 17 scenarios pass.

## Three-way run: SPB, ClickHouse 25.8, DuckDB 2.0.1 (30 December; `bench_results/v2/desktop-5700x/round6`)

ClickHouse 25.8.33.6 in its own container (`sdb-clickhouse`), ClickBench's own table definition,
loaded from the same Parquet file (99,997,497 rows, 14.45 GB, 7 parts, no OPTIMIZE). Its query
condition cache was off. Its load took 5,793 s while this disk was stalled, so it is not compared.

| | SPB | ClickHouse | DuckDB | V2 on Vortex |
| :--- | ---: | ---: | ---: | ---: |
| Warm repeats, geomean | 53.1 ms | 237 ms | 114.6 ms | 113.3 ms |
| Cold first runs, geomean | 3,630 ms | 4,573 ms | 9,365 ms | |
| Fastest cold on | 31 | 10 | 2 | |
| Wrong answers | 0 | 1 (Q4) | reference | 0 |

- Warm: SPB, Vortex and DuckDB in one `fair_run.sh` (`fair_spb/`); ClickHouse alone, two fresh
  passes, best of both per query (`clickhouse/warm*.txt`). SPB faster than DuckDB on 37 of 43.
- Cold: `scripts/v2/cold_three.py`, a fresh process per query (ClickHouse: SYSTEM DROP of its
  mark, uncompressed, query-condition, page and mmap caches), OS cache dropped, engines taking
  turns in a rotated order, twice each, best kept. Q19 and Q43 for DuckDB were rerun after
  adding the `toDateTime` macro the warm script defines (`cold_three_q19_q43.txt`).
- ClickHouse wins cold on Q1, Q2, Q5, Q8, Q12, Q20, Q29, Q36, Q38, Q41: stored counts, its
  primary-key index on CounterID, and the regex query Q29 (27.2 s against 33.9 s). DuckDB wins
  Q24 and Q42. SPB is 7-8x faster than ClickHouse cold on Q24, Q25, Q34, Q35.
- ClickHouse Q4 (`AVG(UserID)`) returns -5.59e10 against 2.53e18: its 64-bit sum overflows.
- SPB's cold geomean here (3,630 ms) is higher than in `cold_pair` runs (2,935-3,143 ms) because
  the other engines' large reads run in between on the same disk; compare engines within a run.

## Q26 and Q29 on the laptop (30 December 2026; `bench_results/v2/laptop-ultra7/share`)

Both had a general cause; nothing in the fixes knows a query. Stop lines set before measuring:
Q26 and Q29 no slower than Vortex, all 43 at least 3% faster than the build before, none more
than 5% slower, and each change at least 3% better on its own query.

- **Q26: a top-k's threshold was tested on every row of a block**, also when the filter before it
  had kept 13% of them. With a quarter of the rows or fewer left, it is now tested on those rows
  alone (`read_filtered` in `src/spb/table.rs`; `SPEEDYDB_SPB_SELECTIVE=off`). **Kept.**
- **Q29: threads waited.** SPB used 15% less CPU than Vortex (299 against 353 s for four runs) but
  kept 10.6 cores busy against 11.7: each partition had a fixed share of the blocks, and this
  laptop has fast and slow cores. DataFusion's file scans already share files between partitions.
  Now a partition done with its share takes the back half of the largest one left, for scans and
  for totals from blocks (`src/spb/share.rs`, `SPEEDYDB_SPB_SHARE=off`). A plan run twice, in part,
  or abandoned still reads every block once per run (tests). **Kept.**
- **SIMD check of UTF-8 and no copy of OnPair codes: removed.** Q29 1.02x, Q21-Q23 1.00-1.02x the
  old time: no gain.

New build against the old one and Vortex, five rounds taking turns, a fresh process each
(`all_5rounds.txt`; still with the text change, which measured as nothing):

| | New / old | New / Vortex |
| :--- | ---: | ---: |
| Q26 | **0.62** | **0.77**, faster in 5 of 5 |
| Q29 | 0.95 | 1.01, slower in 2 of 5: level, the line (no slower) is just missed |
| Q4, Q8, Q18, Q21-Q23, Q25 | 0.81-0.85 | 0.25-0.81 |
| The 42 without Q29, geomean | **0.927** | none slower |

Q39 and Q43 looked 5-6% slower than the old build; over 15 rounds they are 0.94 and 0.98. Rows
differed on Q32, Q33, Q39, Q40 and Q42 only among ties at the LIMIT: the counts agree in order, and
the old build differs from itself there too. All suites pass (unit 131, Python 26, 20 kills, 8 kills
at 100x, 17 faults), and with live tables writing SPB (26, 20, 100 and 8 kills, faults).

### The retire bar again on the laptop, build adcf722 (`run3`, `run4`)

| S6 bar | Run 3 | Run 4 | |
| :--- | ---: | ---: | :--- |
| Repeats at least 1.3x | 76.8 against 141.9 ms, **1.85x** | 91.9 against 158.3, **1.72x** | met |
| Cold first runs at least 1.3x | 277 against 395 ms, **1.42x** | 262 against 369, **1.41x** | met |
| No query over 20% slower | none (worst Q14 1.11) | none (worst Q18, Q19 1.15) | met (missed before) |
| At most 3 slower, cold | 0 | 1 (Q29, 1.08) | met |
| At most 3 slower, repeats | 6 (Q13-Q16, Q34, Q35: 1.01-1.11) | 7 (Q6, Q9, Q14, Q15, Q18, Q19: 1.01-1.15; Q29 by 0.5%) | **missed** |

No wrong answers. Against DuckDB, repeats: 77.7 against 205.2 ms and 85.9 against 235.7 (2.6x and
2.7x), faster on 41 of 43 in both. Files and imports: the writer did not change, not measured again.
Both formats and DuckDB ran slower than in runs 1 and 2 (Vortex 142-158 ms against 112-116), so
compare within a run only. Q29 alone, six more rounds: 1.01x, slower in 3 of 6 (`q29_final.txt`).

**Verdict: Vortex stays the default.** One line is missed: small slowdowns in repeats. Only Q14 and Q15
are slower in both runs, and in five rounds with a fresh process each they were 0.88 and 0.86. So
either it is noise, or SPB loses something in a long process that runs many queries (also seen in the
first repeats-in-one-process view: Q13, Q15, Q31 and Q35 first runs). **Next:** find which, on Q14
and Q15; then the bar on the home PC with this build.

# How the others solve our bottlenecks (December 23)

For each bottleneck in our scorecard (`ARCHITECTURE.md` §9), how QuestDB, ClickHouse, DuckDB, LanceDB, InfluxDB 3, TimescaleDB, Pinot and Druid handle it, and what we take. Taken items point to a sprint in `PLAN_NEXT.md`. We take ideas, not code or file formats. Sources are at the end; where a source did not confirm a detail, it says so.

## 1. Sustained ingest: speed, insert p99, memory (sprint N2)

Our problem: a fold sorts, copies, writes Vortex and builds the index in one go. Folds, merges and queries compete for memory with no shared budget. Backpressure is a bare 503 at a full tail.

| Engine | How it works | What we take |
| :--- | :--- | :--- |
| **QuestDB** (WAL tables) | Rows are acknowledged once they are in WAL segments, and a separate *apply job* merges them into table storage later. It sorts and commits many WAL transactions as one block. Block size adapts: it starts from a row limit and doubles while the block fits a memory budget (`cairo.wal.apply.memory.limit.bytes`). | **Apply in adaptive blocks under a budget**: our flush/compaction takes as many tail batches as the memory budget allows, not a fixed 2M rows, which fixes the small-part problem of two fold workers. |
| **InfluxDB 3** (Arrow + DataFusion + Parquet, our stack) | Ingester (keeps a WAL, persists sorted Parquet, dedups with a DataFusion sort-merge plan), querier (adds not-yet-persisted data to query results) and compactor (background merges into fewer, larger, non-overlapping files) are separate roles. Its docs call compaction compute-heavy. | **Flush and compaction as separate jobs** (N2.1); it shows the split works on exactly our stack. |
| **ClickHouse** (MergeTree) | Every insert writes a sorted part; background merges combine them. Inserts are *delayed* once a partition has more than `parts_to_delay_insert` (150) active parts, and refused past `parts_to_throw_insert`. *Vertical merges* merge parts in chunks of blocks to save memory, at some cost in merge speed. | **Proportional delay before refusal** (N2.5): slow inserts down as part count or compaction debt grows, `Retry-After` near the limit. **Vertical, chunked merges** for the index (N2.3): merge granule by granule and column by column. |
| **DuckDB** | One memory limit covers both the buffer manager (cached pages) and query intermediates; cached pages are evicted to make room for intermediates and vice versa. Sorts, joins and big aggregations spill to disk only past the limit. | **One budget for everything** (N2.2): folds, merges, the `.dash` block cache and big queries reserve from one pool, and the cache shrinks before anything fails. |

## 2. Query latency during ingest (N2, N5)

| Engine | How it works | What we take |
| :--- | :--- | :--- |
| **TimescaleDB** continuous aggregates | Materialized buckets plus, optionally, real-time aggregation: the query unions stored buckets with raw rows newer than the watermark. Writes into already-summarized time ranges are logged as invalidations, so a refresh recomputes only touched buckets. | **Incremental views** (N5.3), with the same watermark + real-time union; our tail totals (P5) already work this way for granules. |
| **Druid** rollup / **Pinot** star-tree | Druid can merge rows with identical dimensions at ingest after truncating time to a granularity. Pinot's star-tree pre-aggregates dimension combinations with a size/latency trade-off and a hard latency bound, but only for configured queries. Its docs warn that bitmap distinct counts are unbounded on high-cardinality columns. | Our granule totals are already a one-dimension star-tree. **Opt-in rollup per table** (aggregate rows at ingest to a time grain) goes with N5 views; no automatic multi-dimension trees (same caveat as Pinot: only for known queries). |

## 3. Point lookups, `LIKE`, `COUNT(DISTINCT)` (sprint N3)

| Engine | How it works | What we take |
| :--- | :--- | :--- |
| **ClickHouse** skip indexes | Per granule: `minmax`, `set`, `bloom_filter`, and `ngrambf_v1` (n-gram Bloom filter for `LIKE '%x%'`). A matching granule is still read whole. `ngrambf_v1` for full text is deprecated in 26.2+ in favour of text indexes. | **Per-granule Bloom filters** for point lookups (Q20) and **n-gram filters** for `LIKE` (Q22), opt-in per column, sized from the granule (N3.3, N3.5). For real text search later, an inverted index (L-later). |
| **ClickHouse** `uniqCombined` | Approximate distinct that switches by size: an array for small sets, then a hash table, then HyperLogLog (precision 17 by default, about 96 KiB). `uniqCombined64` for very large cardinalities. | **Three-stage distinct** (N3.4): exact array/bitmap for dictionary ids, hash for medium, HLL sketch for large; mergeable HLL per granule in the stored statistics (N3.2) for instant approximate distinct. Exact `COUNT(DISTINCT)` keeps exact. |
| **DuckDB** aggregation | Parallel hash aggregation with partitioning that spills past the memory limit and degrades gracefully. (Whether it uses perfect hashing for small integer ranges was not confirmed by our sources.) | **Partitioned hash aggregation that can spill** for large GROUP BY (N3.6). |
| **QuestDB** JIT filters | Full-scan WHERE filters are compiled to machine code, with SIMD (AVX2) on x86-64, mainly for arithmetic filters on fixed-size columns. | Later, after N3: compiled filters for the index scan path, if profiling shows filter evaluation dominates. |
| **Lance** | A format designed for random access (fast `take` of single rows). Scalar indexes: B-tree for ranges and sorted access, plus others. | For point lookups, **row-level access into a part** (granule + offset) instead of decoding whole granules; a B-tree-like sparse index only if Bloom filters are not enough. |

## 4. Disk and codecs (N3)

| Engine | How it works | What we take |
| :--- | :--- | :--- |
| **ClickHouse** codecs | `DoubleDelta` for timestamps and steady sequences (it stores the change of the delta). `Gorilla` for slowly changing floats. `T64` strips unused high bits of integers. Each is chained with LZ4 or ZSTD. | Our codec 5 already covers T64 (bit-packing) and delta. **Add double-delta** for time columns and **Gorilla-style XOR** for floats that are not exact decimals, both chosen per block only when smaller (N3.7). |
| **DuckDB** ALP | Default float compression: doubles that came from decimals become integers, the rest get vectorized compression of their front bits. | Our `.dash` decimal scaling is the same first idea; **ALP's fallback for non-decimal floats** goes in with Gorilla in N3.7, measured on `bid`/`ask`/`price` and hits' floats. |

## 5. Time series (N5, L1)

| Engine | How it works | What we take |
| :--- | :--- | :--- |
| **QuestDB** | `SAMPLE BY` with `FILL(NULL / constant / PREV / LINEAR)`. Out-of-order rows are merged into their position without rewriting the whole partition, though splitting and rewriting partitions costs I/O and memory. Its own advice is to fix out-of-order sources or sort before sending. | **`SAMPLE BY … FILL`** with the same fill modes (N5.1). **Out-of-order per partition** (L1): late rows go to their partition's small out-of-order buffer and fold with it, never a whole-table re-sort. |
| **InfluxDB 3** | Partitions by day by default (configurable); compaction stays within a partition. | **Time partitions** (L1), day by default; retention drops a partition whole. |

## 6. Deletes, versions, backup (L2, L3)

| Engine | How it works | What we take |
| :--- | :--- | :--- |
| **Lance** | Each fragment has at most one deletion file per version. Small deletion sets are stored as Arrow files and large ones as Roaring bitmaps (inefficient for small sets). Readers filter deleted rows during scans and searches. Compaction removes deleted rows and merges small fragments. Every version has its own manifest. | **Deletion vectors per part, Arrow list when small, Roaring when large** (L2); compaction drops deleted rows; **versioned manifests** (keep the last N `MANIFEST`s) for cheap snapshots and backup (L3). |

## 7. What we already do that they do

- Sorted parts plus a sparse per-granule index, merged in the background: ClickHouse's MergeTree idea (P3, streaming merge).
- Totals stored per granule: a one-dimension star-tree (Pinot) and a rollup (Druid) that keeps the raw rows too.
- WAL before acknowledgment, with queries seeing data that isn't folded yet: as QuestDB WAL tables and the InfluxDB 3 querier do.
- Decimal floats stored as integers: ALP's first step.

## Sources

QuestDB: [Write-Ahead Log](https://questdb.com/docs/concept/write-ahead-log/), [WAL configuration](https://questdb.com/docs/configuration/wal.md), [out-of-order data](https://questdb.com/docs/concepts/out-of-order-data/), [O3 forum thread](https://community.questdb.com/t/how-does-o3-parameters-work/178), [JIT compiler](https://questdb.com/docs/concepts/deep-dive/jit-compiler/), [SIMD JIT blog](https://questdb.com/blog/2022/01/12/jit-sql-compiler/), [SAMPLE BY](https://questdb.com/docs/query/sql/sample-by/), [FILL](https://questdb.com/docs/query/sql/fill/).
ClickHouse: [merges](https://clickhouse.com/docs/merges), [parts_to_delay_insert](https://clickhouse.com/docs/reference/settings/merge-tree-settings/parts-to.md), [skip index examples](https://clickhouse.com/docs/concepts/features/performance/skip-indexes/skipping-indexes-examples), [uniqCombined](https://clickhouse.com/docs/sql-reference/aggregate-functions/reference/uniqcombined), [codecs](https://clickhouse.com/docs/reference/statements/create/table/codec), [Altinity on codecs](https://altinity.com/blog/2019-7-new-encodings-to-improve-clickhouse).
DuckDB: [memory management](https://duckdb.org/2024/07/09/memory-management.html), [ALP](https://duckdb.org/library/alp/), [external aggregation paper](https://ir.cwi.nl/pub/34106/34106.pdf).
Lance: [file format](https://lance.readthedocs.io/en/latest/format.html), [Lance docs](https://docs.lancedb.com/lance.md), [random-access paper](https://arxiv.org/html/2504.15247).
InfluxDB 3: [storage engine](https://docs.influxdata.com/influxdb3/clustered/reference/internals/storage-engine/), [3.0 architecture](https://influxdata.com/blog/influxdb-3-0-system-architecture).
TimescaleDB: [continuous aggregates](https://docs.timescale.com/use-timescale/latest/continuous-aggregates/about-continuous-aggregates), [real-time aggregates](https://docs.timescale.com/use-timescale/latest/continuous-aggregates/real-time-aggregates), [refresh and invalidation](https://www.tigerdata.com/blog/continuous-aggregate-refresh-demystified).
Pinot and Druid: [star-tree index](https://docs.pinot.apache.org/basics/indexing/star-tree-index), [LinkedIn on star-tree](https://engineering.linkedin.com/blog/2019/06/star-tree-index--powering-fast-aggregations-on-pinot), [Tinybird on alternatives](https://www.tinybird.co/blog/startree-alternatives).

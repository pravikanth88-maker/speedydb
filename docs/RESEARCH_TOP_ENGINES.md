# How the fastest ClickBench systems do it (25 December 2026)

Source data: every raw result on [benchmark.clickhouse.com](https://benchmark.clickhouse.com/), read on 25 December 2026. Machine: AWS `c6a.4xlarge` (16 threads, 32 GB, CPU only), the closest to our laptop. Hot runs. The ranking is recomputed here with the site's formula over all CPU entries, including categories the site hides by default. We take ideas, not code. Descriptions of each engine are its authors' own claims unless marked as measured.

## 1. Where the bar is

| System | Rank | Geometric mean | Total, 43 queries | Built on |
|---|---:|---:|---:|---|
| pgrust | 1 | 15 ms | 2.7 s | Rust, own column store and machine-code compiler |
| intent-gizmosql (tuned for these queries) | 2 | 23 ms | 3.7 s | DuckDB fork |
| elosdb | 3 | 28 ms | 3.9 s | C++ engine, DataFusion as fallback |
| Umbra | 6 | 31 ms | 5.2 s | C++, compiles queries |
| ClickHouse | 8 | 43 ms | 9.1 s | C++, vectorized |
| DataFusion + Vortex, partitioned (**our foundation**) | outside top 35 | 183 ms | 27.8 s | Rust |
| DuckDB | outside top 35 | 206 ms | 24.9 s | C++, vectorized |

**DuckDB is the wrong target.** We trail it by 1.31× on our laptop, but the leaders are 7–14× ahead of it here.

**Our ClickHouse comparison looks out of date.** We measured version 25.8 in a 15 GB Docker VM: 94 s in total, about twice DuckDB's time. On the leaderboard the current ClickHouse takes 9.1 s, about a third of DuckDB's. Until we rerun a current version, "SpeedyDB beats ClickHouse on 30 of 43" must not be used as a general claim.

## 2. How much faster than our foundation, by kind of query

Times faster than DataFusion + Vortex on the same machine (geometric mean, with the site's 10 ms constant):

| Kind of query | pgrust | elosdb | Umbra | ClickHouse | DuckDB |
|---|---:|---:|---:|---:|---:|
| `LIKE` on text (Q21–Q23) | **45** | 7 | 8 | 3 | 0.9 |
| GROUP BY number + text (Q17–Q19) | **13** | 12 | 8 | 11 | 1.8 |
| GROUP BY text (Q13, Q15, Q34, Q35) | **13** | 10 | 4 | 2 | 1.3 |
| Top-N (Q24–Q27) | **11** | 9 | 8 | 7 | 1.6 |
| Regex (Q29) | **10** | 8 | 7 | 2.4 | 0.5 |
| GROUP BY numbers (Q16, Q31–Q33, Q36) | **7** | 4 | 4 | 4 | 1.3 |
| COUNT(DISTINCT) | **6** | 6 | 5 | 3 | 1.3 |
| Plain sums (Q2–Q4, Q30) | **4** | 2.5 | 2.6 | 4 | 0.7 |
| Small filtered (Q37–Q43) | 2.4 | 2.2 | 2.2 | 1.4 | 0.7 |

**Text is where the leaders win.** Plain number scans differ far less.

## 3. What they do

| Technique | Who describes it | What it means |
|---|---|---|
| **Text stored as numbers** | pgrust, ByteVerity, ZillionEngine, Rayforce, WaveDB, CedarDB, intent-gizmosql | Each distinct text is stored once; rows hold a small code. Some use one dictionary per table, others one per block |
| **Sorted dictionaries** | pgrust, ByteVerity, CedarDB, WaveDB | Smaller code = smaller text, so MIN, `<` and sorting compare numbers |
| **`LIKE` once per distinct text** | pgrust, ByteVerity | Test each distinct text once, keep one bit per code, then rows only look up a bit |
| **Text appears last** | pgrust | Codes flow through the whole query; only the final 10 rows become text |
| **Generated machine code** | pgrust, Umbra, CedarDB | Scan, filter and aggregate become one loop. pgrust reports compiling in under 1 ms |
| **Stop early for `GROUP BY … LIMIT`** | pgrust, ClickHouse 26.10 | Read blocks in key order and stop after n complete groups. Q18: pgrust 7 ms, ClickHouse 8 ms, Umbra 65 ms, DuckDB 653 ms |
| **Two passes for top groups** | pgrust | Count by the high-cardinality key alone, then fetch the other keys only for groups that can reach the top 10 |
| **Collapse runs** | pgrust | Neighbouring rows with the same key touch the hash table once. **We already do this** |
| **Own engine, DataFusion as fallback** | elosdb | Its engine answers what it can; other SQL goes to DataFusion |
| **Builds per CPU** | pgrust, elosdb | AVX2 or CPU-tuned binaries; pgrust also uses profile-guided optimization |

pgrust's method is worth copying: they first wrote the fastest possible program by hand for each test query, straight on their file format, to learn the real speed limit. Then they closed the gap from that side.

## 4. The warning: most leaders fail on unknown queries

ClickBench now has a [randomized version](https://github.com/ClickHouse/ClickBench/blob/main/random/README.md): new random queries on new random data, so nothing can be tuned in advance. Failed queries are penalized. "Gap" is time relative to ClickHouse; lower is better.

| System (run) | Gap, 43 known queries | Gap, random queries | Random runs failed |
|---|---:|---:|---:|
| ClickHouse | 1.0 | 1.0 | 0–8% |
| DuckDB (22 Dec, large machine) | 2.8 | **2.1** | 0% |
| Salesforce Hyper (22 Dec, large machine) | 1.2 | 2.2 | 1% |
| ByteVerity (11 Dec) | 0.7 | 23 | 49% |
| pgrust (13 Nov, large machine) | 0.6 | 15 | 83% |
| elosdb (13 Nov, large machine) | 0.8 | 71 | 66% |
| WaveDB (15 Nov) | 1.1 | 36 | 93% |

- Most of these gaps come from failed queries (errors, timeouts, wrong or unsupported results), not slow ones. The causes were not examined here, and these projects may have improved since.
- DuckDB gets relatively **better** on random queries. On the 16-thread machine with 1 billion rows it failed 22–26% of runs.
- Several leaders are young projects; pgrust and elosdb both say they are not ready for production. elosdb's tables are read-only after loading.

**So the goal for V2 is speed like the leaders on common shapes, with DataFusion catching everything else.** That is an advantage we already have: complete SQL, transactions and crash safety are in place.

pgrust reports the same trap: optimizations written for exactly the benchmarked query. They answer it with a fuzzer that checks each optimization over many query shapes. We should do the same.

pgrust's place needs care. An earlier submission was accused of code written for the 43 queries, of caching results between runs, and of not supporting other queries. Its author [answered](https://news.ycombinator.com/item?id=50209450): the per-query code was a test probe shipped by mistake and never ran; the cache holds which dictionary entries match a filter, not results; the limited SQL was partly true, and submitting that early was a mistake. The December entry used here is a later, open-source version. We could not verify either side. We take its published design ideas, not its rank, as evidence.

## Umbra's storage, from its papers

Sources: [Umbra, CIDR 2020](https://db.in.tum.de/~freitag/papers/p29-neumann-cidr20.pdf); [Data Blocks, SIGMOD 2016](https://db.in.tum.de/downloads/publications/datablocks.pdf) (written for HyPer, Umbra's predecessor); [Colibri, VLDB 2024](https://www.vldb.org/pvldb/vol17/p3290-schmidt.pdf).

- **Two forms of data.** New rows are kept uncompressed in small pages; older rows move in the background into compressed, read-only column blocks (262,144 rows in Colibri, 65,536 in Data Blocks).
- **Simple compression only:** one value, sorted dictionary, or distance from the minimum. No LZ4 or Snappy. Files are larger, but filters run without decoding and single rows are quick to read.
- **Min and max per block** to skip blocks. Data Blocks adds a small lookup table that narrows the range inside a block.
- **Memory manager** with pages from 64 KiB upwards in doubling sizes, and direct pointers to pages in memory, so data larger than memory still works and cached data costs almost nothing extra.
- **Strings** in 16 bytes: length plus the text itself up to 12 bytes, otherwise a 4-byte prefix and a pointer. Arrow's string views, which we already use, follow this idea.
- **Execution** compiles each query to machine code and hands out small pieces of work to threads.

**Can we use it?** We found no public source code for the engine; only research extras are on GitHub. It ships as a Docker image. The ideas are published, and we found no patent mentioned in the three papers (not a legal search). We write our own from the papers.

## Gravity (pgrust), from its author's post

[Programming at Light Speed](https://pgrust.com/blog/programming-at-light-speed/), 29 October 2026. All figures are the author's own.

- They wrote the fastest programs they could for the hardware and file format, about 4× faster than ClickHouse, then built a compiler that gets within 10–20% of them and compiles a query in under a millisecond.
- **Better algorithms gave some of the largest gaps, not machine code:** read blocks in min/max order and stop early for ORDER BY or GROUP BY with LIMIT; two passes for "top groups by count". Our X1.
- **Three more ideas:** no function call per row, text kept as codes until the end, repeated keys counted in registers.
- **Not for us:** it keeps the list of texts that matched a `LIKE` between queries (can be switched off). That breaks our rule 2.
- **Licence:** AGPL-3.0. We take ideas from the post and do not copy code.

## 5. What we will not copy

- **Remembering filter results between runs.** pgrust, ByteVerity and intent-gizmosql keep the `LIKE` result, so a repeated query skips that work; part of their Q21–Q24 speed comes from this. It is allowed and useful, but we would report it separately.
- **Tuning to the 43 queries.**

## Sources

- [ClickBench results](https://benchmark.clickhouse.com/), [rules and categories](https://github.com/ClickHouse/ClickBench), [randomized benchmark](https://github.com/ClickHouse/ClickBench/tree/main/random)
- pgrust: [Programming at Light Speed](https://pgrust.com/blog/programming-at-light-speed/), [batching, fusion, SIMD](https://pgrust.com/blog/how-we-made-postgres-hundreds-of-times-faster-the-query-engine/), [README](https://github.com/malisper/pgrust)
- elosdb: [README](https://github.com/decster/elosdb)
- ByteVerity, ZillionEngine, Rayforce, WaveDB, intent-gizmosql: their READMEs in the [ClickBench repository](https://github.com/ClickHouse/ClickBench)
- Umbra: [Tidy Tuples and Flying Start](https://link.springer.com/doi/10.1007/s00778-020-00643-4), [DBDB entry](https://dbdb.io/db/umbra)
- CedarDB: [string compression](https://cedardb.com/blog/string_compression/), [encoding vs compression](https://cedardb.com/blog/encoding_vs_compression/)
- ClickHouse: [Top-N data skipping](https://clickhouse.com/blog/clickhouse-top-n-queries-granule-level-data-skipping), [lazy materialization](https://clickhouse.com/blog/clickhouse-gets-lazier-and-faster-introducing-lazy-materialization)

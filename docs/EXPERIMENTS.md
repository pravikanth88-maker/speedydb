# SpeedyDB V2: radical experiments (from 25 December 2026)

V2 lives on branch `v2`. It starts from V1 (tag `v1.0.0`), and every experiment is measured against V1 in the same session.

**Goal.** Question every stage of the pipeline: can it be removed, or replaced by something completely different? Target machines are CPU-only: a data scientist's small laptop, an old desktop, a server. No GPU work.

**Starting point: V1** (tag `v1.0.0`, ClickBench 43 queries, 100M rows, Docker on the laptop, plugged in, 25 December, best of two passes): SpeedyDB 221 ms geometric mean, DuckDB 169 ms, 0 wrong answers (`bench_results/clickbench/laptop-ultra7-docker-20261225-v1.json`). DuckDB is not the ceiling: on the public leaderboard the fastest CPU engines are 5–14× faster than it ([`RESEARCH_TOP_ENGINES.md`](RESEARCH_TOP_ENGINES.md)).

## Rules

**SpeedyDB is a general-purpose database. The aim is the right answer to any query in the shortest time, by good engineering.** So, in V2:

1. **No code for a particular query.** Fast paths are building blocks (scan, filter, group, top-N, text codes) that the planner combines for any table and column. `tests/test_general_purpose.py` fails if a benchmark's column, constant or table name appears in engine code.
2. **No stored results.** A repeated query is computed again. Kept between queries: table data, dictionaries, block statistics and query plans. Not kept: query results, or the outcome of a filter such as "which texts match this `LIKE`".
3. **Every query works.** What the fast path cannot do goes to DataFusion, with the same answer. An error or a wrong answer on a random query blocks the change.
4. **The first run counts.** Report the first run of a new query next to the repeats. Repeats hid a real cost in V1 (see "Known V1 flaws").
5. **Tuning numbers must hold elsewhere.** Sizes such as "512 partitions" or "16K local groups" were chosen by measuring one dataset. Each needs a check on other data and on a small machine.

Working method:

- Each experiment starts as a **probe**: the smallest standalone test that can kill the idea. It is built into the engine only if the probe wins.
- Each has a **stop rule**, written before measuring.
- Answers are checked against DataFusion or DuckDB.
- Anything that answers from precomputed data is reported separately from scan speed.
- Expected gains below are **guesses until measured**, except where a measurement is cited.

## Where the time goes today

| Stage | What it costs (measured) | Can it go? |
|---|---|---|
| Decode (Vortex → Arrow) | `AVG(UserID)` spends 80 of 94 ms reading the column | X5 |
| Strings as bytes | Q17: every string is copied, hashed, compared, then copied out again | X4 |
| Building every group | Q17: 4.6–5.0 s of thread time (about 1 s of wall time) builds 24M groups; 10 are kept | X1 |
| Fixed split of work | One task per input (14), whatever the speed of its core | X3 |
| DataFusion plan and operators | Not isolated yet; short queries (Q42: 11 vs 6 ms) suggest a fixed cost | X6 |
| Baseline x86-64 build | No AVX2 in our own code; some libraries choose at run time | X2 |
| Scanning at all | Sums, counts and averages read whole columns | X7 |

## Order (superseded by the sprints in [SPRINT_PLAN_V2.md](SPRINT_PLAN_V2.md))

1. **X0**, the speed limit: decides whether the rest is worth building.
2. **X4 + X9**, text as integers with a cost-based choice: the technique most leaders share, and where our foundation is furthest behind.
3. **X1**, now with early stop and two passes.
4. **X5 + X6 together**: our own blocks and fused loops, with DataFusion as the fallback for all other SQL.
5. **X2** and **X3**. 6. **X7** and **X8**, reported separately.

**New gate for every experiment: random queries.** Each optimization is also timed on randomly generated query shapes and column types, not only the 43. It must actually be used on them, answer them correctly, and not make any of them clearly slower.

## Experiments

### X0. Find the speed limit first
- **What:** measure the basic operations, not the benchmark's queries: sum a column, filter numbers, search text, group by few and by many numbers, group by few and by many texts, top-N. Each on 1 thread up to all threads, on real and on generated columns.
- **Record why, not only how long:** memory bandwidth, peak memory, allocations and thread scaling; cycles and cache misses where the machine exposes them.
- **Why:** it shows how far V1 is from what this laptop can do, and which stage to replace.
- **Not shipped:** the measuring programs live outside the engine and are never compiled into the database.
- **Stop:** if the limit is less than 2× faster than V1 for a kind of query, leave that kind alone.
- **Result (25 December): done.** Numbers and consequences: [SPRINT_PLAN_V2.md](SPRINT_PLAN_V2.md). In short: text is 4–34× above its limit, simple scans 3–7×, GROUP BY with many numbers only 1.2–1.3× (leave alone). About half of the scan gap is the engine above Vortex. Program: `bench/speedlimit` (`hw` for any machine, `ops` for real columns), `examples/vortex_read.rs`, `bench/probes/x0_*.py`. Not measured: cycles, cache misses, allocations, disk.

### X9. Choose the path before starting it
- **Replace:** "try the fast path, give up halfway, start again" by a decision made first, from statistics: rows, distinct values, text length, share of rows the filter keeps, free memory.
- **How:** keep a distinct-value estimate per column at import. An optimization may be refused when its estimated cost is higher; it must never make a query clearly slower.
- **Reach:** every other experiment depends on it, so it is built together with X4.
- **Stop:** none; this is a requirement.

### X1. Never build what the LIMIT throws away
- **Remove:** output columns, and the DataFusion sort, for groups that cannot be in the top N.
- **How:** push `ORDER BY <aggregate> LIMIT n` into the radix merge. Each partition keeps its own n best groups; only those are turned into columns.
- **Also:** `GROUP BY … LIMIT n` with no ORDER BY may return any n groups. Pick n keys early, then count only those keys (Q18 shape).
- **Reach:** Q16–Q18 directly; Q13, Q15, Q31–Q36 where the radix path applies.
- **Guess:** Q17 loses up to 1 s of about 2.1 s. Q18 could fall to little more than a filtered scan.
- **Stop early:** for `GROUP BY … LIMIT n`, read blocks in key order and stop after n complete groups.
- **Two passes:** for `GROUP BY a, b ORDER BY COUNT(*) DESC LIMIT n`, count by the high-cardinality key alone, then read `b` only for keys that can still reach the top n.
- **Stop:** Q17 improves by less than 20%.

### X2. Build for the CPU that is really there
- **Replace:** the one SSE2 binary by AVX2 and baseline builds chosen at start, plus profile-guided optimization.
- **Why both:** an old desktop may have no AVX2, so the baseline build has to stay.
- **Probe:** the same code with `target-cpu=x86-64-v3`, then with PGO trained on queries **other than** the 43.
- **Stop:** less than 5% on the geometric mean.
- **From X0:** AVX2 gives 2× on one thread, 0–15% with all 14 (memory is the limit). Moved to Sprint 7.

### X3. Work stealing instead of fixed partitions
- **Remove:** one stream per thread for the whole query.
- **Why:** this laptop has three kinds of core (2 fast, 8 efficient, 2 low-power; 14 threads). With equal shares, everyone waits for the slowest. Sorted data makes it worse: Q37 and Q38 had nearly all rows on one thread.
- **How:** small chunks from a shared queue; fast cores simply take more. This would replace the round-robin fix for Q37/Q38.
- **Probe:** first measure how long each thread sits idle in Q5, Q13 and Q17.
- **Stop:** idle time under 10% of thread time.

### X4. Strings become integers for the whole query
- **Remove:** string hashing, comparing and copying from GROUP BY, DISTINCT and joins.
- **How:** a table-wide dictionary written at import. Queries run on 4-byte codes; only the final rows are turned back into text.
- **Also:** sorted codes make MIN and ORDER BY number comparisons, and `LIKE` runs once per distinct text instead of once per row.
- **Reach:** the largest: Q6, Q11–Q19, Q22, Q23, Q31, Q34, Q35, Q37–Q40. It also shrinks Q19, Q34 and Q35, which pass the 4 GB cap today.
- **Risk:** a dictionary of about 18M URLs costs memory and import time, and live ingest has to extend it. A small laptop may not afford it for every column.
- **Probe:** encode URL and SearchPhrase once in memory, group by code, compare with today. Report dictionary size and build time next to the speedup.
- **Stop:** less than 2× on Q34, or a dictionary too large to keep on a 16 GB machine.
- **Probe result (25 December): go, for GROUP BY and COUNT(DISTINCT); not for `LIKE`.** V1 engine, same 100M rows in the real sort order, text column against a 4-byte code column, all answers equal on counts. Repeats, ms:

| Query | Text | Codes | Note |
|---|---:|---:|---|
| GROUP BY URL, top 10 | 7,288–7,618 | 1,933–1,960 | includes turning 10 codes back into text; V1's benchmark run had 5,535 |
| GROUP BY SearchPhrase, filtered | 1,012–1,172 | 215–228 | text lookup not included; V1's benchmark run had 837 |
| COUNT(DISTINCT SearchPhrase) | 1,200–1,253 | 404–432 | |
| GROUP BY UserID, SearchPhrase | 3,721–3,736 | 2,098–2,217 | V1's benchmark run had 2,430, so the gain may be only 1.15×; X1 is the fix here |
| `LIKE` count, URL | 490–533 | 629–657 | slower: 18M distinct texts to search, then a join |
| `LIKE` count, SearchPhrase | 74–84 | 396–406 | slower; searching the dictionary alone takes about 30 |

- **Cost:** URL has 18.3M distinct values: 3.4 GB of text, 1.4 GB on disk as Vortex, about 50 s to build with DuckDB. SearchPhrase: 6.0M, 0.4 GB, 156 MB on disk. GROUP BY itself needs only the codes in memory; the text can stay on disk.
- **Two designs to compare:** one dictionary per table (the probe above), or one per block, as Umbra has, or per part, as pgrust has. Small dictionaries need no change to old data during ingest, but groups must be matched between blocks. Measured on our data, distinct texts per 262,144-row block, as a share of rows: SearchPhrase 7.9%, Title 15.5%, Referer 24.6%, URL 25.0%. So per-block grouping would hash 4–13× fewer texts than today.
- **Still open:** adding new texts during live ingest, import time, total disk size, and columns where nearly every value is unique (X9 must refuse those). For `LIKE`, X0 showed that a bitmap over codes does beat the text column: 98 ms against 375 on URL. The slow numbers above come from the SQL join.
- Scripts: `bench/probes/x4_*.py`.

### X5. No decode: compute on the stored bytes
- **First:** run sums and filters directly on Vortex's encoded arrays, without converting to Arrow. **Only if that misses the target:** our own memory-mapped blocks, extended from `.dash`.
- **Evidence it can work:** our own index blocks already scan and group 100M rows in 65.7 ms, against 316 ms for DuckDB on the same work (ARCHITECTURE §9.9; four columns, a different query shape from ClickBench).
- **Reach:** Q2–Q4, Q8, Q20, Q30, Q41–Q43.
- **Cost:** a second copy of hot columns, or a new main format. Report disk size with every result.
- **Stop:** less than 2× on Q3 and Q4.
- **Our own format, if needed (design after Umbra's published Data Blocks and Colibri papers; written from scratch):** blocks of up to 262,144 rows, column by column, never changed once written; new rows stay uncompressed until a block is full (V1 already works this way with parts and a tail). Per block and column, the cheapest of: one value, sorted dictionary, or distance from the minimum in 1, 2 or 4 whole bytes. Min and max per block. Filters run on the encoded bytes.
- **Whole bytes against packed bits:** the Data Blocks paper measured filters 1.8× faster on whole bytes than on one form of bit-packing, for a somewhat larger file. Our `.dash` blocks already work this way: distance from the minimum or from the previous value, in 0, 1, 2, 4 or 8 whole bytes, 65,536 rows a block, with stored min, max and sum. They are the starting point; they hold only a table's time, value and group columns today.
- **Fair test:** the same loop over Vortex arrays and `.dash`-style blocks, same rows, same threads. Build a format only if it wins clearly.

### X6. Throw DataFusion out of the hot path
- **Replace:** its operators and async streams by one fused loop per query: scan, filter, aggregate, with no batches handed between operators. DataFusion keeps parsing SQL and running rare shapes.
- **Two versions:** loops compiled ahead of time for common shapes; later, machine code generated per query (Cranelift).
- **Probe:** hand-write Q8, Q28 and Q42 as fused loops. That is the ceiling; if the ceiling is low, don't build a compiler.
- **Stop:** the hand-written loops win by less than 1.5×.
- **Also: skip repeated group lookups.** Keep the current group in local variables and touch the hash table only when the key changes (from Gravity). In our sorted table 41% of rows start a new UserID run, so about 2.5× fewer lookups; for RegionID 39%, for URL 85% (little gain).
- **Test each optimization over many query shapes** (types, wrapped expressions, equivalent spellings) and check that it was really used, not only that the answer is right. Gravity's author reports that generated optimizations tended to fit only the benchmark's exact query.

### X7. Do not scan at all
- **Remove:** whole-column scans for SUM, COUNT and AVG.
- **How:** store sum, count, min and max per block for every number column. A query adds block totals and scans only blocks a filter cuts through.
- **Reach:** Q3, Q4 and Q30, and any filtered total on real dashboards.
- **Honesty:** this is precomputed data. Report it in its own row.
- **Stop:** import more than 5% slower or files more than 1% larger.

### X8. Answer first, finish later
- **Replace:** "wait for the exact answer" by an estimate with an error range from a small sample, refined on screen until exact.
- **Why:** on a weak laptop this changes how the database feels more than any scan speedup.
- **Not a benchmark result:** an estimate never counts as a query time.
- **Stop:** the first estimate takes over 50 ms, or its stated error range is wrong more often than claimed.

## Known V1 flaws, found by checking for hidden benchmark effects (25 December)

**V2: both flaws below are fixed (Sprint 1).** A sample of 131,072 rows with the query's own filter and keys (9-36 ms) decides before any work starts. Also fixed: the engine assumed 16 GB of memory on Windows and ignored container limits. Results of Sprints 1 to 4: [SPRINT_PLAN_V2.md](SPRINT_PLAN_V2.md).

- **Abandoned fast path.** On Q13, Q15, Q19, Q34 and Q35 the string GROUP BY starts, gives up after about 2% of the rows, and DataFusion runs the query from the start. The repeat uses the cached plan and skips the attempt, so "best of runs 2–3" never showed it. Measured on a text GROUP BY with a new filter value each time: first runs 1,167–1,251 ms, repeats 996–1,150 ms.
- **Wrong memory projection with a filter.** The projection divides by the rows that passed the filter but multiplies by the table's total rows, so it is too high by the filter's selectivity (Q13: about 10 GB projected). The fast path is refused where it might fit.
- **No stored query results were found.** Repeating a query costs about the same as changing its constant (`LIKE` count: 387–422 against 417–437 ms; COUNT(DISTINCT): 1,186–1,275 against 1,276–1,400). The dashboard's brush histogram does keep totals per finished data part (`brush_cache`). It is not used by SQL and not part of ClickBench.

## Decision: DataFusion and Vortex (25 December)

**Keep DataFusion for SQL parsing, planning and every rare query. Stop using it to execute the common heavy ones** (X6). Its extension points allow this, and V1 already does it for GROUP BY, COUNT(DISTINCT) and top-N. Published ClickBench results, c6a.4xlarge, hot, geometric mean of 43:

| Engine | On Parquet (one file) | On Vortex (partitioned) | On its own format |
|---|---:|---:|---:|
| DataFusion | 350 | **183** | – |
| DuckDB | 350 | 196 | 206 |
| Polars (SQL) | 208 | – | – |
| Velox (with Axiom) | 1,196 | – | – |
| Umbra | 184 | – | **31** |
| CedarDB | 322 | – | **52** |

- **No library is a drop-in win.** Polars is the only one faster than DataFusion on the same Parquet file, but it covers only part of SQL and is slower at grouping text. Velox has no SQL parser or optimizer and does not list Windows as supported. Its published result may not be well tuned.
- **Storage matters too, but this table cannot say how much.** (Corrected the same day.) Part of the gap is the cost of decoding Parquet. In the Data Blocks paper, the authors' earlier engine gained 1.27× on the TPC-H average from the compressed format, and up to 6.7× on one query. Umbra is 6× faster on its own format than on Parquet, where it only equals DataFusion on Vortex. So Vortex is a good foundation, not proven to be the best possible. No fast engine has published results on Vortex, so whether it is the limit is unknown; X0 and X5 have to show it.

**Assembly:** no hand-written assembly for now. Order: AVX2 through Rust's `std::arch` with a plain version chosen at run time (X2, used by the X5 and X6 loops), then generated code per query (later part of X6). Hand-written assembly only where a measurement shows the compiler's output is worse. Every fast version is tested against the plain one, including NULLs and overflow.

## Removed from the plan

- **Reusing results across queries.** Suggested in review; it conflicts with rule 2. Materialized views that a user creates on purpose stay.

- **GPU path** (`src/gpu`, wgpu): off the roadmap. Proposed: take it out of the default build, keep the source for now.

## Test machines

Laptop only so far. Until a real old desktop is available, imitate small machines in Docker: 4 cores with 8 GB, and 2 cores with 4 GB. No experiment is accepted if it only wins on 14 threads.

## Results

| Experiment | Status | Result |
|---|---|---|
| X4 | Probe passed: 2.8–3.8× on GROUP BY URL. Not built yet | 25 December |
| X0 | Done | 25 December |
| X1–X3, X5–X9 | Not started | |

# SpeedyDB V2 sprint plan (revised 25 December 2026, after X0)

Built on measurements, not guesses. Rules and experiment details: [EXPERIMENTS.md](EXPERIMENTS.md). All work is on branch `v2` and is measured against V1.

## What X0 found (Core Ultra 7 255U, plugged in, 100M real rows)

`limit` is a hand-written loop over columns already in memory, best of 5; where two runs differed, both are shown. V1 and DuckDB read their own compressed files, already cached. All answers were equal. The limit for text excludes building the dictionary and turning the final codes back into text.

| Operation | Limit (ms) | V1 (ms) | DuckDB (ms) | V1 ÷ limit |
|---|---:|---:|---:|---:|
| Count distinct texts (6M) | 30 | 1,012 | 636 | **34×** |
| Group by text, 18M texts | 217–273 | 5,346 | 3,799 | **20–25×** |
| Group by number + text | 299–391 | 2,098 | 1,710 | **5–7×** |
| Sum a 2-byte column | 5.5 | 36 | 32 | **6.6×** |
| Count rows matching a number | 2.0 | 11 | 7.6 | 5.5× |
| Average of an 8-byte column | 20 | 96 | 68 | 4.8× |
| Group by text, 6M texts, filtered | 199–231 | 859 | 766 | 4× |
| Group by few numbers | 26 | 100 | 130 | 3.9× |
| Search long text | 98 | 375 | 942 | 3.8× |
| Search short text | 20 | 65 | 146 | 3.3× |
| Find one value | 8.5 | 25 | 10 | 2.9× |
| Group by many numbers | 279–306 | 363 | 668 | 1.2–1.3× (leave alone) |
| Ten smallest values | 20 | 16 | 4 | V1 already skips blocks; the loop did not |

**Where the time goes on simple scans** (Vortex files read with no query engine):

| | Limit | Vortex's own sum | Vortex decoded | V1 |
|---|---:|---:|---:|---:|
| Sum a 2-byte column | 5.5 | 15.8 | 20.0 | 36 |
| 8-byte column | 20 | (sum overflows) | 42.4 | 96 |

So about half of V1's time on simple scans is above the storage. **Replace the engine part first; our own format second.**

**What it says about the hardware**

- Memory is the wall: 12 GB/s on one thread, 37–39 GB/s from 8 threads on. More threads do not read faster.
- AVX2 doubles simple loops on one thread, but gives 0–15% with all threads, because they wait for memory. It matters more on machines with few cores. Hand-written assembly would not help here.
- Equal shares and a shared work queue were equal when the work was evenly spread. The queue helps only with uneven data.
- V1's hand-picked settings are right for this laptop: 16K local groups, 512 partitions.
- **They are not right everywhere.** Limited to 2 CPUs and 2 GB, the same chip prefers 64K local groups and about 128 partitions. That is the case for tuning at setup.

## Status (25 December 2026, evening)

| Sprint | State | Result |
|---|---|---|
| 1. Tune at setup, choose the path first | Built; two checks open | `speedydb tune` takes 34-43 s and kept the defaults here: nothing was 10% faster. First runs of all 43 queries: 378 -> 362 ms geomean, repeats unchanged. First run against repeat: Q35 1.09, Q19 1.01; **Q13, Q15 and Q34 still 1.2 (goal 1.1)**. **Not run: the two small machines.** |
| 2. Store text as numbers | Done for imported tables | One dictionary per table. Import 1.49x V1's time (goal 1.5). **Files 1.36x (goal 1.3): missed.** **Live tables do not have codes yet.** |
| 3. Use the codes | Done, some goals missed | Below |
| 4. Own loops for totals | **Stopped, removed** | At most 1.2x, also when reading the Vortex files directly (stop line 1.5x) |
| 5. Stop early, two passes | Not started | |
| 6. Own number blocks | Not started | Sprint 4's result meets its start condition |
| 7. Finer tuning for hardware | Not started | |
| 8. Machine code per query | Not started | Not needed: the time is in reading, not in the loops |
| 9. Release check | Partly | All suites pass; current ClickHouse, several users and small machines are open |
| Home PC ClickBench (26 Dec) | **Miss against DuckDB** | Two runs: V2 147/171 ms, DuckDB 104/110 ms, V2 faster on 13/12 of 43. V2 1.4x V1. DuckDB 2-5x ahead on short number scans (Q2-Q4, Q8, Q20, Q30, Q39, Q41-Q43), 4-5x on top-10 by time (Q24, Q25, Q27) and Q28 (URL length). Tuning kept the defaults. `bench_results/v2/desktop-5700x/run1`, `run2` |
| Phase 2, S1 (26 Dec, home PC) | **Passed in round 2** | Own blocks against Vortex on 10 number columns: files 0.98x, repeats 12-16x faster, first runs 1.2-2.4x (busy disk). Round 1, whole bytes only, missed: files 2.1x. See `docs/PLAN_PHASE2_STORAGE.md` |

**Sprint 3, ms, best of the repeats of one trial run per query, V1 -> V2, same answers:**

| | V1 | V2 | Goal | |
|---|---:|---:|---:|---|
| Count distinct texts (Q6) | 862 | 75 | 150 | met |
| Group by 6M texts, filtered (Q13) | 925 | 192 | - | |
| Group by 18M texts (Q34) | 6,723 | 1,133 | 800 | 5.9x, goal missed |
| Number + text (Q17) | 2,438 | 1,196 | 1,000 | 2.0x, goal missed |
| Search long text (Q21) | 404 | 404 | 200 | missed: searching the dictionary was 2-5x **slower** than Vortex's search in the compressed column, so `LIKE` does not use it |
| Regular expression, 6-20M texts | 649-2,098 | 383-1,237 | - | 1.2-1.8x |

The LIKE limit of X0 (98 ms) was measured on texts already unpacked in memory. Unpacking them costs more than the search saves.

**ClickBench, 100M rows, two passes, best per query and engine, no wrong answers.** Geometric mean of the 43 queries, ms:

| | SpeedyDB | DuckDB | SpeedyDB / DuckDB | SpeedyDB faster on |
|---|---:|---:|---:|---:|
| V1 (its own clean run) | 221 | 169 | 1.31 | 8 of 43 |
| V2 | 199 | 214 | 0.93 | 22 of 43 |

The passes: SpeedyDB [209.9, 211.6], DuckDB [240.8, 218.4]. The laptop's speed changes between runs, so compare the engines within a row, not V1's times with V2's.

**Limits of the design**

- Dictionaries are written while importing; memory holds 27 bytes per different text. Past 40% of memory the largest is given up and that column stays text.
- While importing, a text is recognised by 96 bits of a keyed hash, not by comparing it. Two of 100 million different texts would share a code with a chance of about 1 in 10^13.
- If a table's files change after the import, its codes are ignored and it is read as text.
- GROUP BY on a text without LIMIT uses codes only when the dictionary is small (64 MB of text).

## Sprints

Each sprint ends with: all tests, random queries against DuckDB, the full ClickBench against V1 (first and repeated runs), and a check with 4 cores / 8 GB and 2 cores / 4 GB. A step that does not reach its "stop" line is removed, not kept. Targets are goals, not promises.

### Sprint 1. Tune at setup, and choose the path before starting
- `speedydb tune`: the X0 hardware test as a command, and an offer at first start. Took 6–27 s in tests. Saves a small settings file: threads for scans, piece size, local groups, partitions, AVX2 or plain, memory limits.
- Safe by design: settings change speed, never answers. Safe defaults without the file. A measured value replaces a default only if it wins by more than 10% in repeated runs. The maintainer can override each one. Suggest a new run when the CPU, cores or memory change. Warn on battery or when the machine is busy.
- Add what X0 does not measure yet: disk speed.
- Fix V1's abandoned fast path: decide from statistics (rows, distinct values, text length, filter) before starting, and correct the memory estimate under filters.
- **Done when:** first runs are within 10% of repeats on the five affected queries; tuned settings are never more than 5% slower than defaults on this laptop and on both small machines.

### Sprint 2. Store text as numbers
- Dictionary and codes written at import and during live ingest. Compare one per table, one per part and one per block, on query speed, import time, disk size and ingest speed; keep one.
- Refuse columns where nearly every value is unique.
- Existing tables keep working without codes.
- **Done when:** import is at most 1.5× slower and files at most 1.3× larger than V1; crash and restart tests pass.
- **Stop:** no design meets both.

### Sprint 3. Use the codes in queries
- GROUP BY, COUNT(DISTINCT), equality and IN, number + text keys, joins on text. Text is read only for the final rows.
- `LIKE`: search each distinct text once, mark matching codes in a bitmap, then test rows. X0 shows 98 ms against 375. The earlier slow result came from doing it with a SQL join. For short texts, compare with searching the rows.
- **Target:** group by 18M texts under 0.8 s (V1 5.3 s); count distinct under 0.15 s (1.0 s); number + text under 1.0 s (2.1 s); long-text search under 0.2 s (0.37 s).
- **Stop:** less than 2× on group by 18M texts.

### Sprint 4. Our own loops for simple scans, on Vortex files
- Sum, count, average, min, max, filters and small GROUP BYs run as one loop per piece of data, without DataFusion's operators. DataFusion still parses, plans and runs everything else.
- Built from combinable parts for any table and type.
- **Target:** sum under 20 ms (V1 36); 8-byte average under 50 ms (96); few-group GROUP BY under 50 ms (100).
- **Stop:** less than 1.5× on these.

### Sprint 5. Do less work: stop early, two passes
- ORDER BY and GROUP BY with LIMIT read blocks in min/max order and stop when the answer is certain. "Top groups by count" first finds candidates, then counts only those exactly.
- Always exact. Used only when the estimate says it is cheaper.
- **Target:** number + text top 10 at least 20% faster after Sprint 3.
- **27 December (Phase 3, round 2):** "top groups by count" built as two passes (count alone, keep the top k, then the full query over those groups): Q33 5.9 to 1.4 s, Q32 418 to 300 ms. Full run after round 2: SPB 68.3 ms, DuckDB 120.2, Vortex 112.8; details in `docs/PLAN_PHASE3_FASTEST.md`.

### Sprint 6. Our own number blocks (only if needed)
- Extend the `.dash` block format to all number columns, following the published Umbra design.
- **Start only if** Sprint 4 leaves simple scans more than 2× above the limit.
- **Stop:** less than 1.5× over Sprint 4, or more than 1.3× the disk space.

### Sprint 7. Finer tuning for hardware
- AVX2 and plain versions of the hot loops, chosen at start; profile-guided build; shared work queue for uneven data.
- **Stop:** each is dropped below 5% on this laptop and on the small machines.

### Sprint 8. Machine code per query (only if needed)
- **Start only if** Sprint 4's loops are more than 1.5× slower than the hand-written ones.

### Sprint 9. Release check for V2
- Full ClickBench and random queries against V1, current DuckDB and current ClickHouse on this laptop. Memory use, several users at once, live ingest during queries, crash tests, small machines, a PC without AVX2.
- Losses are reported next to wins.

Later, reported separately: stored totals per block (X7), quick estimates first (X8).

### Results, 28 December 2026 (home PC, Phase 2 and 3)

SPB, our own format, against V2 on Vortex, ClickBench, no wrong answers. Warm repeats: SPB 53-56 ms, Vortex 110-115, DuckDB 109 (SPB faster than DuckDB on 35 of 43). Cold, ClickBench's rule: SPB 2,935 ms, Vortex 3,863 (1.32x), faster on 38, slower on 5 by 1.5-7% (the bar allows 3). Files 1.004x. Live tables can write SPB parts; suites and kill tests pass, the 1,000-kill run is to be repeated. ALP kept; zstd on whole blocks rejected (cold 15% slower, warm Q21 2.3x slower). Misses: warm Q8, Q38, Q42 against DuckDB; cold Q13-Q15, Q31, Q33 against Vortex. Laptop not run. Details: `ARCHITECTURE.md` §0 and §9.0, `PLAN_PHASE3_FASTEST.md`.

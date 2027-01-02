# SpeedyDB

An open-source analytics database written in Rust. The aim: DuckDB's query speed and ClickHouse's
ingest, with ACID guarantees, on ordinary CPUs (small laptops, old desktops, servers). No GPU.

Website: <https://pravikanth88-maker.github.io/speedydb/>

> **Status: early version.** Analytical tables are usable for evaluation; keep your source data
> because the file format and settings may still change. Application (row-store) tables are **in
> development**. There is no installer yet. Design and every benchmark:
> [`docs/ARCHITECTURE.md`](docs/ARCHITECTURE.md) (§0 and §9.0).

## What it can do

- **Fast columnar storage (`SPB`, `src/spb/`):** immutable part files of 65,536-row blocks.
  Integers in `CONST`, `FOR`, `RLE`, or `DICT` blocks; text in `OnPair` (directly searchable without
  decoding) or selective `ZSTD` (only when at least 2× smaller than `min(OnPair, raw)`); floats in
  lossless `ALP` (`Float64` / `Float32`) or byte-plane shuffle + XOR-delta `ZSTD`. A compact
  min/max block index skips irrelevant blocks before reading them. Legacy Vortex files still open.
- **Text stored as integer codes (`src/sql/codes.rs`):** repeating low-cardinality text columns
  can store integer codes alongside a zstd-trained dictionary, letting `GROUP BY`, `COUNT(DISTINCT)`,
  sorts, and filters run on integers and decode text only for the final rows.
- **Live durable ingest (`src/gtable/`):** ingest over HTTP, InfluxDB line protocol, or Arrow.
  Every batch hits a write-ahead log (`fsync` group commit), becomes immediately queryable in
  memory, and folds/merges into immutable parts in the background. Checked with random kill tests
  (1,000+ kills, zero lost acknowledged rows) and fault injection (`19/19`).
- **Full SQL + protocol compatibility (`src/sql/`, `src/pgwire.rs`, `src/ch_http.rs`):**
  - Powered by Apache DataFusion 56 with SpeedyDB's own fast scan, aggregate, integer `GROUP BY`,
    exact `COUNT(DISTINCT)`, join-filter transfer, and two-phase top-k operators.
  - Built-in time-series operators: `ASOF JOIN`, `OHLC`, `LATEST BY`, `window_join`.
  - **PostgreSQL wire protocol:** `psql`, `psycopg`, SQLAlchemy, Django, Hibernate/JDBC, and
    Npgsql/EF Core; `COPY FROM STDIN` / `TO STDOUT`, prepared statements, SCRAM-SHA-256 auth,
    per-session `statement_timeout` & `lock_timeout`.
  - **ClickHouse HTTP protocol:** `/ping`, `X-ClickHouse-Key` / Basic auth, `TabSeparated`, `CSV`,
    `JSON`, `JSONEachRow`, `RowBinary`, binary `Native` output & LZ4-framed `INSERT`, `DESCRIBE TABLE`,
    common ClickHouse functions (`argMax`/`argMin`, `sumIf`/`countIf`, `quantile`, `uniqExact`,
    `toStartOfMonth`, `multiIf`, `arrayMap`/`arrayFilter`/`arrayExists`, `LIMIT n BY`, `WITH FILL`),
    and `ReplacingMergeTree` / `FINAL` compaction on replacing tables.
- **Built-in database migration (`speedydb migrate`, `src/migrate.rs`):** read-only, resumable
  one-shot copier from **ClickHouse**, **PostgreSQL**, or **MySQL** straight into SPB parts
  (passwords from env var or prompt only; never logged or saved).
- **Hardware-aware runtime dispatch (`src/hw.rs`, `src/tune.rs`, `src/spb/simd.rs`):** one
  portable binary detects CPU SIMD (`SSE4.2`, `AVX2`, `AVX-512`, `NEON`, `SVE`), real L1d/L2/L3
  cache sizes, physical/logical cores, hybrid P/E cores, NUMA nodes, RAM, huge/large pages, and
  storage class (`nvme`/`ssd`/`hdd`) on **both Windows and Linux**. `speedydb tune` benchmarks
  candidate settings on your own machine and keeps only clear wins.
- **Durable SQL views & read-only MCP:** `CREATE [OR REPLACE] VIEW` / `DROP VIEW` persisted to
  `<data-dir>/views.json` across restarts. AI assistants can query tables read-only over the
  [Model Context Protocol](https://modelcontextprotocol.io) (`speedydb mcp`).
- **Application tables *(in development)* (`src/rows/`, `src/sql/apptables.rs`):** transactional
  row store with primary/unique/foreign keys, `CHECK` constraints, `SELECT ... FOR UPDATE` /
  `SKIP LOCKED` / `NOWAIT`, deadlock detection, savepoints, `SERIALIZABLE` / `REPEATABLE READ`,
  and triggers. Works for functional workloads; small single-row joins and writes are still slower
  than PostgreSQL 16 (see [`docs/PLAN_APPLICATION_DB.md`](docs/PLAN_APPLICATION_DB.md)).
- **Security & replication:** loopback-only by default; `--allow-remote` requires TLS and bearer
  tokens (admin/writer/reader roles). Primary-to-standby replication with promotion and backup/restore.

## Quick start

Linux needs Rust, `clang`, and `libclang` (`apt install clang libclang-dev`). Windows needs Rust
and Microsoft's C++ build tools.

```bash
cargo build --release
alias speedydb=$PWD/target/release/speedydb

# Import CSV or Parquet into SPB parts and query
speedydb import sales.csv sales/
echo "SELECT city, SUM(sales) AS total FROM sales GROUP BY city" > queries.sql
speedydb sql-batch - --table sales=sales/ < queries.sql

# Start a server with durable tables (loopback only by default)
speedydb serve --data-dir data --table sales=sales/ --http 127.0.0.1:8080 --pg-port 5432 &
TOKEN=$(awk '$1 == "admin" { print $2 }' data/speedydb.tokens)
sql() { curl -s -H "Authorization: Bearer $TOKEN" http://127.0.0.1:8080/sql -d "$1"; echo; }
sql "CREATE TABLE readings (time TIMESTAMP NOT NULL, sensor TEXT, value DOUBLE) WITH (time = 'time')"
sql "INSERT INTO readings VALUES ('2026-01-01 10:00:00', 'a', 21.5), ('2026-01-01 10:01:00', 'b', 19.0)"
sql "SELECT sensor, AVG(value) FROM readings GROUP BY sensor"

# Inspect detected hardware and storage
speedydb hw data --bench

# Migrate a table read-only from ClickHouse, PostgreSQL, or MySQL
speedydb migrate --source postgres --host 127.0.0.1 --user reader --prompt-password --database mydb --table events --out events_spb/
```

For remote access, pass `--allow-remote`: encryption (TLS) turns on automatically, and every client
needs a role token from `data/speedydb.tokens`. Use `--tls-name db.example.org` or `--tls-cert` /
`--tls-key` for your own certificate.

### AI assistants (MCP)

```bash
claude mcp add speedydb -- speedydb mcp --table sales=/path/to/sales
claude mcp add speedydb -- speedydb mcp --url http://127.0.0.1:8080 --token-file /path/to/data/speedydb.tokens
```

The MCP endpoint is read-only. Give an assistant only tables that may leave your computer.

## Layout

| Path | What |
| :--- | :--- |
| `src/spb/` | SPB columnar format, integer/text/float codecs (`OnPair`, `ALP`, `ZSTD`), runtime SIMD, `aio` (`IoRing` / `read_at`), `large_alloc` |
| `src/sql/` | DataFusion SQL engine, text codes, integer `GROUP BY`, `COUNT(DISTINCT)`, join filters, late materialization, ClickHouse functions, trading operators, application tables |
| `src/gtable/` | Live durable column tables: WAL, folds, merges, dashboard index, HTTP and line-protocol ingest |
| `src/rows/` | Transactional application table row store (in development): locks, lock timeouts, indexes, sequences |
| `src/server.rs`, `src/pgwire.rs`, `src/ch_http.rs` | HTTP (incl. chunked transfers), PostgreSQL wire, and ClickHouse HTTP protocols |
| `src/migrate.rs` | Native read-only migration bridge for ClickHouse, PostgreSQL, and MySQL |
| `src/hw.rs`, `src/tune.rs` | Cross-platform hardware probe and self-tuning |
| `tests/`, `scripts/v2/`, `scripts/apptables/` | Correctness, crash, fault, and benchmark suites |
| `bench_results/` | Raw benchmark outputs |
| `docs/` | Architecture, hardware notes, and experiments |

## Not there yet

- Installers and package releases.
- `LATEST ON` over an entire table reads too much (~50× slower than QuestDB).
- TPC-H Q18 (large `GROUP BY` with joins) is still ~5× slower than DuckDB.
- Application tables (`src/rows/`): single-row key joins and unkeyed inserts still trail PostgreSQL 16; see [`docs/PLAN_APPLICATION_DB.md`](docs/PLAN_APPLICATION_DB.md).
- Automatic continuous log-following CDC replication (`speedydb migrate` is resumable batch copy).
- Persistent `io_uring` / Windows `IoRing` ring handle with unbuffered NVMe reads and huge-page hash-table wiring (pending cold NVMe / hugepage hardware measurements).
- Full DBeaver browsing/editing verification.

## Benchmarks & honest misses

Every answer is checked against DuckDB (or ClickHouse / PostgreSQL for compatibility suites). No
query-specific code, no cached results between runs; first runs and misses are listed beside wins.
Raw files: `bench_results/`.

### ClickBench (100M rows, 43 queries, geometric mean)

**Desktop** (Ryzen 7 5700X, 16 threads, Docker 15.6 GB, 5,400 rpm SMR HDD, 30 December 2026):

| | SpeedyDB (SPB) | ClickHouse 25.8 | DuckDB 2.0.1 | V2 on Vortex |
| :--- | ---: | ---: | ---: | ---: |
| Warm repeats | **53.1 ms** | 237 ms | 114.6 ms | 113.3 ms |
| Cold first runs | **3,630 ms** | 4,573 ms | 9,365 ms | — |
| Fastest cold on (of 43) | **31** | 10 | 2 | — |
| Wrong answers | 0 | 1 (Q4) | reference | 0 |
| Table on disk | 16.1 GB | 14.5 GB | 17.3 GB | 16.0 GB |

- ClickHouse's 14.5 GB table did not stay in page cache on this 15.6 GB container, so its big `GROUP BY`s (Q19, Q33–Q35) partly read from disk even on repeats.
- Cold: ClickHouse won Q1, Q2, Q8, Q38, Q41, and Q29 (regex); SpeedyDB won Q24, Q34, Q35 by 7–8×.
- On the same desktop on 2 January 2027 (native Windows solo run, median of 5): **43/43 OK, `47.69 ms`**.

**Laptop** (Core Ultra 7 255U, NVMe SSD, 30–31 December 2026, geometric mean of repeats):

| Test | Linux Docker: SpeedyDB / DuckDB 2.0.1 | Native Windows: SpeedyDB / DuckDB 2.0.1 |
| :--- | ---: | ---: |
| ClickBench (43 queries, 100M rows) | **65.8–67.2 ms** / 166–169 ms | **52 ms** / 207 ms (new proc) |
| Join Order Benchmark (113 queries) | 95.3 ms / 94.9 ms | **70 ms** / 109 ms |
| TPC-H queries, 10 GB (22 queries, *not official TPC*) | 289.8 ms / **206.4 ms** | **197 ms** (sum 8.2 s) / 233 ms (sum **6.8 s**) |

DuckDB performs noticeably worse on Windows here than on Linux on the same laptop, so the Windows
column is not its general speed.

### Time-series ingest vs QuestDB 10.4.0

Native Windows, Core Ultra 7 255U, 20M random trades (8 clients, batches of 10,000, two runs in opposite order, equal answers; `scripts/v2/questdb_compare.py`):

| | SpeedyDB | QuestDB (fsync) | QuestDB (default) |
| :--- | ---: | ---: | ---: |
| Rows/s ingested | **3.8M and 3.2M** | 2.3M and 2.3M | 2.5M and 2.5M |
| Disk used | **587 and 516 MB** | 1,437 and 1,457 MB | 1,414 and 1,323 MB |
| 10 queries (geom. mean) | 17.6 and 16.7 ms | **12.3 and 11.0 ms** | 12.7 and 13.1 ms |

SpeedyDB led totals by symbol (4 ms vs 76–81 ms). QuestDB led latest-row-per-symbol (5 ms vs 271–291 ms),
last-20-matching (3 vs 17–27 ms), hourly totals (7–9 vs 20–36 ms), and two-key totals (86–100 vs 173–210 ms).

### Runtime SIMD microbenchmark (`desktop-5700x`, Zen 3 `AVX2`, 2 January 2027)

65,536-row block, 2,000 iterations (`speedydb hw --bench`, Windows): `filter_gt_i64` **7.81×** (`44.54 → 5.71 µs`),
`minmax_f64` **4.59×** (`37.58 → 8.19 µs`), `minmax_i64` **2.49×** (`20.02 → 8.03 µs`), `sum_i64` **1.75×** (`7.44 → 4.24 µs`).
`for_add_i64` AVX2 was **dropped** (`0.78×` on Zen 3 — LLVM auto-vectorized scalar beats it).

## Rules the project keeps

- No benchmark tricks, no query-specific shortcuts, no hidden caches.
- Misses are reported beside wins; failed experiments are removed ([`docs/EXPERIMENTS.md`](docs/EXPERIMENTS.md)).

## License

Dual-licensed under [Apache License, Version 2.0](LICENSE-APACHE) or [MIT license](LICENSE-MIT), at your option.

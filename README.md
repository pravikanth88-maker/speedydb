# SpeedyDB

An open-source analytics database written in Rust. The aim: DuckDB's query speed and ClickHouse's
ingest, with ACID guarantees, on ordinary CPUs (small laptops, old desktops, servers). No GPU.

Website: <https://pravikanth88-maker.github.io/speedydb/>

> **Status: early version.** The file format and settings may still change, so keep your source
> data. There is no installer yet. Design and every benchmark:
> [`docs/ARCHITECTURE.md`](docs/ARCHITECTURE.md) (§0 and §9.0).

## Quick start

Linux, with Rust, clang and libclang (`apt install clang libclang-dev`). The build takes about 10 minutes.
On Windows, the same command works with Rust and Microsoft's C++ build tools.

```bash
cargo build --release
alias speedydb=$PWD/target/release/speedydb

# a CSV or Parquet file as a table, and a question
speedydb import sales.csv sales/
echo "SELECT city, SUM(sales) AS total FROM sales GROUP BY city" > queries.sql
speedydb sql-batch - --table sales=sales/ < queries.sql

# as a server, with tables that take in rows
speedydb serve --data-dir data --table sales=sales/ --http 127.0.0.1:8080 &
TOKEN=$(awk '$1 == "admin" { print $2 }' data/speedydb.tokens)
sql() { curl -s -H "Authorization: Bearer $TOKEN" http://127.0.0.1:8080/sql -d "$1"; echo; }
sql "CREATE TABLE readings (time TIMESTAMP NOT NULL, sensor TEXT, value DOUBLE) WITH (time = 'time')"
sql "INSERT INTO readings VALUES ('2026-01-01 10:00:00', 'a', 21.5), ('2026-01-01 10:01:00', 'b', 19.0)"
sql "SELECT sensor, AVG(value) FROM readings GROUP BY sensor"
```

The server listens on your own computer only, until you tell it otherwise:

```bash
speedydb serve --data-dir data --http 0.0.0.0:8080 --pg-port 5432 --allow-remote
```

Other computers must then use encryption (`https://`, `sslmode=require`); unencrypted connections
from them are refused. The server makes its own certificate, `data/speedydb-cert.pem`: copy it to the
other computers, so that they can check who they are talking to (`curl --cacert`,
`sslmode=verify-full sslrootcert=...`). `--tls-name db.example.org` adds a name to it, `--tls-cert` and
`--tls-key` use yours instead. Everyone needs a token from `data/speedydb.tokens`.

### AI assistants (MCP)

An assistant that speaks the [Model Context Protocol](https://modelcontextprotocol.io) can list the
tables, look at their columns and run queries. It can only read. For Claude Code:

```bash
claude mcp add speedydb -- speedydb mcp --table sales=/path/to/sales       # table files
claude mcp add speedydb -- speedydb mcp --url http://127.0.0.1:8080 --token-file /path/to/data/speedydb.tokens   # a running server
```

Other programs take the same command, or `https://<server>:8080/mcp` with a token as bearer token.
What the assistant reads goes to whoever runs it: give it only tables that may leave your computer.

## What it is

- **General tables:** any schema, full SQL. Apache DataFusion 56 parses and plans; the operators
  that decide speed are SpeedyDB's own.
- **Own storage format, SPB** (`src/spb/`): immutable part files of 65,536-row blocks. Integers in
  CONST, FOR, RLE or DICT blocks; text as plain or dictionary blocks compressed with OnPair (each
  value readable on its own, searchable without decoding); doubles with ALP (lossless). A small
  index of every block's min and max lets queries skip blocks before reading them. Vortex files,
  V2's first format, can still be read.
- **Text stored as numbers** (`src/sql/codes.rs`): at import, every repeating text column gets a
  hidden column of codes and a dictionary file. GROUP BY, COUNT(DISTINCT), sorts and many
  filters run on the codes; texts are looked up only for the final rows. Dictionaries are
  stored in blocks of 256 texts compressed with a zstd dictionary trained on the column, so one
  lookup takes 20-45 microseconds.
- **Live tables** (`src/gtable/`): durable ingest over HTTP, InfluxDB line protocol and Arrow.
  A write-ahead log with group commit, rows in memory, then folds to part files and background
  merges. Queries see new rows at once. Checked by kill tests: 1,000 random kills, every
  acknowledged row present.
- **Query paths of its own:** a scan with filters and top-k cut-offs inside it, totals straight
  from encoded blocks, GROUP BY on integer keys in partitioned maps, COUNT(DISTINCT) in
  partitioned sets, late materialization for top-k queries, and trading operators (ASOF JOIN,
  OHLC, LATEST BY).
- **Serving:** HTTP and the Postgres wire protocol, tokens per role (admin, writer, reader),
  loopback only unless told otherwise.
- **Tunes itself to the machine** (`speedydb tune`): times test queries on generated data with
  different settings and keeps a setting only if it is clearly faster here. Settings change speed,
  never answers.

## Results so far

All numbers: ClickBench, 43 queries, 100M rows, geometric mean. Every answer is checked against
DuckDB; SpeedyDB gave no wrong answers in any run. Within one run the engines take turns, on
the same machine.

**Desktop** (Ryzen 7 5700X, 16 threads, Docker with 15.6 GB, data on a 5,400 rpm SMR hard disk),
28-29 December 2026:

| | SPB (own format) | V2 on Vortex | DuckDB |
| :--- | ---: | ---: | ---: |
| Warm repeats | **53-56 ms** | 110-115 ms | 109 ms |
| Cold first runs (fresh process, cache dropped) | **2,935-3,143 ms** | 3,824-3,863 ms | |
| Table on disk | 16.1 GB | 16.0 GB | |
| Full import of the table | 412 s | 414 s | |

SPB is faster than DuckDB warm on 35 of 43 queries. The last round (29 December evening) cut
the warm geometric mean from 48.3 to 46.3 ms in a run of its own: a top-k cut inside the scan
(Q25 1.37x) and smaller text-dictionary blocks (Q39 1.41x), at the price of dictionaries 5.6%
bigger and import 2-5% slower. Still slightly behind DuckDB: a few short queries of 5-7 ms (Q8,
Q38, Q41-Q43), where planning costs as much as the work.

**Against ClickHouse and DuckDB** (the same desktop, 30 December 2026, SPB build of 29 December):

| | SpeedyDB (SPB) | ClickHouse 25.8 | DuckDB 2.0.1 | V2 on Vortex |
| :--- | ---: | ---: | ---: | ---: |
| Warm repeats | **53.1 ms** | 237 ms | 114.6 ms | 113.3 ms |
| Cold first runs | **3,630 ms** | 4,573 ms | 9,365 ms | |
| Fastest cold on (of 43) | **31** | 10 | 2 | |
| Wrong answers | 0 | 1 (Q4) | reference | 0 |
| Table on disk | 16.1 GB | 14.5 GB | 17.3 GB | 16.0 GB |

- Warm: best repeat per query. SpeedyDB, Vortex and DuckDB took turns in one run; ClickHouse ran
  on its own (two fresh passes, best of both), with its query-condition cache off as ours is.
  ClickHouse's 14.5 GB table does not stay in this machine's page cache, so its big GROUP BYs
  (Q19, Q33-Q35) read from the disk even on repeats.
- Cold: each query in a fresh process (ClickHouse: running server with its caches dropped), OS
  cache dropped, the three engines taking turns, twice each, best kept.
- ClickHouse wins cold where its primary-key index or stored counts answer at once (Q1, Q2, Q8,
  Q38, Q41) and on the regex query Q29. SpeedyDB wins most where text codes and top-k cuts
  apply: Q24, Q34 and Q35 are 7-8x faster than ClickHouse cold.
- ClickHouse's Q4 (`AVG(UserID)`) returns -5.6e10; DuckDB and SpeedyDB return 2.53e18 (its sum
  of 64-bit integers seems to overflow).
- No engine was tuned; ClickHouse used ClickBench's own table definition, without OPTIMIZE.
  Its load time is left out: it ran while this disk was stalled.

Results: `bench_results/v2/desktop-5700x/round6/` (`fair_spb/`, `clickhouse/`, `cold_three.*`).

**Laptop** (Core Ultra 7 255U, NVMe SSD, Docker with 15.4 GB), 30 December 2026, same SPB build,
two full runs, no wrong answers:

| | SPB (own format) | V2 on Vortex | DuckDB |
| :--- | ---: | ---: | ---: |
| Warm repeats | **65.8-67.2 ms** | 111.8-115.8 ms | 166-169 ms |
| Cold first runs | **268-274 ms** | 366-381 ms | |
| Table on disk | 0.99x Vortex | | |
| Full import, taking turns | 217-223 s | 214-217 s | |

SPB is 1.66-1.76x Vortex in repeats, 1.37-1.39x cold and about 2.4x DuckDB in repeats. Still
slower than DuckDB on Q8 and Q42 there.

**Ingest against QuestDB** (27 December, same disk, same rows): QuestDB acknowledged 6.8M rows/s
but without fsync, and its rows became queryable 108 s after the last acknowledgement (about 350K
rows/s end to end). With fsync on (`cairo.commit.mode=sync`) it managed about 15K rows/s.
SpeedyDB acknowledged 132K-837K rows/s, each batch on disk (fsync) before the acknowledgement and
queryable at once; this disk's state decides most of that spread. Only ingest was compared with
QuestDB, no queries.

Earlier V1 comparisons against ClickHouse and DuckDB (dashboard queries, ClickBench on the laptop):
[`docs/ARCHITECTURE.md`](docs/ARCHITECTURE.md) §9.1-9.15.

**Joins** (laptop, 31 December 2026, repeats, geometric mean; every answer the same as DuckDB's).
Level with DuckDB on the Join Order Benchmark (each is faster on about half of the queries), slower on TPC-H:

| | SpeedyDB | the build of that morning | DuckDB 2.0.1 |
| :--- | ---: | ---: | ---: |
| Join Order Benchmark, 113 queries | 95.3 ms | 159.3 ms | 94.9 ms |
| the same, first runs in an open program | 103.7 ms | 169.2 ms | 101.7 ms |
| Queries of TPC-H, 10 GB, 22 queries | 289.8 ms | 365.3 ms | **206.4 ms** |
| the same, first runs in an open program | **326.0 ms** | 417.7 ms | 337.3 ms |

## Vortex is retired

Since 30 December 2026 new tables use SPB, SpeedyDB's own format, by the maintainer's decision. The bar set
for this was met except for one line on each machine. On the laptop's last two runs SPB was 1.72-1.85x
faster than Vortex in repeats and 1.41-1.42x in cold first runs, with no query over 20% slower and no
wrong answers, but 6 and 7 queries were 1-15% slower in repeats where the bar allowed 3; imports took
2% longer. On the desktop 5 queries were 1.5-7% slower cold.

Old Vortex tables still open. SPB now stores decimals, lists, structs, maps and UUIDs too, so new tables do not need Vortex; it stays in the program for old tables and comparisons.

**Totals over decimals** (laptop, 31 December 2026, repeats): TPC-H query 1 went from 2,011 to 426 ms (DuckDB 374 ms),
few-group totals on made-up payments from 137 to 58 ms (DuckDB 77 ms).

**Native Windows, without Docker** (laptop, 31 December 2026, repeats, geometric mean, every compared answer equal):

| | SpeedyDB | DuckDB 2.0.1 |
|---|---|---|
| ClickBench, 43 queries, 100M rows | **52 ms** | 207 ms with a new process per query, 388 ms in one long process |
| TPC-H at 10 GB, 22 queries | **197 ms** (all added up: 8.2 s) | 233 ms (added up: **6.8 s**) |
| Join Order Benchmark, 113 queries | **70 ms** | 109 ms |

DuckDB does clearly worse on Windows here than on Linux on the same laptop, so this is not its general speed.

**Against QuestDB 10.4.0** (native Windows, same laptop, 20 million random trades sent by 8 clients in
batches of 10,000, two runs in opposite order, all answers equal; `scripts/v2/questdb_compare.py`):

| | SpeedyDB | QuestDB, on disk before it confirms | QuestDB's default |
|---|---|---|---|
| Rows taken in per second | **3.8M and 3.2M** | 2.3M and 2.3M | 2.5M and 2.5M |
| On disk afterwards | **587 and 516 MB** | 1,437 and 1,457 MB | 1,414 and 1,323 MB |
| Ten queries, geometric mean of repeats | 17.6 and 16.7 ms | **12.3 and 11.0 ms** | 12.7 and 13.1 ms |

SpeedyDB is far faster on totals by symbol (4 ms against 76-81). QuestDB is far faster on the latest row per
symbol (5 ms against 271-291), and faster on the last 20 rows matching a filter (3 against 17-27), totals
per hour (7-9 against 20-36) and totals by two keys (86-100 against 173-210).

## Not there yet

- Installers.
- `LATEST ON` over a whole table reads far too much: about 50x slower than QuestDB.
- Primary keys, unique and foreign keys, row locks and updates inside a transaction: refused with a clear error for now ([plan](docs/PLAN_APPLICATION_DB.md)).
- DBeaver connects through its PostgreSQL driver, but browsing and editing in it are not fully tested yet.
- Copying whole databases from PostgreSQL and ClickHouse.
- TPC-H query 18 (a large GROUP BY with joins) is about 5x slower than in DuckDB.

## Rules the project keeps

- No benchmark tricks: no code for a particular query, no results kept between runs, no
  unsupported queries. First runs are reported next to repeats, misses next to wins.
- Every experiment has a stop line set before it is measured; below it the code comes out
  ([`docs/EXPERIMENTS.md`](docs/EXPERIMENTS.md)). Tried and removed so far include our own loops
  for totals, machine code for totals, zstd on whole blocks, sparse integer blocks and pre-written WAL segments.

## Building and testing

The scripts run everything in Docker (Linux), so Windows and Linux machines behave the same.

```bash
bash scripts/v2/home_setup.sh              # build the images and SpeedyDB, download (14 GB) and import ClickBench's table, run all tests
bash scripts/v2/test_and_measure.sh tests  # all test suites, side by side
```

Results go to `bench_results/v2/<computer name>/`.

## Using it

```bash
speedydb import hits.parquet hits/ --format spb        # Parquet, CSV or a table directory
speedydb sql-batch - --table hits=hits/ < queries.sql   # one statement per line, JSON lines out
speedydb serve --table hits=hits/ --http 127.0.0.1:8080 --pg-port 5432
speedydb text-dicts hits/                              # rewrite a table's text dictionaries in the current layout
speedydb tune --dry-run                                # what settings this machine would get
```

`serve` creates a tokens file with one random token per role on first start; keep it private.
HTTP clients send `Authorization: Bearer <token>`; for `psql` the password is a token.

## Layout

| Path | What |
| :--- | :--- |
| `src/spb/` | SPB format: file, blocks, integer, text and double encodings, scan, totals |
| `src/sql/` | SQL engine on DataFusion and its rewrites: text codes, integer GROUP BY, DISTINCT, late materialization, trading |
| `src/gtable/` | Live tables: WAL, folds, merges, dashboard index, HTTP and line-protocol ingest |
| `src/server.rs`, `src/pgwire.rs` | HTTP and Postgres protocol |
| `src/tune.rs` | Hardware tuning |
| `tests/` | Python suites: random queries against DuckDB, kill tests, fault tests |
| `scripts/v2/` | Setup, test and benchmark scripts |
| `bench_results/` | Raw results of every run |
| `docs/` | Architecture, plans, experiments |

## Benchmarks used

The queries come from [ClickBench](https://github.com/ClickHouse/ClickBench), the
[Join Order Benchmark](https://github.com/gregrahn/join-order-benchmark) and TPC-H. The results on TPC-H's queries are
not official TPC results and cannot be compared with those: they are not audited and do not follow all of its rules.
All numbers were measured by the author on the machines named.

## License

Licensed under either of

- Apache License, Version 2.0 ([LICENSE-APACHE](LICENSE-APACHE))
- MIT license ([LICENSE-MIT](LICENSE-MIT))

at your option.

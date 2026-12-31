"""
Differential test: SpeedyDB vs DuckDB as the oracle, same SQL on awkward data (unsorted,
negative values, NaN, huge sums, tiny and odd-sized tables).

The `.spdb` file is served as general table `t` (imported on first use), so dashboard-shaped
queries are answered from its index and the rest by DataFusion; `--no-fast-path` runs every
query through DataFusion. Both must match DuckDB: counts exactly, sums to 1e-9 relative.

Needs the release binary (cargo build --release); set SPEEDYDB_BIN or it is found under target/.
"""

import duckdb
import numpy as np
import pyarrow as pa
import pytest

from spdb_testutil import find_binary, rows_match, speedydb_sql, write_spdb

BIN = find_binary()
pytestmark = pytest.mark.skipif(BIN is None, reason="speedydb binary not built (cargo build --release)")


def datasets():
    rng = np.random.default_rng(1234)

    n = 150_000
    i = np.arange(n, dtype=np.uint64)
    ts = (10_000 + i * 10_000 // n).astype(np.uint32)
    series = (i % 5_000).astype(np.uint32)
    region = series % 64
    val = (100 + region * 1.5 + rng.random(n) * 40 - 20).astype(np.float32)
    yield "sorted_bls", (ts, series, region, val)

    n = 120_001
    ts = rng.integers(0, 50_000, n).astype(np.uint32)
    series = rng.integers(0, 3_000, n).astype(np.uint32)
    region = series % 64
    val = (rng.random(n) * 2_000 - 1_000).astype(np.float32)
    val[rng.integers(0, n, 500)] = np.nan
    val[:8192] = np.nan  # a whole granule of NaN
    yield "unsorted_negative_nan", (ts, series, region, val)

    n = 70_000
    yield "huge_sums_one_region", (
        np.full(n, 20_000, np.uint32), np.zeros(n, np.uint32), np.full(n, 7, np.uint32),
        (1e6 + rng.random(n) * 1e5).astype(np.float32),
    )

    yield "single_row", (np.array([5], np.uint32), np.array([0], np.uint32),
                         np.array([63], np.uint32), np.array([-2.5], np.float32))

    n = 8_193  # one full granule + one row
    yield "granule_plus_one", (np.arange(n, dtype=np.uint32), np.arange(n, dtype=np.uint32) % 64,
                               np.arange(n, dtype=np.uint32) % 64, rng.normal(0, 1e3, n).astype(np.float32))


def filters(ts, val):
    lo, hi = int(ts.min()), int(ts.max())
    span = hi - lo
    finite = val[~np.isnan(val)]
    med = float(np.float32(np.median(finite))) if len(finite) else 0.0
    top = float(np.float32(finite.max())) + 1 if len(finite) else 0.0
    return [
        (0, 4_294_967_295, -3.0e38),
        (lo + span // 3, lo + span // 3 + span // 10, med),
        (lo, hi, top),            # matches nothing (but NaN, which sorts above every value)
        (hi + 1, hi + 100, -3.0e38),  # outside the data
        (lo, hi, med),
    ]


def queries(ts, val):
    """(SpeedyDB SQL, DuckDB SQL) pairs: integer division is `/` in DataFusion, `//` in DuckDB."""
    out = []
    lo = int(ts.min())
    w = max(1, (int(ts.max()) - lo) // 9)
    for a, b, v in filters(ts, val):
        where = f"ts >= {a} AND ts <= {b} AND val >= CAST({v!r} AS FLOAT)"
        for sel in [
            f"SELECT region_id, COUNT(*), SUM(CAST(val AS DOUBLE)) FROM t WHERE {where} GROUP BY region_id ORDER BY region_id",
            f"SELECT COUNT(*), SUM(CAST(val AS DOUBLE)), CAST(MIN(val) AS DOUBLE), CAST(MAX(val) AS DOUBLE) FROM t WHERE {where}",
            f"SELECT region_id >> 3 AS k, COUNT(*), SUM(CAST(val AS DOUBLE)) FROM t WHERE {where} GROUP BY k ORDER BY k",
            f"SELECT (CAST(ts AS BIGINT) - {lo}) DIV {w} AS b, COUNT(*), SUM(CAST(val AS DOUBLE)) FROM t WHERE {where} GROUP BY b ORDER BY b",
        ]:
            out.append((sel.replace(" DIV ", " / "), sel.replace(" DIV ", " // ")))
    return out


@pytest.mark.parametrize("name,data", list(datasets()), ids=[d[0] for d in datasets()])
def test_speedydb_matches_duckdb(tmp_path, name, data):
    ts, series, region, val = data
    path = tmp_path / f"{name}.spdb"
    write_spdb(path, ts, series, region, val)
    con = duckdb.connect()
    # through Arrow, so NaN stays NaN (a dict of numpy arrays would turn NaN into NULL)
    con.register("src", pa.table({"ts": ts, "series_id": series, "region_id": region, "val": val}))
    con.execute("CREATE TABLE t AS SELECT ts::UINTEGER ts, series_id::UINTEGER series_id, "
                "region_id::UINTEGER region_id, val::FLOAT val FROM src")
    qs = queries(ts, val)
    fast = speedydb_sql(BIN, path, [q for q, _ in qs])
    slow = speedydb_sql(BIN, path, [q for q, _ in qs], ["--no-fast-path"])
    failures, index_answers = [], 0
    for (q, dq), f, s in zip(qs, fast, slow):
        want = [list(r) for r in con.execute(dq).fetchall()]
        for label, got in (("index", f), ("datafusion", s)):
            if "error" in got:
                failures.append(f"{q}\n  {label} error: {got['error']}")
            elif not rows_match(got["rows"], want):
                failures.append(f"{q}\n  duckdb: {want[:4]}\n  {label}: {got['rows'][:4]}")
        index_answers += f.get("fast_path_aggregates", 0) > 0
    assert not failures, f"{len(failures)} mismatches; first:\n" + "\n".join(failures[:4])
    print(f"{name}: {len(qs)} queries agree with DuckDB; {index_answers} answered from the index")

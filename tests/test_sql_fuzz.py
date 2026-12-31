"""
SQL fuzzer: random queries through SpeedyDB's DataFusion layer vs DuckDB as the oracle.

Each generated query runs three ways and all must agree:
  * SpeedyDB with the index rewrite (dashboard aggregates answered from the general table's index;
    the .spdb file is served as general table `t`),
  * SpeedyDB with --no-fast-path (pure DataFusion),
  * DuckDB.
The generator mixes routable shapes (ts/val ranges + COUNT/SUM/AVG by region_id) with
shapes that must fall back (OR, upper bounds on val, other group keys, MIN/MAX, HAVING,
joins, subqueries), and the test fails if the fast path is never exercised.

Values are multiples of 1/16 and thresholds are dyadic, so f32/f64 comparison semantics
cannot differ between engines; sums are compared with a tight tolerance.

SPEEDYDB_FUZZ_QUERIES (default 2000) sets the number of queries per dataset.
"""

import json
import math
import os
import random
import subprocess

import duckdb
import numpy as np
import pytest

from spdb_testutil import find_binary, write_spdb

BIN = find_binary()
N_QUERIES = int(os.environ.get("SPEEDYDB_FUZZ_QUERIES", "2000"))
pytestmark = pytest.mark.skipif(BIN is None, reason="speedydb binary not built (cargo build --release)")


def datasets():
    rng = np.random.default_rng(7)
    n = 200_000
    i = np.arange(n)
    ts = (50_000 + i // 20).astype(np.uint32)
    series = rng.integers(0, 2_000, n).astype(np.uint32)
    yield "sorted", ts, series, (series % 64).astype(np.uint32), (rng.integers(-16_000, 16_000, n) / 16).astype(np.float32)

    n = 90_001
    ts = rng.integers(0, 20_000, n).astype(np.uint32)
    series = rng.integers(0, 500, n).astype(np.uint32)
    region = rng.integers(0, 64, n).astype(np.uint32)
    yield "unsorted", ts, series, region, (rng.integers(-1_600, 1_600, n) / 16).astype(np.float32)

    yield "one_row", np.array([7], np.uint32), np.array([0], np.uint32), np.array([63], np.uint32), np.array([-2.5], np.float32)


class Gen:
    def __init__(self, rng, ts, val):
        self.r = rng
        self.tlo, self.thi = int(ts.min()), int(ts.max())
        self.vlo, self.vhi = float(val.min()), float(val.max())

    def t(self):
        span = self.thi - self.tlo
        return self.r.randint(self.tlo - span // 10 - 2, self.thi + span // 10 + 2)

    def v(self):
        return self.r.randint(int(self.vlo * 8) - 8, int(self.vhi * 8) + 8) / 8

    def fast_term(self):
        k = self.r.random()
        if k < 0.3:
            a, b = sorted((self.t(), self.t()))
            return f"ts BETWEEN {a} AND {b}"
        if k < 0.55:
            op = self.r.choice([">", ">=", "<", "<=", "="])
            return self.r.choice([f"ts {op} {self.t()}", f"{self.t()} {op} ts"]) if op != "=" else f"ts = {self.t()}"
        if k < 0.85:
            op = self.r.choice([">", ">="])
            return self.r.choice([f"val {op} {self.v()}", f"{self.v()} {'<' if op == '>' else '<='} val"])
        return f"ts >= {self.t()} AND ts < {self.t()}"

    def slow_term(self):
        return self.r.choice([
            f"val < {self.v()}",
            f"val <= {self.v()}",
            f"(ts < {self.t()} OR ts > {self.t()})",
            f"region_id IN ({', '.join(str(self.r.randint(0, 63)) for _ in range(3))})",
            f"series_id % {self.r.randint(2, 9)} = 0",
            f"NOT (ts BETWEEN {min(self.t(), self.t())} AND {self.thi})",
            f"region_id < {self.r.randint(0, 64)}",
        ])

    def where(self, fast_only):
        terms = [self.fast_term() for _ in range(self.r.randint(0, 3))]
        if not fast_only:
            terms += [self.slow_term() for _ in range(self.r.randint(1, 2))]
            self.r.shuffle(terms)
        return (" WHERE " + " AND ".join(terms)) if terms else ""

    def query(self):
        fast = self.r.random() < 0.55
        w = self.where(fast_only=fast)
        aggs_fast = ["COUNT(*)", "SUM(val)", "AVG(val)", "COUNT(val)"]
        aggs_any = aggs_fast + ["MIN(val)", "MAX(val)", "COUNT(DISTINCT series_id)", "SUM(val * 2)"]
        pool = aggs_fast if fast else aggs_any
        aggs = ", ".join(self.r.sample(pool, self.r.randint(1, 3)))
        shape = self.r.random()
        if shape < 0.45:
            q = f"SELECT region_id, {aggs} FROM t{w} GROUP BY region_id"
            if self.r.random() < 0.25:
                q += f" HAVING COUNT(*) > {self.r.randint(0, 3000)}"
            return q + " ORDER BY region_id"
        if shape < 0.75:
            return f"SELECT {aggs} FROM t{w}"
        if shape < 0.85:
            k = self.r.randint(2, 13)
            return f"SELECT series_id % {k} AS g, {aggs} FROM t{w} GROUP BY series_id % {k} ORDER BY g"
        if shape < 0.93:
            return (
                f"SELECT a.region_id, COUNT(*) AS n FROM t a JOIN "
                f"(SELECT region_id, MAX(val) AS m FROM t GROUP BY region_id) b ON a.region_id = b.region_id"
                f"{w.replace('ts', 'a.ts').replace('val', 'a.val').replace('region_id', 'a.region_id').replace('series_id', 'a.series_id')}"
                f" AND a.val >= b.m - {self.r.randint(1, 200)} GROUP BY a.region_id ORDER BY a.region_id"
                if w else
                f"SELECT a.region_id, COUNT(*) AS n FROM t a JOIN "
                f"(SELECT region_id, MAX(val) AS m FROM t GROUP BY region_id) b ON a.region_id = b.region_id"
                f" WHERE a.val >= b.m - {self.r.randint(1, 200)} GROUP BY a.region_id ORDER BY a.region_id"
            )
        return f"SELECT COUNT(*) AS c, SUM(s) AS s FROM (SELECT region_id, SUM(val) AS s FROM t{w} GROUP BY region_id) x"


def norm(cell):
    if cell is None:
        return None
    if isinstance(cell, (int, float)):
        return float(cell)
    try:
        return float(cell)
    except (TypeError, ValueError):
        return str(cell)


def rows_equal(a, b):
    if len(a) != len(b):
        return False
    key = lambda r: tuple((0, 0.0) if c is None else (1, c) if isinstance(c, float) else (2, c) for c in r)
    for ra, rb in zip(sorted(a, key=key), sorted(b, key=key)):
        if len(ra) != len(rb):
            return False
        for x, y in zip(ra, rb):
            if x is None or y is None:
                if x is not y:
                    return False
            elif isinstance(x, float) and isinstance(y, float):
                if not math.isclose(x, y, rel_tol=1e-9, abs_tol=1e-6):
                    return False
            elif x != y:
                return False
    return True


def run_batch(path, queries, extra):
    proc = subprocess.run(
        [BIN, "sql-batch", str(path), *extra],
        input="\n".join(queries) + "\n", capture_output=True, text=True, timeout=1800,
    )
    assert proc.returncode == 0, proc.stderr
    out = [json.loads(line) for line in proc.stdout.splitlines() if line.strip()]
    assert len(out) == len(queries), (len(out), len(queries), proc.stderr[-2000:])
    return out


@pytest.mark.parametrize("name,ts,series,region,val", list(datasets()), ids=lambda x: x if isinstance(x, str) else "")
def test_sql_fuzz_matches_duckdb(tmp_path, name, ts, series, region, val):
    path = tmp_path / f"{name}.spdb"
    write_spdb(path, ts, series, region, val)
    con = duckdb.connect()
    con.register("src", {"ts": ts, "series_id": series, "region_id": region, "val": val})
    con.execute("CREATE TABLE t AS SELECT ts::UINTEGER ts, series_id::UINTEGER series_id, "
                "region_id::UINTEGER region_id, val::FLOAT val FROM src")

    g = Gen(random.Random(f"fuzz-{name}"), ts, val)
    queries = [g.query() for _ in range(N_QUERIES)]
    fast = run_batch(path, queries, [])
    slow = run_batch(path, queries, ["--no-fast-path"])

    failures, used = [], 0
    for q, f, s in zip(queries, fast, slow):
        if "error" in f or "error" in s:
            failures.append(f"{q}\n  speedydb error: {f.get('error') or s.get('error')}")
            continue
        used += f["fast_path_aggregates"] > 0
        want = [[norm(c) for c in r] for r in con.execute(q).fetchall()]
        got_f = [[norm(c) for c in r] for r in f["rows"]]
        got_s = [[norm(c) for c in r] for r in s["rows"]]
        if not rows_equal(got_f, want) or not rows_equal(got_s, want):
            failures.append(f"{q}\n  duckdb:     {want[:5]}\n  fast path:  {got_f[:5]}\n  datafusion: {got_s[:5]}")
    assert not failures, f"{len(failures)}/{len(queries)} mismatches; first:\n" + "\n".join(failures[:5])
    assert used >= len(queries) // 5, f"fast path used in only {used}/{len(queries)} queries"
    print(f"{name}: {len(queries)} queries agree with DuckDB; {used} were answered from the index")

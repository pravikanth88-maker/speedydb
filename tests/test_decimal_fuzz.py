"""Random totals over decimals and whole numbers: the few-groups path (src/spb/groups.rs) against the
same program without it, to the last digit, and against DuckDB to 9 digits. NULLs, negatives,
values whose products or sums leave 64 bits, filters that keep all, most, few or no rows.

SPEEDYDB_FUZZ_QUERIES (default 600) sets how many."""

import json
import os
import random
import subprocess
from decimal import Decimal

import pytest

from spdb_testutil import find_binary

duckdb = pytest.importorskip("duckdb")
BIN = find_binary()
pytestmark = pytest.mark.skipif(BIN is None, reason="speedydb binary not built (cargo build --release)")
N = min(int(os.environ.get("SPEEDYDB_FUZZ_QUERIES") or 600), 20_000)
DEC = {"a": 2, "b": 4, "c": 0, "big": 2}  # column: scale
KEYS = ["k", "m", "txt", "day"]
MAKE = """SELECT i::BIGINT AS id, (hash(i) % 37)::SMALLINT - 18 AS k, CASE WHEN hash(i, 1) % 9 = 0 THEN NULL ELSE (hash(i, 2) % 6)::INTEGER END AS m,
  CASE WHEN hash(i, 3) % 15 = 0 THEN NULL ELSE 'v' || (hash(i, 4) % 5) END AS txt, DATE '2024-02-01' + (i // 4000)::INTEGER AS day,
  ((hash(i, 5) % 2000000)::BIGINT - 500000)::DECIMAL(18,0)::DECIMAL(18,2) / 100 AS a0,
  CASE WHEN hash(i, 6) % 5 = 0 THEN NULL ELSE (hash(i, 7) % 9000)::BIGINT END AS b0, (hash(i, 8) % 100)::BIGINT - 50 AS c0,
  (hash(i, 9) % 900000000)::BIGINT * CASE WHEN i > 150000 THEN 9000000 ELSE 1 END AS big0, (hash(i, 10) % 1000)::INTEGER AS n FROM range(200000) t(i)"""


def expr(r, depth=0):
    """A decimal expression; never more than 38 digits before DataFusion's own limits."""
    x = r.random()
    if depth == 2 or x < 0.35:
        return r.choice(["a", "b", "c", "a", "b", "big"])
    if x < 0.5:
        return r.choice(["(1 - b)", "(1 + b)", "(a - 3.25)", "(c * 2)", "(b + 0.5)"])
    return f"({expr(r, depth + 1)} {r.choice('+-*')} {expr(r, depth + 1)})"


def query(r):
    aggs = []
    for _ in range(r.randint(1, 4)):
        f = r.choice(["SUM", "SUM", "AVG", "COUNT", "MIN", "MAX", "INT"])
        if f == "INT":
            aggs.append(r.choice(["SUM(n)", "SUM(n * 3 - k)", "SUM(id * n)", "MIN(day)", "MAX(n)", "COUNT(m)", "AVG(n)"]))
        else:
            aggs.append(f"{f}({r.choice(list(DEC)) if f in ('MIN', 'MAX') else expr(r)})")
    where = r.choice(["", "", "a > 0", "id < 700", "id >= 199000", "b < 0.05", "k = 3", "k <> 3", "m IS NOT NULL AND n < 900", "day = DATE '2024-02-20'", "id < 0", "c BETWEEN -49 AND 48", "txt = 'v1'"])
    keys = r.sample(KEYS, r.choice([0, 1, 1, 2, 2, 3]))
    sql = "SELECT " + ", ".join(keys + ["COUNT(*)"] + aggs) + " FROM t" + (f" WHERE {where}" if where else "")
    return sql + (f" GROUP BY {', '.join(keys)}" if keys else ""), len(keys)


def rounded(rows):
    def one(c):
        return float(f"{float(c):.9g}") + 0.0 if isinstance(c, (int, float, Decimal)) and not isinstance(c, bool) else None if c is None else str(c)[:10]
    return sorted(([one(c) for c in r] for r in rows), key=repr)


def near(a, b):
    # (averages: decimals of a few digits here, doubles in DuckDB)
    return a == b or isinstance(a, float) and isinstance(b, float) and abs(a - b) <= max(1e-4, 1e-6 * max(abs(a), abs(b)))


def test_random_decimal_totals(tmp_path):
    con = duckdb.connect()
    con.execute(f"CREATE TABLE t AS SELECT id, k, m, txt, day, a0::DECIMAL(18,2) AS a, (b0 / 10000)::DECIMAL(8,4) AS b, c0::DECIMAL(10,0) AS c, (big0::DECIMAL(18,0) / 100)::DECIMAL(18,2) AS big, n FROM ({MAKE})")
    con.execute(f"COPY t TO '{tmp_path}/t.parquet'")
    subprocess.run([BIN, "import", f"{tmp_path}/t.parquet", f"{tmp_path}/t"], check=True, capture_output=True)
    r = random.Random(os.environ.get("SPEEDYDB_FUZZ_SEED", "decimals"))
    qs = [query(r) for _ in range(N)]

    def ask(few):
        out = subprocess.run([BIN, "sql-batch", "-", "--table", f"t={tmp_path}/t"], input="\n".join(q for q, _ in qs) + "\n", capture_output=True, text=True, env={**os.environ, "SPEEDYDB_FEW_GROUPS": few})
        got = [json.loads(x, parse_float=Decimal) for x in out.stdout.splitlines() if x.startswith("{")]
        assert len(got) == len(qs), out.stderr[-2000:]
        return got

    on, off = ask("on"), ask("off")
    bad, same, failed, checked = [], 0, 0, 0
    for (q, _), x, y in zip(qs, on, off):
        if "error" in x or "error" in y:
            failed += 1
            if ("error" in x) != ("error" in y):
                bad.append((q, str(x)[:300], str(y)[:300]))
            continue
        same += 1
        if sorted(map(repr, x["rows"])) != sorted(map(repr, y["rows"])):
            bad.append((q, str(x["rows"])[:300], str(y["rows"])[:300]))
            continue
        try:
            d = con.execute(q).fetchall()
        except duckdb.Error:
            continue  # DuckDB's decimals stop at fewer digits
        checked += 1
        a, b = rounded(x["rows"]), rounded(d)
        if len(a) != len(b) or not all(near(m, n) for s, t in zip(a, b) for m, n in zip(s, t)):
            bad.append((q, "DuckDB", str(a)[:300], str(b)[:300]))
    print(f"{len(qs)} queries: {same} answered, {failed} refused, {checked} also checked against DuckDB, {len(bad)} wrong")
    assert not bad, "\n\n".join("\n".join(map(str, b)) for b in bad[:6])
    assert same > len(qs) * 0.8 and checked > len(qs) * 0.5

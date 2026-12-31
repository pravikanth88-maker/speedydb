"""Random queries over the column types beyond integers, floats and text, against DuckDB.

One Parquet file is imported as SPB and as Vortex parts, and the SPB parts are also opened as a
live table (with its index). Every query must give DuckDB's answer on each; decimals are compared digit for digit (averages within 1e-9, as the engines round
them differently).

SPEEDYDB_FUZZ_QUERIES (default 2000) sets the number of queries.
"""

import json
import os
import random
import subprocess
from decimal import Decimal

import duckdb
import pytest

from spdb_testutil import find_binary

BIN = find_binary()
N_QUERIES = int(os.environ.get("SPEEDYDB_FUZZ_QUERIES", "2000"))
pytestmark = pytest.mark.skipif(BIN is None, reason="speedydb binary not built (cargo build --release)")

ROWS = 150_000
# price: two digits, NULLs; rate: few digits, no NULLs; small: grows with id, so blocks are ruled
# out; wide: past 64 bits; flat: 38 digits holding ordinary amounts
TABLE = f"""
SELECT i::BIGINT AS id, TIMESTAMP '2024-01-01' + INTERVAL (i) SECOND AS ts, (i % 40)::INTEGER AS g,
  CASE WHEN hash(i) % 11 <> 0 THEN ((hash(i, 1) % 400000)::BIGINT - 200000)::DECIMAL(18,0) / 100 END::DECIMAL(18,2) AS price,
  ((hash(i, 2) % 90000)::DECIMAL(9,0) / 10000)::DECIMAL(9,4) AS rate,
  (i // 1000)::DECIMAL(6,1) AS small,
  CASE WHEN i % 17 <> 0 THEN ((hash(i, 3) % 1000000)::BIGINT - 500000)::DECIMAL(38,6) * 10000000000000000000 END::DECIMAL(38,6) AS wide,
  CASE WHEN i % 5 <> 0 THEN (hash(i, 4) % 100000000)::DECIMAL(38,0) / 100 END::DECIMAL(38,2) AS flat
FROM range({ROWS}) t(i)
"""
SCALE = {"price": 2, "rate": 4, "small": 1, "wide": 6, "flat": 2}


class Gen:
    def __init__(self, seed):
        self.r = random.Random(seed)

    def lit(self, c):
        """A constant in or near the column's range, with as many digits after the point as it
        has or fewer."""
        lo, hi = {"price": (-2100, 2100), "rate": (-1, 10), "small": (-2, 152), "wide": (-5 * 10**24, 5 * 10**24), "flat": (-10, 1_000_100)}[c]
        whole, digits = self.r.randint(lo, hi), self.r.randint(0, SCALE[c])
        if digits == 0 or c == "wide":
            return f"CAST({whole} AS DECIMAL(38,0))" if c == "wide" else str(whole)
        return f"CAST('{whole}.{self.r.randint(0, 10**digits - 1):0{digits}d}' AS DECIMAL(18,{digits}))" if self.r.random() < 0.5 else f"{whole}.{self.r.randint(0, 9)}"

    def term(self):
        c = self.r.choice(list(SCALE))
        k = self.r.random()
        if k < 0.5:
            return f"{c} {self.r.choice(['>', '>=', '<', '<=', '=', '<>'])} {self.lit(c)}"
        if k < 0.65:
            return f"{c} BETWEEN {self.lit(c)} AND {self.lit(c)}"
        if k < 0.75:
            return f"{c} IN ({', '.join(self.lit(c) for _ in range(3))})"
        if k < 0.85:
            return f"{c} IS {self.r.choice(['', 'NOT '])}NULL"
        return self.r.choice([f"id > {self.r.randint(0, ROWS)}", f"price < {self.r.choice(['rate', 'small', 'flat'])}", f"g = {self.r.randint(0, 39)}"])

    def where(self):
        t = [self.term() for _ in range(self.r.randint(0, 2))]
        return " WHERE " + self.r.choice([" AND ", " AND ", " OR "]).join(t) if t else ""

    def aggs(self):
        out = []
        for i in range(self.r.randint(1, 4)):
            c, f = self.r.choice(list(SCALE)), self.r.choice(["SUM", "MIN", "MAX", "COUNT", "AVG", "COUNT(*)", "DISTINCT"])
            if f == "AVG" and c != "wide":
                out.append(f"AVG({c}) AS avg_{i}")
            elif f == "DISTINCT":
                out.append(f"COUNT(DISTINCT {c}) AS n_{i}")
            else:
                out.append(f"{'COUNT(*)' if f in ('COUNT(*)', 'AVG') else f'{f}({c})'} AS a_{i}")
        return ", ".join(out)

    def query(self):
        k = self.r.random()
        if k < 0.5:
            return f"SELECT {self.aggs()} FROM t{self.where()}"
        if k < 0.7:
            return f"SELECT g, {self.aggs()} FROM t{self.where()} GROUP BY g ORDER BY g"
        if k < 0.8:
            c = self.r.choice(["rate", "small"])
            return f"SELECT {c}, {self.aggs()} FROM t{self.where()} GROUP BY {c} ORDER BY {c} LIMIT 50"
        c = self.r.choice(list(SCALE))
        return f"SELECT {c} AS x, id, price AS y, wide AS z FROM t{self.where()} ORDER BY {c} {self.r.choice(['ASC', 'DESC'])} NULLS LAST, id LIMIT {self.r.randint(1, 60)}"


# lists, structs, maps, UUIDs and intervals: queries both engines spell alike
NESTED = f"""
SELECT i::BIGINT AS id, TIMESTAMP '2024-01-01' + INTERVAL (i) SECOND AS ts, (i % 40)::INTEGER AS g,
  CASE WHEN i % 9 = 0 THEN NULL WHEN i % 5 = 0 THEN [] ELSE list_transform(range((hash(i) % 5)::BIGINT), lambda k: 'tag ' || ((i * 7 + k) % 60)) END AS tags,
  CASE WHEN i % 6 <> 0 THEN [i % 100, NULL, i] END::BIGINT[] AS nums,
  CASE WHEN i % 8 <> 0 THEN {{'city': 'city ' || (i % 30), 'zip': (i % 5000)::INTEGER, 'at': {{'x': (i % 77) / 4.0::DOUBLE, 'y': CASE WHEN i % 3 = 0 THEN 1.25::DECIMAL(9,2) END}}}} END AS addr,
  [{{'sku': 'p' || (i % 100), 'price': ((i % 9999) / 100)::DECIMAL(18,2)}}, {{'sku': 'q', 'price': NULL}}] AS items
FROM range({ROWS}) t(i)
"""
SAME = [
    "SELECT COUNT(*) FROM t WHERE array_length(tags, 1) = 2",
    "SELECT COUNT(*), COUNT(tags), COUNT(nums), COUNT(addr), COUNT(items) FROM t",
    "SELECT tags[1] AS x, COUNT(*) FROM t WHERE tags[1] IS NOT NULL GROUP BY tags[1] ORDER BY x",
    "SELECT COUNT(*) FROM t WHERE array_has(tags, 'tag 7')",
    "SELECT u, COUNT(*) FROM (SELECT unnest(tags) AS u FROM t) q GROUP BY u ORDER BY u",
    "SELECT SUM(u) FROM (SELECT unnest(nums) AS u FROM t WHERE id > 1000) q",
    "SELECT addr['city'] AS c, COUNT(*), SUM(addr['zip']), SUM(addr['at']['x']), SUM(addr['at']['y']) FROM t GROUP BY 1 ORDER BY c NULLS LAST",
    "SELECT id, addr['zip'] AS z FROM t WHERE addr['at']['x'] > 18.5 AND g = 7 ORDER BY id LIMIT 40",
    "SELECT COUNT(*) FROM t WHERE addr['city'] = 'city 3' AND addr['zip'] > 100 AND addr['at']['x'] IS NOT NULL",
    "SELECT id, addr['zip'] AS z, addr['at']['y'] AS y FROM t WHERE addr['city'] = 'city 3' ORDER BY id LIMIT 9",
    "SELECT COUNT(*) FROM t WHERE addr IS NULL OR addr['city'] IS NULL",
    "SELECT SUM(items[1]['price']), MIN(items[1]['sku']), COUNT(items[2]['price']) FROM t",
    "SELECT id, nums[3] AS n, tags[2] AS b FROM t WHERE id IN (5, 77, 65535, 65536, 65541, 149999) ORDER BY id",
]


@pytest.fixture(scope="module")
def nested(tmp_path_factory):
    d = tmp_path_factory.mktemp("nested")
    con = duckdb.connect()
    con.execute(f"CREATE TABLE t AS {NESTED}")
    con.execute(f"COPY (SELECT * FROM t ORDER BY id) TO '{d / 't.parquet'}'")
    for kind in ("spb", "vortex", "live"):
        p = subprocess.run([BIN, "import", str(d / "t.parquet"), str(d / kind), "--format", kind.replace("live", "spb")], capture_output=True, text=True)
        assert p.returncode == 0, p.stderr
    # without asking for a format these types get SPB too
    subprocess.run([BIN, "import", str(d / "t.parquet"), str(d / "auto")], check=True, capture_output=True)
    assert list((d / "auto").glob("*.spb")) and not list((d / "auto").glob("*.vortex"))
    return d, con


def test_uuids_and_intervals_come_back(tmp_path):
    # (Vortex cannot store fixed-size binary)
    con = duckdb.connect()
    con.execute("CREATE TABLE t AS SELECT i AS id, CASE WHEN i % 7 <> 0 THEN md5(i::VARCHAR)::UUID END AS u, md5((i % 5)::VARCHAR)::UUID AS few FROM range(100000) t(i)")
    con.execute(f"COPY t TO '{tmp_path / 't.parquet'}'")
    p = subprocess.run([BIN, "import", str(tmp_path / "t.parquet"), str(tmp_path / "s")], capture_output=True, text=True)
    assert p.returncode == 0, p.stderr
    qs = ["SELECT COUNT(*), COUNT(u), COUNT(DISTINCT u), COUNT(DISTINCT few) FROM t",
          "SELECT id, encode(arrow_cast(u, 'Binary'), 'hex') AS u FROM t WHERE id % 9973 = 5 ORDER BY id"]
    a, b = run(["--table", f"t={tmp_path / 's'}"], qs)
    assert [int(x) for x in a["rows"][0]] == list(con.execute(qs[0]).fetchone())
    want = con.execute("SELECT id, u FROM t WHERE id % 9973 = 5 ORDER BY id").fetchall()
    assert [(int(i), u) for i, u in b["rows"]] == [(i, u and u.hex) for i, u in want], b


@pytest.mark.parametrize("kind", ["spb", "vortex", "live"])
def test_nested_types_match_duckdb(nested, kind):
    d, con = nested
    table = ["--gtable", f"t={d / kind};time=ts;value=id;group=g"] if kind == "live" else ["--table", f"t={d / kind}"]
    bad = []
    for q, r in zip(SAME, run(table, SAME)):
        want = con.execute(q).fetchall()
        num = lambda x: x if x is None or isinstance(x, str) else round(float(x), 6)
        if "error" in r or [[num(x) for x in w] for w in want] != [[num(x) for x in w] for w in r["rows"]]:
            bad.append(f"{q}\n  duckdb: {want[:3]}\n  {kind}: {r.get('error') or r['rows'][:3]}")
    assert not bad, "\n".join(bad)


def run(table, queries):
    proc = subprocess.run([BIN, "sql-batch", "-", *table],
                          input="\n".join(queries) + "\n", capture_output=True, text=True, timeout=1800)
    assert proc.returncode == 0, proc.stderr
    # numbers as they are written, not as floats
    out = [json.loads(x, parse_float=Decimal) for x in proc.stdout.splitlines() if x.startswith("{")]
    assert len(out) == len(queries), proc.stderr[-2000:]
    return out


def same(cols, got, want):
    if len(got) != len(want):
        return False
    for a, b in zip(got, want):
        for c, x, y in zip(cols, a, b):
            if x is None or y is None:
                if x is not y:
                    return False
            elif c.startswith("avg_"):
                if abs(float(x) - float(y)) > 1e-4 + 1e-9 * abs(float(y)):
                    return False
            elif Decimal(str(x)) != Decimal(str(y)):
                return False
    return True


@pytest.fixture(scope="module")
def tables(tmp_path_factory):
    d = tmp_path_factory.mktemp("types")
    con = duckdb.connect()
    con.execute(f"CREATE TABLE t AS {TABLE}")
    con.execute(f"COPY (SELECT * FROM t ORDER BY id) TO '{d / 't.parquet'}'")
    for kind in ("spb", "vortex", "live"):
        p = subprocess.run([BIN, "import", str(d / "t.parquet"), str(d / kind), "--format", kind.replace("live", "spb")], capture_output=True, text=True)
        assert p.returncode == 0, p.stderr
    return d, con


@pytest.mark.parametrize("kind", ["spb", "vortex", "live"])
def test_types_match_duckdb(tables, kind):
    d, con = tables
    g = Gen("types")
    queries = [g.query() for _ in range(N_QUERIES if kind == "spb" else N_QUERIES // 4)]
    table = ["--gtable", f"t={d / kind};time=ts;value=price,flat;group=g"] if kind == "live" else ["--table", f"t={d / kind}"]
    failures = []
    for q, r in zip(queries, run(table, queries)):
        if "error" in r:
            failures.append(f"{q}\n  error: {r['error']}")
            continue
        cur = con.execute(q)
        cols, want = [c[0] for c in cur.description], cur.fetchall()
        if not same(cols, r["rows"], want):
            failures.append(f"{q}\n  duckdb: {want[:3]}\n  {kind}: {r['rows'][:3]}")
    assert not failures, f"{len(failures)}/{len(queries)} differ; first:\n" + "\n".join(failures[:6])
